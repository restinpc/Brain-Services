"""New B1-authority lifecycle/copy contracts; no real SQL, transport or model fits."""
import ast
import asyncio
import copy
import datetime
import decimal
import hashlib
import json
from pathlib import Path
import re
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import zlib

from fastapi import FastAPI, HTTPException, Request
from test_init_canonical_manifest import Engine


SOURCE = Path(__file__).resolve().parents[1] / 'shared/service_init.py'
TREE = ast.parse(SOURCE.read_text(encoding='utf-8'))


class Harness:
    def __init__(self, directory, child=True):
        self.directory = Path(directory)
        self.cfg = dict(node_index=2 if child else 0, run='a' * 32,
                        config_sha='b' * 64, jobs=[11, 12, 13, 14])
        self.engine = Engine()
        self.clock = 0
        self.sleep_hook = None
        self.created = []
        self.calls = []
        self.rows = {}
        self.copy_calls = []
        self.peer_error = None
        self.before_peer = None
        self.active_builds = 0
        self.peak_builds = 0
        self.build_hook = None
        self.prepared = dict(identity={'revision': 'frozen-history'}, summary={'tasks': 8},
                             tasks=[], cache_locators=[], cache_namespace='causal-prefix')
        for i in range(8):
            task = dict(pair=1, day=i % 2, type=0, var=1, param=i,
                        date=f'2026-01-01 {i:02}:00:00')
            params = dict(type=0, var=1, param=i, __dataset_snapshot=f'prefix-{i}')
            loc = dict(table='vlad_values_cache_svc9102_fw216rc1',
                       service_url='http://localhost:9102', params=params,
                       params_hash=self.hash(params))
            self.prepared['tasks'].append(task)
            self.prepared['cache_locators'].append(loc)
        self.scope = dict(datetime=datetime, decimal=decimal, hashlib=hashlib,
                          json=json, zlib=zlib, re=re, pathlib=SimpleNamespace(),
                          HTTPException=HTTPException, Request=Request,
                          ROOT=self.directory,
                          fcntl=SimpleNamespace(LOCK_EX=1, LOCK_NB=2, LOCK_UN=4,
                                                flock=lambda *a: None),
                          time=SimpleNamespace(time=lambda: self.clock,
                                               monotonic=lambda: self.clock),
                          authorize=lambda *a: (self.directory, self.cfg),
                          atomic=lambda p, v: p.write_text(json.dumps(v), encoding='utf-8'))
        self.scope['asyncio'] = SimpleNamespace(
            Lock=asyncio.Lock, CancelledError=asyncio.CancelledError,
            sleep=self.sleep, to_thread=asyncio.to_thread, create_task=self.create_task)
        names = {'canonical', 'digest', 'canonical_plan', 'read_canonical_cache',
                 'retain_publication_progress', 'resume_empty_checkpoint',
                 'canonical_writer_report', 'install'}
        nodes = [copy.deepcopy(n) for n in TREE.body
                 if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name in names]
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(SOURCE), 'exec'), self.scope)
        self.cache_module = SimpleNamespace(_cache_get=self.cache_get,
                                             _cache_set=self.cache_set, cache_hash=self.hash)
        self.app = FastAPI()
        self.scope['install'](self.app, 9102, self.plan, self.compute, self.read,
                              self.peers, plan_engine=self.engine)

    @staticmethod
    def hash(params):
        return hashlib.md5(json.dumps(params, sort_keys=True, ensure_ascii=False).encode()).hexdigest()

    async def sleep(self, seconds):
        self.clock += 7200  # A healthy fit exceeds the former one-hour wait budget.
        if self.sleep_hook:
            await self.sleep_hook()
        await asyncio.sleep(0)

    def create_task(self, coroutine):
        task = asyncio.create_task(coroutine)
        self.created.append(task)
        return task

    async def plan(self, cfg):
        if cfg['node_index'] != 0:
            raise AssertionError('Child built a historical plan/dataset')
        self.active_builds += 1
        self.peak_builds = max(self.peak_builds, self.active_builds)
        try:
            if self.build_hook:
                await self.build_hook()
            return copy.deepcopy(self.prepared)
        finally:
            self.active_builds -= 1

    async def publish(self):
        cfg = dict(self.cfg, node_index=0)
        await self.scope['canonical_plan'](self.engine, 9102, cfg, copy.deepcopy(self.prepared))
        if self.cfg['node_index'] != 0:
            self.engine.read_only = True

    def populate(self):
        for i, task in enumerate(self.prepared['tasks']):
            loc = self.prepared['cache_locators'][i]
            key = self.key(loc, task)
            self.rows[('B1', key)] = {} if i == 2 else {'value': i + .125}

    @staticmethod
    def key(loc, task):
        return (loc['service_url'], task['pair'], task['day'],
                datetime.datetime.fromisoformat(task['date']), loc['params_hash'], loc['table'])

    async def cache_get(self, engine, *args):
        return copy.deepcopy(self.rows.get((engine, args)))

    async def cache_set(self, engine, url, pair, day, date, params, checksum, value, table):
        self.copy_calls.append((engine, copy.deepcopy(params), copy.deepcopy(value)))
        self.rows.setdefault((engine, (url, pair, day, date, checksum, table)), copy.deepcopy(value))

    async def read(self, task):
        return await self.scope['read_canonical_cache'](
            task, 'B1', None if self.cfg['node_index'] == 0 else 'child')

    async def compute(self, task):
        if self.cfg['node_index'] != 0:
            raise AssertionError('Child ran model/prewarm on a cache MISS')
        i = self.prepared['tasks'].index(task)
        self.calls.append(i)
        self.rows[('B1', self.key(self.prepared['cache_locators'][i], task))] = {'value': i}
        return dict(status='ok', payLoad={'value': i})

    def status(self):
        p = self.directory / 'init.json'
        return json.loads(p.read_text()) if p.exists() else {}

    async def peers(self, cfg):
        if self.before_peer:
            self.before_peer()
        expected = dict(identity=self.scope['digest'](self.prepared['identity']),
                        plan_hash=self.scope['digest'](self.prepared['tasks']), total=8)
        rows = [dict(expected, stage='CACHE_VERIFIED', transport_job_id=job) for job in cfg['jobs']]
        if self.peer_error:
            index, message = self.peer_error
            rows[index].update(stage='ERROR', error=message)
        return rows

    def endpoint(self, name):
        return next(r.endpoint for r in self.app.routes if r.path == '/brain_init/' + name)

    async def run(self):
        with patch.dict(sys.modules, cache_helper=self.cache_module):
            await self.endpoint('start')(self.cfg['run'], None)
            await asyncio.wait_for(self.created[-1], 3)
        return self.status()


class CanonicalLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.h = Harness(self.tmp.name)

    async def asyncTearDown(self):
        for task in self.h.created:
            if not task.done():
                task.cancel()
        await asyncio.gather(*self.h.created, return_exceptions=True)
        self.tmp.cleanup()

    async def test_no_history_child_receives_and_verifies_exact_keys_including_empty_payload(self):
        await self.h.publish()
        self.h.populate()
        state = await self.h.run()
        self.assertEqual(state['stage'], 'READY')
        self.assertEqual(state['cache']['done'], 2)
        self.assertFalse(self.h.calls)
        self.assertEqual([x[1] for x in self.h.copy_calls],
                         [self.h.prepared['cache_locators'][i]['params'] for i in (2, 6)])
        self.assertEqual(self.h.copy_calls[0][2], {})
        self.assertTrue(all(sql.startswith('SELECT ') for sql, _ in self.h.engine.calls[-4:]))

    async def test_missing_manifest_waits_beyond_hour_without_planning_then_completes(self):
        waits = []
        async def publish():
            waits.append(self.h.status()['stage'])
            self.h.engine.read_only = False
            await self.h.publish()
            self.h.populate()
        self.h.sleep_hook = publish
        state = await self.h.run()
        self.assertEqual(waits, ['WAITING_CACHE'])
        self.assertGreater(self.h.clock, 3600)
        self.assertEqual(state['stage'], 'READY')

    async def test_missing_cache_waits_for_live_writer_without_any_local_computation(self):
        await self.h.publish()
        waiting = []
        async def finish():
            cache = json.loads((self.h.directory / 'cache.json').read_text())
            waiting.append((cache['state'], cache['wait_reason']))
            self.h.populate()
        self.h.sleep_hook = finish
        self.assertEqual((await self.h.run())['stage'], 'READY')
        self.assertEqual(waiting, [('waiting', 'B1_CACHE_PUBLICATION')])
        self.assertFalse(self.h.calls)

    async def test_terminal_writer_error_still_fails_waiting_child(self):
        await self.h.publish()
        self.h.peer_error = (0, 'real publisher error')
        state = await self.h.run()
        self.assertEqual(state['stage'], 'ERROR')
        self.assertIn('publisher failed', state['error'])
        self.assertFalse(self.h.calls)

    async def test_child_readback_rejects_conflicting_existing_copy_without_overwrite(self):
        await self.h.publish()
        self.h.populate()
        task = self.h.prepared['tasks'][2]
        self.h.rows[('child', self.h.key(self.h.prepared['cache_locators'][2], task))] = {'value': 'corrupt'}
        state = await self.h.run()
        self.assertEqual(state['stage'], 'ERROR')
        self.assertIn('INIT_CHILD_CACHE_COPY_MISMATCH', state['error'])
        self.assertFalse(self.h.copy_calls)

    async def test_wrong_locator_hash_cannot_read_or_copy_a_different_key(self):
        task = dict(self.h.prepared['tasks'][0],
                    _init_locator=dict(self.h.prepared['cache_locators'][0], params_hash='bad'))
        with patch.dict(sys.modules, cache_helper=self.h.cache_module):
            with self.assertRaisesRegex(RuntimeError, 'INIT_CACHE_LOCATOR_INVALID'):
                await self.h.scope['read_canonical_cache'](task, 'B1', 'child')
        self.assertFalse(self.h.copy_calls)

    async def test_b1_publishes_all_tasks_before_waiting_for_unavailable_child(self):
        self.h = Harness(self.tmp.name, child=False)
        self.h.peer_error = (3, 'child unavailable')
        checks = []
        def verify():
            checks.append(list(self.h.calls))
            self.assertEqual(len(self.h.calls), 8)
        self.h.before_peer = verify
        async def child_recovers():
            self.h.peer_error = None
        self.h.sleep_hook = child_recovers
        state = await self.h.run()
        self.assertEqual(state['stage'], 'READY')
        self.assertEqual(state['cache']['publication_done'], 8)
        self.assertTrue(checks)

    async def test_independent_workers_cannot_replace_the_first_same_job_manifest(self):
        self.h = Harness(self.tmp.name, child=False)
        other = Harness(self.tmp.name, child=False)
        other.engine = self.h.engine
        # Reinstall against the shared SQL fixture, as two separate HTTP workers.
        other.app = FastAPI()
        other.scope['install'](other.app, 9102, other.plan, other.compute, other.read,
                               other.peers, plan_engine=other.engine)
        other.prepared['identity']['revision'] = 'different-history'
        ready = asyncio.Event()
        count = 0
        async def interleave():
            nonlocal count
            count += 1
            if count == 2:
                ready.set()
                self.h.engine.header_read_hook = None
            await ready.wait()
        self.h.engine.header_read_hook = interleave
        outcomes = await asyncio.gather(
            self.h.endpoint('manifest')(self.h.cfg['run'], None),
            other.endpoint('manifest')(other.cfg['run'], None), return_exceptions=True)
        errors = [x for x in outcomes if isinstance(x, Exception)]
        self.assertEqual(len(errors), 1)
        self.assertIn('INIT_CANONICAL_PLAN_CHANGED', str(errors[0]))
        winner = next(x for x in outcomes if isinstance(x, dict))
        child = await self.h.scope['canonical_plan'](self.h.engine, 9102,
                                                    dict(self.h.cfg, node_index=2))
        self.assertEqual(winner['identity'], self.h.scope['digest'](child['identity']))


if __name__ == '__main__':
    unittest.main()
