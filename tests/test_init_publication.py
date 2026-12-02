import ast
import asyncio
import datetime
import json
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from sqlalchemy import text
from shared import service_init as impl
import cache_helper


class Publication(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.cfg = dict(nodes=[1, 2, 3, 4], run='a' * 32,
                        date_from='2026-01-01 00:00:00', date_to='2026-01-01 15:00:00')
        self.path = self.root / '9101' / self.cfg['run'] / 'cache.json'
        self.path.parent.mkdir(parents=True)
        self.path.write_text(json.dumps(dict(state='running', done=0, total=4)))
        self.tasks = [dict(pair=1, day=0, type=0, var=3, param='P0',
                           date='2026-01-01 %02d:00:00' % i) for i in range(16)]
        self.cache, self.calls = {}, []
        self.active = self.maximum = 0
        self.bad_readback = self.api_error = False
        owner = self

        class Connection:
            async def __aenter__(self): return self
            async def __aexit__(self, *args): pass
            async def execute(self, *args):
                rows = [(1, 0, cache_helper.cache_hash(dict(type=0, var=3, param='P0')),
                         datetime.datetime.fromisoformat(k)) for k in owner.cache]
                return SimpleNamespace(fetchall=lambda: rows)

        class Client:
            async def __aenter__(self): return self
            async def __aexit__(self, *args): pass
            async def get(self, url, params):
                owner.calls.append((url, params['date']))
                owner.active += 1
                owner.maximum = max(owner.maximum, owner.active)
                try: await asyncio.sleep(.01)
                finally: owner.active -= 1
                body = dict(status='error', error='source unavailable') if owner.api_error else dict(status='ok', payLoad={'x': 1.234567})
                return SimpleNamespace(raise_for_status=lambda: None, json=lambda: body)

        async def cache_read(task):
            return None if owner.bad_readback else owner.cache.get(task['date'])

        async def store(engine, url, pair, day, at, params, ph, result, **kwargs):
            owner.cache[str(at)] = cache_helper._rj_decode(cache_helper._rj_encode(result))

        async def peers(*args):
            return [dict(worker_host='127.0.0.' + str(i)) for i in range(1, 5)]

        tree = ast.parse(Path(impl.__file__).read_text())
        outer = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'install_framework')
        node = next(n for n in outer.body if isinstance(n, ast.AsyncFunctionDef) and n.name == 'prepare_cache')
        self.state = SimpleNamespace(cache_writer=True, engine_super=None,
                                     engine_cache=SimpleNamespace(connect=Connection),
                                     service_url='http://localhost:18901', cache_table='test_cache', SERVICE_ID=9101)
        env = dict(s=self.state, ROOT=self.root, peer_reports=peers, cache_read=cache_read,
                   values_params=lambda p: p, cache_hash=cache_helper.cache_hash,
                   asyncio=asyncio, datetime=datetime, time=time, json=json,
                   atomic=impl.atomic, digest=impl.digest, text=text,
                   compute_read_timeout=impl.compute_read_timeout, model_module=SimpleNamespace(CFG={}))
        exec(compile(ast.Module(body=[node], type_ignores=[]), '<publication>', 'exec'), env)
        self.prepare = env['prepare_cache']
        self.client_patch = patch('httpx.AsyncClient', side_effect=lambda **kwargs: Client())
        self.store_patch = patch.object(cache_helper, '_cache_set', side_effect=store)
        self.client_patch.start(); self.store_mock = self.store_patch.start()

    async def asyncTearDown(self):
        self.client_patch.stop(); self.store_patch.stop(); self.tmp.cleanup()

    async def run_prepare(self):
        await self.prepare(self.cfg, {'tasks': self.tasks}, self.tasks[::4])

    async def test_four_nodes_keep_their_order_and_readback(self):
        await self.run_prepare()
        self.assertEqual(self.maximum, 4)
        self.assertEqual(len(self.cache), 16)
        for i in range(4):
            dates = [d for url, d in self.calls if '127.0.0.%d:' % (i + 1) in url]
            self.assertEqual(dates, [t['date'] for t in self.tasks[i::4]])
        state = json.loads(self.path.read_text())
        self.assertEqual(state['publication_done'], 16)
        self.assertEqual(state['done'], 0)  # Final independent verification is still required.

    async def test_existing_cache_is_preserved(self):
        self.cache[self.tasks[0]['date']] = {'existing': 7}
        await self.run_prepare()
        self.assertEqual(len(self.calls), 15)
        self.assertEqual(self.cache[self.tasks[0]['date']], {'existing': 7})

    async def test_readback_failure_cancels_other_publishers(self):
        self.bad_readback = True
        with self.assertRaisesRegex(RuntimeError, 'PUBLICATION_FAILED'):
            await self.run_prepare()
        self.assertEqual(self.active, 0)

    async def test_source_error_is_not_an_empty_success(self):
        self.api_error = True
        with self.assertRaisesRegex(RuntimeError, 'source unavailable'):
            await self.run_prepare()
        self.assertEqual(self.active, 0)

    async def test_child_does_not_write_canonical_database(self):
        self.state.cache_writer = False
        self.cache.update({t['date']: {'x': 1} for t in self.tasks})
        await self.run_prepare()
        self.store_mock.assert_not_called()
        self.assertEqual(json.loads(self.path.read_text())['publication_done'], 4)


if __name__ == '__main__':
    unittest.main()
