"""Model99 CPU offload: exact payloads, original SQL owner and cancellation."""
import ast
import asyncio
from collections import Counter, deque
from bisect import bisect_left
from datetime import datetime, timedelta, timezone
import math
from pathlib import Path
import re
import sys
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'shared'))
import request_runtime
from test_model89_enrichment_eventloop import Engine, binary, rebuild


def corpus(count=240):
    start = datetime(2026, 1, 1)
    rows = [dict(usgs_id=str(i), event_time=start+timedelta(hours=4*i),
                 magnitude=4.5+(i % 25)/10, latitude=35+(i % 3)/10,
                 longitude=140+(i % 4)/10, depth_km=10+i % 50,
                 event_type='earthquake', status='reviewed',
                 loaded_at=start+timedelta(hours=4*i, minutes=90))
            for i in range(count)]
    return rows + [dict(rows[0]), dict(rows[-1], usgs_id='bad', magnitude=None)]


class Model99Engine(Engine):
    def __init__(self, source):
        super().__init__()
        self.source = source
        self.staged = []

    async def execute(self, statement, params=None):
        if 'SELECT usgs_id' in str(statement):
            self.assert_loop()
            await asyncio.sleep(0)
            return SimpleNamespace(mappings=lambda: SimpleNamespace(all=lambda: self.source))
        return await super().execute(statement, params)

    def in_transaction(self):
        return False

    async def exec_driver_sql(self, statement):
        return await self.execute(statement)


def model(candidate=True, prepare=None, mode='event_time'):
    path = (ROOT / '99/model.py' if candidate else
            ROOT / 'tests/fixtures/model99/model-fc312d5.py')
    source = path.read_text(encoding='utf-8-sig')
    tree = ast.parse(source)
    first_async = min(n.lineno for n in tree.body if isinstance(n, ast.AsyncFunctionDef))
    nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef)
             and n.lineno < first_async]
    nodes += [n for n in tree.body if isinstance(n, ast.Assign)
              and isinstance(n.targets[0], ast.Name)
              and n.targets[0].id in ('HOUR', 'DEFAULTS')]
    enrich = next(n for n in tree.body if isinstance(n, ast.AsyncFunctionDef)
                  and n.name == 'enrich_dataset')
    ns = dict(Counter=Counter, deque=deque, bisect_left=bisect_left,
              datetime=datetime, timedelta=timedelta, timezone=timezone,
              math=math, re=re, run_worker=request_runtime.run_worker)
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), 'exec'), ns)
    if prepare is not None:
        original = ns['build_enriched_rows']
        ns['build_enriched_rows'] = lambda *a, **k: prepare(original, *a, **k)
    ns['get_service_config'] = lambda: {
        'dataset': {'parser_table': 'source99', 'enriched_table': 'isolated_model99'},
        'model': {'availability_mode': mode},
    }
    ns['invalidations'] = 0
    def invalidate():
        ns['invalidations'] += 1
    ns['invalidate'] = invalidate
    async def create(conn, statement, table):
        await conn.execute(statement)
    async def checked(conn, statement, params=None):
        return await conn.execute(statement, params)
    async def validate(conn, table):
        conn.assert_loop()
    async def stage(conn, table, rows, offset):
        conn.assert_loop()
        conn.staged.extend(rows)
    async def publish(conn, target, stage):
        conn.assert_loop()
        return dict(updated=0, inserted=len(conn.staged), deleted=0, rows=len(conn.staged))
    ns.update(_model99_create_target=create, _model99_validate_target=validate,
              _model99_checked_execute=checked,
              _model99_insert_stage_batch=stage, _model99_publish_delta=publish)
    exec(compile(ast.Module(body=[enrich], type_ignores=[]), str(path), 'exec'), ns)
    return ns


class Model99Enrichment(unittest.IsolatedAsyncioTestCase):
    async def run_enrich(self, ns, engine):
        import types
        sqlalchemy = types.ModuleType('sqlalchemy')
        sqlalchemy.text = lambda s: s
        with patch.dict(sys.modules, {'sqlalchemy': sqlalchemy}), patch('secrets.token_hex', return_value='e'*16):
            return await ns['enrich_dataset'](engine, engine)

    async def test_exact_baseline_payload_order_statistics_and_float64_bits(self):
        for mode in ('event_time', 'first_seen'):
            outcomes = []
            for candidate in (False, True):
                ns = model(candidate, mode=mode)
                engine = Model99Engine(corpus())
                result = await self.run_enrich(ns, engine)
                outcomes.append(binary((result, engine.staged, engine.payloads, engine.events)))
            self.assertEqual(*outcomes)

    async def test_cpu_runs_off_loop_sql_remains_on_loop(self):
        threads = []
        def prepare(original, *args, **kwargs):
            threads.append(threading.get_ident())
            return original(*args, **kwargs)
        ns = model(prepare=prepare)
        await self.run_enrich(ns, Model99Engine(corpus(30)))
        self.assertEqual(len(threads), 1)
        self.assertNotEqual(threads[0], threading.get_ident())

    async def test_cancel_retains_pipeline_lease_until_worker_exits_without_publication(self):
        entered, release, finished = (threading.Event() for _ in range(3))
        def prepare(original, *args, **kwargs):
            entered.set()
            try:
                if not release.wait(3):
                    raise AssertionError('worker did not drain')
                return original(*args, **kwargs)
            finally:
                finished.set()
        ns = model(prepare=prepare)
        engine = Model99Engine(corpus(20))
        import types
        sqlalchemy = types.ModuleType('sqlalchemy'); sqlalchemy.text = lambda s: s
        with patch.dict(sys.modules, {'sqlalchemy': sqlalchemy}):
            task = asyncio.create_task(rebuild(ns, engine)())
            try:
                for _ in range(200):
                    if entered.is_set(): break
                    await asyncio.sleep(.005)
                self.assertTrue(entered.is_set())
                task.cancel(); await asyncio.sleep(.02); task.cancel(); await asyncio.sleep(.02)
                self.assertFalse(task.done())
                self.assertNotIn('release', engine.events)
                self.assertEqual(engine.staged, [])
            finally:
                release.set()
                await asyncio.gather(task, return_exceptions=True)
        self.assertTrue(task.cancelled()); self.assertTrue(finished.is_set())
        self.assertEqual(engine.events, ['acquire', 'release'])
        self.assertEqual(ns['invalidations'], 0)

    async def test_prepare_failure_never_publishes_or_invalidates(self):
        def fail(*args, **kwargs): raise ValueError('prepare failed')
        ns = model(prepare=fail); engine = Model99Engine(corpus())
        with self.assertRaisesRegex(ValueError, 'prepare failed'):
            await self.run_enrich(ns, engine)
        self.assertEqual(engine.staged, []); self.assertEqual(engine.payloads, [])
        self.assertEqual(ns['invalidations'], 0)

    async def test_empty_source_is_failure_not_fictitious_publication(self):
        ns = model(); engine = Model99Engine([])
        with self.assertRaisesRegex(ValueError, 'No usable USGS events'):
            await self.run_enrich(ns, engine)
        self.assertEqual(engine.payloads, []); self.assertEqual(ns['invalidations'], 0)

    async def test_unknown_commit_is_propagated_without_retry(self):
        ns = model(); engine = Model99Engine(corpus(20)); engine.fail_commit = True
        with self.assertRaisesRegex(RuntimeError, 'COMMIT outcome unknown'):
            await self.run_enrich(ns, engine)
        self.assertEqual(engine.events.count('begin'), 1)
        self.assertEqual(engine.staged, []); self.assertEqual(ns['invalidations'], 0)

    async def test_nine_rebuilds_keep_original_pipeline_serialization(self):
        active = maximum = 0
        guard = threading.Lock()
        def prepare(original, *args, **kwargs):
            nonlocal active, maximum
            with guard:
                active += 1
                maximum = max(maximum, active)
            try:
                time.sleep(.005)
                return original(*args, **kwargs)
            finally:
                with guard: active -= 1
        ns = model(prepare=prepare); engine = Model99Engine(corpus(20))
        import types
        sqlalchemy = types.ModuleType('sqlalchemy'); sqlalchemy.text = lambda s: s
        fn = rebuild(ns, engine)
        with patch.dict(sys.modules, {'sqlalchemy': sqlalchemy}):
            await asyncio.gather(*(fn() for _ in range(9)))
        self.assertEqual(maximum, 1)
        self.assertEqual(engine.events.count('acquire'), 9)
        self.assertEqual(engine.events.count('release'), 9)


if __name__ == '__main__':
    unittest.main(verbosity=2)
