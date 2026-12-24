"""Model94 enrichment: same ordered FP64 payload, responsive loop, owned drain."""
import ast
import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
import hashlib
import importlib.util
from pathlib import Path
import sys
import struct
import threading
import time
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'shared'))
import request_runtime

# Reuse the accepted ownership/payload harness without importing Model89's
# unrelated NumPy pattern detector into this CPU-only regression suite.
_harness = ast.parse((ROOT / 'tests/test_model89_enrichment_eventloop.py').read_text(encoding='utf-8-sig'))
exec(compile(ast.Module(body=[n for n in _harness.body
    if isinstance(n, (ast.FunctionDef, ast.ClassDef)) and n.name in {'Engine', 'binary', 'rebuild'}],
    type_ignores=[]), 'existing Model89 SQL/pipeline harness', 'exec'))
_framework = ast.parse((ROOT / 'shared/brain_framework.py').read_text(encoding='utf-8-sig'))
exec(compile(ast.Module(body=[n for n in _framework.body
    if isinstance(n, ast.AsyncFunctionDef) and n.name == '_cooperative_partitions'],
    type_ignores=[]), 'existing Framework cooperative SQL reader', 'exec'))

BASELINE = ROOT / 'tests/fixtures/model94/model-1ca8526.py'
BASELINE_SHA = '02840ac00a8acb0d37d913fae50e91a01f12486b902646b0180a1e6b249fdfda'


def corpus(conditions=6, hours=55):
    start = datetime(2026, 3, 1)
    return [dict(condition_id=str(c), price_timestamp=start + timedelta(hours=i),
                 price=.15 + ((i * 13 + c * 7) % 70) / 100,
                 family='ETH', orientation='ABOVE', signature='eth-target-' + str(c % 3),
                 end_date='2026-03-20')
            for c in range(conditions) for i in range(hours)]


class Model94Engine(Engine):
    async def execute(self, statement, params=None):
        result = await super().execute(statement, params)
        if 'SELECT source_max_ts' in str(statement):
            return SimpleNamespace(scalar=lambda: datetime(2026, 3, 2))
        if 'SELECT 1 FROM' in str(statement):
            return SimpleNamespace(first=lambda: (1,))
        return result


def model(candidate=True, rows=None, build=None):
    assert hashlib.sha256(BASELINE.read_bytes()).hexdigest() == BASELINE_SHA
    path = ROOT / '94/model.py' if candidate else BASELINE
    cfg = {'dataset': dict(parser_table='source94', markets_table='markets94',
                          prices_table='prices94', enriched_table='isolated_model94',
                          map_table='map94', state_table='state94'),
           'cache': {'date_from': '2026-03-01'}, 'model': {'chunk_days': 7}}
    framework = ModuleType('brain_framework')
    framework.get_service_config = lambda: cfg
    framework.run_standard_model = lambda *a, **k: None
    framework._cooperative_partitions = _cooperative_partitions
    history = ModuleType('pressure_history')
    history.invalidations = 0
    def invalidate():
        history.invalidations += 1
    history.invalidate = invalidate
    spec = importlib.util.spec_from_file_location('model94_loop_' + str(candidate), path)
    loaded = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, {'brain_framework': framework, 'pressure_history': history,
                                 spec.name: loaded}):
        spec.loader.exec_module(loaded)
    async def exists(*a):
        return True
    async def ensure(*a):
        return None
    async def markets(*a):
        return [dict(condition_id=str(i), question='Will Ethereum be above $4000?',
                     tags='', end_date='2026-03-20') for i in range(3)]
    async def maximum(*a):
        return datetime(2026, 3, 3)
    async def prices(*a):
        await asyncio.sleep(0)
        return list(corpus() if rows is None else rows)
    loaded._table_exists = exists
    loaded._ensure_enriched_tables = ensure
    loaded._load_market_meta = markets
    loaded._source_max_ts = maximum
    loaded._load_price_chunk = prices
    loaded._history = history
    if build is not None:
        original = loaded.build_events
        loaded.build_events = lambda *a, **k: build(original, *a, **k)
    return loaded


class Model94Enrichment(unittest.IsolatedAsyncioTestCase):
    async def enrich(self, module, engine, pipeline=False):
        sql = ModuleType('sqlalchemy')
        sql.text = lambda s: s
        with patch.dict(sys.modules, {'sqlalchemy': sql}):
            if pipeline:
                fn = rebuild(vars(module), engine)
                fn.__globals__['s'].ENRICHED_TABLE = 'isolated_model94'
                return await fn()
            return await module.enrich_dataset(engine, engine)

    async def test_exact_baseline_order_sql_payload_statistics_and_fp64(self):
        for rows in (corpus(), [], corpus(2, 1)):
            results = []
            for candidate in (False, True):
                m, e = model(candidate, rows), Model94Engine()
                result = await self.enrich(m, e)
                results.append(binary((result, e.payloads, m._history.invalidations)))
            self.assertEqual(*results)

    async def test_math_functions_ast_is_unchanged(self):
        def pure(path):
            tree = ast.parse(path.read_text(encoding='utf-8-sig'))
            return [ast.dump(n, include_attributes=False) for n in tree.body
                    if isinstance(n, (ast.FunctionDef, ast.ClassDef)) and n.name != '_prepare_market_map']
        self.assertEqual(pure(BASELINE), pure(ROOT / '94/model.py'))

    async def test_market_classification_payload_and_statistics_are_exact(self):
        questions = ['Will Ethereum be above $4000?', 'Will BTC exceed $100000?',
                     'Will the Federal Reserve cut rates in March?', 'NBA match score?',
                     'Tomorrow weather temperature?', '', 'Will oil rise above $100?',
                     'Will the US election change crypto regulation?']
        rows = [dict(condition_id=str(i), question=q, tags='', end_date='2026-03-20')
                for i, q in enumerate(questions)]
        results = []
        sql = ModuleType('sqlalchemy')
        sql.text = lambda s: s
        for candidate in (False, True):
            m, e = model(candidate), Model94Engine()
            with patch.dict(sys.modules, {'sqlalchemy': sql}):
                stats = await m._prepare_map_table(e, 'map94', rows)
            results.append(binary((stats, e.payloads)))
        self.assertEqual(*results)

    async def test_market_preparation_is_owned_off_loop(self):
        m, e = model(), Model94Engine()
        owner = threading.get_ident()
        original = m._prepare_market_map
        def check(rows):
            self.assertNotEqual(threading.get_ident(), owner)
            return original(rows)
        m._prepare_market_map = check
        sql = ModuleType('sqlalchemy')
        sql.text = lambda s: s
        with patch.dict(sys.modules, {'sqlalchemy': sql}):
            await m._prepare_map_table(e, 'map94', [])

    async def test_history_invalidation_does_not_wait_on_loop(self):
        m, e = model(), Model94Engine()
        owner = threading.get_ident()
        called = []
        def invalidate():
            self.assertNotEqual(threading.get_ident(), owner)
            called.append(True)
        m._history.invalidate = invalidate
        await self.enrich(m, e)
        self.assertEqual(called, [True])

    async def test_cancellation_keeps_owner_while_history_lock_is_busy(self):
        m, e = model(), Model94Engine()
        entered, release = threading.Event(), threading.Event()
        def invalidate():
            entered.set()
            if not release.wait(5):
                raise TimeoutError('test history lock release missing')
            m._history.invalidations += 1
        m._history.invalidate = invalidate
        task = asyncio.create_task(self.enrich(m, e, pipeline=True))
        try:
            deadline = time.monotonic() + 2
            while not entered.is_set():
                self.assertLess(time.monotonic(), deadline)
                await asyncio.sleep(.005)
            task.cancel()
            await asyncio.sleep(.025)
            self.assertFalse(task.done())
            self.assertNotIn('release', e.events)
        finally:
            release.set()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertEqual(m._history.invalidations, 1)
        self.assertEqual(e.events.count('release'), 1)

    async def test_cpu_off_loop_sql_on_loop_baseline_control(self):
        owner = threading.get_ident()
        def check(original, *a, **k):
            self.assertNotEqual(threading.get_ident(), owner, 'CPU is on event loop')
            return original(*a, **k)
        with self.assertRaisesRegex(AssertionError, 'CPU is on event loop'):
            await self.enrich(model(False, build=check), Model94Engine())
        await self.enrich(model(True, build=check), Model94Engine())

    async def test_waiting_ack_runs_while_cpu_is_busy(self):
        # Match the production loop. IsolatedAsyncioTestCase's debug logging
        # can serialize thread startup (also covered by the accepted M89 test).
        # Ownership/cancellation tests above retain the default debug mode.
        asyncio.get_running_loop().set_debug(False)
        elapsed = []
        for candidate in (False, True):
            entered = threading.Event()
            loop = asyncio.get_running_loop()
            ack = loop.create_future()
            def cpu(original, *a, **k):
                entered.set()
                start = time.monotonic()
                # The callback becomes ready exactly when CPU work starts,
                # rather than racing a timer against earlier SQL/map setup.
                loop.call_soon_threadsafe(lambda: ack.set_result(time.monotonic() - start))
                until = start + .25
                while time.monotonic() < until:
                    pass
                return original(*a, **k)
            task = asyncio.create_task(self.enrich(model(candidate, build=cpu), Model94Engine()))
            measured = await asyncio.wait_for(ack, 3)
            await task
            self.assertTrue(entered.is_set())
            elapsed.append(measured)
        self.assertGreater(elapsed[0], .20)
        self.assertLess(elapsed[1], .15)

    async def test_cancellation_keeps_pipeline_until_worker_exit_without_publish(self):
        entered, release = threading.Event(), threading.Event()
        def wait(original, *a, **k):
            entered.set()
            if not release.wait(5):
                raise TimeoutError('test worker release missing')
            return original(*a, **k)
        m, e = model(build=wait), Model94Engine()
        task = asyncio.create_task(self.enrich(m, e, pipeline=True))
        try:
            deadline = time.monotonic() + 2
            while not entered.is_set():
                self.assertLess(time.monotonic(), deadline)
                await asyncio.sleep(.005)
            task.cancel()
            await asyncio.sleep(.025)
            self.assertFalse(task.done())
            self.assertIn('acquire', e.events)
            self.assertNotIn('release', e.events)
        finally:
            release.set()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertEqual(e.events.count('release'), 1)
        self.assertEqual(m._history.invalidations, 0)
        self.assertFalse(any('INSERT INTO `isolated_model94`' in str(s) for s, _ in e.payloads))

    async def test_unknown_commit_is_not_replayed(self):
        for candidate in (False, True):
            # One SQL batch makes the ACK-loss boundary explicit. The larger
            # parity corpus above separately checks ordinary multi-batch SQL.
            m, e = model(candidate, rows=corpus(1, 8)), Model94Engine()
            original = e.execute
            async def execute(sql, params=None):
                result = await original(sql, params)
                if 'INSERT INTO `isolated_model94`' in str(sql):
                    e.fail_commit = True
                return result
            e.execute = execute
            with self.assertRaisesRegex(RuntimeError, 'COMMIT outcome unknown'):
                await self.enrich(m, e)
            self.assertEqual(sum('INSERT INTO `isolated_model94`' in str(s) for s, _ in e.payloads), 1)
            self.assertEqual(m._history.invalidations, 0)


if __name__ == '__main__':
    unittest.main()
