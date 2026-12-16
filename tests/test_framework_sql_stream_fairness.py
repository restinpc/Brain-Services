"""Exercise exact Framework methods without importing an application or DB."""
import __future__
import ast
import asyncio
from datetime import date, datetime
from decimal import Decimal
import json
from pathlib import Path
import types
import unittest

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / 'tests/fixtures/framework_sql_streaming_47c73de.json'


def methods(baseline=False, **overrides):
    source = (ROOT / 'shared/brain_framework.py').read_text(encoding='utf-8')
    tree = ast.parse(source)
    names = {'_cooperative_partitions', '_load_ctx_index', 'normalize_row'}
    nodes = [n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
             and n.name in names]
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef)
               and n.name == 'SnapshotDatasetPoller')
    stream = next(n for n in cls.body if isinstance(n, ast.AsyncFunctionDef) and n.name == '_stream')
    if baseline:
        fixture = json.loads(FIXTURE.read_text(encoding='utf-8'))
        assert fixture['source_sha256'] == '4400aa27ea513d8f7c52e1fb73f2423f8a0409a13c6d9addca7fd5bd5cb61ae4'
        nodes = [n for n in nodes if n.name == 'normalize_row']
        nodes.extend(ast.parse(fixture['load_ctx_index']).body)
        stream = ast.parse(fixture['poller_stream']).body[0]
    nodes.append(ast.ClassDef(name='Probe', bases=[], keywords=[], body=[stream], decorator_list=[]))
    ns = {'asyncio': asyncio, 'date': date, 'datetime': datetime,
          'text': lambda query: query, 'log': lambda *a, **k: None,
          '_invalidate_causal_aux_revision': lambda s: None}
    db_tree = ast.parse((ROOT / 'shared/db_runtime.py').read_text(encoding='utf-8'))
    cleanup = next(n for n in db_tree.body if isinstance(n, ast.AsyncFunctionDef)
                   and n.name == '_finish_cleanup')
    exec(compile(ast.fix_missing_locations(ast.Module(body=[cleanup], type_ignores=[])),
                 str(ROOT / 'shared/db_runtime.py'), 'exec',
                 flags=__future__.annotations.compiler_flag), ns)
    ns.update(overrides)
    exec(compile(ast.fix_missing_locations(ast.Module(body=nodes, type_ignores=[])),
                 str(ROOT / 'shared/brain_framework.py'), 'exec',
                 flags=__future__.annotations.compiler_flag), ns)
    return types.SimpleNamespace(ctx=ns['_load_ctx_index'], stream=ns['Probe']()._stream)


class Result:
    def __init__(self, rows, *, failure=None):
        self.rows, self.failure, self.closed, self.partitions_read = rows, failure, False, 0

    def keys(self):
        return tuple(self.rows[0]) if self.rows else ('id', 'value')

    def mappings(self):
        return self

    def all(self):
        if self.failure:
            raise self.failure
        return self.rows

    async def partitions(self, size):
        # Already-buffered DB packets need not suspend any caller here.
        for i in range(0, len(self.rows), size):
            self.partitions_read += 1
            yield self.rows[i:i + size]
        if self.failure:
            raise self.failure

    async def close(self):
        self.closed = True


class Connection:
    def __init__(self, result):
        self.result, self.exited, self.stream_options = result, False, None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        self.exited = True

    async def execute(self, query):
        return self.result

    async def get_raw_connection(self):
        return types.SimpleNamespace(driver_connection=None)

    async def stream(self, query, params=None, *, execution_options=None):
        self.stream_options = execution_options
        return self.result


def state(result):
    conn = Connection(result)
    s = types.SimpleNamespace(CTX_TABLE='ctx', CTX_QUERY=None, CTX_KEY_COLUMNS=['id'],
                              ctx_index={('old',): {'value': 9}}, ctx_row_count=1,
                              NODE_NAME='isolated', engine_vlad=types.SimpleNamespace(connect=lambda: conn))
    return s, conn


class StreamFairnessTests(unittest.IsolatedAsyncioTestCase):
    async def test_ctx_allows_ready_work_before_publication(self):
        for baseline in (True, False):
            s, conn = state(Result([{'id': i, 'value': float(i)} for i in range(8193)]))
            original = s.ctx_index
            observed = []
            asyncio.get_running_loop().call_soon(lambda: observed.append(s.ctx_index is original))
            await methods(baseline).ctx(s, strict=True)
            if baseline:
                self.assertEqual(observed, [], 'baseline unexpectedly cooperated')
                await asyncio.sleep(0)
            else:
                self.assertEqual(observed, [True], 'ready work must run against the old complete snapshot')
                self.assertTrue(conn.result.closed)
                self.assertTrue(conn.exited)
                self.assertEqual(conn.stream_options, {'yield_per': 4096})
            self.assertEqual(s.ctx_row_count, 8193)

    async def test_ctx_exact_types_order_and_duplicate_keys(self):
        rows = [{'id': 1, 'value': -0.0, 'd': Decimal('1.0000000000000001'), 'day': date(2026, 1, 1)},
                {'id': 2, 'value': 1e308, 'none': None},
                {'id': 1, 'value': 5e-324, 'day': datetime(2026, 1, 2, 3, 4, 5)}]
        results = []
        for baseline in (True, False):
            s, _ = state(Result(rows))
            await methods(baseline).ctx(s, strict=True)
            results.append(s.ctx_index)
        self.assertEqual(results[0], results[1])
        self.assertEqual(list(results[0]), list(results[1]))
        self.assertEqual(results[1][(1,)]['value'].hex(), (5e-324).hex())
        self.assertIs(type(results[1][(1,)]['day']), datetime)

    async def test_ctx_cancel_does_not_publish_partial_snapshot(self):
        s, conn = state(Result([{'id': i, 'value': i} for i in range(8193)]))
        original = s.ctx_index
        task = asyncio.create_task(methods().ctx(s, strict=True))
        asyncio.get_running_loop().call_soon(task.cancel)
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertIs(s.ctx_index, original)
        self.assertEqual(s.ctx_row_count, 1)
        self.assertTrue(conn.result.closed)
        self.assertTrue(conn.exited)

    async def test_ctx_query_failure_closes_and_preserves_existing_error_contract(self):
        for strict in (True, False):
            s, conn = state(Result([{'id': 1}], failure=ValueError('bad schema')))
            if strict:
                with self.assertRaisesRegex(ValueError, 'bad schema'):
                    await methods().ctx(s, strict=True)
            else:
                await methods().ctx(s)
            self.assertEqual(s.ctx_index, {})
            self.assertTrue(conn.result.closed)
            self.assertTrue(conn.exited)

    async def test_ctx_repeated_cancel_cannot_abandon_cursor_cleanup(self):
        entered, release = asyncio.Event(), asyncio.Event()
        result = Result([{'id': i} for i in range(8193)])
        async def close():
            entered.set()
            await release.wait()
            result.closed = True
        result.close = close
        s, conn = state(result)
        task = asyncio.create_task(methods().ctx(s, strict=True))
        asyncio.get_running_loop().call_soon(task.cancel)
        await entered.wait()
        task.cancel()
        await asyncio.sleep(0)
        try:
            self.assertFalse(conn.exited, 'connection exited while cursor still owned its packet stream')
        finally:
            release.set()
            try:
                await task
            except asyncio.CancelledError:
                pass
        self.assertTrue(result.closed)
        self.assertTrue(conn.exited)

    async def test_ctx_no_table_keeps_existing_empty_contract(self):
        s, conn = state(Result([]))
        s.CTX_TABLE = None
        await methods().ctx(s, strict=True)
        self.assertEqual(s.ctx_index, {})
        self.assertFalse(conn.exited)

    async def test_poller_allows_ready_work_with_buffered_packets(self):
        for baseline in (True, False):
            result = Result([(i, -0.0) for i in range(8193)])
            result.keys = lambda: ('id', 'value')
            conn = Connection(result)
            observed = []
            asyncio.get_running_loop().call_soon(lambda: observed.append(result.closed))
            rows = [r async for r in methods(baseline).stream(conn, 'SELECT id,value')]
            if baseline:
                self.assertEqual(observed, [])
                await asyncio.sleep(0)
            else:
                self.assertEqual(observed, [False])
            self.assertEqual([r['id'] for r in rows], list(range(8193)))
            self.assertEqual(rows[0]['value'].hex(), (-0.0).hex())
            self.assertTrue(result.closed)

    async def test_poller_cancellation_closes_cursor(self):
        result = Result([(i, i) for i in range(8193)])
        result.keys = lambda: ('id', 'value')
        async def consume():
            return [r async for r in methods().stream(Connection(result), 'SELECT id,value')]
        task = asyncio.create_task(consume())
        asyncio.get_running_loop().call_soon(task.cancel)
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(result.closed)

    async def test_poller_failure_closes_cursor_and_propagates(self):
        result = Result([], failure=ValueError('driver error'))
        with self.assertRaisesRegex(ValueError, 'driver error'):
            _ = [r async for r in methods().stream(Connection(result), 'SELECT id,value')]
        self.assertTrue(result.closed)

    async def test_poller_repeated_cancel_finishes_cursor_cleanup(self):
        entered, release = asyncio.Event(), asyncio.Event()
        result = Result([(i, i) for i in range(8193)])
        result.keys = lambda: ('id', 'value')
        async def close():
            entered.set()
            await release.wait()
            result.closed = True
        result.close = close
        async def consume():
            return [r async for r in methods().stream(Connection(result), 'SELECT id,value')]
        task = asyncio.create_task(consume())
        asyncio.get_running_loop().call_soon(task.cancel)
        await entered.wait()
        task.cancel()
        await asyncio.sleep(0)
        try:
            self.assertFalse(task.done(), 'owned cursor cleanup was abandoned')
        finally:
            release.set()
            try:
                await task
            except asyncio.CancelledError:
                pass
        self.assertTrue(result.closed)


if __name__ == '__main__':
    unittest.main()
