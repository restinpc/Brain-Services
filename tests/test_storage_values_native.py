import asyncio
import hashlib
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from storage_values_native import layout, insert_rows, ident, FORMAT
from db_runtime import run_sync_query


class Result:
    rowcount = 1
    def __init__(self, row=None):
        self.row = row
    def fetchone(self):
        return self.row
    def close(self):
        pass


class NativeValuesSafety(unittest.IsolatedAsyncioTestCase):
    async def test_unregistered_view_is_never_written(self):
        conn = SimpleNamespace(in_transaction=lambda: True)
        execute = AsyncMock(side_effect=[Result(), Result(('VIEW',)), Result()])
        with self.assertRaisesRegex(RuntimeError, 'UNVERIFIED_VIEW'):
            await layout(conn, 'cache', execute=execute)

    async def test_mdl_precedes_layout_lookup_and_view_hash_is_required(self):
        definition = 'select exact columns'
        conn = SimpleNamespace(in_transaction=lambda: True)
        execute = AsyncMock(side_effect=[Result(), Result(('VIEW',)),
            Result(('refs', FORMAT, hashlib.sha256(definition.encode()).digest(), definition, 'fixture', 'utf8mb4_bin'))])
        self.assertEqual(await layout(conn, 'cache', execute=execute), dict(ref_table='refs', schema='fixture', collation='utf8mb4_bin'))
        self.assertEqual('SELECT id FROM `cache` LIMIT 0', str(execute.call_args_list[0].args[1]))
        execute = AsyncMock(side_effect=[Result(), Result(('VIEW',)),
            Result(('refs', FORMAT, b'x' * 32, definition, 'fixture', 'utf8mb4_bin'))])
        with self.assertRaisesRegex(RuntimeError, 'UNVERIFIED_VIEW'):
            await layout(conn, 'cache', execute=execute)

    async def test_transaction_is_mandatory(self):
        with self.assertRaisesRegex(RuntimeError, 'TRANSACTION_REQUIRED'):
            await layout(SimpleNamespace(in_transaction=lambda: False), 'cache')

    async def test_strict_insert_never_downgrades_duplicates(self):
        row = dict(url='x', pair=1, day=0, dv=None, ph='h', pj='{}', rj='{}')
        query = AsyncMock(return_value=Result())
        with patch('storage_values_native.layout', AsyncMock(return_value=None)), \
             patch('storage_values_native.execute_query', query):
            self.assertEqual(await insert_rows(object(), 'cache', [row], strict=True), 1)
        self.assertNotIn('IGNORE', str(query.call_args.args[1]))
        self.assertNotIn('ON DUPLICATE', str(query.call_args.args[1]))

    async def test_lost_write_acknowledgement_is_not_replayed(self):
        error = RuntimeError('UNKNOWN_OUTCOME')
        row = dict(url='x', pair=1, day=0, dv=None, ph='h', pj='{}', rj='{}')
        query = AsyncMock(side_effect=error)
        with patch('storage_values_native.layout', AsyncMock(return_value=None)), \
             patch('storage_values_native.execute_query', query):
            with self.assertRaisesRegex(RuntimeError, 'UNKNOWN_OUTCOME'):
                await insert_rows(object(), 'cache', [row])
        query.assert_awaited_once()

    async def test_sync_bridge_timeout_invalidates_connection_without_retry(self):
        async def slow(operation):
            await asyncio.Event().wait()
        conn = SimpleNamespace(run_sync=AsyncMock(side_effect=slow), invalidate=AsyncMock())
        with self.assertRaisesRegex(RuntimeError, 'DB_QUERY_TIMEOUT'):
            await run_sync_query(conn, lambda _: None, timeout=.01)
        conn.invalidate.assert_awaited_once()
        conn.run_sync.assert_awaited_once()

    async def test_nested_timeout_is_not_relabelled(self):
        conn = SimpleNamespace(run_sync=AsyncMock(side_effect=TimeoutError('nested')), invalidate=AsyncMock())
        with self.assertRaisesRegex(TimeoutError, 'nested'):
            await run_sync_query(conn, lambda _: None)
        conn.invalidate.assert_not_awaited()

    def test_identifiers_are_never_sql_fragments(self):
        for value in ('a.b', 'a`', '', 'x' * 65, 'x;DROP TABLE y'):
            with self.assertRaises(ValueError):
                ident(value)


if __name__ == '__main__':
    unittest.main()
