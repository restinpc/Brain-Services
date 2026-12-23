"""Only a read-only cache lookup may retry after its rollback cleanup fails."""
import asyncio
from contextlib import asynccontextmanager
from datetime import datetime
import unittest
from unittest.mock import AsyncMock, patch

import cache_helper as ch


class CacheReadCleanup(unittest.IsolatedAsyncioTestCase):
    async def lookup(self, errors):
        entries = []

        @asynccontextmanager
        async def scope(engine):
            entries.append(object())
            yield entries[-1]
            error = errors[len(entries) - 1]
            if error is not None:
                raise error

        class Row:
            def fetchone(self):
                return ('{"x":1.1583e39}',)

        with patch.object(ch, 'connection_scope', scope), patch.object(
                ch, 'execute_query', AsyncMock(return_value=Row())) as query, patch.object(
                ch, 'get_db_sem', AsyncMock(return_value=asyncio.Semaphore(1))):
            try:
                value = await ch._cache_get(object(), 'fixture', 1, 0,
                    datetime(2025, 1, 1), 'hash')
                return value, entries, query
            finally:
                self.entries = entries
                self.queries = query

    async def test_one_failed_read_cleanup_retries_same_select_only(self):
        value, entries, query = await self.lookup([
            RuntimeError('DB_CLEANUP_TIMEOUT: transaction outcome must be read back; do not replay writes'), None])
        self.assertEqual(value, {'x': 1.1583e39})
        self.assertEqual(len(entries), 2)
        self.assertIsNot(entries[0], entries[1])
        self.assertEqual(query.await_count, 2)
        self.assertEqual(str(query.call_args_list[0].args[1]), str(query.call_args_list[1].args[1]))
        self.assertEqual(query.call_args_list[0].args[2], query.call_args_list[1].args[2])
        self.assertTrue(str(query.call_args.args[1]).lstrip().startswith('SELECT'))

    async def test_second_cleanup_failure_is_reported_without_more_retries(self):
        failure = RuntimeError('DB_CLEANUP_TIMEOUT: still unavailable')
        with self.assertRaises(RuntimeError) as caught:
            await self.lookup([failure, failure])
        self.assertIs(caught.exception, failure)
        self.assertEqual(len(self.entries), 2)

    async def test_other_runtime_failure_is_not_retried(self):
        failure = RuntimeError('invalid cache payload')
        with self.assertRaises(RuntimeError) as caught:
            await self.lookup([failure])
        self.assertIs(caught.exception, failure)
        self.assertEqual(len(self.entries), 1)

    async def test_cancellation_is_never_retried(self):
        with self.assertRaises(asyncio.CancelledError):
            await self.lookup([asyncio.CancelledError()])
        self.assertEqual(len(self.entries), 1)
