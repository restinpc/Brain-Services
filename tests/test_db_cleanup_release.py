"""Failure ownership: detach the failed handle, never close a new borrower."""
from contextlib import asynccontextmanager
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

import db_runtime as db


class CleanupRelease(unittest.IsolatedAsyncioTestCase):
    async def run_scope(self, *, already_closed=False, invalidate_failure=False):
        order = []
        failure = RuntimeError('DB_CLEANUP_TIMEOUT: unknown COMMIT outcome')
        conn = SimpleNamespace(closed=already_closed, invalidated=False)

        async def invalidate():
            order.append('invalidate')
            if invalidate_failure:
                raise OSError('detach failed')
            conn.invalidated = True

        async def close():
            self.assertTrue(conn.invalidated, 'close must not issue another rollback')
            order.append('close')
            conn.closed = True

        conn.invalidate = AsyncMock(side_effect=invalidate)
        conn.close = AsyncMock(side_effect=close)

        @asynccontextmanager
        async def manager():
            yield conn
            raise failure

        engine = SimpleNamespace(connect=manager, begin=manager)
        with patch.object(db, '_assert_pool_loop'), patch.object(db.logging, 'getLogger'):
            with self.assertRaises(RuntimeError) as caught:
                async with db.connection_scope(engine, transaction=True):
                    order.append('one-write')
        self.assertIs(caught.exception, failure)
        return order, conn

    async def test_failed_cleanup_invalidates_then_releases_without_sql_replay(self):
        order, conn = await self.run_scope()
        self.assertEqual(order, ['one-write', 'invalidate', 'close'])
        self.assertTrue(conn.closed)

    async def test_already_closed_owner_is_not_touched(self):
        order, conn = await self.run_scope(already_closed=True)
        self.assertEqual(order, ['one-write'])
        conn.invalidate.assert_not_awaited()
        conn.close.assert_not_awaited()

    async def test_failed_invalidation_preserves_error_and_never_issues_rollback(self):
        order, conn = await self.run_scope(invalidate_failure=True)
        self.assertEqual(order, ['one-write', 'invalidate'])
        conn.close.assert_not_awaited()
