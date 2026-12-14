import asyncio
from contextlib import asynccontextmanager
import os
import unittest
from unittest.mock import AsyncMock, patch
from sqlalchemy.engine import URL
from test_incident_20261211_services import FakeEngine
from db_runtime import connection_scope, execute_query


class LoopOwnership(unittest.TestCase):
    def test_pooled_engine_cannot_cross_live_loop_ownership(self):
        engine=FakeEngine()
        class Pool:
            def size(self): return 1
        engine.sync_engine.pool=Pool()
        engine.url=URL.create('mysql+aiomysql',username='fixture',password='private-fixture-password',host='127.0.0.1',database='synthetic')
        async def use():
            async with connection_scope(engine): pass
        asyncio.run(use())
        with self.assertRaisesRegex(RuntimeError,'DB_ENGINE_EVENT_LOOP_MISMATCH') as caught:
            asyncio.run(use())
        self.assertEqual(engine.entries,1)
        note=' '.join(caught.exception.__notes__)
        self.assertIn('127.0.0.1',note)
        self.assertNotIn('private-fixture-password',note)
        self.assertNotIn('mysql+aiomysql',note)


class CancellationSafety(unittest.IsolatedAsyncioTestCase):
    async def test_query_timeout_has_phase_code_and_returns_connection(self):
        engine=FakeEngine()
        async def slow(*args,**kwargs):await asyncio.Event().wait()
        engine.execute=slow
        with patch.dict(os.environ, {'MYSQL_QUERY_TIMEOUT':'.01'}):
            with self.assertRaisesRegex(RuntimeError,'^DB_QUERY_TIMEOUT$'):
                async with connection_scope(engine) as conn: await execute_query(conn,'SELECT fixture')
        self.assertEqual(engine.active,0)
        engine.invalidate.assert_awaited_once()

    async def test_long_background_body_is_not_a_query_timeout(self):
        engine=FakeEngine()
        with patch.dict(os.environ, {'MYSQL_QUERY_TIMEOUT':'.01','VALUES_REQUEST_TIMEOUT':'.01'}):
            async with connection_scope(engine) as conn:
                await asyncio.sleep(.04)
                await execute_query(conn,'SELECT fixture')
                await execute_query(conn,'SELECT fixture')
        self.assertEqual(engine.active,0)
        engine.invalidate.assert_not_awaited()

    async def test_explicit_short_transaction_policy(self):
        engine=FakeEngine()
        with self.assertRaisesRegex(RuntimeError,'DB_TRANSACTION_TIMEOUT'):
            async with connection_scope(engine,transaction=True,transaction_timeout=.01):
                await asyncio.sleep(.1)
        self.assertEqual(engine.active,0)

    async def test_nested_operation_timeout_is_not_a_transaction_deadline(self):
        engine=FakeEngine()
        with self.assertRaisesRegex(TimeoutError,'nested operation'):
            async with connection_scope(engine,transaction=True):
                raise TimeoutError('nested operation')
        self.assertEqual(engine.active,0)

    async def test_repeated_cancel_cannot_abandon_connection_exit(self):
        entered, exiting, release=asyncio.Event(),asyncio.Event(),asyncio.Event()
        class Engine:
            active=0
            invalidate=AsyncMock()
            @asynccontextmanager
            async def connect(self):
                self.active+=1
                try: yield self
                finally:
                    exiting.set();await release.wait();self.active-=1
        engine=Engine()
        async def use():
            async with connection_scope(engine):
                entered.set();await asyncio.Event().wait()
        task=asyncio.create_task(use());await entered.wait();task.cancel()
        await exiting.wait();task.cancel();await asyncio.sleep(.01)
        self.assertFalse(task.done());self.assertEqual(engine.active,1)
        release.set()
        with self.assertRaises(asyncio.CancelledError):await task
        self.assertEqual(engine.active,0)
