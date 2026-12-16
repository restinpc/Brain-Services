import asyncio
from datetime import datetime
import threading
import time
import unittest
from unittest.mock import AsyncMock, patch
import cache_helper as ch
from test_incident_20261211_services import FakeEngine, packet_error


class CacheCallbackSafety(unittest.IsolatedAsyncioTestCase):
    async def test_packet_failure_during_cache_commit_never_replays_write(self):
        engine = FakeEngine(commit_error=packet_error())
        with patch('storage_values_native.layout', AsyncMock(return_value=None)), self.assertRaises(type(engine.commit_error)):
            await ch._cache_set(engine, 'fixture-commit', 4, 0,
                                datetime(2026, 9, 2, 23), {}, 'h', {'x': 1.1583e39})
        self.assertEqual(engine.entries, 1)
        self.assertEqual(len(engine.queries), 1)
        self.assertEqual(engine.active, 0)

    async def test_sync_compute_runs_offloop_before_it_produces_a_result(self):
        owner = threading.get_ident()
        entered, release = threading.Event(), threading.Event()
        threads = []
        def compute():
            threads.append(threading.get_ident()); entered.set(); release.wait(.5)
            return {'x':1.1583e39}
        with patch.object(ch,'_cache_get',AsyncMock(return_value=None)), patch.object(ch,'_cache_set',AsyncMock()):
            started = time.monotonic()
            call = asyncio.create_task(ch.cached_values(FakeEngine(),'fixture',4,0,'2026-09-02 23:00:00',{},compute))
            while not entered.is_set(): await asyncio.sleep(.001)
            release.set(); response = await call
        self.assertNotEqual(threads,[owner])
        self.assertLess(time.monotonic()-started,.4)
        self.assertEqual(response['payLoad'],{'x':1.1583e39})

    async def test_cancelled_observer_retry_joins_sync_compute_and_publishes_once(self):
        entered, release = threading.Event(), threading.Event()
        calls=[];engine=FakeEngine()
        def compute():
            calls.append(1);entered.set();release.wait(2);return {'x':3.1872852e41}
        async def values():
            return await ch.cached_values(engine,'fixture-cancel',4,0,'2026-09-02 23:00:00',{},compute)
        with patch.object(ch,'_cache_get',AsyncMock(return_value=None)), patch.object(ch,'_cache_set',AsyncMock()) as save:
            call=asyncio.create_task(values())
            while not entered.is_set():await asyncio.sleep(.001)
            call.cancel()
            with self.assertRaises(asyncio.CancelledError):await call
            retry=asyncio.create_task(values())
            try:
                await asyncio.sleep(.01)
                self.assertEqual(calls,[1]);save.assert_not_awaited()
            finally:release.set()
            self.assertEqual((await retry)['payLoad'],{'x':3.1872852e41})
            for _ in range(100):
                if not any(key[2]=='fixture-cancel' for key in ch._MISS_FLIGHTS):break
                await asyncio.sleep(.005)
            self.assertFalse(any(key[2]=='fixture-cancel' for key in ch._MISS_FLIGHTS))
            save.assert_awaited_once()
