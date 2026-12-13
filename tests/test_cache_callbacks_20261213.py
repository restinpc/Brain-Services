import asyncio
import threading
import time
import unittest
from unittest.mock import AsyncMock, patch
import cache_helper as ch
from test_incident_20261211_services import FakeEngine


class CacheCallbackSafety(unittest.IsolatedAsyncioTestCase):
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

    async def test_cancelled_sync_compute_keeps_key_until_thread_finishes(self):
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
            try:
                with self.assertRaisesRegex(RuntimeError,'SINGLEFLIGHT_DRAINING'):await values()
                self.assertEqual(calls,[1]);save.assert_not_awaited()
            finally:release.set()
            for _ in range(100):
                if not any(key[2]=='fixture-cancel' for key in ch._MISS_FLIGHTS):break
                await asyncio.sleep(.005)
            self.assertFalse(any(key[2]=='fixture-cancel' for key in ch._MISS_FLIGHTS))
            save.assert_not_awaited()
