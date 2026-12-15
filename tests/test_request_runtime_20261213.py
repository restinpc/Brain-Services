"""Bounded ownership/deadline regressions against actual shared runtime."""
import ast
import asyncio
import concurrent.futures
from contextlib import asynccontextmanager
import importlib.util
import os
from pathlib import Path
import sys
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'shared'))
import request_runtime as runtime


def framework():
    tree = ast.parse((ROOT / 'shared/brain_framework.py').read_text(encoding='utf-8-sig'))
    names = {'_RuntimeCoordinator', '_env_int', '_proxy_values_to_brain1'}
    nodes = [node for node in tree.body if getattr(node, 'name', None) in names]
    ns = dict(asyncio=asyncio, _cf=concurrent.futures, os=os, _time=time, _State=object)
    exec(compile(ast.Module(body=nodes, type_ignores=[]), '<actual framework>', 'exec'), ns)
    return ns


class SingleFlightTests(unittest.IsolatedAsyncioTestCase):
    async def _watcher_cancel_collision(self,late_disconnect):
        class Request:
            headers={}
            def __init__(self):self.entered=asyncio.Event();self.swallow=True
            async def is_disconnected(self):
                self.entered.set()
                try:await asyncio.Event().wait()
                except asyncio.CancelledError:
                    # Fault injection for the observed Starlette/AnyIO peek
                    # collision: an internal scope may consume Task.cancel().
                    if self.swallow:
                        self.swallow=False
                        return late_disconnect
                    raise
        request=Request()
        @runtime.request_budget(lambda error:None,timeout=1,work_timeout=900)
        async def values(request):
            await request.entered.wait()
            return {'status':'ok','payLoad':{'durable':42}}
        task=asyncio.create_task(values(request=request))
        try:
            done,_=await asyncio.wait({task},timeout=.25)
            self.assertIn(task,done,'Completed result is stuck draining its cancelled watcher')
            self.assertFalse(task.cancelled(),'Late disconnect cancelled an already completed response')
            self.assertEqual(task.result()['payLoad'],{'durable':42})
        finally:
            request.swallow=False
            if not task.done():task.cancel()
            await asyncio.gather(task,return_exceptions=True)

    async def test_cancelled_disconnect_peek_cannot_leave_cleanup_polling_forever(self):
        await self._watcher_cancel_collision(False)

    async def test_late_disconnect_during_cleanup_cannot_cancel_completed_result(self):
        await self._watcher_cancel_collision(True)

    async def test_model_slot_fifo_survives_cancelled_middle_waiter(self):
        coord=framework()['_RuntimeCoordinator'](80,model_limit=2,model_queue_limit=8)
        gate=asyncio.Event();order=[];tasks=[]
        async def caller(index):
            lease=await coord.acquire_model_slot()
            try:order.append(index);await gate.wait()
            finally:coord.release_model_slot(lease)
        try:
            for index in range(9):
                tasks.append(asyncio.create_task(caller(index)))
                await asyncio.sleep(0)
            self.assertEqual(order,[0,1])
            self.assertEqual((coord.model_active,coord.model_waiting),(2,7))
            tasks[4].cancel()
            with self.assertRaises(asyncio.CancelledError):await tasks[4]
            gate.set();await asyncio.gather(*tasks,return_exceptions=True)
            self.assertEqual(order,[0,1,2,3,5,6,7,8])
            self.assertEqual((coord.model_active,coord.model_waiting),(0,0))
            self.assertFalse(coord._model_slot_owners)
            self.assertEqual(coord.model_sem._value,2)
            self.assertEqual(coord.model_admission_sem._value,10)
        finally:
            gate.set();await asyncio.gather(*tasks,return_exceptions=True);coord.shutdown()

    async def test_real_proxy_deadline_opens_circuit_but_client_cancel_does_not(self):
        coord=framework()['_RuntimeCoordinator'](80,model_limit=1)
        calls=[]
        async def stalled():calls.append(1);await asyncio.Event().wait()
        try:
            with patch.dict(os.environ,{'VALUES_REQUEST_TIMEOUT':'.02'}):
                for _ in range(3):
                    with self.assertRaisesRegex(RuntimeError,'CACHE_UPSTREAM_REQUEST_TIMEOUT'):
                        token=runtime._DEADLINE.set(time.monotonic()+.02)
                        try:await coord.run_proxy_async(stalled)
                        finally:runtime._DEADLINE.reset(token)
                with self.assertRaisesRegex(RuntimeError,'CACHE_UPSTREAM_CIRCUIT_OPEN'):
                    await coord.run_proxy_async(stalled)
            self.assertEqual(len(calls),3)
            self.assertEqual((coord.proxy_active,coord.proxy_waiting),(0,0))
            coord.upstream_circuit=runtime.UpstreamCircuit()
            task=asyncio.create_task(coord.run_proxy_async(stalled))
            while len(calls)<4:await asyncio.sleep(0)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):await task
            self.assertEqual(coord.upstream_circuit.failures,0)
            self.assertEqual((coord.proxy_active,coord.proxy_waiting),(0,0))
        finally:coord.shutdown()

    async def test_underlying_timeout_is_not_reported_as_elapsed_request_budget(self):
        group=runtime.BoundedSingleFlight()
        async def compute():raise TimeoutError()
        with self.assertRaisesRegex(RuntimeError,'^SERVICE_OPERATION_TIMEOUT$'):
            await group.run('timeout',compute)
    async def test_real_request_budget_disconnect_cancels_explicitly_disposable_flight(self):
        group = runtime.BoundedSingleFlight(retain_on_disconnect=False)
        entered, disconnected, cleaned = asyncio.Event(), asyncio.Event(), asyncio.Event()
        class Request:
            async def is_disconnected(self): return disconnected.is_set()
        async def compute():
            entered.set()
            try: await asyncio.Event().wait()
            finally: cleaned.set()
        with patch.dict(sys.modules, {'common':SimpleNamespace(err_response=lambda error:dict(error=error))}):
            @runtime.request_budget(lambda error:None)
            async def endpoint(request=None): return await group.run('same', compute)
            call = asyncio.create_task(endpoint(request=Request()))
            await entered.wait(); disconnected.set()
            with self.assertRaises(asyncio.CancelledError): await asyncio.wait_for(call, 1)
        await asyncio.wait_for(cleaned.wait(), 1)
        await asyncio.sleep(0)
        self.assertEqual(group.tasks, {})

    @unittest.skipUnless(importlib.util.find_spec('fastapi'), 'requires installed production FastAPI')
    async def test_fastapi_recognizes_injected_request_through_budget_decorator(self):
        from fastapi import FastAPI, Request
        import httpx
        app = FastAPI()
        @app.get('/values')
        @runtime.request_budget(lambda error:None)
        async def values(request: Request): return {'status':'ok','path':request.url.path}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://lab') as client:
            response = await client.get('/values')
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {'status':'ok','path':'/values'})

    @unittest.skipUnless(importlib.util.find_spec('fastapi'), 'requires installed production FastAPI')
    async def test_untrusted_timeout_header_only_reduces_the_service_budget(self):
        from fastapi import FastAPI, Request
        import httpx
        app=FastAPI(); calls=[]
        @app.get('/values')
        @runtime.request_budget(lambda error:None)
        async def values(request: Request):
            calls.append(1);return {'remaining':runtime.remaining()}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://lab') as client:
            reduced=await client.get('/values',headers={'X-Brain-Timeout':'.5'})
            self.assertLessEqual(reduced.json()['remaining'],.5)
            huge=await client.get('/values',headers={'X-Brain-Timeout':'2700'})
            self.assertLessEqual(huge.json()['remaining'],60)
            for value in ('nan','-1','not-a-timeout'):
                result=await client.get('/values',headers={'X-Brain-Timeout':value})
                self.assertEqual(result.json()['error'],'SERVICE_REQUEST_BUDGET_INVALID')
        self.assertEqual(calls,[1,1])

    def test_background_remaining_has_only_explicit_operation_limit(self):
        self.assertIsNone(runtime.remaining())
        self.assertEqual(runtime.remaining(7200),7200)

    async def test_background_flight_does_not_inherit_values_timeout(self):
        group=runtime.BoundedSingleFlight()
        async def compute():await asyncio.sleep(.04);return 'complete'
        with patch.dict(os.environ,{'VALUES_REQUEST_TIMEOUT':'.01'}):
            self.assertEqual(await group.run('background',compute),'complete')
        self.assertEqual(group.snapshot()['keys'],0)

    async def test_short_first_waiter_does_not_limit_later_waiter(self):
        group=runtime.BoundedSingleFlight();entered=asyncio.Event();calls=[]
        async def compute():
            calls.append(1);entered.set();await asyncio.sleep(.08)
            runtime.check_deadline();return 3.1872852e41
        async def caller(seconds):
            token=runtime._DEADLINE.set(time.monotonic()+seconds)
            try:return await group.run('shared-budget',compute)
            finally:runtime._DEADLINE.reset(token)
        short=asyncio.create_task(caller(.03));await entered.wait()
        long=asyncio.create_task(caller(.5))
        with self.assertRaisesRegex(RuntimeError,'SERVICE_REQUEST_DEADLINE'):await short
        self.assertEqual(await long,3.1872852e41)
        self.assertEqual(calls,[1]);await asyncio.sleep(0)
        self.assertEqual(group.snapshot()['keys'],0)

    async def test_cancel_one_follower_preserves_exact_result_for_other(self):
        group = runtime.BoundedSingleFlight()
        entered, release = asyncio.Event(), asyncio.Event()
        calls = []
        async def compute():
            calls.append(1); entered.set(); await release.wait(); return {'value': 1.1583e39}
        one = asyncio.create_task(group.run('same', compute))
        await entered.wait()
        two = asyncio.create_task(group.run('same', compute))
        await asyncio.sleep(0)
        one.cancel()
        with self.assertRaises(asyncio.CancelledError): await one
        release.set()
        self.assertEqual(await two, {'value': 1.1583e39})
        await asyncio.sleep(0)
        self.assertEqual(calls, [1]); self.assertEqual(group.tasks, {})
        self.assertEqual(group.total_waiters, 0)

    async def test_last_disconnected_waiter_cancels_explicitly_disposable_work(self):
        group = runtime.BoundedSingleFlight(retain_on_disconnect=False)
        entered, closed = asyncio.Event(), asyncio.Event()
        async def compute():
            entered.set()
            try: await asyncio.Event().wait()
            finally: closed.set()
        call = asyncio.create_task(group.run('orphan', compute))
        await entered.wait(); call.cancel()
        with self.assertRaises(asyncio.CancelledError): await call
        await asyncio.wait_for(closed.wait(), 1)
        await asyncio.sleep(0)
        self.assertEqual(group.tasks, {})

    async def test_limits_bound_unique_keys_and_followers(self):
        group = runtime.BoundedSingleFlight(max_keys=1, max_waiters=2)
        entered, release = asyncio.Event(), asyncio.Event()
        async def compute(): entered.set(); await release.wait(); return 7
        one = asyncio.create_task(group.run('a', compute)); await entered.wait()
        with self.assertRaisesRegex(RuntimeError, 'OVERLOADED'): await group.run('b', compute)
        two = asyncio.create_task(group.run('a', compute)); await asyncio.sleep(0)
        with self.assertRaisesRegex(RuntimeError, 'OVERLOADED'): await group.run('a', compute)
        release.set(); self.assertEqual(await asyncio.gather(one, two), [7, 7])

    async def test_deadline_and_drain_never_start_duplicate_worker(self):
        group = runtime.BoundedSingleFlight()
        entered, drain = asyncio.Event(), asyncio.Event()
        calls = []
        async def native_like():
            calls.append(1); entered.set()
            try: await asyncio.Event().wait()
            except asyncio.CancelledError: await drain.wait(); raise
        with patch.dict(os.environ, {'VALUES_REQUEST_TIMEOUT': '.03'}):
            token=runtime._DEADLINE.set(time.monotonic()+.015)
            one = asyncio.create_task(group.run('key', native_like)); await entered.wait()
            runtime._DEADLINE.reset(token)
            with self.assertRaisesRegex(RuntimeError, 'DEADLINE'): await one
            # The observer's shorter budget cannot abort useful work. The
            # independent work deadline must expire before the key drains.
            await asyncio.sleep(.03)
            with self.assertRaisesRegex(RuntimeError, 'DRAINING'): await group.run('key', native_like)
            self.assertEqual(calls, [1]); self.assertEqual(len(group.tasks), 1)
            drain.set(); await asyncio.sleep(.01)
            self.assertEqual(group.tasks, {})


class CoordinatorTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        env = patch.dict(os.environ, {}, clear=True); env.start(); self.addCleanup(env.stop)
        self.ns = framework()
        self.coord = self.ns['_RuntimeCoordinator'](80, model_limit=1)
        self.addCleanup(self.coord.shutdown)

    async def test_async_proxy_queue_is_bounded_and_cancel_releases_capacity(self):
        entered, release = asyncio.Event(), asyncio.Event()
        async def upstream(): entered.set(); await release.wait(); return 3
        first = asyncio.create_task(self.coord.run_proxy_async(upstream)); await entered.wait()
        second = asyncio.create_task(self.coord.run_proxy_async(upstream)); await asyncio.sleep(.01)
        with self.assertRaisesRegex(RuntimeError, 'ADMISSION_TIMEOUT'):
            await self.coord.run_proxy_async(upstream)
        first.cancel()
        with self.assertRaises(asyncio.CancelledError): await first
        release.set(); self.assertEqual(await second, 3)
        self.assertEqual((self.coord.proxy_active, self.coord.proxy_waiting), (0, 0))
        self.assertEqual(await self.coord.run_proxy_async(upstream), 3)

    async def test_native_model_retains_slot_until_completion_after_cancellation(self):
        entered, release = threading.Event(), threading.Event()
        def native(): entered.set(); release.wait(2); return 4
        call = asyncio.create_task(self.coord.run_model(native))
        while not entered.is_set(): await asyncio.sleep(.001)
        call.cancel(); await asyncio.sleep(.01); call.cancel(); await asyncio.sleep(.01)
        self.assertFalse(call.done()); self.assertEqual(self.coord.model_active, 1)
        release.set()
        with self.assertRaises(asyncio.CancelledError): await call
        self.assertEqual(self.coord.model_active, 0)
        self.assertEqual(await self.coord.run_model(lambda: 5), 5)

    async def test_circuit_opens_and_recovers_without_replaying_timeout(self):
        circuit = runtime.UpstreamCircuit(threshold=2, cooldown=.02)
        calls = []
        async def failed(): calls.append(1); raise RuntimeError('CACHE_UPSTREAM_READ_TIMEOUT')
        for _ in range(2):
            with self.assertRaisesRegex(RuntimeError, 'READ_TIMEOUT'): await circuit.run(failed)
        with self.assertRaisesRegex(RuntimeError, 'CIRCUIT_OPEN'): await circuit.run(failed)
        self.assertEqual(calls, [1, 1])
        await asyncio.sleep(.03)
        async def healthy(): return 42
        self.assertEqual(await circuit.run(healthy), 42)
        self.assertEqual(circuit.failures, 0)

    @unittest.skipUnless(importlib.util.find_spec('httpx'), 'requires installed production HTTPX')
    async def test_unresponsive_upstream_closes_socket_without_worker_thread(self):
        import httpx
        entered,closed = asyncio.Event(),asyncio.Event()
        async def server(reader, writer):
            try:
                await reader.readuntil(b'\r\n\r\n')
                entered.set()
                await reader.read()
            finally:
                writer.close(); await writer.wait_closed(); closed.set()
        listener = await asyncio.start_server(server, '127.0.0.1', 0)
        state = SimpleNamespace(cache_upstream_url='http://127.0.0.1:'+str(listener.sockets[0].getsockname()[1]), CACHE_UPSTREAM_TIMEOUT=2700, runtime_coordinator=self.coord)
        # Construct TLS/client machinery before the tiny fault-injection clock.
        # Otherwise a cold import/SSL setup can consume the whole budget before
        # any socket exists, which cannot prove socket cancellation. The real
        # HTTPX client and real TCP transport still perform the request/cleanup.
        client=httpx.AsyncClient(trust_env=False,follow_redirects=True,
            limits=httpx.Limits(max_connections=1,max_keepalive_connections=0))
        try:
            with patch.dict(os.environ, {'VALUES_REQUEST_TIMEOUT': '.1'}),patch.object(httpx,'AsyncClient',return_value=client):
                started = time.monotonic()
                work_token=runtime._WORK_LIMIT.set(.2)
                with self.assertRaisesRegex(RuntimeError, 'DEADLINE|READ_TIMEOUT|REQUEST_TIMEOUT'):
                    token=runtime._DEADLINE.set(time.monotonic()+.1)
                    try:await self.ns['_proxy_values_to_brain1'](state, pair=4, day=0, date='2026-09-02 23:00:00', calc_type=0, calc_var=3, param='')
                    finally:
                        runtime._DEADLINE.reset(token)
                        runtime._WORK_LIMIT.reset(work_token)
                self.assertLess(time.monotonic()-started, 1)
            self.assertTrue(entered.is_set(),'fault injection must reach the upstream socket')
            await asyncio.wait_for(closed.wait(), 1)
            await asyncio.sleep(.01)
            self.assertEqual((self.coord.proxy_active, self.coord.proxy_waiting), (0, 0))
            self.assertEqual(len(self.coord.proxy_executor._threads), 0)
        finally:
            await self.coord.drain()
            await client.aclose()
            listener.close(); await listener.wait_closed()


if __name__ == '__main__': unittest.main()
