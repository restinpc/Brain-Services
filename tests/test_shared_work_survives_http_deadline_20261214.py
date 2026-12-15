"""A disconnected HTTP observer must not discard admitted, useful cached work."""
import asyncio
import ast
from contextlib import asynccontextmanager
from pathlib import Path
import sys
import time
import threading
import unittest
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
import request_runtime as runtime


class DurableSharedWork(unittest.IsolatedAsyncioTestCase):
    async def test_actual_lifespan_publishes_retained_result_before_closing_engines(self):
        from test_request_runtime_20261213 import framework
        coordinator=framework()['_RuntimeCoordinator'](80,model_limit=1)
        self.addCleanup(coordinator.shutdown)
        group=runtime.BoundedSingleFlight();started=threading.Event();release=threading.Event();events=[]
        def native():started.set();release.wait(1);return 42
        async def cache_miss():
            value=await coordinator.singleflight('model',lambda:coordinator.run_model(native))
            events.append('published');return value
        class Engine:
            async def dispose(self):
                self_test.assertIn('published',events)
                self_test.assertEqual(coordinator.model_active,0)
                events.append('engine_closed')
        class Explanations:
            def start(self):pass
            async def close(self):
                self_test.assertIn('published',events);events.append('explanations_closed')
        async def preload():pass
        async def remove_capacity():events.append('capacity_closed')
        self_test=self;engine=Engine()
        state=SimpleNamespace(init_cache_client=True,runtime_coordinator=coordinator,
                              fill_cancel=threading.Event(),engine_vlad=engine,engine_brain=engine,
                              engine_super=engine,engine_cache=engine)
        tree=ast.parse((Path(__file__).resolve().parents[1]/'shared/brain_framework.py').read_text(encoding='utf-8-sig'))
        lifespan=next(n for n in ast.walk(tree) if isinstance(n,ast.AsyncFunctionDef) and n.name=='lifespan')
        namespace=dict(asynccontextmanager=asynccontextmanager,asyncio=asyncio,FastAPI=object,s=state,
                       _preload=preload,_write_capacity_file=lambda:None,_explanations=Explanations(),
                       _remove_capacity_file=remove_capacity,drain_singleflight=group.drain)
        exec(compile(ast.Module(body=[lifespan],type_ignores=[]),'<actual lifespan>','exec'),namespace)
        manager=namespace['lifespan'](object());await manager.__aenter__()
        caller=asyncio.create_task(self.waiter(group,'cached',cache_miss,.02))
        while not started.is_set():await asyncio.sleep(.001)
        with self.assertRaisesRegex(RuntimeError,'SERVICE_REQUEST_DEADLINE'):await caller
        exit_task=asyncio.create_task(manager.__aexit__(None,None,None));await asyncio.sleep(.02)
        try:
            self.assertFalse(exit_task.done());self.assertNotIn('engine_closed',events)
        finally:release.set()
        await exit_task
        self.assertEqual(events,['capacity_closed','published','explanations_closed']+['engine_closed']*4)

    async def test_shutdown_drains_useful_work_before_admission_closes_permanently(self):
        group=runtime.BoundedSingleFlight();started=asyncio.Event();release=asyncio.Event();published=[]
        async def work():started.set();await release.wait();published.append(42);return 42
        caller=asyncio.create_task(self.waiter(group,'key',work,.02));await started.wait()
        with self.assertRaisesRegex(RuntimeError,'SERVICE_REQUEST_DEADLINE'):await caller
        drain=asyncio.create_task(group.drain());await asyncio.sleep(.01)
        self.assertFalse(drain.done());self.assertEqual(group.snapshot()['keys'],1)
        with self.assertRaisesRegex(RuntimeError,'SERVICE_SINGLEFLIGHT_CLOSING'):
            await group.run('another',work)
        release.set();await drain
        self.assertEqual(published,[42]);self.assertEqual(group.snapshot()['keys'],0)

    async def test_repeated_shutdown_observer_cancellation_cannot_abandon_native_lease(self):
        group=runtime.BoundedSingleFlight();started=threading.Event();release=threading.Event();published=[]
        def native():started.set();release.wait(.5);return 42
        async def work():
            result=await runtime.run_worker(None,native);published.append(result);return result
        caller=asyncio.create_task(self.waiter(group,'key',work,.02))
        while not started.is_set():await asyncio.sleep(.001)
        with self.assertRaisesRegex(RuntimeError,'SERVICE_REQUEST_DEADLINE'):await caller
        drain=asyncio.create_task(group.drain());await asyncio.sleep(.01)
        try:
            for _ in range(2):drain.cancel();await asyncio.sleep(.01)
            self.assertFalse(drain.done());self.assertEqual(group.snapshot()['keys'],1)
        finally:release.set()
        with self.assertRaises(asyncio.CancelledError):await drain
        self.assertEqual(published,[42]);self.assertEqual(group.snapshot()['keys'],0)

    async def test_native_cube_uses_shared_budget_instead_of_resetting_http_limit(self):
        group=runtime.BoundedSingleFlight(work_timeout=.3);started=threading.Event();published=[]
        def cube():
            budget=runtime.SharedWorkerBudget();subscriber=budget.join()
            try:
                with budget.activate():
                    started.set();time.sleep(.08);runtime.check_deadline()
                    return 42
            finally:budget.leave(subscriber)
        async def work():
            value=await runtime.run_worker(None,cube);published.append(value);return value
        with patch.object(runtime,'request_seconds',return_value=.03):
            caller=asyncio.create_task(self.waiter(group,'cube',work,.02))
            while not started.is_set():await asyncio.sleep(.001)
            with self.assertRaisesRegex(RuntimeError,'SERVICE_REQUEST_DEADLINE'):await caller
            self.assertEqual(await self.waiter(group,'cube',work,.4),42)
        self.assertEqual(published,[42])

    async def test_nested_flight_inherits_compute_budget_without_http_cap_or_extension(self):
        outer=runtime.BoundedSingleFlight(work_timeout=.3);inner=runtime.BoundedSingleFlight()
        async def inside():
            left=runtime.remaining();await asyncio.sleep(.06);return left
        async def work():return await inner.run('inside',inside)
        with patch.object(runtime,'request_seconds',return_value=.02):
            left=await self.waiter(outer,'outer',work,.5)
        self.assertGreater(left,.2);self.assertLessEqual(left,.3)
        self.assertIsNone(runtime._DEADLINE.get())

    async def test_expired_native_work_keeps_key_and_lease_until_thread_really_exits(self):
        group=runtime.BoundedSingleFlight(work_timeout=.06);started=threading.Event();release=threading.Event();published=[]
        def native():started.set();release.wait(.5);return 42
        async def work():
            value=await runtime.run_worker(None,native);published.append(value);return value
        caller=asyncio.create_task(self.waiter(group,'native',work,.02))
        while not started.is_set():await asyncio.sleep(.001)
        try:
            with self.assertRaisesRegex(RuntimeError,'SERVICE_REQUEST_DEADLINE'):await caller
            await asyncio.sleep(.08)
            self.assertEqual(group.snapshot()['keys'],1)
            self.assertEqual(group.snapshot()['draining_keys'],1)
            with self.assertRaisesRegex(RuntimeError,'SERVICE_SINGLEFLIGHT_DRAINING'):
                await self.waiter(group,'native',work,.1)
        finally:
            release.set()
            for _ in range(100):
                if not group.snapshot()['keys']:break
                await asyncio.sleep(.005)
        self.assertEqual(published,[]);self.assertEqual(group.snapshot()['keys'],0)

    async def test_preexpired_client_cannot_admit_background_work(self):
        group=runtime.BoundedSingleFlight();calls=[]
        async def work():calls.append(1);return 42
        token=runtime._DEADLINE.set(time.monotonic()-1)
        try:
            with self.assertRaisesRegex(RuntimeError,'SERVICE_REQUEST_DEADLINE'):
                await group.run('expired',work)
        finally:runtime._DEADLINE.reset(token)
        await asyncio.sleep(.01)
        self.assertEqual(calls,[]);self.assertEqual(group.snapshot()['keys'],0)

    async def waiter(self, group, key, factory, seconds):
        token=runtime._DEADLINE.set(time.monotonic()+seconds)
        try:return await group.run(key,factory)
        finally:runtime._DEADLINE.reset(token)

    async def test_last_http_timeout_does_not_discard_admitted_result(self):
        group=runtime.BoundedSingleFlight();started=asyncio.Event();release=asyncio.Event();published=[]
        async def compute_and_publish():
            started.set();await release.wait();published.append('committed-once');return 42
        caller=asyncio.create_task(self.waiter(group,'key',compute_and_publish,.03))
        await started.wait()
        with self.assertRaisesRegex(RuntimeError,'SERVICE_REQUEST_DEADLINE'):await caller
        release.set();await asyncio.sleep(.03)
        self.assertEqual(published,['committed-once'])
        self.assertEqual(group.snapshot()['keys'],0)

    async def test_retry_joins_useful_work_without_repeating_publication(self):
        group=runtime.BoundedSingleFlight();started=asyncio.Event();release=asyncio.Event();calls=[];published=[]
        async def compute_and_publish():
            calls.append(1);started.set();await release.wait();published.append(1);return 42
        first=asyncio.create_task(self.waiter(group,'key',compute_and_publish,.03))
        await started.wait()
        with self.assertRaisesRegex(RuntimeError,'SERVICE_REQUEST_DEADLINE'):await first
        retry=asyncio.create_task(self.waiter(group,'key',compute_and_publish,.5))
        await asyncio.sleep(.01);release.set()
        self.assertEqual(await retry,42)
        self.assertEqual(calls,[1]);self.assertEqual(published,[1])

    async def test_work_without_waiters_still_consumes_bounded_key_capacity(self):
        group=runtime.BoundedSingleFlight(max_keys=1);started=asyncio.Event();release=asyncio.Event()
        async def work():started.set();await release.wait();return 42
        first=asyncio.create_task(self.waiter(group,'key',work,.03));await started.wait()
        with self.assertRaisesRegex(RuntimeError,'SERVICE_REQUEST_DEADLINE'):await first
        await asyncio.sleep(.01)
        try:
            with self.assertRaisesRegex(RuntimeError,'SERVICE_SINGLEFLIGHT_OVERLOADED'):
                await self.waiter(group,'another-key',work,.1)
        finally:release.set();await asyncio.sleep(.01)

    async def test_retained_work_has_an_independent_finite_budget_and_releases_lease(self):
        group=runtime.BoundedSingleFlight(work_timeout=.06);started=asyncio.Event();released=asyncio.Event()
        async def work():
            started.set()
            try:await asyncio.sleep(10)
            finally:released.set()
        first=asyncio.create_task(self.waiter(group,'key',work,.02));await started.wait()
        with self.assertRaisesRegex(RuntimeError,'SERVICE_REQUEST_DEADLINE'):await first
        self.assertEqual(group.snapshot()['keys'],1)
        await asyncio.wait_for(released.wait(),.3);await asyncio.sleep(.01)
        self.assertEqual(group.snapshot()['keys'],0)

    async def test_explicit_background_work_budget_is_not_an_http_deadline(self):
        group=runtime.BoundedSingleFlight(work_timeout=.1);calls=[]
        async def work():await asyncio.sleep(.04);calls.append(1);return 42
        self.assertIsNone(runtime._DEADLINE.get())
        self.assertEqual(await group.run('background',work),42)
        self.assertEqual(calls,[1]);self.assertIsNone(runtime._DEADLINE.get())


if __name__=='__main__':unittest.main()
