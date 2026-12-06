"""Exercise the real coordinator, lease and model entry-point bodies.

No network/DB is contacted. A blocking CPU boundary is controlled by events,
so the test isolates scheduling from model math and hardware speed.
"""
import ast
import asyncio
import concurrent.futures as cf
from contextlib import asynccontextmanager
import os
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from test_init_cache_client import TREE, actual


async def until(predicate):
    async def poll():
        while not predicate():
            await asyncio.sleep(.001)
    await asyncio.wait_for(poll(), 3)


class FrameworkBatchAdmissionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.env = patch.dict(os.environ, {'MODEL_COMPUTE_QUEUE': '2', 'CACHE_UPSTREAM_TIMEOUT': '3'})
        self.env.start()
        self.addCleanup(self.env.stop)
        names = ['_env_int', '_retry_service_admission', '_run_model_offloop',
                 '_run_batch_model_offloop', '_call_model', '_run_model_guarded']
        # The baseline has no request-scope helper; exercise the same actual
        # entry points on both versions, not a separate simulation.
        if any(isinstance(n, ast.AsyncFunctionDef) and n.name == '_model_read_slot' for n in ast.walk(TREE)):
            names.append('_model_read_slot')
        self.old_pool = cf.ThreadPoolExecutor(max_workers=1)
        self.addCleanup(self.old_pool.shutdown)
        async def capture(request, revision, invoke, **kw):
            return await invoke()
        self.ns = actual(names, os=os, asyncio=asyncio, _time=time, _cf=cf,
                         asynccontextmanager=asynccontextmanager,
                         _BATCH_MODEL_EXECUTOR=self.old_pool,
                         _explanations=SimpleNamespace(config=SimpleNamespace(enabled=False), capture_call=capture),
                         _rates_table=lambda p,d: 'h', _parse_date=lambda d: d,
                         _SnapshotChanged=type('SnapshotChanged', (RuntimeError,), {}))
        if '_model_read_slot' in self.ns:
            self.ns['_model_read_slot'] = asynccontextmanager(self.ns['_model_read_slot'])
        classes = [n for n in TREE.body if isinstance(n, ast.ClassDef) and n.name in ('_RuntimeCoordinator','_AsyncRWGate')]
        exec(compile(ast.Module(body=classes,type_ignores=[]),'framework classes','exec'),self.ns)
        self.coord = self.ns['_RuntimeCoordinator'](80,model_limit=1)
        self.addCleanup(self.coord.shutdown)
        self.gate = self.ns['_AsyncRWGate']()
        self.state = SimpleNamespace(runtime_coordinator=self.coord, snapshot_cache_revision='r1',DATASET_SNAPSHOT_IDENTITY='snapshot')
        self.ns.update(s=self.state, _framework_state=self.state, _model_state_gate=self.gate)
        self.release = threading.Event()
        self.addCleanup(self.release.set)
        self.entered = threading.Event()
        self.calls=[]
        self.active=0
        self.peak=0
        self.lock=threading.Lock()

    def work(self, key):
        with self.lock:
            self.active += 1
            self.peak = max(self.peak,self.active)
            self.calls.append(key)
        try:
            if key == 'first':
                self.entered.set()
                if not self.release.wait(5):
                    raise RuntimeError('fixture worker not released')
            return {'factor': key}
        finally:
            with self.lock: self.active -= 1

    def call(self, key, *, revision=None):
        async def impl(pair,day,date,**kw):
            return await self.ns['_run_batch_model_offloop'](self.work,key=date)
        self.ns['_call_model_impl']=impl
        return self.ns['_call_model'](1,0,key,_skip_refresh=True,_snapshot_revision=revision)

    async def finish(self,*tasks):
        self.release.set()
        return await asyncio.wait_for(asyncio.gather(*tasks,return_exceptions=True),5)

    async def test_batch_and_single_share_capacity(self):
        first=asyncio.create_task(self.call('first'))
        await until(self.entered.is_set)
        second=asyncio.create_task(self.ns['_run_model_guarded'](self.work,'second'))
        await until(lambda: self.coord.model_waiting>0 or second.done())
        try:
            self.assertEqual(self.coord.model_active,1)
            self.assertEqual(self.calls,['first'], 'ordinary model ran while batch held the only slot')
        finally:
            result=await self.finish(first,second)
        self.assertEqual(result,[{'factor':'first'},{'factor':'second'}])
        self.assertEqual(self.peak,1)

    async def test_queued_requests_do_not_hold_read_leases(self):
        first=asyncio.create_task(self.call('first'))
        await until(self.entered.is_set)
        waiting=[asyncio.create_task(self.call(str(i))) for i in range(3)]
        try:
            # Yield until all new requests have either reached their wait or
            # acquired a read lease (the bug in the unmodified implementation).
            await until(lambda: self.coord.model_waiting+self.coord.model_rejected>=3 or self.gate.snapshot()['readers']>=4)
            self.assertEqual(self.gate.snapshot()['readers'],1)
            self.assertEqual(self.coord.model_active,1)
        finally:
            result=await self.finish(first,*waiting)
        self.assertEqual(result,[{'factor':'first'}]+[{'factor':str(i)} for i in range(3)])
        self.assertEqual(self.coord.model_active,0)
        self.assertEqual(self.coord.model_waiting,0)
        self.assertEqual(self.gate.snapshot()['readers'],0)

    async def test_writer_gets_lease_before_next_prediction_checks_revision(self):
        first=asyncio.create_task(self.call('first'))
        await until(self.entered.is_set)
        waiting=asyncio.create_task(self.call('second',revision='r1'))
        await until(lambda:self.coord.model_waiting>0 or self.gate.snapshot()['readers']>=2)
        async def publish():
            async with self.gate.write():self.state.snapshot_cache_revision='r2'
        writer=asyncio.create_task(publish())
        await until(lambda:self.gate.snapshot()['waiting_writers']==1)
        results=await self.finish(first,waiting,writer)
        self.assertIsInstance(results[1],self.ns['_SnapshotChanged'])
        self.assertEqual(self.calls,['first'])
        self.assertEqual(self.gate.snapshot()['readers'],0)

    async def test_repeat_cancellation_keeps_slot_until_worker_finishes(self):
        first=asyncio.create_task(self.call('first'))
        await until(self.entered.is_set)
        try:
            first.cancel();await asyncio.sleep(0)
            first.cancel();await asyncio.sleep(0)
            self.assertFalse(first.done())
            self.assertEqual(self.coord.model_active,1)
            self.assertEqual(self.gate.snapshot()['readers'],1)
        finally:
            results=await self.finish(first)
        self.assertIsInstance(results[0],asyncio.CancelledError)
        self.assertEqual(self.coord.model_active,0)
        self.assertEqual(self.gate.snapshot()['readers'],0)

    async def test_cancelled_waiter_never_takes_lease_or_leaks_capacity(self):
        first=asyncio.create_task(self.call('first'))
        await until(self.entered.is_set)
        waiter=asyncio.create_task(self.call('waiting'))
        await until(lambda:self.coord.model_waiting>0)
        waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):await waiter
        self.assertEqual(self.gate.snapshot()['readers'],1)
        self.assertEqual(self.coord.model_waiting,0)
        self.assertEqual(await self.finish(first),[{'factor':'first'}])
        self.assertEqual(await self.call('next'),{'factor':'next'})
        self.assertEqual(self.coord.model_active,0)

    async def test_background_batch_and_live_use_same_slot(self):
        first=asyncio.create_task(self.ns['_run_batch_model_offloop'](self.work,key='first'))
        await until(self.entered.is_set)
        live=asyncio.create_task(self.call('fresh'))
        try:
            await until(lambda:self.coord.model_waiting>0)
            self.assertEqual(self.gate.snapshot()['readers'],0)
            self.assertEqual(self.coord.model_active,1)
        finally:
            result=await self.finish(first,live)
        self.assertEqual(result,[{'factor':'first'},{'factor':'fresh'}])

    async def test_batch_keeps_explanation_context(self):
        from contextvars import ContextVar
        witness=ContextVar('witness',default='missing')
        self.ns['_explanations'].config.enabled=True
        witness.set('request-context')
        result=await self.ns['_run_batch_model_offloop'](witness.get)
        self.assertEqual(result,'request-context')

    async def test_two_independent_requests_can_use_existing_limit(self):
        old=self.coord
        self.coord=self.ns['_RuntimeCoordinator'](80,model_limit=2)
        self.addCleanup(self.coord.shutdown)
        self.state.runtime_coordinator=self.coord
        old.shutdown()
        first=asyncio.create_task(self.call('first'))
        await until(self.entered.is_set)
        second=asyncio.create_task(self.call('second'))
        try:
            self.assertEqual(await asyncio.wait_for(second,2),{'factor':'second'})
            self.assertFalse(first.done())
            self.assertEqual(self.peak,2)
        finally:
            await self.finish(first)
        self.assertEqual(self.coord.model_active,0)


if __name__=='__main__':unittest.main()
