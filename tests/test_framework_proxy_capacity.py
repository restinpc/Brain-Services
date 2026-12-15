"""Actual proxy coordinator and metadata; blocked callbacks, no HTTP/DB/load."""
import ast
import asyncio
import concurrent.futures as cf
import os
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from test_init_cache_client import TREE, actual
from test_framework_batch_admission_minimal import until


class ProxyCapacityTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        env=patch.dict(os.environ,{},clear=True);env.start();self.addCleanup(env.stop)
        self.scope=actual(['_env_int'],os=os,asyncio=asyncio,_cf=cf)
        cls=next(n for n in TREE.body if isinstance(n,ast.ClassDef) and n.name=='_RuntimeCoordinator')
        exec(compile(ast.Module(body=[cls],type_ignores=[]),'actual-proxy-coordinator','exec'),self.scope)
        self.release=threading.Event()
        self.calls=[];self.lock=threading.Lock()

    def coordinator(self,limit=28):
        rc=self.scope['_RuntimeCoordinator'](102,model_limit=limit)
        self.addCleanup(rc.shutdown);self.addCleanup(self.release.set)
        return rc

    def blocked(self,key):
        with self.lock:self.calls.append(key)
        if not self.release.wait(5):raise AssertionError('fixture proxy not released')
        return {'key':key}

    async def test_default_tracks_resolved_capacity_and_parallel_distinct_requests(self):
        rc=self.coordinator()
        self.assertEqual(rc.proxy_limit,28)
        tasks=[asyncio.create_task(rc.run_proxy(self.blocked,i)) for i in range(20)]
        try:
            await until(lambda:rc.proxy_active==20)
            self.assertEqual(rc.proxy_waiting,0)
            self.assertEqual(sorted(self.calls),list(range(20)))
        finally:
            self.release.set();results=await asyncio.gather(*tasks)
        self.assertEqual(results,[{'key':i} for i in range(20)])
        self.assertEqual((rc.proxy_active,rc.proxy_waiting),(0,0))

    async def test_explicit_proxy_override_remains_bounded(self):
        with patch.dict(os.environ,{'CACHE_UPSTREAM_CONCURRENCY':'2'}):rc=self.coordinator()
        self.assertEqual(rc.proxy_limit,2)
        tasks=[asyncio.create_task(rc.run_proxy(self.blocked,i)) for i in range(3)]
        try:
            await until(lambda:rc.proxy_active==2 and rc.proxy_waiting==1)
            self.assertEqual(len(self.calls),2)
        finally:
            self.release.set();await asyncio.gather(*tasks)
        self.assertEqual((rc.proxy_active,rc.proxy_waiting),(0,0))

    async def test_cancel_keeps_running_thread_slot_and_cleans_waiter(self):
        rc=self.coordinator(1)
        self.assertEqual(rc.proxy_limit,1,'strict resolved capacity remains guarded')
        first=asyncio.create_task(rc.run_proxy(self.blocked,'first'))
        await until(lambda:len(self.calls)==1)
        first.cancel();await asyncio.sleep(0);first.cancel();await asyncio.sleep(0)
        second=asyncio.create_task(rc.run_proxy(self.blocked,'second'))
        try:
            await until(lambda:rc.proxy_waiting==1)
            self.assertFalse(first.done())
            self.assertEqual(rc.proxy_active,1)
            self.assertEqual(self.calls,['first'])
            second.cancel()
            with self.assertRaises(asyncio.CancelledError):await second
            self.assertEqual(rc.proxy_waiting,0)
        finally:
            self.release.set()
            await asyncio.gather(first,second,return_exceptions=True)
        self.assertTrue(first.cancelled())
        self.assertEqual((rc.proxy_active,rc.proxy_waiting),(0,0))
        self.assertEqual(await rc.run_proxy(lambda:'next'),'next')

    async def test_role_capacity_file_and_http_metadata_use_same_effective_limit(self):
        with patch.dict(os.environ,{'CACHE_UPSTREAM_CONCURRENCY':'2'}):rc=self.coordinator()
        state=SimpleNamespace(runtime_coordinator=rc,compute_worker=False,SERVICE_ID=102,PORT=8965)
        writer=Mock(return_value='/tmp/brain_python_service_102.json')
        scope=actual(['_capacity_file_payload','_write_capacity_file'],s=state,os=os,
            FRAMEWORK_VERSION='fixture',schedule_service_capacity=writer,service_capacity_path=lambda m:f'/tmp/brain_python_service_{m}.json',log=Mock())
        root=next(n for n in ast.walk(TREE) if isinstance(n,ast.AsyncFunctionDef) and n.name=='ep_root')
        fields=[v for n in ast.walk(root) if isinstance(n,ast.Dict) for k,v in zip(n.keys,n.values)
                if isinstance(k,ast.Constant) and k.value=='http_inflight_limit']
        self.assertEqual(len(fields),1)
        for compute,expected in ((False,2),(True,28),(None,28)):
            state.compute_worker=compute
            payload=scope['_capacity_file_payload']()
            self.assertEqual(payload['model_compute_concurrency'],28)
            self.assertEqual(payload['http_inflight_limit'],expected)
            self.assertEqual(payload['service_id'],102);self.assertEqual(payload['port'],8965)
            self.assertEqual(payload['pid'],os.getpid())
            self.assertEqual(eval(compile(ast.Expression(fields[0]),'actual-http-capacity','eval'),scope),expected)
            scope['_write_capacity_file']()
            self.assertEqual(writer.call_args.kwargs['http_inflight_limit'],expected)


if __name__=='__main__':unittest.main()
