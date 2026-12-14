"""Client lifetime, useful work lifetime and operational capacity are distinct."""
import asyncio
import ast
import os
import sys
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
import request_runtime as runtime


class PhaseBudgets(unittest.IsolatedAsyncioTestCase):
    def test_runtime_overrides_preserve_the_existing_model_compute_contract(self):
        tree=ast.parse((Path(__file__).resolve().parents[1]/'shared/brain_framework.py').read_text(encoding='utf-8-sig'))
        body=[n for n in ast.walk(tree) if isinstance(n,ast.Assign) and len(n.targets)==1
              and ast.unparse(n.targets[0]) in ('s.VALUES_REQUEST_TIMEOUT','s.VALUES_WORK_TIMEOUT')]
        for configured in ({},{'values_request_timeout':120,'values_work_timeout':180}):
            state=SimpleNamespace(CACHE_UPSTREAM_TIMEOUT=2700)
            namespace=dict(s=state,positive_budget=runtime.positive_budget,_model_values_budget=900,
                           _get=lambda section,key,env,legacy,default:configured.get(key,default))
            exec(compile(ast.Module(body=body,type_ignores=[]),'actual budget configuration','exec'),namespace)
            self.assertEqual(state.VALUES_REQUEST_TIMEOUT,configured.get('values_request_timeout',900))
            self.assertEqual(state.VALUES_WORK_TIMEOUT,configured.get('values_work_timeout',900))

    async def test_short_http_observer_does_not_limit_shared_work_or_duplicate_save(self):
        group=runtime.BoundedSingleFlight();started=asyncio.Event();release=asyncio.Event();writes=[]
        async def work():started.set();await release.wait();writes.append(1);return 42
        @runtime.request_budget(lambda error:None,timeout=.3,work_timeout=.4)
        async def endpoint(request):return await group.run('same-key',work)
        class Request:
            def __init__(self,seconds):self.headers={'x-brain-timeout':str(seconds)}
            async def is_disconnected(self):return False
        first=asyncio.create_task(endpoint(request=Request(.02)));await started.wait()
        first_result=await first
        self.assertEqual(first_result['status'],'error')
        self.assertIn('SERVICE_REQUEST_DEADLINE',first_result['error'])
        second=asyncio.create_task(endpoint(request=Request(.2)))
        await asyncio.sleep(.01);release.set()
        self.assertEqual(await second,42);self.assertEqual(writes,[1])
        self.assertIsNone(runtime._DEADLINE.get());self.assertIsNone(runtime._WORK_LIMIT.get())
        # A later background operation gets no accidental HTTP deadline.
        self.assertIsNone(await group.run('background',lambda:asyncio.sleep(0,result=runtime.remaining())))

    async def test_configured_http_budget_still_caps_untrusted_header(self):
        seen=[]
        @runtime.request_budget(lambda error:None,timeout=.05,work_timeout=.2)
        async def endpoint(request):seen.append(runtime.remaining());return 42
        class Request:
            headers={'x-brain-timeout':'999999'}
            async def is_disconnected(self):return False
        self.assertEqual(await endpoint(request=Request()),42)
        self.assertGreater(seen[0],0);self.assertLessEqual(seen[0],.05)

    def test_explicit_queue_capacity_does_not_increase_active_workers(self):
        from test_request_runtime_20261213 import framework
        with patch.dict(os.environ,{},clear=True):
            coord=framework()['_RuntimeCoordinator'](80,model_limit=2,model_queue_limit=8,proxy_queue_limit=8)
        try:
            self.assertEqual(coord.model_executor._max_workers,2)
            self.assertEqual(coord.proxy_executor._max_workers,2)
            self.assertEqual(coord.model_admission_limit,10)
            self.assertEqual(coord.proxy_admission_limit,10)
        finally:coord.shutdown()


if __name__=='__main__':unittest.main()
