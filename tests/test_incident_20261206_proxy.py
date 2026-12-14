"""Exercise the actual Framework proxy with a simulated HTTP boundary."""
import asyncio
import time
import unittest
from types import SimpleNamespace
from unittest.mock import Mock
import httpx
from test_init_cache_client import proxy_scope, ARGS, actual


class ProxyIncidentTests(unittest.IsolatedAsyncioTestCase):
    async def test_direct_owner_cold_requests_retry_only_admission(self):
        import concurrent.futures
        import os
        coordinator_scope = actual(['_env_int'], os=os)
        # Compile the actual coordinator class without importing service startup.
        import ast
        from test_init_cache_client import TREE
        node = next(n for n in TREE.body if isinstance(n, ast.ClassDef) and n.name == '_RuntimeCoordinator')
        scope = {**coordinator_scope, 'asyncio':asyncio, 'os':os, '_cf':concurrent.futures}
        exec(compile(ast.Module(body=[node],type_ignores=[]),'actual-coordinator','exec'),scope)
        coordinator=scope['_RuntimeCoordinator'](102,model_limit=1)
        state=SimpleNamespace(runtime_coordinator=coordinator)
        run=actual(['_retry_service_admission','_run_model_offloop'],s=state,asyncio=asyncio,_time=time,os=os,_explanations=SimpleNamespace(config=SimpleNamespace(enabled=False)))['_run_model_offloop']
        calls=[]
        def compute(key):
            calls.append(key);time.sleep(.12);return {'factor':key+.5}
        try:
            values=await asyncio.gather(*(run(compute,key) for key in range(4)),return_exceptions=True)
            self.assertEqual(values,[{'factor':key+.5} for key in range(4)])
            self.assertEqual(sorted(calls),list(range(4)))
            self.assertEqual(coordinator.model_active,0)
            self.assertEqual(coordinator.model_waiting,0)
            self.assertEqual(coordinator.model_limit,1)
        finally:coordinator.shutdown()

    async def test_direct_owner_does_not_repeat_a_failed_compute(self):
        from unittest.mock import AsyncMock
        coordinator=SimpleNamespace(run_model=AsyncMock(side_effect=RuntimeError('solver failed')))
        run=actual(['_retry_service_admission','_run_model_offloop'],s=SimpleNamespace(runtime_coordinator=coordinator),asyncio=asyncio,_time=time,os=SimpleNamespace(getenv=lambda k,d=None:d),_explanations=SimpleNamespace(config=SimpleNamespace(enabled=False)))['_run_model_offloop']
        with self.assertRaisesRegex(RuntimeError,'solver failed'):await run(lambda:None)
        coordinator.run_model.assert_awaited_once()

    def make_scope(self, responses, budget=480):
        state, scope, get, _ = proxy_scope({})
        get.side_effect = responses
        # Make sleeps deterministic without altering the production retry loop.
        clock = [0.0]
        async def sleep(delay):
            clock[0] += delay
        scope.update(_time=SimpleNamespace(monotonic=lambda: clock[0]),
                     asyncio=SimpleNamespace(sleep=sleep),
                     os=SimpleNamespace(getenv=lambda key, default=None: budget if key == 'CACHE_UPSTREAM_TIMEOUT' else default))
        return state, scope, get

    @staticmethod
    def response(data):
        return SimpleNamespace(raise_for_status=Mock(), json=Mock(return_value=data))

    async def test_busy_retries_until_owner_admits_request(self):
        expected={'status':'ok','payLoad':{'factor':0.5},'details':'canonical'}
        busy=self.response({'status':'error','error':'SERVICE_BUSY model=102 active=1 waiting=1 limit=1 queue=1'})
        state,scope,get=self.make_scope([busy,busy,self.response(expected)])
        import request_runtime
        token=request_runtime._DEADLINE.set(time.monotonic()+60)
        try:result=await scope['_proxy_values_to_brain1'](state, **ARGS, include_response=True)
        finally:request_runtime._DEADLINE.reset(token)
        self.assertEqual(result,expected)
        self.assertEqual(get.call_count,3)
        self.assertLess(get.call_args_list[2].kwargs['timeout'][1],60)

    async def test_read_timeout_is_classified_not_retried(self):
        state,scope,get=self.make_scope([httpx.ReadTimeout('private URL and details')])
        with self.assertRaisesRegex(RuntimeError,'^CACHE_UPSTREAM_READ_TIMEOUT$'):
            await scope['_proxy_values_to_brain1'](state, **ARGS)
        self.assertEqual(get.call_count,1)

    async def test_connect_timeout_is_classified_not_retried(self):
        state,scope,get=self.make_scope([httpx.ConnectTimeout('private URL')])
        with self.assertRaisesRegex(RuntimeError,'^CACHE_UPSTREAM_CONNECT_TIMEOUT$'):
            await scope['_proxy_values_to_brain1'](state, **ARGS)
        self.assertEqual(get.call_count,1)

    async def test_busy_exhausts_budget_without_inventing_values(self):
        busy=self.response({'status':'error','error':'SERVICE_BUSY model=102'})
        state,scope,get=self.make_scope([busy]*30,budget=1)
        with self.assertRaisesRegex(RuntimeError,'^CACHE_UPSTREAM_ADMISSION_TIMEOUT$'):
            await scope['_proxy_values_to_brain1'](state, **ARGS)
        self.assertLess(get.call_count,10)

    async def test_non_busy_failure_is_not_retried(self):
        state,scope,get=self.make_scope([self.response({'status':'error','error':'HISTORICAL_CACHE_STALE'})])
        with self.assertRaisesRegex(RuntimeError,'HISTORICAL_CACHE_STALE'):
            await scope['_proxy_values_to_brain1'](state, **ARGS)
        self.assertEqual(get.call_count,1)
