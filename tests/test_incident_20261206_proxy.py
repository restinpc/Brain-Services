"""Exercise the actual Framework proxy with a simulated HTTP boundary."""
import asyncio
import time
import unittest
from types import SimpleNamespace
from unittest.mock import Mock
import requests
from test_init_cache_client import proxy_scope, ARGS


class ProxyIncidentTests(unittest.IsolatedAsyncioTestCase):
    def make_scope(self, responses, budget=480):
        state, scope, get, _ = proxy_scope({})
        get.side_effect = responses
        # Make sleeps deterministic without altering the production retry loop.
        clock = [0.0]
        async def sleep(delay):
            clock[0] += delay
        scope.update(_time=SimpleNamespace(monotonic=lambda: clock[0]),
                     asyncio=SimpleNamespace(sleep=sleep),
                     _requests=SimpleNamespace(get=get, exceptions=requests.exceptions),
                     os=SimpleNamespace(getenv=lambda key, default=None: budget if key == 'CACHE_UPSTREAM_TIMEOUT' else default))
        return state, scope, get

    @staticmethod
    def response(data):
        return SimpleNamespace(raise_for_status=Mock(), json=Mock(return_value=data))

    async def test_busy_retries_until_owner_admits_request(self):
        expected={'status':'ok','payLoad':{'factor':0.5},'details':'canonical'}
        busy=self.response({'status':'error','error':'SERVICE_BUSY model=102 active=1 waiting=1 limit=1 queue=1'})
        state,scope,get=self.make_scope([busy,busy,self.response(expected)])
        result=await scope['_proxy_values_to_brain1'](state, **ARGS, include_response=True)
        self.assertEqual(result,expected)
        self.assertEqual(get.call_count,3)
        self.assertLess(get.call_args_list[2].kwargs['timeout'][1],480)

    async def test_read_timeout_is_classified_not_retried(self):
        state,scope,get=self.make_scope([requests.exceptions.ReadTimeout('private URL and details')])
        with self.assertRaisesRegex(RuntimeError,'^CACHE_UPSTREAM_READ_TIMEOUT$'):
            await scope['_proxy_values_to_brain1'](state, **ARGS)
        self.assertEqual(get.call_count,1)

    async def test_connect_timeout_is_classified_not_retried(self):
        state,scope,get=self.make_scope([requests.exceptions.ConnectTimeout('private URL')])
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
