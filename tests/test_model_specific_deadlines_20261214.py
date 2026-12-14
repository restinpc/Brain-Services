"""Per-model contracts, independent observers and nested useful-work budgets."""
import ast
import asyncio
import os
from pathlib import Path
import sys
import time
import tomllib
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'shared'))
import request_runtime as runtime


def actual_policy(config):
    tree=ast.parse((ROOT/'shared/brain_framework.py').read_text(encoding='utf-8-sig'))
    names={'_model_values_budget','s.VALUES_REQUEST_TIMEOUT','s.VALUES_WORK_TIMEOUT'}
    body=[n for n in ast.walk(tree) if isinstance(n,ast.Assign) and len(n.targets)==1
          and ast.unparse(n.targets[0]) in names]
    init=ast.parse((ROOT/'shared/service_init.py').read_text(encoding='utf-8-sig'))
    helper=next(n for n in init.body if getattr(n,'name',None)=='compute_read_timeout')
    state=SimpleNamespace()
    ns=dict(s=state,_c=config,positive_budget=runtime.positive_budget,
            _get=lambda section,key,attr,env,default:config.get(section,{}).get(key,default))
    exec(compile(ast.Module(body=[helper]+body,type_ignores=[]),'<actual model policy>','exec'),ns)
    return state.VALUES_REQUEST_TIMEOUT,state.VALUES_WORK_TIMEOUT


class ModelPolicies(unittest.TestCase):
    def test_every_existing_model_config_uses_its_own_contract(self):
        configs={int(p.parent.name):tomllib.loads(p.read_text(encoding='utf-8-sig'))
                 for p in ROOT.glob('[0-9]*/config.toml')}
        for model,cfg in configs.items():
            with self.subTest(model=model):
                http,work=actual_policy(cfg)
                expected=cfg.get('init',{}).get('compute_read_timeout_seconds',300)
                self.assertEqual(http,cfg.get('runtime',{}).get('values_request_timeout',expected))
                self.assertEqual(work,cfg.get('runtime',{}).get('values_work_timeout',expected))
        self.assertEqual(actual_policy(configs[80]),(120,180))
        self.assertEqual(actual_policy(configs[102]),(900,900))

    def test_short_model_http_override_does_not_override_long_work_contract(self):
        self.assertEqual(actual_policy({'init':{'compute_read_timeout_seconds':900},
                                       'runtime':{'values_request_timeout':15}}),(15,900))
        for invalid in [0,-1,float('nan'),float('inf'),3601]:
            with self.subTest(invalid=invalid),self.assertRaises(ValueError):
                actual_policy({'runtime':{'values_work_timeout':invalid}})


class IndependentObservers(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        # Unit tests never bootstrap production credentials/transports.
        isolated=SimpleNamespace(err_response=lambda message:{'status':'error','error':message,'payLoad':{}})
        patcher=patch.dict(sys.modules,{'common':isolated});patcher.start();self.addCleanup(patcher.stop)

    async def test_nested_http_decorator_does_not_shorten_a_shared_model_budget(self):
        group=runtime.BoundedSingleFlight();writes=[]
        @runtime.request_budget(lambda error:None,timeout=.005,work_timeout=.3)
        async def nested():
            await asyncio.sleep(.035);runtime.check_deadline();writes.append(1);return 42
        @runtime.request_budget(lambda error:None,timeout=.2,work_timeout=.25)
        async def outer():return await group.run('same',nested)
        self.assertEqual(await outer(),42);self.assertEqual(writes,[1])
        self.assertIsNone(runtime.remaining());self.assertIsNone(runtime._WORK_LIMIT.get())

    async def test_nested_work_policy_cannot_extend_parent_or_cancel_its_event(self):
        group=runtime.BoundedSingleFlight()
        @runtime.request_budget(lambda error:None,timeout=.001,work_timeout=.5)
        async def nested():return runtime.remaining(),runtime._CANCEL_EVENT.get()
        async def work():
            before=runtime._CANCEL_EVENT.get();left,event=await nested()
            self.assertIs(before,event);self.assertFalse(before.is_set());return left
        @runtime.request_budget(lambda error:None,timeout=.1,work_timeout=.12)
        async def endpoint():return await group.run('key',work)
        value=await endpoint()
        self.assertGreater(value,.05)
        self.assertLessEqual(value,.120001)

    async def test_nested_http_only_policy_inherits_shared_work_budget(self):
        group=runtime.BoundedSingleFlight()
        @runtime.request_budget(lambda error:None,timeout=.005)
        async def nested():
            await asyncio.sleep(.035);return 42
        @runtime.request_budget(lambda error:None,timeout=.2,work_timeout=.25)
        async def endpoint():return await group.run('same',nested)
        self.assertEqual(await endpoint(),42)
        await group.drain()

    async def test_background_nested_http_only_policy_has_no_implicit_deadline(self):
        group=runtime.BoundedSingleFlight()
        @runtime.request_budget(lambda error:None,timeout=.005)
        async def nested():
            await asyncio.sleep(.035);return runtime.remaining(),runtime.work_seconds()
        self.assertEqual(await group.run('background',nested),(None,None))
        await group.drain()

    async def test_first_and_last_clients_leave_then_rejoin_one_native_save(self):
        group=runtime.BoundedSingleFlight();started=asyncio.Event();release=asyncio.Event();writes=[]
        async def useful():started.set();await release.wait();writes.append(1);return 42
        @runtime.request_budget(lambda error:None,timeout=.3,work_timeout=.4)
        async def endpoint():return await group.run('same',useful)
        first=asyncio.create_task(endpoint());await asyncio.wait_for(started.wait(),1)
        last=asyncio.create_task(endpoint());await asyncio.sleep(.005)
        first.cancel();last.cancel()
        for client in (first,last):
            with self.assertRaises(asyncio.CancelledError):await client
        self.assertEqual(group.snapshot()['keys'],1)
        rejoined=asyncio.create_task(endpoint());await asyncio.sleep(.005);release.set()
        self.assertEqual(await rejoined,42);self.assertEqual(writes,[1])
        await group.drain();self.assertEqual(group.snapshot()['keys'],0)

    def test_thread_budget_uses_model_policy_instead_of_global_or_client_deadline(self):
        tokens=[(runtime._DEADLINE,runtime._DEADLINE.set(time.monotonic()+.001)),
                (runtime._WORK_LIMIT,runtime._WORK_LIMIT.set(900))]
        try:
            with patch.dict(os.environ,{'VALUES_REQUEST_TIMEOUT':'60'}):
                budget=runtime.SharedWorkerBudget()
                self.assertGreater(budget.deadline-time.monotonic(),899)
                self.assertEqual(runtime.work_seconds(480),900)
        finally:
            for variable,token in reversed(tokens):variable.reset(token)
        self.assertIsNone(runtime.work_seconds());self.assertIsNone(runtime.remaining())


if __name__=='__main__':unittest.main()
