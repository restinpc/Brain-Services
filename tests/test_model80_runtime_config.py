"""Per-service operational budgets use the existing config precedence."""
import ast
import os
import time
import request_runtime
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import tomllib

from test_init_cache_client import TREE, actual, proxy_scope, ARGS


class RuntimeConfigTests(unittest.IsolatedAsyncioTestCase):
    def resolve(self, config, model=None):
        state = SimpleNamespace()
        scope = actual(['_get'], _c=config, model_module=model or SimpleNamespace(), os=os)
        build = next(n for n in TREE.body if isinstance(n, ast.FunctionDef) and n.name == 'build_app')
        assignment = next(n for n in build.body if isinstance(n, ast.Assign)
                          and any(isinstance(t, ast.Attribute) and t.attr == 'CACHE_UPSTREAM_TIMEOUT' for t in n.targets))
        exec(compile(ast.Module(body=[assignment], type_ignores=[]), 'actual-config', 'exec'), dict(scope, s=state))
        return state.CACHE_UPSTREAM_TIMEOUT

    def test_model80_config_and_other_service_defaults(self):
        root = Path(__file__).resolve().parents[1]
        config = tomllib.loads((root / '80/config.toml').read_text(encoding='utf-8'))
        self.assertEqual(config['runtime']['model_compute_concurrency'], 2)
        self.assertEqual(config['runtime']['model_compute_queue'],8)
        self.assertEqual(config['runtime']['http_inflight_limit'],10)
        self.assertEqual(config['runtime']['values_request_timeout'],120)
        self.assertEqual(config['runtime']['values_work_timeout'],180)
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(self.resolve(config), 2700)
            self.assertEqual(self.resolve({}), 480)
        with patch.dict(os.environ, {'CACHE_UPSTREAM_TIMEOUT': '321'}, clear=True):
            self.assertEqual(self.resolve({}), 321)
            self.assertEqual(self.resolve(config), 2700)
            self.assertEqual(self.resolve({}, SimpleNamespace(CACHE_UPSTREAM_TIMEOUT=123)), 123)

    async def test_legacy_2700_budget_is_capped_without_changing_connect_timeout(self):
        state, scope, get, _ = proxy_scope({'status': 'ok', 'payLoad': {}})
        state.CACHE_UPSTREAM_TIMEOUT = 2700
        token=request_runtime._DEADLINE.set(time.monotonic()+60)
        try:await scope['_proxy_values_to_brain1'](state, **ARGS)
        finally:request_runtime._DEADLINE.reset(token)
        self.assertEqual(get.call_args.kwargs['timeout'][0],5.0)
        self.assertLessEqual(get.call_args.kwargs['timeout'][1],60.0)
        self.assertGreater(get.call_args.kwargs['timeout'][1],59.0)

    def test_admission_helpers_use_the_same_resolved_budget(self):
        from request_runtime import remaining,work_seconds
        for name in ('_run_model_offloop', '_model_read_slot'):
            function = next(n for n in ast.walk(TREE) if isinstance(n, ast.AsyncFunctionDef) and n.name == name)
            deadline = next(n for n in function.body if isinstance(n, ast.Assign)
                            and any(isinstance(t, ast.Name) and t.id == 'deadline' for t in n.targets))
            scope = dict(_time=SimpleNamespace(monotonic=lambda: 10), os=os, remaining=remaining,work_seconds=work_seconds,
                         s=SimpleNamespace(CACHE_UPSTREAM_TIMEOUT=2700))
            exec(compile(ast.Module(body=[deadline], type_ignores=[]), 'actual-deadline', 'exec'), scope)
            self.assertEqual(scope['deadline'],2710) # explicit background policy
            with patch('request_runtime.time.monotonic',return_value=10):
                token=request_runtime._DEADLINE.set(70)
                try:exec(compile(ast.Module(body=[deadline], type_ignores=[]),'request-deadline','exec'),scope)
                finally:request_runtime._DEADLINE.reset(token)
            self.assertEqual(scope['deadline'],70)
