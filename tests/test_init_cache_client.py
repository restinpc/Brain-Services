"""Actual Framework AST contracts; no service import, SQL, HTTP or model fits."""
import ast
import copy
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch


SOURCE = Path(__file__).resolve().parents[1] / 'shared/brain_framework.py'
TREE = ast.parse(SOURCE.read_text(encoding='utf-8'))


def actual(names, **scope):
    """Compile complete, unchanged function bodies, removing registration decorators."""
    functions = []
    for name in names:
        matches = [node for node in ast.walk(TREE)
                   if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                   and node.name == name]
        if len(matches) != 1:
            raise AssertionError(f'Expected one actual {name}, found {len(matches)}')
        node = copy.deepcopy(matches[0])
        node.decorator_list = []
        functions.append(node)
    module = ast.Module(body=[ast.ImportFrom(module='__future__',
                       names=[ast.alias(name='annotations')], level=0), *functions],
                       type_ignores=[])
    exec(compile(ast.fix_missing_locations(module), str(SOURCE), 'exec'), scope)
    return scope


def forbidden(*args, **kwargs):
    raise AssertionError('Historical data, model or local cache identity was accessed')


def role_scope(env=None, state=None):
    env = dict(env or {})
    state = state or SimpleNamespace(engine_vlad='child', engine_cache='B1',
                                     PORT=9102, NODE_NAME='test')

    async def identity(engine):
        return engine

    scope = actual(['_env_bool_override', '_detect_cache_role'],
                   os=SimpleNamespace(getenv=lambda key, default=None: env.get(key, default)),
                   _mysql_server_identity=identity,
                   _build_cache_upstream_url=lambda port: f'http://B1:{port}', log=Mock())
    return state, scope


def preload_scope(legacy=False):
    state, scope = role_scope({'CACHE_WRITER': '0', 'BRAIN_INIT_CACHE_CLIENT': '1'})
    state.cache_writer = None
    state.CACHE_LEGACY_COMPATIBLE = legacy
    metadata = {name: AsyncMock() for name in
                ('_load_weight_codes', '_load_ctx_index', '_load_url_map')}
    blocked = {name: forbidden for name in
               ('_load_simple_rates', '_load_rates', '_load_dataset',
                '_init_dynamic_dataset', '_load_label_cache',
                '_refresh_snapshot_cache_revision', 'ensure_cache_table')}
    scope.update(s=state, **metadata, **blocked)
    scope = actual(['_preload'], **scope)
    return state, scope, metadata


class Coordinator:
    def __init__(self):
        self.calls = 0

    async def run_proxy_async(self, callback):
        self.calls += 1
        return await callback()

    async def singleflight(self, key, factory):
        return await factory()


def proxy_scope(data):
    response = SimpleNamespace(raise_for_status=Mock(), json=Mock(return_value=data))
    get = Mock(return_value=response)
    coordinator = Coordinator()
    state = SimpleNamespace(cache_upstream_url='http://B1:9102/',
                            runtime_coordinator=coordinator)
    scope = actual(['_retry_service_admission', '_proxy_values_to_brain1'],
                   os=SimpleNamespace(getenv=lambda key, default=None: default),
                   _time=SimpleNamespace(monotonic=lambda: 0.0),
                   _requests=SimpleNamespace(get=get))
    # Mock the new async transport boundary; never send a fixture to production.
    class Client:
        def __init__(self, *, timeout, **kwargs): self.timeout = timeout
        async def __aenter__(self): return self
        async def __aexit__(self, *args): pass
        async def get(self, url, *, params, headers):
            return get(url, params=params, timeout=(self.timeout.connect,self.timeout.read), headers=headers)
    original = scope['_proxy_values_to_brain1']
    async def proxy(*args, **kwargs):
        with patch('httpx.AsyncClient', Client):
            return await original(*args, **kwargs)
    scope['_proxy_values_to_brain1'] = proxy
    return state, scope, get, response


ARGS = dict(pair=7, day=1, date='2026-12-01 12:00:00',
            calc_type=0, calc_var=1, param='1')


class InitCacheClientTests(unittest.IsolatedAsyncioTestCase):
    async def test_child_flag_selects_proxy_only_role(self):
        state, scope = role_scope({'BRAIN_INIT_CACHE_CLIENT': '1'})
        self.assertFalse(await scope['_detect_cache_role'](state))
        self.assertTrue(state.init_cache_client)
        self.assertFalse(state.compute_worker)
        self.assertEqual(state.compute_role, 'proxy-only')
        self.assertEqual(state.cache_role, 'reader-child')

    async def test_default_child_uses_canonical_owner_without_init_flag(self):
        state, scope = role_scope()
        self.assertFalse(await scope['_detect_cache_role'](state))
        self.assertTrue(state.init_cache_client)
        self.assertFalse(state.compute_worker)
        self.assertEqual(state.compute_role, 'proxy-only')

    async def test_existing_explicit_proxy_override_remains_supported(self):
        state, scope = role_scope({'COMPUTE_WORKER': '0'})
        await scope['_detect_cache_role'](state)
        self.assertTrue(state.init_cache_client)
        self.assertFalse(state.compute_worker)

    async def test_child_compute_override_cannot_create_a_second_cache_owner(self):
        state, scope = role_scope({'COMPUTE_WORKER': '1'})
        await scope['_detect_cache_role'](state)
        self.assertFalse(state.compute_worker)
        self.assertTrue(state.init_cache_client)

    async def test_writer_ignores_client_flag_and_compute_disable(self):
        state, scope = role_scope({'CACHE_WRITER': '1', 'BRAIN_INIT_CACHE_CLIENT': '1',
                                   'COMPUTE_WORKER': '0'})
        self.assertTrue(await scope['_detect_cache_role'](state))
        self.assertFalse(state.init_cache_client)
        self.assertTrue(state.compute_worker)
        self.assertEqual(state.cache_role, 'writer-brain1')

    async def test_metadata_only_preload_has_no_history_or_ml_dependencies(self):
        for legacy, suffix in ((False, '_fw216rc1'), (True, '')):
            with self.subTest(legacy=legacy):
                state, scope, metadata = preload_scope(legacy)
                # Deliberately omit dataset/rates/reverse-store/ML fields: access fails.
                await scope['_preload']()
                self.assertEqual(state._cache_table, 'vlad_values_cache_svc9102' + suffix)
                self.assertEqual(state.service_url, 'http://localhost:9102')
                for loader in metadata.values():
                    loader.assert_awaited_once_with(state)

    async def test_client_lifespan_starts_no_dataset_rates_aux_or_reload_tasks(self):
        state, scope, metadata = preload_scope()
        state.dynamic_poller = object()
        state.DYNAMIC_SYNC_ENABLED = True
        state.fill_cancel = SimpleNamespace(set=Mock())
        state.runtime_coordinator = SimpleNamespace(shutdown=Mock(),drain=AsyncMock())
        for name in ('engine_vlad', 'engine_brain', 'engine_super', 'engine_cache'):
            setattr(state, name, SimpleNamespace(dispose=AsyncMock()))
        scope.update(s=state, custom_snapshot=object(),
                     _explanations=SimpleNamespace(start=Mock(), close=AsyncMock()),
                     asyncio=SimpleNamespace(create_task=forbidden),
                     _bg_reload=forbidden, _bg_dynamic_dataset=forbidden,
                     _bg_dynamic_rates=forbidden, _bg_dynamic_aux=forbidden,
                     _write_capacity_file=Mock(), _remove_capacity_file=AsyncMock(),drain_singleflight=AsyncMock(),
                     _BATCH_MODEL_EXECUTOR=SimpleNamespace(shutdown=Mock()))
        scope = actual(['lifespan'], **scope)
        async with asynccontextmanager(scope['lifespan'])(object()):
            self.assertTrue(state.init_cache_client)
            for loader in metadata.values():
                loader.assert_awaited_once_with(state)
        state.fill_cancel.set.assert_called_once_with()
        state.runtime_coordinator.shutdown.assert_called_once_with()
        state.runtime_coordinator.drain.assert_awaited_once_with()
        scope['drain_singleflight'].assert_awaited_once_with()

    async def test_proxy_full_response_preserves_empty_payload_and_details(self):
        data = dict(status='ok', payLoad={}, details={'text': 'B1 canonical'}, extra=17)
        state, scope, get, response = proxy_scope(data)
        result = await scope['_proxy_values_to_brain1'](state, **ARGS, include_response=True)
        self.assertIs(result, data)
        self.assertEqual(state.runtime_coordinator.calls, 1)
        response.raise_for_status.assert_called_once_with()
        get.assert_called_once_with('http://B1:9102/values', params={
            'pair': 7, 'day': 1, 'date': ARGS['date'], 'type': 0, 'var': 1,
            'param': '1', '_cache_hop': 1}, timeout=(5.0, 480.0), headers={'X-Brain-Timeout':'479.750'})

    async def test_proxy_default_api_still_returns_only_payload(self):
        for payload in ({}, {'value': 1.25}):
            with self.subTest(payload=payload):
                data = dict(status='ok', payLoad=payload, details='not part of payload')
                state, scope, _, _ = proxy_scope(data)
                self.assertIs(await scope['_proxy_values_to_brain1'](state, **ARGS), payload)

    async def test_proxy_failure_does_not_invent_success_or_empty_values(self):
        for data in ({'status': 'ok'}, {'status': 'error', 'error': 'B1 not ready'}, []):
            with self.subTest(data=data):
                state, scope, _, _ = proxy_scope(data)
                with self.assertRaises(RuntimeError):
                    await scope['_proxy_values_to_brain1'](state, **ARGS, include_response=True)

    async def test_upstream_blank_error_retains_explicit_failure(self):
        state,scope,_,_=proxy_scope({'status':'error','error':''})
        with self.assertRaisesRegex(RuntimeError,'^CACHE_UPSTREAM_ERROR_WITHOUT_MESSAGE$'):
            await scope['_proxy_values_to_brain1'](state,**ARGS)

    async def test_h1_d1_values_proxy_precedes_local_cutoff_revision_and_model(self):
        for day in (0, 1):
            with self.subTest(day=day):
                data = dict(status='ok', payLoad={}, details={'origin': 'B1', 'day': day})
                state, scope, get, _ = proxy_scope(data)
                state.TYPES_RANGE = [0]
                state.VAR_RANGE = [1]
                state.compute_worker = False
                state.init_cache_client = True
                state.NODE_NAME = 'child'
                scope.update(s=state, Query=lambda default, **kw: default,
                             _parse_date=forbidden, _cache_cutoff_dt=forbidden,
                             _cached_snapshot_values=forbidden, _call_model=forbidden,
                             _build_narrative=forbidden, _snapshot_params_hash=forbidden,
                             _run_live_singleflight=forbidden,
                             send_error_trace=Mock(side_effect=forbidden),
                             err_response=lambda error: {'status': 'error', 'error': error})
                scope = actual(['ep_values'], **scope)
                result = await scope['ep_values'](pair=7, day=day, date=ARGS['date'],
                                                  type=0, var=1, param='1', _cache_hop=0)
                self.assertIs(result, data)
                self.assertEqual(get.call_args.kwargs['params']['day'], day)

    async def test_early_proxy_preserves_loop_and_parameter_guards(self):
        state, scope, get, _ = proxy_scope({'status': 'ok', 'payLoad': {}})
        state.TYPES_RANGE = [0]
        state.VAR_RANGE = [1]
        state.compute_worker = False
        state.init_cache_client = True
        scope.update(s=state, Query=lambda default, **kw: default,
                     err_response=lambda error: {'status': 'error', 'error': error})
        scope = actual(['ep_values'], **scope)
        for calc_type, calc_var, hop in ((2, 1, 0), (0, 2, 0), (0, 1, 1)):
            result = await scope['ep_values'](pair=7, day=1, date=ARGS['date'],
                                              type=calc_type, var=calc_var, param='1',
                                              _cache_hop=hop)
            self.assertEqual(result['status'], 'error')
        get.assert_not_called()


if __name__ == '__main__':
    unittest.main()
