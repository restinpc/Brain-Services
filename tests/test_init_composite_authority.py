"""Composite loaded-role and central publication contracts, without importing service config."""
import ast
import httpx
import asyncio
import copy
from contextlib import asynccontextmanager
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock


SOURCE = Path(__file__).resolve().parents[1] / 'Complex_service/server.py'
TREE = ast.parse(SOURCE.read_text(encoding='utf-8'))


def actual(names, **scope):
    nodes = []
    for name in names:
        node = copy.deepcopy(next(n for n in TREE.body
                                 if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name == name))
        node.decorator_list = []
        nodes.append(node)
    exec(compile(ast.fix_missing_locations(ast.Module(body=[ast.ImportFrom(module='__future__',
         names=[ast.alias(name='annotations')], level=0), *nodes], type_ignores=[])),
         str(SOURCE), 'exec'), scope)
    return scope


class Result:
    def __init__(self, value):
        self.value = value

    def fetchall(self):
        return self.value

    def fetchone(self):
        return self.value

    def scalar_one(self):
        return self.value


class Engine:
    def __init__(self, server_id=1, master=False):
        self.server_id = server_id
        self.master = master
        self.calls = []
        self.url = SimpleNamespace(host='B1')
        self.dispose = AsyncMock()

    @asynccontextmanager
    async def connect(self):
        if self.master:
            raise AssertionError('MASTER is not the local cache database')
        yield self

    async def execute(self, query, params=None):
        query = str(query)
        self.calls.append(query)
        if query == 'SELECT @@server_id':
            return Result(self.server_id)
        if 'SELECT id, url FROM brain_service' in query:
            return Result([(17, 'http://localhost:8917')])
        if query.startswith('DESCRIBE '):
            return Result([('type',), ('var',)])
        if 'SELECT id, static FROM brain_models' in query:
            return Result([(17, False)])
        if 'SELECT url FROM brain_service' in query:
            return Result(('http://localhost:9102',))
        raise AssertionError('Unexpected source/history query: ' + query)


def fixture(child=True, flag=True):
    app = SimpleNamespace(state=SimpleNamespace())
    client = SimpleNamespace(aclose=AsyncMock(), get=AsyncMock())
    scope = actual(['lifespan', 'get_values', 'get_weights', 'new_weights'],
        app=app, asyncio=asyncio, json=json, Query=lambda *a, **k: None,
        os=SimpleNamespace(getenv=lambda key: '1' if flag else None),
        httpx=SimpleNamespace(AsyncClient=lambda **k: client, Limits=httpx.Limits), HTTP_TIMEOUT=30,
        engine_vlad=Engine(2 if child else 1), engine_cache=Engine(1),
        engine_super=Engine(1), engine_brain=Engine(master=True), text=lambda sql: sql,
        CHILD_MODEL_IDS=[17], CHILD_MODEL_BACKENDS={}, SERVICE_ID=9102, PORT=9102,
        _normalize_backend=lambda value: value,
        _fetch_weights_for_child=AsyncMock(return_value=['w1']),
        _fetch_all_weights=AsyncMock(side_effect=AssertionError('local weight calculation')),
        _compute_composite=AsyncMock(side_effect=AssertionError('local model calculation')),
        resolve_workers=AsyncMock(return_value=1), schedule_service_capacity=Mock(return_value=object()),
        stop_service_capacity=AsyncMock(),
        ensure_cache_table=AsyncMock(), cached_values=AsyncMock(return_value={'status': 'ok', 'payLoad': {}}),
        log=Mock(), NODE_NAME='test', send_error_trace=Mock(),
        err_response=lambda message: {'status': 'error', 'error': message})
    return scope


class CompositeAuthorityTests(unittest.IsolatedAsyncioTestCase):
    async def test_child_uses_local_db_identity_and_loads_only_metadata(self):
        s = fixture()
        async with asynccontextmanager(s['lifespan'])(s['app']):
            self.assertTrue(s['app'].state.init_cache_client)
            self.assertFalse(s['app'].state.cache_writer)
            s['_fetch_weights_for_child'].assert_not_awaited()
            s['ensure_cache_table'].assert_awaited_once_with(s['engine_vlad'])
            self.assertIsNone(s['app'].state.child_weights[17])
        s['engine_cache'].dispose.assert_awaited_once()

    async def test_b1_ignores_child_flag_and_keeps_central_publication(self):
        s = fixture(child=False)
        async with asynccontextmanager(s['lifespan'])(s['app']):
            self.assertTrue(s['app'].state.cache_writer)
            self.assertFalse(s['app'].state.init_cache_client)
            s['_fetch_weights_for_child'].assert_awaited_once()
            self.assertEqual([x.args[0] for x in s['ensure_cache_table'].await_args_list],
                             [s['engine_vlad'], s['engine_cache']])

    async def test_ordinary_child_without_init_flag_reads_canonical_owner(self):
        s = fixture(flag=False)
        async with asynccontextmanager(s['lifespan'])(s['app']):
            self.assertTrue(s['app'].state.init_cache_client)
            s['_fetch_weights_for_child'].assert_not_awaited()

    async def test_client_values_and_weight_routes_proxy_full_canonical_response(self):
        s = fixture()
        answer = {'status': 'ok', 'payLoad': {}, 'details': {'revision': 'B1-only'}}
        response = SimpleNamespace(raise_for_status=Mock(), json=lambda: answer)
        async with asynccontextmanager(s['lifespan'])(s['app']):
            s['app'].state.http_client.get.return_value = response
            for name in ('get_weights', 'new_weights', 'get_values'):
                kwargs = dict(pair=4, day=0)
                if name == 'get_values':
                    kwargs.update(date='2026-01-01 01:00:00', params='{"17":"w1"}')
                self.assertEqual(await s[name](**kwargs), answer)
                call = s['app'].state.http_client.get.await_args
                endpoint = name.removeprefix('get_')
                self.assertEqual(call.args[0], 'http://B1:9102/' + endpoint)
                self.assertEqual(call.kwargs['params'], kwargs)
            s['cached_values'].assert_not_awaited()
            s['_compute_composite'].assert_not_awaited()
            s['_fetch_all_weights'].assert_not_awaited()

    async def test_values_publisher_uses_same_super_engine_and_monolith_marker_as_init(self):
        s = fixture(child=False)
        async with asynccontextmanager(s['lifespan'])(s['app']):
            s['app'].state.child_backends[17] = 'monolith'
            result = await s['get_values'](pair=3, day=1, date='2026-01-01', params='{"17":"w1"}')
            self.assertEqual(result['status'], 'ok')
            kwargs = s['cached_values'].await_args.kwargs
            self.assertIs(kwargs['engine_vlad'], s['engine_cache'])
            self.assertIsNot(kwargs['engine_vlad'], s['engine_vlad'])
            self.assertEqual(kwargs['extra_params'], {'17': 'w1', '__canonical_php_cache_v1': True})


if __name__ == '__main__':
    unittest.main()
