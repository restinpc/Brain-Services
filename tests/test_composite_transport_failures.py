"""Actual composite functions, real loopback sockets; no DB/production imports."""
import ast
import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

import httpx

ROOT = Path(__file__).resolve().parents[1]
MODELS = ('Complex_service', '104', '105', '106')


def scope(model):
    tree = ast.parse((ROOT / model / 'server.py').read_text(encoding='utf-8'))
    names = {'_compute_composite', '_fetch_one_child_values',
             '_fetch_one_microservice_values', '_extract_result_dict', '_as_float',
             'get_values'}
    nodes = [n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
             and n.name in names]
    for node in nodes:
        node.decorator_list = []
    life = next(n for n in tree.body if isinstance(n, ast.AsyncFunctionDef)
                and n.name == 'lifespan')
    assignment = next(n for n in life.body if isinstance(n, ast.Assign)
                      and ast.unparse(n.targets[0]) == 'app.state.http_client')
    app = SimpleNamespace(state=SimpleNamespace())
    ns = dict(asyncio=asyncio, httpx=httpx, json=json, app=app,
              Query=lambda value: value, HTTP_TIMEOUT=httpx.Timeout(2),
              NODE_NAME='isolated-composite', PORT=9999,
              engine_super=SimpleNamespace(url=SimpleNamespace(host='127.0.0.1')),
              send_error_trace=Mock(), err_response=lambda e: {'status': 'error', 'error': e})
    # Models105/106 deliberately have isolated SQL-cache namespaces. Preserve
    # their exact constants when loading endpoint functions without startup.
    constants = [n for n in tree.body if isinstance(n, ast.Assign)
                 and len(n.targets) == 1 and isinstance(n.targets[0], ast.Name)
                 and n.targets[0].id in ('PORT', 'SERVICE_CACHE_TABLE')]
    exec(compile(ast.Module(body=constants, type_ignores=[]), model, 'exec'), ns)
    exec(compile(ast.Module(body=nodes, type_ignores=[]), model, 'exec'), ns)
    exec(compile(ast.Module(body=[assignment], type_ignores=[]), model, 'exec'), ns)
    return ns, app.state.http_client


class CompositeTransportFailures(unittest.IsolatedAsyncioTestCase):
    async def start_backend(self, drop_reused=False, hold=False):
        state = SimpleNamespace(connections=0, requests=0, executions=0,
                                entered=asyncio.Event(), closed=asyncio.Event())

        async def handler(reader, writer):
            state.connections += 1
            seen = 0
            try:
                while True:
                    try:
                        await reader.readuntil(b'\r\n\r\n')
                    except (asyncio.IncompleteReadError, ConnectionError):
                        break
                    seen += 1
                    state.requests += 1
                    state.entered.set()
                    if hold:
                        await reader.read()
                        break
                    if drop_reused and seen > 1:
                        break  # Ambiguous response loss: must never be retried.
                    state.executions += 1
                    body = b'{"status":"ok","payLoad":{"x":2.5}}'
                    writer.write(b'HTTP/1.1 200 OK\r\nContent-Length: ' +
                                 str(len(body)).encode() + b'\r\n\r\n' + body)
                    await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()
                state.closed.set()

        server = await asyncio.start_server(handler, '127.0.0.1', 0)
        self.addAsyncCleanup(server.wait_closed)
        self.addCleanup(server.close)
        return 'http://127.0.0.1:' + str(server.sockets[0].getsockname()[1]), state

    async def test_old_pool_reproduces_ambiguous_disconnect_without_replay(self):
        url, state = await self.start_backend(drop_reused=True)
        async with httpx.AsyncClient(timeout=2, trust_env=False) as client:
            await client.get(url + '/values?key=first')
            with self.assertRaises(httpx.RemoteProtocolError):
                await client.get(url + '/values?key=second')
        self.assertEqual((state.connections, state.requests, state.executions), (1, 2, 1))

    async def test_actual_clients_do_not_reuse_response_lost_socket(self):
        for model in MODELS:
            with self.subTest(model=model):
                ns, client = scope(model)
                url, state = await self.start_backend(drop_reused=True)
                async with client:
                    for key in ('first', 'second'):
                        response = await client.get(url + '/values?key=' + key)
                        self.assertEqual(response.json()['payLoad'], {'x': 2.5})
                self.assertEqual((state.connections, state.requests, state.executions), (2, 2, 2))

    async def test_cancellation_closes_actual_upstream_socket(self):
        for model in MODELS:
            with self.subTest(model=model):
                ns, client = scope(model)
                url, state = await self.start_backend(hold=True)
                async with client:
                    task = asyncio.create_task(client.get(url + '/values'))
                    await asyncio.wait_for(state.entered.wait(), 2)
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
                    await asyncio.wait_for(state.closed.wait(), 2)
                self.assertEqual(state.requests, 1)

    async def test_child_failure_preserves_cause_and_never_returns_partial_values(self):
        for model in MODELS:
            with self.subTest(model=model):
                ns, client = scope(model)
                await client.aclose()
                fault = httpx.RemoteProtocolError('private-upstream-query')
                ns['_fetch_one_child_values'] = AsyncMock(side_effect=[{'86_x': 1.0}, fault])
                state = SimpleNamespace(child_urls={86: 'a', 95: 'b'})
                with self.assertRaisesRegex(RuntimeError, 'model=95 cause=RemoteProtocolError') as cm:
                    await ns['_compute_composite'](None, 4, 0, '2025-01-01', {'86': {}, '95': {}}, state)
                self.assertIs(cm.exception.__cause__, fault)
                self.assertNotIn('private-upstream-query', str(cm.exception))
                self.assertEqual(ns['_fetch_one_child_values'].await_count, 2)

    async def test_child_cancel_is_cancel_not_a_partial_payload(self):
        for model in MODELS:
            with self.subTest(model=model):
                ns, client = scope(model)
                await client.aclose()
                ns['_fetch_one_child_values'] = AsyncMock(side_effect=asyncio.CancelledError())
                state = SimpleNamespace(child_urls={95: 'b'})
                with self.assertRaises(asyncio.CancelledError):
                    await ns['_compute_composite'](None, 4, 0, '2025-01-01', {'95': {}}, state)

    async def test_proxy_returns_specific_failure_without_retry_or_local_compute(self):
        for model in MODELS:
            with self.subTest(model=model):
                ns, client = scope(model)
                await client.aclose()
                app = ns['app']
                app.state.init_cache_client = True
                fault = httpx.RemoteProtocolError('private-query')
                app.state.http_client = SimpleNamespace(get=AsyncMock(side_effect=fault))
                ns['cached_values'] = AsyncMock(side_effect=AssertionError('local compute'))
                result = await ns['get_values'](4, 0, '2025-01-01', '{}')
                self.assertEqual(result, {'status': 'error', 'error':
                    'COMPOSITE_UPSTREAM_REQUEST_FAILED cause=RemoteProtocolError'})
                self.assertEqual(app.state.http_client.get.await_count, 1)
                ns['cached_values'].assert_not_awaited()
                self.assertIs(ns['send_error_trace'].call_args.args[0].__cause__, fault)

    async def test_success_arithmetic_and_key_order_unchanged(self):
        for model in MODELS:
            with self.subTest(model=model):
                ns, client = scope(model)
                await client.aclose()
                response = httpx.Response(200, json={'status': 'ok', 'payLoad': {'z': -1.234567890123, 'x': 2.5}},
                                          request=httpx.Request('GET', 'http://isolated/values'))
                fake = SimpleNamespace(get=AsyncMock(return_value=response))
                result = await ns['_fetch_one_microservice_values'](fake, 95, 'http://isolated', 4, 0,
                    '2025-01-01', {'type': 2, 'k': 0.3})
                expected = {'95_z': round(-1.234567890123 * 0.3, 6), '95_x': round(2.5 * 0.3, 6)}
                self.assertEqual(list(result), list(expected))
                self.assertEqual([x.hex() for x in result.values()], [x.hex() for x in expected.values()])

    async def test_real_cache_singleflight_failure_never_publishes_partial_result(self):
        import cache_helper
        for model in MODELS:
            with self.subTest(model=model):
                ns, client = scope(model)
                await client.aclose()
                state = ns['app'].state
                state.init_cache_client = False
                state.service_url = 'http://isolated/' + model
                state.child_urls = {86: 'a', 95: 'b'}
                state.child_backends = {86: 'microservice', 95: 'microservice'}
                ns['engine_cache'] = object()
                ns['cached_values'] = cache_helper.cached_values
                gate = asyncio.Event()
                calls = []

                async def child(client, mid, *args):
                    calls.append(mid)
                    await gate.wait()
                    if mid == 95:
                        raise httpx.RemoteProtocolError('lost response')
                    return {'86_x': 1.0}

                ns['_fetch_one_child_values'] = child
                with patch.object(cache_helper, '_cache_get', AsyncMock(return_value=None)), \
                     patch.object(cache_helper, '_cache_set', AsyncMock()) as publish:
                    tasks = [asyncio.create_task(ns['get_values'](4, 0, '2025-01-01',
                             '{"86":{"k":0.5},"95":{"k":0.5}}')) for _ in range(2)]
                    for _ in range(30):
                        if len(calls) == 2:
                            break
                        await asyncio.sleep(.002)
                    gate.set()
                    results = await asyncio.gather(*tasks)
                    self.assertTrue(all(r['status'] == 'error' for r in results))
                    self.assertTrue(all('model=95' in r['error'] for r in results))
                    publish.assert_not_awaited()
                    self.assertEqual(calls, [86, 95])

    async def test_real_cache_singleflight_success_publishes_once(self):
        import cache_helper
        ns, client = scope('104')
        await client.aclose()
        state = ns['app'].state
        state.init_cache_client = False
        state.service_url = 'http://isolated/once'
        state.child_urls = {86: 'a', 95: 'b'}
        state.child_backends = {86: 'microservice', 95: 'microservice'}
        ns['engine_cache'] = object()
        ns['cached_values'] = cache_helper.cached_values

        async def child(client, mid, *args):
            await asyncio.sleep(.01)
            return {str(mid) + '_x': -0.125 if mid == 86 else 1.5}

        ns['_fetch_one_child_values'] = AsyncMock(side_effect=child)
        with patch.object(cache_helper, '_cache_get', AsyncMock(return_value=None)), \
             patch.object(cache_helper, '_cache_set', AsyncMock()) as publish:
            results = await asyncio.gather(*[ns['get_values'](4, 0, '2025-01-01',
                      '{"86":{"k":0.5},"95":{"k":0.5}}') for _ in range(9)])
            self.assertTrue(all(r['status'] == 'ok' for r in results))
            self.assertTrue(all(r['payLoad'] == {'86_x': -.125, '95_x': 1.5} for r in results))
            self.assertEqual(ns['_fetch_one_child_values'].await_count, 2)
            self.assertEqual(publish.await_count, 1)

    async def test_disconnected_waiter_rejoins_shared_compute_without_replay(self):
        import cache_helper
        ns, client = scope('104')
        await client.aclose()
        state = ns['app'].state
        state.init_cache_client = False
        state.service_url = 'http://isolated/rejoin'
        state.child_urls = {95: 'b'}
        state.child_backends = {95: 'microservice'}
        ns['engine_cache'] = object()
        ns['cached_values'] = cache_helper.cached_values
        gate, entered = asyncio.Event(), asyncio.Event()

        async def child(*args):
            entered.set()
            await gate.wait()
            return {'95_x': .125}

        ns['_fetch_one_child_values'] = AsyncMock(side_effect=child)
        with patch.object(cache_helper, '_cache_get', AsyncMock(return_value=None)), \
             patch.object(cache_helper, '_cache_set', AsyncMock()) as publish:
            first = asyncio.create_task(ns['get_values'](4, 0, '2025-01-01', '{"95":{"k":0.5}}'))
            await asyncio.wait_for(entered.wait(), 2)
            first.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await first
            second = asyncio.create_task(ns['get_values'](4, 0, '2025-01-01', '{"95":{"k":0.5}}'))
            await asyncio.sleep(.01)
            gate.set()
            result = await asyncio.wait_for(second, 2)
            self.assertEqual(result['payLoad'], {'95_x': .125})
            self.assertEqual(ns['_fetch_one_child_values'].await_count, 1)
            self.assertEqual(publish.await_count, 1)


if __name__ == '__main__':
    unittest.main(verbosity=2)
