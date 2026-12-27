"""Exercise the actual four server definitions without their service startup."""
import ast
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch
import httpx

ROOT = Path(__file__).resolve().parents[1]


class SecretConfigurationTest(unittest.IsolatedAsyncioTestCase):
    def scope(self, directory, environment):
        tree = ast.parse((ROOT / directory / 'server.py').read_text(encoding='utf-8'))
        names = {'_fetch_one_monolith_values', '_extract_result_dict', '_as_float'}
        nodes = [node for node in tree.body if
                 isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in names
                 or isinstance(node, ast.Assign) and any(
                     isinstance(target, ast.Name) and target.id == 'MONOLITH_SECRET'
                     for target in node.targets)]
        scope = dict(os=os, httpx=httpx, MONOLITH_CACHE_SCRIPT='neuronet_cache.php',
                     engine_super=SimpleNamespace(url=SimpleNamespace(host='127.0.0.1')),
                     HTTP_TIMEOUT=httpx.Timeout(5), _resolve_rate_id=AsyncMock(return_value=114000))
        with patch.dict(os.environ, environment, clear=True):
            exec(compile(ast.Module(body=nodes, type_ignores=[]), directory, 'exec'), scope)
        return scope

    async def test_unconfigured_and_explicit_blank_fail_before_io(self):
        for directory in ['104', '105', '106', 'Complex_service']:
            for environment in [{}, {'MONOLITH_SECRET': '', 'BRAIN_SERVICE_SECRET': 'test-only'}]:
                with self.subTest(directory=directory, environment_keys=list(environment)):
                    scope = self.scope(directory, environment)
                    client = SimpleNamespace(post=AsyncMock())
                    with self.assertRaisesRegex(RuntimeError, '^MONOLITH_SECRET_NOT_CONFIGURED$'):
                        await scope['_fetch_one_monolith_values'](
                            client, 80, 1, 0, '2025-08-29 12:00:00', {'signal_id': 1, 'k': .5})
                    scope['_resolve_rate_id'].assert_not_awaited()
                    client.post.assert_not_awaited()

    async def test_configured_key_keeps_wire_values_and_precedence(self):
        for directory in ['104', '105', '106', 'Complex_service']:
            for environment, expected in [({'BRAIN_SERVICE_SECRET': 'test-env'}, 'test-env'),
                    ({'BRAIN_SERVICE_SECRET': 'test-env', 'MONOLITH_SECRET': 'test-override'}, 'test-override')]:
                with self.subTest(directory=directory, environment_keys=list(environment)):
                    scope = self.scope(directory, environment)
                    response = httpx.Response(200, json={'status': 'ok', 'payLoad': {'7': 2.5}},
                                              request=httpx.Request('POST', 'http://127.0.0.1/neuronet_cache.php'))
                    client = SimpleNamespace(post=AsyncMock(return_value=response))
                    actual = await scope['_fetch_one_monolith_values'](
                        client, 80, 1, 0, '2025-08-29 12:00:00', {'signal_id': 1, 'k': .5})
                    self.assertEqual(actual, {'80_1_7': 1.25})
                    self.assertEqual(client.post.call_args.kwargs['data']['secret'], expected)


if __name__ == '__main__':
    unittest.main()
