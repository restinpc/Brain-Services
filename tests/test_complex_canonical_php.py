import ast
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch
import httpx
import os

ROOT=Path(__file__).resolve().parents[1]
class CanonicalPhpTest(unittest.IsolatedAsyncioTestCase):
    def scope(self):
        tree=ast.parse((ROOT/'Complex_service/server.py').read_text())
        names=('_fetch_one_monolith_values','_extract_result_dict','_as_float')
        nodes=[n for n in tree.body if isinstance(n,(ast.FunctionDef,ast.AsyncFunctionDef)) and n.name in names]
        ns=dict(httpx=httpx,os=os,engine_super=SimpleNamespace(url=SimpleNamespace(host='canonical-b1')),
                MONOLITH_CACHE_SCRIPT='neuronet_cache.php',MONOLITH_SECRET='test-only',
                HTTP_TIMEOUT=httpx.Timeout(5),_resolve_rate_id=AsyncMock(return_value=789))
        exec(compile(ast.Module(body=nodes,type_ignores=[]),'canonical-php','exec'),ns)
        return ns
    async def test_posts_to_b1_and_preserves_weighted_keys(self):
        ns=self.scope()
        response=httpx.Response(200,json={'status':'ok','payLoad':{'7':2.5}},
                                request=httpx.Request('POST','http://canonical-b1/neuronet_cache.php'))
        client=SimpleNamespace(post=AsyncMock(return_value=response))
        result=await ns['_fetch_one_monolith_values'](client,11,1,0,'2025-03-03 00:00:00',{'signal_id':3477,'k':0.4})
        self.assertEqual(result,{'11_3477_7':1.0})
        args=client.post.call_args
        self.assertEqual(args.args,('http://canonical-b1/neuronet_cache.php',))
        self.assertEqual(args.kwargs['data']['rate_id'],789)
        self.assertEqual(args.kwargs['data']['signal_id'],3477)
        self.assertNotIn('secret=',args.args[0])
    async def test_canonical_failure_does_not_use_local_signal(self):
        ns=self.scope()
        response=httpx.Response(503,request=httpx.Request('POST','http://canonical-b1/neuronet_cache.php'))
        client=SimpleNamespace(post=AsyncMock(return_value=response))
        with self.assertRaises(httpx.HTTPStatusError):
            await ns['_fetch_one_monolith_values'](client,11,1,0,'2025-03-03 00:00:00',{'signal_id':3477,'k':0.4})
    async def test_explicit_canonical_url_supports_unix_database_transport(self):
        ns=self.scope()
        ns['engine_super'].url.host=None
        response=httpx.Response(200,json={'status':'ok','payLoad':{'7':2.5}},
                                request=httpx.Request('POST','http://127.0.0.1:18985/neuronet_cache.php'))
        client=SimpleNamespace(post=AsyncMock(return_value=response))
        with patch.dict(os.environ, {'MONOLITH_CANONICAL_URL':'http://127.0.0.1:18985/'}):
            actual=await ns['_fetch_one_monolith_values'](client,11,1,0,'2025-03-03 00:00:00',{'signal_id':3477,'k':0.4})
        self.assertEqual(actual,{'11_3477_7':1.0})
        self.assertEqual(client.post.call_args.args,('http://127.0.0.1:18985/neuronet_cache.php',))
    async def test_missing_canonical_signal_is_a_real_error(self):
        ns=self.scope()
        response=httpx.Response(200,json={'status':'error','error':'Signal not found'},
                                request=httpx.Request('POST','http://canonical-b1/neuronet_cache.php'))
        client=SimpleNamespace(post=AsyncMock(return_value=response))
        with self.assertRaisesRegex(ValueError,'Signal not found'):
            await ns['_fetch_one_monolith_values'](client,11,1,0,'2025-03-03 00:00:00',{'signal_id':3477,'k':0.4})
    def test_all_signal_and_rate_reads_use_canonical_connection(self):
        # Numeric IDs may now belong to ordinary services after fixture retirement.
        names=['Complex_service/server.py']+[str(p.relative_to(ROOT)) for p in ROOT.glob('[0-9]*/server.py') if '__canonical_php_cache_v1' in p.read_text()]
        for name in names:
            source=(ROOT/name).read_text()
            self.assertEqual(source.count('async with engine_super.connect() as conn:'),7,name)
            self.assertNotIn('async with engine_brain.connect()',source,name)
            self.assertIn('"__canonical_php_cache_v1": True',source,name)
if __name__=='__main__':unittest.main()
