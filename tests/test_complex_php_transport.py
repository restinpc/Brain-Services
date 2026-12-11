import ast
import asyncio
import json
import os
from pathlib import Path
import shlex
import signal
import tempfile
import time
import unittest
from urllib.parse import urlencode

ROOT=Path(__file__).resolve().parents[1]
class TransportTest(unittest.IsolatedAsyncioTestCase):
    def scope(self, wrapper, timeout=2):
        tree=ast.parse((ROOT/'Complex_service/server.py').read_text())
        nodes=[n for n in tree.body if isinstance(n,(ast.FunctionDef,ast.AsyncFunctionDef)) and n.name in ('_build_monolith_cache_request','_run_monolith_cache_php')]
        ns=dict(asyncio=asyncio,json=json,os=os,signal=signal,urlencode=urlencode,
                MONOLITH_PHP_SH=str(wrapper),MONOLITH_CACHE_SCRIPT='neuronet_cache.php',MONOLITH_TIMEOUT_SECONDS=timeout)
        exec(compile(ast.Module(body=nodes,type_ignores=[]),'mixed-php-transport','exec'),ns)
        return ns['_run_monolith_cache_php']
    async def test_debug_json_is_not_endpoint_response(self):
        with tempfile.TemporaryDirectory() as td:
            script=Path(td)/'php.sh'
            script.write_text("printf '%s\\n' 'debug {\"node\":\"B1\"}' '{\"status\":\"ok\",\"payLoad\":{\"7\":1.25}}' 'after-debug'\n")
            result=await self.scope(script)({'secret':'transport-test'},11)
            self.assertEqual(result,{'status':'ok','payLoad':{'7':1.25}})
    async def test_error_envelope_is_preserved(self):
        with tempfile.TemporaryDirectory() as td:
            script=Path(td)/'php.sh';script.write_text("printf '%s' '{\"status\":\"error\",\"error\":\"source unavailable\"}'\n")
            result=await self.scope(script)({},11)
            self.assertEqual(result['status'],'error')
    async def test_timeout_reaps_owned_descendant_group(self):
        with tempfile.TemporaryDirectory() as td:
            script=Path(td)/'php.sh';pidfile=Path(td)/'child.pid'
            script.write_text('sleep 30 &\necho $! > '+shlex.quote(str(pidfile))+'\nwait\n')
            before=time.monotonic()
            with self.assertRaises(TimeoutError):await self.scope(script,.2)({},11)
            self.assertLess(time.monotonic()-before,3)
            pid=int(pidfile.read_text());status=Path('/proc')/str(pid)/'stat'
            if status.exists():self.assertEqual(status.read_text().split(') ')[1].split()[0],'Z')
    async def test_failed_wrapper_does_not_expose_secret(self):
        with tempfile.TemporaryDirectory() as td:
            script=Path(td)/'php.sh';script.write_text('echo "$1"; exit 1\n')
            with self.assertRaises(RuntimeError) as e:await self.scope(script)({'secret':'transport-private-canary'},11)
            self.assertNotIn('transport-private-canary',str(e.exception))

if __name__=='__main__':unittest.main()

