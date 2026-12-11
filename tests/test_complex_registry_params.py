import ast
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock
from fastapi import HTTPException, Query

ROOT=Path(__file__).resolve().parents[1]
class RegistryParamsTest(unittest.IsolatedAsyncioTestCase):
    def scope(self,raw):
        tree=ast.parse((ROOT/'Complex_service/server.py').read_text())
        fn=next(n for n in tree.body if isinstance(n,ast.AsyncFunctionDef) and n.name=='get_params')
        fn.decorator_list=[]
        conn=SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(fetchone=lambda:(raw,))))
        class Context:
            async def __aenter__(self):return conn
            async def __aexit__(self,*args):pass
        ns=dict(json=json,engine_super=SimpleNamespace(connect=Context),SERVICE_ID=101,text=lambda s:s,
                HTTPException=HTTPException,Query=Query)
        exec(compile(ast.Module(body=[fn],type_ignores=[]),'registry-params','exec'),ns)
        return ns['get_params'],conn
    async def test_returns_exact_native_best_signals_combinations(self):
        combo=[{'11':{'signal_id':11718,'k':0.1},'14':{'signal_id':93,'k':0.9}}]
        fn,conn=self.scope(json.dumps({'1':{'day':{'1':combo}}}))
        self.assertEqual(await fn(1,1,1),combo)
        self.assertEqual(conn.execute.call_args.args[1],{'sid':101})
    async def test_unavailable_scope_is_empty(self):
        fn,_=self.scope('{"1":{"hour":{}}}')
        self.assertEqual(await fn(1,0,0),[])
    async def test_missing_configuration_is_not_success(self):
        fn,_=self.scope(None)
        with self.assertRaises(HTTPException) as error:await fn(1,0,1)
        self.assertEqual(error.exception.status_code,503)
    async def test_invalid_configuration_is_not_success(self):
        fn,_=self.scope('{"1":{"day":{"1":{}}}}')
        with self.assertRaises(HTTPException) as error:await fn(1,1,1)
        self.assertEqual(error.exception.status_code,503)
if __name__=='__main__':unittest.main()
