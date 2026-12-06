"""Model34 must use the same canonical history as its context generator."""
import ast
import asyncio
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]

class Cursor:
    def fetchone(self): return [7]

class Connection:
    def __init__(self, missing=False): self.missing=missing; self.queries=[]
    async def __aenter__(self): return self
    async def __aexit__(self, *args): pass
    async def execute(self, query, *args):
        query=str(query); self.queries.append(query)
        if 'FROM `market_history`' in query or (self.missing and 'vlad_market_history' in query):
            raise RuntimeError('fixture missing history table')
        return Cursor()
    def connect(self): return self

class Model34HistoryTests(unittest.TestCase):
    def metadata(self, missing=False):
        tree=ast.parse((ROOT/'34'/'server.py').read_text(encoding='utf-8-sig'))
        fn=next(n for n in tree.body if isinstance(n,ast.AsyncFunctionDef) and n.name=='get_metadata')
        fn.decorator_list=[]
        db=Connection(missing)
        scope=dict(engine_vlad=db,engine_brain=db,text=lambda x:x,SERVICE_ID=34,MODE='test',NODE_NAME='fixture',GLOBAL_CTX_INDEX={},GLOBAL_WEIGHT_CODES=[],GLOBAL_MKT_BY_INSTR={},LAST_RELOAD_TIME=None)
        exec(compile(ast.Module(body=[fn],type_ignores=[]),'<actual Model34 metadata>','exec'),scope)
        return asyncio.run(scope['get_metadata']()),db.queries

    def test_existing_canonical_history_is_ready(self):
        body,queries=self.metadata()
        self.assertEqual(body['status'],'ok',body)
        self.assertIn('SELECT 1 FROM `vlad_market_history` LIMIT 1',queries)

    def test_missing_canonical_history_remains_visible(self):
        body,_=self.metadata(missing=True)
        self.assertEqual(body['status'],'error')
        self.assertIn('missing history table',body['error'])

if __name__=='__main__': unittest.main()
