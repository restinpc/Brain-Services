"""Model34 must use the same canonical history as its context generator."""
import ast
import asyncio
from pathlib import Path
import unittest
from types import SimpleNamespace
from test_legacy_runtime_admission import framework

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
        functions=[n for n in tree.body if isinstance(n,ast.AsyncFunctionDef) and n.name in ('get_metadata','_get_metadata_unlocked')]
        for fn in functions: fn.decorator_list=[]
        db=Connection(missing)
        scope=dict(engine_vlad=db,engine_brain=db,text=lambda x:x,SERVICE_ID=34,MODE='test',NODE_NAME='fixture',GLOBAL_CTX_INDEX={},GLOBAL_WEIGHT_CODES=[],GLOBAL_MKT_BY_INSTR={},LAST_RELOAD_TIME=None)
        scope['_STATE_GATE']=framework()['_AsyncRWGate']()
        scope.update(os=SimpleNamespace(getpid=lambda:123), _CAPACITY_TASK=None,
                     service_capacity_ready=lambda task:True, cache_storage_status=lambda:{},
                     singleflight_status=lambda:{}, _RUNTIME=SimpleNamespace(snapshot=lambda:{}))
        exec(compile(ast.Module(body=functions,type_ignores=[]),'<actual Model34 metadata>','exec'),scope)
        return asyncio.run(scope['get_metadata']()),db.queries

    def test_existing_canonical_history_is_ready(self):
        body,queries=self.metadata()
        self.assertEqual(body['status'],'ok',body)
        self.assertIn('SELECT 1 FROM `vlad_market_history` LIMIT 1',queries)

    def test_missing_canonical_history_remains_visible(self):
        body,_=self.metadata(missing=True)
        self.assertEqual(body['status'],'error')
        self.assertIn('missing history table',body['error'])



class Model34ContextSchemaTests(unittest.TestCase):
    def test_preload_reads_canonical_context_columns(self):
        tree=ast.parse((ROOT/'34'/'server.py').read_text(encoding='utf-8-sig'))
        functions=[n for n in tree.body if isinstance(n,ast.AsyncFunctionDef) and n.name in ('preload_all_data','_preload_all_data_unlocked')]
        row=dict(instrument='EURUSD',rate_change_dir='UP',trend_dir='ABOVE',momentum_dir='UP',vol_zone='HIGH',bb_zone='MID',occurrence_count=7)
        class Rows:
            def __init__(self, rows): self.rows=rows
            def fetchall(self): return self.rows
            def mappings(self): return self
            def all(self): return self.rows
        class DB(Connection):
            async def execute(self, query, *args):
                query=str(query)
                if 'FROM vlad_market_tech_context_idx' in query:
                    if 'SELECT weight_code' in query: raise RuntimeError('Unknown column weight_code')
                    return Rows([row])
                return Rows([])
        async def service_url(*args): return 'http://fixture'
        async def ensure(*args): pass
        from collections import defaultdict
        from datetime import datetime
        scope=dict(engine_vlad=DB(),engine_brain=DB(),engine_super=DB(),text=lambda x:x,
                   SERVICE_ID=34,NODE_NAME='fixture',log=lambda *a,**kw:None,datetime=datetime,
                   INSTRUMENT_COLUMNS={},load_service_url=service_url,ensure_cache_table=ensure,
                   GLOBAL_WEIGHT_CODES=[],_MKT_SORTED_DATES=[],GLOBAL_MKT_OBS_DTS=defaultdict(set))
        for name in ['GLOBAL_MKT_BY_INSTR','GLOBAL_MKT_CONTEXT','GLOBAL_MKT_CTX_HIST','GLOBAL_CTX_INDEX',
                     'GLOBAL_RATES','GLOBAL_EXTREMUMS','GLOBAL_CANDLE_RANGES','GLOBAL_AVG_RANGE','GLOBAL_LAST_CANDLES','NP_RATES']:
            scope[name]={}
        scope['_STATE_GATE']=framework()['_AsyncRWGate']()
        scope.update(os=SimpleNamespace(getpid=lambda:123), _CAPACITY_TASK=None,
                     service_capacity_ready=lambda task:True, cache_storage_status=lambda:{},
                     singleflight_status=lambda:{}, _RUNTIME=SimpleNamespace(snapshot=lambda:{}))
        exec(compile(ast.Module(body=functions,type_ignores=[]),'<actual Model34 preload>','exec'),scope)
        asyncio.run(scope['preload_all_data']())
        self.assertEqual(scope['GLOBAL_CTX_INDEX'],{('EURUSD','UP','ABOVE','UP','HIGH','MID'):{'occurrence_count':7}})

if __name__=='__main__': unittest.main()
