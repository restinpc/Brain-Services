"""Real shared filler + Init lifecycle + durable SQL, with isolated transport/model.

SQLite executes the cache SQL; only MySQL's INSERT IGNORE spelling is adapted.
No production connection, subprocess, training, signal or replication operation.
"""
import ast
import asyncio
import bisect
import copy
from contextlib import asynccontextmanager
from datetime import datetime,timedelta
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from fastapi import FastAPI
import httpx
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

import cache_helper
import service_init as impl


ROOT=Path(__file__).resolve().parents[1]

def nested(source,outer,name):
    tree=ast.parse(source.read_text(encoding='utf-8'))
    parent=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name==outer)
    return next(n for n in parent.body if isinstance(n,ast.AsyncFunctionDef) and n.name==name)


class Cache:
    def __init__(self,path):
        self.engine=create_async_engine('sqlite+aiosqlite:///'+str(path))
        self.reads=self.writes=0
        self.fail_writes=False
        self.reported_rowcount=None

    @asynccontextmanager
    async def connect(self):
        async with self.engine.connect() as conn:yield self.Connection(self,conn)

    @asynccontextmanager
    async def begin(self):
        async with self.engine.begin() as conn:yield self.Connection(self,conn)

    class Connection:
        def __init__(self,owner,conn):self.owner,self.conn=owner,conn
        async def execute(self,query,params=None):
            sql=str(query)
            if sql.lstrip().startswith('INSERT'):
                if self.owner.fail_writes:raise RuntimeError('injected commit failure')
                self.owner.writes+=len(params) if isinstance(params,list) else 1
            if sql.lstrip().startswith('SELECT'):self.owner.reads+=1
            # Copy benchmarks only insert into empty child stores; no duplicate
            # repair is exercised in this SQLite dialect adapter.
            sql=sql.split('ON DUPLICATE KEY UPDATE')[0]
            result=await self.conn.execute(text(sql.replace('INSERT IGNORE','INSERT OR IGNORE')),params or {})
            if sql.lstrip().startswith('INSERT') and self.owner.reported_rowcount is not None:
                return SimpleNamespace(rowcount=self.owner.reported_rowcount)
            if ' '.join(sql.split()).startswith('SELECT params_hash, date_val FROM'):
                rows=[(h,datetime.fromisoformat(d)) for h,d in result.all()]
                return SimpleNamespace(fetchall=lambda:rows)
            if sql.startswith('SELECT date_val,params_hash,result_json'):
                rows=[(datetime.fromisoformat(d),h,r) for d,h,r in result.all()]
                return SimpleNamespace(all=lambda:rows)
            return result


class Fixture:
    def __init__(self,directory,rows=4):
        self.root=Path(directory);self.db=Cache(self.root/'cache.sqlite')
        self.cfg=dict(node_index=0,run='a'*32,jobs=[11])
        self.directory=self.root/'9101'/self.cfg['run'];self.directory.mkdir(parents=True)
        dates=[datetime(2026,1,1)+timedelta(hours=h) for h in range(rows)]
        self.tasks=[dict(pair=1,day=day,date=d.isoformat(' '),type=0,var=v,param=str(v))
                    for day in (0,1) for d in dates for v in (0,1)]
        self.locators=[dict(table='cache',service_url='http://localhost:9101',
            params={k:t[k] for k in ('type','var','param')},
            params_hash=cache_helper.cache_hash({k:t[k] for k in ('type','var','param')})) for t in self.tasks]
        self.plan=dict(identity='fixed',summary={},tasks=self.tasks,cache_locators=self.locators)
        rates=[dict(date=d,open=1.,close=1.01) for d in dates]
        self.computed=[];self.prepared=[];self.fail_after_first=False;self.group_size=3
        self.state=SimpleNamespace(cache_writer=True,compute_worker=True,fill_task=None,fill_status={},
            SERVICE_ID=9101,FILL_BATCH_MODEL_SIZE=2,VAR_RANGE=[0,1],
            rates={},np_rates={},global_rates={'h':rates,'d':rates},global_rates_dates={},last_rates_refresh={},
            DATASET_SNAPSHOT_IDENTITY='strict',CACHE_LEGACY_COMPATIBLE=True,
            _ml_active_cache={},reverse_store=None,fill_cancel=asyncio.Event(),
            NODE_NAME='isolated',cache_role='writer-brain1',cache_table='cache',
            engine_cache=self.db,service_url='http://localhost:9101',USE_ML_VALUES=False,
            FILL_ML_WORKERS=1,model_needs_index=False,model_uses_rate_history=False,
            model_can_filter_dataset_by_date=True,dataset=[],batch_model_fn=self.batch_model)
        async def fast_sleep(seconds):await asyncio.sleep(0)
        codec_env={}
        codec=next(n for n in ast.parse((ROOT/'shared/brain_framework.py').read_text(encoding='utf-8')).body
                   if isinstance(n,ast.FunctionDef) and n.name=='_rj_encode')
        exec(compile(ast.Module(body=[codec],type_ignores=[]),'actual-framework-codec','exec'),codec_env)
        env=dict(_copy=copy,_framework_state=self.state,
            _parse_date=datetime.fromisoformat,_refresh_simple_rates=AsyncMock(),
            _rates_table=lambda p,d:'d' if d else 'h',_refresh_rates=AsyncMock(),
            _ordered_fill_control=lambda s:(False,None),_params_hash=cache_helper.cache_hash,
            _values_params=lambda p,s:p,datetime=datetime,_json=json,text=text,
            log=lambda *a,**k:None,asyncio=asyncio,bisect=bisect,
            _rj_encode=codec_env['_rj_encode'],
            _run_batch_model_offloop=self.run_batch,
            _try_fill_standard_fast=AsyncMock(return_value=(False,0,0,0)))
        exec(compile(ast.Module(body=[nested(ROOT/'shared/brain_framework.py','build_app','_fill_worker')],type_ignores=[]),'actual-filler','exec'),env)
        self.filler=env['_fill_worker'];self.filler_env=env
        prepare_env=dict(impl.__dict__,s=self.state,ROOT=self.root,
            model_module=SimpleNamespace(USE_EML_VALUES=True),fill_worker=self.filler,
            rates_table=lambda p,d:'d' if d else 'h',gate=None,
            atomic=self.atomic,
            asyncio=SimpleNamespace(create_task=asyncio.create_task,sleep=fast_sleep,gather=asyncio.gather))
        exec(compile(ast.Module(body=[nested(ROOT/'shared/service_init.py','install_framework','prepare_cache')],type_ignores=[]),'actual-prepare','exec'),prepare_env)
        self.prepare=prepare_env['prepare_cache']
        self.model=prepare_env['model_module']
        self.app=FastAPI()
        async def plan(cfg):return self.plan
        async def forbidden(*args):raise AssertionError('No peer, generic recompute or second readback pass is allowed')
        async def cache_read(task):return await impl.read_canonical_cache(task,self.db)
        scope=dict(impl.__dict__,atomic=self.atomic,
                   authorize=lambda *args:(self.directory,self.cfg))
        node=next(n for n in ast.parse((ROOT/'shared/service_init.py').read_text(encoding='utf-8')).body if isinstance(n,ast.FunctionDef) and n.name=='install')
        exec(compile(ast.Module(body=[node],type_ignores=[]),'actual-install','exec'),scope)
        scope['install'](self.app,9101,plan,forbidden,cache_read,forbidden,self.prepare,plan_engine=self.db)

    @staticmethod
    def atomic(path,value):path.write_text(impl.canonical(value),encoding='utf-8')

    async def initialize(self):
        async with self.db.engine.begin() as c:
            await c.execute(text('CREATE TABLE cache(service_url TEXT,pair INTEGER,day_flag INTEGER,date_val DATETIME,params_hash TEXT,params_json TEXT,result_json TEXT,UNIQUE(service_url,pair,day_flag,date_val,params_hash))'))

    async def run_batch(self,fn,**kwargs):return fn(**kwargs)

    def batch_model(self,*,dates,type,var,param,**kwargs):
        self.computed.extend((d,type,var,param) for d in dates)
        return {d:({} if d.hour==0 else {'x':d.hour+int(var)/10}) for d in dates}

    async def prewarm(self,model,state,tasks,rates_table,gate,publish):
        self.prepared.extend(tasks)
        for i in range(0,len(tasks),self.group_size):
            if self.fail_after_first and i:raise RuntimeError('injected interruption after first durable group')
            await publish(tasks[i:i+self.group_size])
        return True

    async def run(self):
        with patch.dict(sys.modules,{'brain_eml.init_batch':SimpleNamespace(prewarm=self.prewarm)}):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app),base_url='http://fixture') as client:
                response=await client.post('/brain_init/start',params={'run':self.cfg['run']})
                if response.status_code!=200:return response
                for _ in range(1000):
                    state=(await client.get('/brain_init/status',params={'run':self.cfg['run']})).json()['init']
                    if state['stage'] in ('READY','ERROR'):
                        await asyncio.sleep(.01)
                        return state
                    await asyncio.sleep(.001)
                raise AssertionError(state)


class SingleOwnerSQL(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp=tempfile.TemporaryDirectory();self.f=Fixture(self.temp.name);await self.f.initialize()
    async def asyncTearDown(self):
        await self.f.db.engine.dispose();self.temp.cleanup()

    async def test_complete_plan_is_saved_and_verified_on_b1(self):
        state=await self.f.run()
        self.assertEqual(state['stage'],'READY',state)
        self.assertEqual(self.f.app.state.init_contract,2)
        self.assertEqual(state['cache']['done'],16)
        self.assertEqual(state['cache']['publication_done'],16)
        self.assertEqual(state['cache']['verified_done'],16)
        self.assertEqual(self.f.db.writes,16)
        self.assertEqual(len(self.f.computed),16)
        self.f.filler_env['_refresh_simple_rates'].assert_not_awaited()
        self.f.filler_env['_refresh_rates'].assert_not_awaited()

    async def test_interrupt_resume_reuses_durable_rows_including_empty_payload(self):
        self.f.fail_after_first=True
        self.assertEqual((await self.f.run())['stage'],'ERROR')
        before=list(self.f.computed);self.assertEqual(len(before),3)
        self.f.fail_after_first=False
        self.assertEqual((await self.f.run())['stage'],'READY')
        self.assertEqual(len(self.f.computed),16)
        self.assertEqual(self.f.prepared[16:],self.f.tasks[3:])
        self.assertEqual(self.f.db.writes,16)

    async def test_duplicate_manifest_entries_resume_once_and_recheck_ready(self):
        # Preserve a legacy manifest with aliases even across readback pages.
        original=impl.digest(self.f.tasks)
        self.f.tasks.extend([dict(self.f.tasks[1]) for _ in range(260)])
        self.f.locators.extend([dict(self.f.locators[1]) for _ in range(260)])
        frozen=impl.digest(self.f.tasks)
        self.assertNotEqual(original,frozen)
        for rows in self.f.state.global_rates.values():rows.append(dict(rows[1]))
        self.f.fail_after_first=True
        self.assertEqual((await self.f.run())['stage'],'ERROR')
        self.assertEqual(len(self.f.computed),3)
        self.f.fail_after_first=False
        state=await self.f.run()
        self.assertEqual(state['stage'],'READY',state)
        self.assertEqual(state['cache']['publication_done'],16)
        self.assertEqual(state['cache']['publication_total'],16)
        self.assertEqual(state['cache']['done'],276)
        self.assertEqual(state['cache']['verified_done'],276)
        self.assertEqual(len(self.f.computed),16)
        self.assertEqual(self.f.db.writes,16)
        self.assertEqual(impl.digest(self.f.tasks),frozen)
        self.assertEqual(len(await impl.verified_cache_indices(self.f.db,self.f.plan)),276)
        (self.f.directory/'init.json').unlink()
        self.assertEqual((await self.f.run())['stage'],'READY')
        self.assertEqual(len(self.f.computed),16)
        self.assertEqual(self.f.db.writes,16)

    async def test_conflicting_locator_for_duplicate_task_fails_without_writes(self):
        self.f.tasks.append(dict(self.f.tasks[0]))
        self.f.locators.append(dict(self.f.locators[0],service_url='http://different'))
        state=await self.f.run()
        self.assertEqual(state['stage'],'ERROR')
        self.assertIn('INIT_DUPLICATE_CACHE_LOCATOR_CONFLICT',state['error'])
        self.assertFalse(self.f.computed)
        self.assertEqual(self.f.db.writes,0)

    async def test_non_eml_init_deduplicates_rate_dates_and_publication_count(self):
        self.f.model.USE_EML_VALUES=False;self.f.state.VAR_RANGE=[0]
        kept=[i for i,t in enumerate(self.f.tasks) if t['var']==0]
        self.f.tasks[:]=[self.f.tasks[i] for i in kept]
        self.f.locators[:]=[self.f.locators[i] for i in kept]
        self.f.tasks.append(dict(self.f.tasks[0]));self.f.locators.append(dict(self.f.locators[0]))
        for rows in self.f.state.global_rates.values():rows.append(dict(rows[1]))
        state=await self.f.run()
        self.assertEqual(state['stage'],'READY',state)
        self.assertEqual(state['cache']['publication_done'],8)
        self.assertEqual(state['cache']['publication_total'],8)
        self.assertEqual(state['cache']['verified_done'],9)
        self.assertEqual(len(self.f.computed),8)
        self.assertEqual(self.f.db.writes,8)

    async def test_failed_write_never_reaches_ready_or_counts_as_saved(self):
        self.f.db.fail_writes=True
        state=await self.f.run()
        self.assertEqual(state['stage'],'ERROR')
        self.assertIn('injected commit failure',state['error'])
        self.assertEqual(state['cache']['publication_done'],0)
        self.assertEqual(self.f.db.writes,0)

    async def test_nonfinite_result_fails_before_commit(self):
        def invalid(**kwargs):return {d:{'x':float('nan')} for d in kwargs['dates']}
        self.f.state.batch_model_fn=invalid
        state=await self.f.run()
        self.assertEqual(state['stage'],'ERROR')
        self.assertEqual(state['cache']['publication_done'],0)
        self.assertEqual(self.f.db.writes,0)

    async def test_unexpected_insert_count_rolls_back_without_progress(self):
        self.f.db.reported_rowcount=0
        state=await self.f.run()
        self.assertEqual(state['stage'],'ERROR')
        self.assertIn('INIT_CACHE_INSERT_INCOMPLETE',state['error'])
        self.assertEqual(state['cache']['publication_done'],0)
        async with self.f.db.engine.connect() as c:
            self.assertEqual((await c.execute(text('SELECT COUNT(*) FROM cache'))).scalar_one(),0)

    async def test_corrupted_payload_blocks_ready_without_recomputation(self):
        self.assertEqual((await self.f.run())['stage'],'READY')
        (self.f.directory/'init.json').unlink()
        async with self.f.db.engine.begin() as c:
            await c.execute(text("UPDATE cache SET result_json='invalid' WHERE rowid=1"))
        self.f.computed.clear()
        state=await self.f.run()
        self.assertEqual(state['stage'],'ERROR')
        self.assertIn('INIT_CACHE_PAYLOAD_INVALID',state['error'])
        with self.assertRaisesRegex(RuntimeError,'INIT_CACHE_PAYLOAD_INVALID'):
            await impl.verified_cache_indices(self.f.db,self.f.plan)
        self.assertFalse(self.f.computed)

    async def test_child_cannot_create_an_init_task(self):
        self.f.cfg['node_index']=1
        response=await self.f.run()
        self.assertEqual(response.status_code,403)
        self.assertFalse(self.f.computed)
        self.assertEqual(self.f.db.writes,0)

    async def test_ready_request_is_a_noop(self):
        self.assertEqual((await self.f.run())['stage'],'READY')
        before=list(self.f.computed)
        self.assertEqual((await self.f.run())['stage'],'READY')
        self.assertEqual(self.f.computed,before)
        self.assertEqual(self.f.db.writes,16)

    async def test_non_eml_services_use_the_same_complete_b1_contract(self):
        self.f.model.USE_EML_VALUES=False
        original=list(self.f.tasks)
        for task in original:
            task=dict(task,param=str(1-int(task['param'])))
            params={k:task[k] for k in ('type','var','param')}
            self.f.tasks.append(task)
            self.f.locators.append(dict(table='cache',service_url=self.f.state.service_url,
                params=params,params_hash=cache_helper.cache_hash(params)))
        state=await self.f.run()
        self.assertEqual(state['stage'],'READY',state)
        self.assertEqual(state['cache']['publication_done'],32)
        self.assertEqual(state['cache']['verified_done'],32)
        self.assertEqual(len(self.f.computed),32)
        self.assertFalse(self.f.prepared)


class OrphanedCheckpoint(unittest.TestCase):
    def test_running_attempt_requires_lock_same_plan_and_isolated_cache(self):
        state=dict(state='running',done=0,total=71220,publication_done=123,
                   identity='old',plan_hash='same')
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'cache.json'
            with patch.object(impl,'atomic',Fixture.atomic):
                impl.atomic(path,state)
                for options in ({},dict(owned_lock=True),dict(isolated_namespace=True)):
                    with self.assertRaisesRegex(RuntimeError,'INIT_CHECKPOINT_IDENTITY_CONFLICT'):
                        impl.resume_empty_checkpoint(path,state,dict(identity='new',plan_hash='same'),**options)
                with self.assertRaisesRegex(RuntimeError,'INIT_CHECKPOINT_IDENTITY_CONFLICT'):
                    impl.resume_empty_checkpoint(path,state,dict(identity='new',plan_hash='changed'),owned_lock=True,isolated_namespace=True)
                self.assertEqual(impl.resume_empty_checkpoint(path,state,dict(identity='new',plan_hash='same'),owned_lock=True,isolated_namespace=True),{})
                self.assertEqual(json.loads(path.read_text()),state)
                receipt=next(Path(directory).glob('cache.json.failed-*.json'))
                self.assertEqual(json.loads(receipt.read_text()),state)
