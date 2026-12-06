"""Framework -> frozen evidence -> actual MySQL queue -> saved Details result.

Synthetic sources/decisions, explicitly isolated transport; tests never trade,
train production models or connect to a configured Brain environment.
"""
import copy
from contextlib import asynccontextmanager
from datetime import datetime,timezone,timedelta
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from brain_explanations.runtime import Runtime
from brain_explanations.store import ArtifactStore
from brain_explanations.queue import Queue
from brain_explanations.contracts import canonical,digest,EvidenceError
from brain_explanations.provenance import collect
from brain_explanations.linear import witness
from brain_explanations.editorial import packets,validate_draft,normalized_numbers
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy import text

from explanation_lab import checked_dsn,check_database
DSN=checked_dsn()
T=datetime(2026,1,1,tzinfo=timezone.utc)
def at(n):return (T+timedelta(hours=n)).isoformat()
class Clock(datetime):
    @classmethod
    def now(cls,tz=None):return T
class Gate:
    @asynccontextmanager
    async def read(self):yield


@unittest.skipUnless(DSN,'explicit isolated MySQL DSN required')
class RuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.engine=create_async_engine(DSN)
        await check_database(self.engine)
        async with self.engine.begin() as conn:
            for table in ('brain_signal_explanation','brain_trade_history','brain_explanation_artifact'):
                await conn.execute(text('DELETE FROM brain.'+table))
        rows=[{'date':T+timedelta(hours=i),'open':100+i,'close':100+i} for i in range(40)]
        self.state=SimpleNamespace(PORT=8942,USE_ML_VALUES=True,cache_writer=True,snapshot_cache_revision='r1',
            dataset=[{'id':i,'date':at(i),'available_at':at(i),'event_type':'x','description_ru':'Показатель вырос',
                      'title':'Показатель составил 3,2 против прогноза 3,0','value':3.2} for i in range(5)],
            ctx_index={'x':{'id':2,'event_type':'x','description_ru':'Рост экономического показателя'}},
            global_rates={'brain_rates_eur_usd':rows},global_rates_dates={'brain_rates_eur_usd':[r['date'] for r in rows]},
            last_rates_refresh={},engine_super=self.engine,engine_brain=self.engine,engine_vlad=self.engine)
        self.config={'explanations':{'enabled':True,'source':{'adapter':'context_events','timezone':'UTC'}}}
        self.runtime=Runtime(self.state,self.config,Gate())
        self.runtime.store=ArtifactStore(self.engine,writer=True);self.runtime.capture_store=self.runtime.store
        self.runtime.queue=Queue(self.engine,writer=True)
        self.runtime.transport=None

    async def asyncTearDown(self):await self.engine.dispose()

    async def published(self):
        with patch('brain_explanations.runtime.datetime',Clock):
            await self.runtime.check_schema();await self.runtime.refresh_prices();await self.runtime.publish_catalog()
        return self.runtime

    def raw(self,runtime,manifest=None):
        request=[1,0,at(30),0,0,''];payload={'2_1_0':1.0}
        runtime.observed(request,payload,'r1')
        response=runtime.attach({'payLoad':payload},request)
        return {'schema':'brain-decision-evidence-v1','provider':manifest or response['explanation'],
            'signal':{'pair':1,'day':0,'model':999,'signal_id':1,'score':-2.0,'instrument':'EUR/USD',
                'bar_date':at(30),'decision_at':at(30),'generation':runtime.root},
            'terms':1,'trace_reconciled':True,
            'components':[{'kind':'input','key':'1','contribution':-2.0,'lineage_status':'verified','features':{'1':'2_1_0'}}]}

    async def test_training_statistics_and_frozen_news_coexist_without_role_mixing(self):
        from brain_explanations.news import MODELS,KIND
        runtime=await self.published()
        document={'schema':KIND,'observed_at':at(20),'rows':[{'press':'cnn','news_id':1,
            'title':'Central bank outlook','text':'Expectations differ','url':'https://cnn.com/example',
            'published_at':at(19),'available_at':at(20),'rating_ids':[1,2,3],
            'scores':{m:{'usd':2,'eur':-1} for m in MODELS}}]}
        runtime.news_snapshot=await runtime.store.put(KIND,digest(document),document)
        rows=[SimpleNamespace(date=at(2),sign=1,codes=['2_1_0'],base_amp=1.)]
        runtime.training(rows,control=at(30),parameters='fixture',mode=1,universe={'2_1_0':1.})
        await runtime.flush_training();raw=self.raw(runtime);result=await runtime.resolve(raw)
        self.assertEqual(-2.,result['signal']['score'])
        self.assertTrue(any(h['role']=='training_observations' for h in result['components'][0]['history']))
        news=[r for r in result['market_context'] if r['kind']=='brain_llm_news']
        self.assertEqual(1,len(news));self.assertIs(False,news[0]['direct_decision_link'])
        self.assertTrue(all(c['kind']!='brain_llm_news' for c in result['components']))

    async def test_news_snapshot_shared_across_models_without_reclassification(self):
        import asyncio
        from unittest.mock import AsyncMock
        from brain_explanations.news import KIND
        sample={'schema':KIND,'observed_at':datetime.now(timezone.utc).isoformat(),'rows':[]}
        read=AsyncMock(return_value=sample)
        other=Runtime(self.state,self.config,Gate());other.store=self.runtime.store
        with patch('brain_explanations.news.read_snapshot',read):
            await asyncio.gather(self.runtime.refresh_news(),other.refresh_news())
        self.assertEqual(1,read.await_count)
        self.assertEqual(self.runtime.news_snapshot,other.news_snapshot)

    async def test_persistent_final_receipt_survives_memory_eviction(self):
        from brain_explanations.provenance import final_request
        runtime=await self.published();raw=self.raw(runtime);request=raw['provider']['request']
        response={'payLoad':{'2_1_0':1.0}}
        await runtime.flush_native();await runtime.flush_linear();await runtime.flush_receipts()
        runtime.receipts.clear()
        @final_request
        async def hit(_explain=False):return await runtime.attach_saved(copy.deepcopy(response),request)
        self.assertNotIn('explanation',await hit())
        got=await hit(_explain=True)
        self.assertEqual(raw['provider'],got['explanation'])
        response['payLoad']['2_1_0']=2.0
        self.assertNotIn('explanation',await hit(_explain=True))
        runtime.root='0'*64
        self.assertNotIn('explanation',await hit(_explain=True))

    async def test_complete_saved_pipeline_and_repeat(self):
        runtime=await self.published();raw=self.raw(runtime)
        async with self.engine.begin() as conn:
            await conn.execute(text('INSERT INTO brain.brain_trade_history(explanation_evidence,explanation_port,explanation_pending) VALUES (:raw,8942,1)'),{'raw':canonical(raw).decode()})
        await runtime.one()
        async with self.engine.connect() as conn:
            row=(await conn.execute(text('SELECT explanation_key,explanation_pending FROM brain.brain_trade_history'))).first()
        result=await runtime.read_result(row[0]);parsed=json.loads(result['result'])
        self.assertEqual(0,row[1]);self.assertEqual(digest(parsed),result['result_sha256'])
        self.assertIn('продажа EUR/USD',parsed['text']);self.assertIn('совпадений',parsed['text'])
        self.assertEqual(5,parsed['evidence']['components'][0]['history'][0]['n'])
        await runtime.one();self.assertEqual(1,runtime.status['completed'])

    async def test_catalog_and_price_recovery(self):
        runtime=await self.published();key=runtime.root
        other=Runtime(self.state,self.config,Gate());other.store=runtime.store
        await other.recover()
        self.assertEqual(runtime.catalog.version,other.catalog.version)
        self.assertEqual(runtime.catalog.rows,other.catalog.rows)
        self.assertEqual(runtime.history['brain_rates_eur_usd'].price_versions,other.history['brain_rates_eur_usd'].price_versions)

    async def test_delta_price_no_full_scan(self):
        runtime=await self.published();index=runtime.history['brain_rates_eur_usd']
        self.state.global_rates['brain_rates_eur_usd']=list(self.state.global_rates['brain_rates_eur_usd'])+[{'date':T+timedelta(hours=40),'open':140.,'close':140.}]
        self.state.global_rates_dates['brain_rates_eur_usd'].append(T+timedelta(hours=40))
        with patch('brain_explanations.runtime.datetime',Clock):await runtime.refresh_prices()
        self.assertEqual(41,len(index.prices['brain_rates_eur_usd']))
        with patch.object(index,'update_prices',side_effect=AssertionError('unchanged prices rescanned')):
            await runtime.refresh_prices()

    async def test_generation_mismatch_never_attached(self):
        runtime=await self.published();runtime.receipts.clear()
        request=[1,0,at(30),0,0,''];payload={'2_1_0':1.0}
        runtime.observed(request,payload,'different')
        self.assertNotIn('explanation',runtime.attach({'payLoad':payload},request))

    async def test_future_sources_ignored(self):
        runtime=await self.published();raw=self.raw(runtime)
        raw['signal']['decision_at']=at(-1);resolved=await runtime.resolve(raw)
        self.assertEqual('incomplete',resolved['components'][0]['lineage_status'])

    async def test_eml_no_namesake_attribution(self):
        runtime=await self.published();raw=self.raw(runtime);raw['provider']['input_stage']='eml_output'
        resolved=await runtime.resolve(raw)
        self.assertNotEqual('verified',resolved['components'][0]['lineage_status'])

    async def test_unknown_config_cannot_break_model_start(self):
        runtime=Runtime(self.state,{'explanations':{'enabled':True,'typo':1}},Gate())
        self.assertFalse(runtime.config.enabled);self.assertEqual('EvidenceError',runtime.status['last_error'])

    async def test_child_can_enqueue_but_not_generate(self):
        runtime=await self.published();raw=self.raw(runtime)
        async with self.engine.begin() as conn:await conn.execute(text('INSERT INTO brain.brain_trade_history(explanation_evidence,explanation_port,explanation_pending) VALUES (:raw,8942,1)'),{'raw':canonical(raw).decode()})
        child=Queue(self.engine,writer=True,producer=False)
        await child.ingest(8942)
        with self.assertRaises(EvidenceError):await child.claim(8942)
        self.assertIsNotNone(await runtime.queue.claim(8942))

    async def test_actual_training_dates_have_separate_price_statistics(self):
        runtime=await self.published();raw=self.raw(runtime)
        rows=[SimpleNamespace(date=at(i),sign=(-1 if i%2 else 1),codes=['2_1_0'],base_amp=1.) for i in range(5)]
        runtime.training(rows,control=at(30),parameters='fixture',mode=1,universe={'2_1_0':1.})
        await runtime.flush_training();raw=self.raw(runtime)
        self.assertIn('training_key',raw['provider'])
        resolved=await runtime.resolve(raw);term=resolved['components'][0]
        self.assertEqual(5,term['training_observations']['n'])
        history=[h for h in term['history'] if h['role']=='training_observations']
        self.assertEqual([1,3,6,12,24],[h['horizon_hours'] for h in history])
        self.assertTrue(all(h['n']==5 and h['up']==5 and h['independent_validation'] is False for h in history))
        self.assertTrue(any(h['role']=='retrospective_replay' for h in term['history']))
        self.assertTrue(packets(resolved)[0]['history'])

    async def test_original_cached_calculation_limits_later_evidence(self):
        runtime=await self.published();raw=self.raw(runtime);raw['calculation_at']=at(2)
        resolved=await runtime.resolve(raw)
        self.assertEqual(at(2),resolved['signal']['evidence_cutoff'])
        self.assertTrue(all(h['latest_outcome_at']<=at(2) for c in resolved['components'] for h in c['history']))

    async def test_price_append_writes_one_block_and_root(self):
        runtime=await self.published();writes=[];original=runtime.store.put
        async def record(kind,*args):
            writes.append(kind);return await original(kind,*args)
        runtime.store.put=record
        self.state.global_rates['brain_rates_eur_usd'].append({'date':T+timedelta(hours=40),'open':140})
        with patch('brain_explanations.runtime.datetime',Clock):await runtime.refresh_prices()
        self.assertEqual(1,writes.count('price-chunk'));self.assertEqual(1,writes.count('prices-8942'))

    async def test_failed_llm_attempt_is_durable_before_retry(self):
        from brain_explanations.transport import GenerationFailed
        class Offline:
            def generate(self,request):
                try:raise TimeoutError('synthetic unavailable GPU')
                except TimeoutError as error:raise GenerationFailed('timeout',{'synthetic':True,'error':'timeout'}) from error
        runtime=await self.published();raw=self.raw(runtime);runtime.transport=Offline()
        async with self.engine.begin() as conn:
            await conn.execute(text('INSERT INTO brain.brain_trade_history(explanation_evidence,explanation_port,explanation_pending) VALUES (:raw,8942,1)'),{'raw':canonical(raw).decode()})
        await runtime.one()
        async with self.engine.connect() as conn:
            job=(await conn.execute(text('SELECT signal_key,status,attempts,result FROM brain.brain_signal_explanation'))).first()
        self.assertEqual('pending',job[1]);self.assertEqual(1,job[2]);self.assertIsNone(job[3])
        audit=await runtime.store.get(digest(['llm-receipt',digest([job[0],1])]))
        self.assertEqual(job[0],audit['signal_key']);self.assertEqual(1,audit['attempt'])
        self.assertIn('transport_failure',audit['receipt'])

    async def test_schema_gate_rejects_partially_migrated_core_cache(self):
        runtime=self.runtime;runtime.core_model_id=9998
        async with self.engine.begin() as conn:
            await conn.execute(text('CREATE TABLE brain.brain_neuronet9998 (id INT, json LONGTEXT)'))
        try:
            with self.assertRaises(EvidenceError):await runtime.check_schema()
            async with self.engine.begin() as conn:
                await conn.execute(text('ALTER TABLE brain.brain_neuronet9998 ADD explanation_manifest TEXT NULL'))
            await runtime.check_schema()
        finally:
            async with self.engine.begin() as conn:await conn.execute(text('DROP TABLE brain.brain_neuronet9998'))

    async def test_endpoint_local_only(self):
        from fastapi import FastAPI
        import httpx
        app=FastAPI();self.runtime.install(app)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app,client=('192.0.2.1',1)),base_url='http://local') as client:
            self.assertEqual(403,(await client.get('/explanations/result',params={'key':'a'*64})).status_code)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app,client=('127.0.0.1',1)),base_url='http://local') as client:
            self.assertEqual(404,(await client.get('/explanations/result',params={'key':'invalid'})).status_code)


    async def test_predict_without_trade_and_later_trade_share_one_result(self):
        runtime=await self.published();raw=self.raw(runtime)
        raw['selection_policy']='absolute10_aligned5_v1'
        key=await runtime.enqueue_predict(raw)
        self.assertEqual(key,await runtime.enqueue_predict(raw))
        async with self.engine.connect() as conn:
            self.assertEqual(0,(await conn.execute(text('SELECT COUNT(*) FROM brain.brain_trade_history'))).scalar())
            self.assertIsNone((await conn.execute(text('SELECT trade_history_id FROM brain.brain_signal_explanation'))).scalar())
        await runtime.one();self.assertIsNotNone(await runtime.read_result(key))
        async with self.engine.begin() as conn:
            await conn.execute(text('INSERT INTO brain.brain_trade_history(explanation_evidence,explanation_port,explanation_pending) VALUES (:raw,8942,1)'),{'raw':canonical(raw).decode()})
        await runtime.one()
        async with self.engine.connect() as conn:
            self.assertEqual(1,(await conn.execute(text('SELECT COUNT(*) FROM brain.brain_signal_explanation'))).scalar())
            self.assertIsNotNone((await conn.execute(text('SELECT trade_history_id FROM brain.brain_signal_explanation'))).scalar())
        self.assertEqual(1,runtime.status['completed'])

    async def test_predict_http_requires_loopback_actual_witness_and_size_budget(self):
        import httpx
        from fastapi import FastAPI
        runtime=await self.published();raw=self.raw(runtime);raw['selection_policy']='absolute10_aligned5_v1'
        app=FastAPI();runtime.install(app)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app,client=('192.0.2.1',1)),base_url='http://local') as client:
            self.assertEqual(403,(await client.post('/explanations/predict',json=raw)).status_code)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app,client=('127.0.0.1',1)),base_url='http://local') as client:
            self.assertEqual(413,(await client.post('/explanations/predict',content=b'x'*524289)).status_code)
            self.assertEqual(422,(await client.post('/explanations/predict',json={})).status_code)
            response=await client.post('/explanations/predict',json=raw)
            self.assertEqual(202,response.status_code)
            self.assertEqual(64,len(response.json()['key']))


class LinearTests(unittest.TestCase):
    def test_native_dense_and_sparse_path(self):
        import numpy as np
        from brain_eml.engine import State,transform
        from brain_eml.storage import SparseWeights
        W=np.asarray([[2.,-3.],[4.,5.]],np.float64);M=np.asarray([1.,2.]);keys=('a','b')
        dense=State(keys,W,M,{})
        sparse=State(keys,SparseWeights(np.asarray([0,2,4],np.int64),np.asarray([0,1,0,1],np.int64),np.asarray([2.,4.,-3.,5.]),{'a':0,'b':1},100000),M,{})
        values={'a':.5,'b':-.5}
        for state in (dense,sparse):
            output=transform(state,values)
            doc={'input':values,'output':output};result=witness(state,doc)
            self.assertTrue(all(r['reconciled'] for r in result.values()))
            self.assertEqual(2,len(result['a']['contributors']))
            self.assertEqual(1.,result['a']['contributors'][0]['transformed_contribution'])
    def test_wrapper_preserves_bits_and_context(self):
        import numpy as np
        from brain_eml.engine import State,transform
        state=State(('a','b'),np.asarray([[2.,-3.],[4.,5.]]),np.asarray([1.,2.]),{})
        model=SimpleNamespace(__file__=__file__,transform=transform,_STATES={('version1',):state})
        settings={'explanations':{'enabled':True,'core_model_id':9999,'source':{'adapter':'calendar','transform_binding':'transform','state_identity_binding':'_STATES'}}}
        runtime=Runtime(SimpleNamespace(PORT=9999,USE_ML_VALUES=False),settings,Gate());runtime.install_capture(model)
        expected=transform(state,{'a':.5,'b':-.5})
        with collect() as batch:actual=model.transform(state,{'a':.5,'b':-.5})
        self.assertEqual({k:v.hex() for k,v in expected.items()},{k:v.hex() for k,v in actual.items()})
        self.assertEqual(1,len(batch.linear));self.assertEqual(digest(('version1',)),batch.linear[0][1]['state_identity'])
    def test_numerical_check_does_not_accept_round_to_integer_collision(self):
        self.assertNotIn(1.2,normalized_numbers('1'))


if __name__=='__main__':unittest.main()
