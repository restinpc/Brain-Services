"""Rollout boundaries: finite durable cloud reservations, targets, B1 only."""
import asyncio
from contextlib import asynccontextmanager
import sys
from types import SimpleNamespace
from unittest.mock import patch
import pytest
from brain_explanations.runtime import Runtime
from brain_explanations.contracts import digest, EvidenceError
from brain_explanations.queue import Queue


def test_shared_budget_is_finite_idempotent_and_preserves_unknown_outcomes():
    async def run():
        documents={};lock=asyncio.Lock()
        class Store:
            async def put(self,kind,key,doc):
                k=digest([kind,key])
                if k in documents:assert documents[k]==(kind,doc)
                documents[k]=(kind,doc);return k
            async def get(self,key):return documents.get(key,(None,None))[1]
        class Conn:
            async def execute(self,*args):
                return SimpleNamespace(scalar=lambda:sum(k.startswith('or-hold-') for k,d in documents.values()))
        class Engine:
            @asynccontextmanager
            async def connect(self):yield Conn()
        async def serialized(engine,name,operation,table):
            async with lock:return await operation()
        def runtime(writer=True):
            r=Runtime.__new__(Runtime);r.state=SimpleNamespace(cache_writer=writer,engine_super=Engine())
            r.store=Store();r.status={};r.transport=SimpleNamespace(max_request_usd=.1)
            r.raw={'generation':{'budget_id':'details-20261206','budget_usd':.5,'prior_cost_usd':.030972512}}
            return r
        a,b=runtime(),runtime()
        with patch.dict(sys.modules,{'brain_framework':SimpleNamespace(_run_serialized_dataset_pipeline=serialized)}):
            results=await asyncio.gather(*(r.reserve_cloud_request({'key':str(i)}) for i,r in enumerate([a,b,a,b,a,b])))
            assert results.count(True)==4 and results.count(False)==2
            assert await runtime().reserve_cloud_request({'key':'0'}) is False
            assert await runtime().reserve_cloud_request({'key':'new-after-restart'}) is False
            with pytest.raises(EvidenceError,match='only on B1'):
                await runtime(False).reserve_cloud_request({'key':'child'})
            assert .030972512+results.count(True)*.1<=.5
    asyncio.run(run())


def test_non_target_predict_is_rejected_before_any_database_io():
    async def run():
        queue=Queue(None,writer=True,target_signal_ids=[38,198,439])
        with pytest.raises(EvidenceError,match='rollout targets'):
            await queue.enqueue({'signal':{'signal_id':7}},8942)
    asyncio.run(run())


def test_representative_catalog_is_bounded_recent_and_not_the_model_dataset():
    from brain_explanations.runtime import representative_rows
    rows=[{'id':i,'date':'2026-01-%02dT00:00:00Z'%(i+1),'event_type':str(i%2)} for i in range(20)]
    spec={'context_field':'event_type','event_field':'date','timezone':'UTC','representatives_per_group':2}
    selected=representative_rows(list(reversed(rows)),spec)
    assert {r['id'] for r in selected}=={16,17,18,19}
    selected[0]['date']='changed'
    assert rows[16]['date']=='2026-01-17T00:00:00Z'
    assert len(rows)==20


def test_schema_children_do_not_require_a_nonexistent_trade_outbox():
    async def run(writer):
        seen=[]
        class Conn:
            async def execute(self, query):
                sql=str(query);seen.append(sql)
                if 'FROM brain.brain_trade_history' in sql:
                    raise EvidenceError('canonical trade history missing')
                value='YES' if 'IS_NULLABLE' in sql else 0
                return SimpleNamespace(scalar=lambda:value)
        class Engine:
            @asynccontextmanager
            async def connect(self):yield Conn()
        r=Runtime.__new__(Runtime)
        r.state=SimpleNamespace(cache_writer=writer,engine_super=Engine(),engine_brain=Engine())
        r.core_model_id=None
        if writer:
            with pytest.raises(EvidenceError,match='trade history missing'):
                await r.check_schema()
        else:
            await r.check_schema()
            assert r.local_outbox is False
            assert not any('FROM brain.brain_trade_history' in q for q in seen)
    asyncio.run(run(False))
    asyncio.run(run(True))
