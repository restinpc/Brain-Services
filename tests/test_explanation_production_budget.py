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
