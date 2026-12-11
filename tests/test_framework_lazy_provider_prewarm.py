"""Direct ML prewarm must execute under ReverseStore's existing sequence lock."""
import asyncio
from datetime import datetime, timedelta
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch, AsyncMock

from test_init_cache_client import actual
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
import reverse_learning as rl


class LazyProviderPrewarmTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        base=datetime(2026,1,1)
        self.seq=[(base+timedelta(hours=i), 1 if i%2 else -1) for i in range(50,0,-1)]
        self.target=base+timedelta(days=10)
        self.prewarms=[]
        self.batch_calls=[]
        self.batch_error=False
        self.model_calls=[]
        self.entered=asyncio.Event()
        self.release=asyncio.Event()
        self.state=SimpleNamespace(compute_worker=True,USE_ML_VALUES=True,
            np_rates={'h':{'fixture':True}},np_simple_rates={},model_needs_index=False,
            global_rates={'h':[{'date':base}]},FILL_ML_BATCH_SIZE=100,FILL_BATCH_MODEL_SIZE=100,
            model_uses_rate_history=False,model_can_filter_dataset_by_date=True,dataset=[{}],
            model_fn=self.model,batch_model_fn=self.batch,_ml_active_cache={},
            ML_EXTREMUM_LIMIT=50,ML_MAX_ITER=20,ML_STEP=.1,ML_TARGET_PRECISION=.95,
            ML_ACTIVE_TAIL=0,ML_PRECISION_METRIC='mean',NODE_NAME='fixture',
            _fill_cache_active=False,reverse_store=rl.ReverseStore(object(),port=8942))
        # Provider fixture: persistence is separate from the provider behavior.
        # A RAM training result is no longer treated as proof of a DB commit.
        self.state.reverse_store.load_universe = AsyncMock(return_value=None)
        self.state.reverse_store.reserve_slot = AsyncMock(return_value=True)
        self.state.reverse_store.save_universe = AsyncMock()
        self.state.reverse_store.finish_slot = AsyncMock()
        codes=tuple(('a',) for _ in self.seq)
        seq_tuple=tuple((int(dt.timestamp()),sign) for dt,sign in self.seq)
        # Only the expensive training result is preseeded. Provider selection,
        # sequence lock/cache, and both request entry points execute actual code.
        cache={(seq_tuple,codes,0,20,.1,.95,0,'mean'):({'learned':.75},.99,2,50)}
        for name,value in [('collect_extremums_back',lambda *a,**kw:self.seq),
                           ('_seq_codes_cache',{}),('_train_at_date_cache',cache)]:
            p=patch.object(rl,name,value);p.start();self.addCleanup(p.stop)
        async def run(fn,*args,**kw):return fn(*args,**kw)
        async def run_batch(fn,**kw):return await fn(**kw)
        self.ns=actual(['_call_model_impl','_prewarm_ml_active_cache'],datetime=datetime,timedelta=timedelta,rl=rl,
            _framework_state=self.state,_parse_date=lambda d:d,
            _check_dynamic_freshness=lambda d:None,_rates_table=lambda p,d:'h',
            _extract_detail=lambda r:(r,None),_run_model_offloop=run,
            _run_batch_model_offloop=run_batch,_ML_ACTIVE_CACHE_MAX=1000,_params_hash=lambda p:'params',
            log=lambda *a,**k:None,send_error_trace=lambda *a,**k:None)
        self.actual_prewarm=self.ns['_prewarm_ml_active_cache']
        self.ns['_prewarm_ml_active_cache']=self.prewarm

    def model(self, **kw):
        self.model_calls.append(kw['date']);return {'a':1.0}

    async def prewarm(self,pair,day,slots,**kw):
        self.prewarms.append(list(kw['exact_ext_dates']))
        return await self.actual_prewarm(pair,day,slots,**kw)

    async def batch(self, **kw):
        self.batch_calls.append(list(kw['dates']))
        self.entered.set()
        if self.batch_error:raise RuntimeError('fixture batch failure')
        await self.release.wait()
        return {dt:{'a':1.0} for dt in kw['dates']}

    async def call(self,delta=0):
        return await self.ns['_call_model_impl'](1,0,self.target+timedelta(hours=delta),
                                                calc_type=0,calc_var=3,_skip_refresh=True)

    async def test_same_sequence_concurrent_requests_prewarm_once(self):
        first=asyncio.create_task(self.call())
        await asyncio.wait_for(self.entered.wait(),2)
        second=asyncio.create_task(self.call(1))
        # Give second task one full event-loop turn: before the fix it enters
        # prewarm, after the fix it waits at the actual ReverseStore seq lock.
        await asyncio.sleep(0)
        self.release.set()
        result=await asyncio.wait_for(asyncio.gather(first,second),3)
        self.assertEqual(result,[{'learned':.75}]*2)
        self.assertEqual(self.prewarms,[[dt for dt,_ in self.seq]])
        self.assertEqual(self.batch_calls,[[dt for dt,_ in self.seq]])
        self.assertEqual(self.model_calls,[])
        self.assertEqual(await self.call(2),{'learned':.75})
        self.assertEqual(len(self.prewarms),1)

    async def test_existing_active_codes_need_no_batch_even_if_sequence_is_cold(self):
        for dt,_ in self.seq:self.state._ml_active_cache[(1,0,int(dt.timestamp()),0,3,'')]=['a']
        self.release.set()
        self.assertEqual(await self.call(),{'learned':.75})
        self.assertEqual(self.prewarms,[])
        self.assertEqual(self.batch_calls,[])
        self.assertEqual(self.model_calls,[])

    async def test_failed_batch_uses_existing_authoritative_single_provider(self):
        self.batch_error=True
        self.assertEqual(await self.call(),{'learned':.75})
        self.assertEqual(len(self.prewarms),1)
        self.assertEqual(len(self.batch_calls),1)
        self.assertEqual(self.model_calls,[dt for dt,_ in self.seq])


if __name__=='__main__':unittest.main()
