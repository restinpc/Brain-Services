"""Actual model/provider and sparse solver parity; checkpoint I/O is a fixture.

Disk checksum/fsync/ownership code is unchanged and remains in its POSIX suite.
"""
import asyncio
import json
from collections import defaultdict
from datetime import datetime,timedelta
import importlib.util
from pathlib import Path
import sys,threading,unittest
from types import SimpleNamespace
from unittest.mock import patch
import numpy as np

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'shared'),str(ROOT/'102')]
from brain_eml import init_batch
from brain_eml.b1_pool import B1Pool


class CheckpointFixture:
    def __init__(self):self.entries={};self.lock=threading.Lock();self.no_refit=False;self.refits=0
    def get_or_build(self,key,builder):
        with self.lock:
            if key in self.entries:return self.entries[key]
            if builder.__name__=='build':
                self.refits+=1
                if self.no_refit:raise AssertionError('Prediction refitted an already prepared checkpoint')
            value=builder();self.entries[key]=value
            return value


class Gate:
    def read(self):return self
    async def __aenter__(self):return self
    async def __aexit__(self,*args):pass


class ExactStreaming(unittest.IsolatedAsyncioTestCase):
    async def test_cold_stream_and_checkpoint_only_resume_match_original_model(self):
        spec=importlib.util.spec_from_file_location('eml_stream_model_fixture',ROOT/'102/model.py')
        model=importlib.util.module_from_spec(spec);spec.loader.exec_module(model)
        settings=dict(model.SETTINGS,backend='sparse_numba',training_bars=0,
            state_cache_directory='unused-checkpoint-fixture',state_cache_min_free_mib=0,
            state_cache_mib=64,state_cache_size=1,availability='full_date_assumed',
            event_lag_seconds=0,min_repeats=2,retrain_every_h1_bars=24,
            max_active=256,max_memory_mib=64,max_iterations=2,step=.125,target_precision=.95,
            init_workers=2,init_snapshot_mib=4,init_per_worker_mib=256,
            init_pool_memory_mib=8192,init_host_reserve_mib=128)
        model.SETTINGS=settings
        start=datetime(2025,1,1);n=120
        dates=[start+timedelta(hours=i) for i in range(n)]
        ts=np.array([int(t.timestamp()) for t in dates],np.int64)
        rng=np.random.default_rng(42);op=np.ones(n)*1.12;cl=op*(1+rng.normal(0,.0001,n))
        dataset=[dict(event_id=i%9,currency_code='EUR',importance='high',forecast_value=1.,
            previous_value=1.,old_previous_value=1.,actual_value=1.+(i%3)*.03,
            event_time=dates[i],date=dates[i]) for i in range(0,n,3)]
        features=model.FeatureIndex(dataset,availability='full_date_assumed',lag_seconds=0,shift_window=model.SHIFT_WINDOW,min_repeats=2)
        ctx={(key,):1 for t in ts for key in features.features(int(t),3600)}
        rates=dict(dates_ns=ts,open=op,close=cl)
        state=SimpleNamespace(cache_writer=True,compute_worker=True,dataset=dataset,
            snapshot_cache_revision=1,np_rates={'h':rates},fill_status={})
        tasks=[dict(pair=1,day=0,date=dates[i].isoformat(),type=0,var=v,param=str(p))
               for i in (0,25,49,73,97,119) for v in (0,1) for p in (0,1,2)]
        def predict(ready,output):
            groups=defaultdict(list)
            for task in ready:groups[(task['var'],task['param'])].append(task)
            for (v,p),group in groups.items():
                values=model.batch_model([],dataset,[datetime.fromisoformat(t['date']) for t in group],
                    type=0,var=v,param=p,dataset_index=dict(np_rates=rates,ctx_index=ctx,full_dataset=dataset,is_daily=False))
                for task in group:output[(task['date'],v,p)]=values[datetime.fromisoformat(task['date'])]
        reference=CheckpointFixture();expected={}
        with patch.object(model.StateCheckpoints,'from_settings',return_value=reference):predict(tasks,expected)
        self.assertGreater(reference.refits,0)
        model._STATES.clear();model._FEATURES=None
        checkpoints=CheckpointFixture();checkpoints.no_refit=True;actual={};published=[]
        async def publish(ready):
            self.assertLess(len(actual),len(tasks))
            await asyncio.to_thread(predict,ready,actual)
            published.extend(ready)
        runtime=dict(init_optimized=True,init_workers=2)
        def pool(**options):return B1Pool(**options,cpu_limit=2,available=16384)
        with patch.object(model.StateCheckpoints,'from_settings',return_value=checkpoints),patch.object(init_batch,'runtime_settings',return_value=runtime),patch.object(init_batch,'B1Pool',side_effect=pool):
            self.assertTrue(await init_batch.prewarm(model,state,tasks,lambda *a:'h',Gate(),publish))
            self.assertEqual(len(published),len(tasks));self.assertEqual(checkpoints.refits,0)
            for key in expected:
                self.assertEqual(list(expected[key]),list(actual[key]))
                self.assertEqual(np.array(list(expected[key].values())).tobytes(),np.array(list(actual[key].values())).tobytes())
            self.assertEqual(set(reference.entries),set(checkpoints.entries))
            for key,ref in reference.entries.items():
                got=checkpoints.entries[key]
                self.assertEqual(ref.keys,got.keys);self.assertEqual(ref.M.tobytes(),got.M.tobytes())
                if isinstance(ref.W,np.ndarray):self.assertEqual(ref.W.tobytes(),got.W.tobytes())
                else:
                    for name in ('indptr','indices','values'):
                        self.assertEqual(getattr(ref.W,name).tobytes(),getattr(got.W,name).tobytes())
            # Resume must consume exactly the same states without fitting again.
            model._STATES.clear();actual.clear();published.clear()
            with patch.object(init_batch,'iter_prefixes',side_effect=AssertionError('refit')),patch.object(init_batch,'train_prepared',side_effect=AssertionError('refit')):
                await init_batch.prewarm(model,state,tasks,lambda *a:'h',Gate(),publish)
            self.assertEqual(len(actual),len(tasks));self.assertEqual(checkpoints.refits,0)

            # The real shared filler consumes the real EML prewarm and commits
            # predictions through its existing SQL path. Only transport/storage
            # and bounded model settings are isolated test fixtures.
            from test_init_single_owner import Fixture
            import cache_helper
            from sqlalchemy import text
            import tempfile
            with tempfile.TemporaryDirectory() as directory:
                f=Fixture(directory)
                await f.initialize()
                try:
                    fs=f.state
                    fs.dataset=dataset;fs.np_rates={'h':rates}
                    fs.global_rates={'h':[dict(date=d) for d in dates]}
                    fs.snapshot_cache_revision=1;fs.batch_model_fn=model.batch_model
                    fs.model_needs_index=True;fs.dataset_dates=[];fs.dataset_by_key={}
                    fs.dataset_key_dates={};fs.dataset_key_field='event_id'
                    fs.ctx_index=ctx;fs.url_map={};fs.FILTER_DATASET_BY_DATE=False
                    fs.PARAM_RANGE=['0','1','2']
                    f.filler_env.update(model_module=model,_model_state_gate=Gate())
                    with patch.object(init_batch,'iter_prefixes',side_effect=AssertionError('refit')),patch.object(init_batch,'train_prepared',side_effect=AssertionError('refit')):
                        result=await f.start_fill('1','0',tasks[0]['date'],tasks[-1]['date'],2,planned_tasks=tasks,init_mode=True)
                        self.assertEqual(result['status'],'ok')
                        await fs.fill_task
                        self.assertEqual(fs.fill_status['state'],'done',fs.fill_status)
                        self.assertEqual(fs.fill_status['done'],len(tasks))
                        async with f.db.engine.connect() as conn:
                            rows=(await conn.execute(text('SELECT date_val,params_json,result_json FROM cache'))).all()
                        self.assertEqual(len(rows),len(tasks))
                        for date,params,raw in rows:
                            params=json.loads(params)
                            key=(datetime.fromisoformat(date).isoformat(),params['var'],params['param'])
                            self.assertEqual(cache_helper._rj_decode(raw),cache_helper._rj_decode(cache_helper._rj_encode(expected[key])))
                        # Complete warm SQL reuse never invokes EML or prediction.
                        with patch.object(init_batch,'prewarm',side_effect=AssertionError('unnecessary prewarm')):
                            await f.start_fill('1','0',tasks[0]['date'],tasks[-1]['date'],2,planned_tasks=tasks,init_mode=True)
                            await fs.fill_task
                        self.assertEqual(fs.fill_status['done'],0)
                        self.assertEqual(fs.fill_status['skipped'],len(tasks))
                finally:await f.db.engine.dispose()
