"""Real tiny EML fits: cold-key overlap, exact FP64 and snapshot isolation."""
from concurrent.futures import ThreadPoolExecutor
import concurrent.futures as cf
import ast
import asyncio
from datetime import datetime,timedelta
import importlib.util
import hashlib
from pathlib import Path
import pickle
import os
import sys
import threading
import time
import tempfile
import unittest
from unittest.mock import patch
import numpy as np

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'102'),str(ROOT/'shared')]
from brain_eml.b1_pool import admission


class Model102ParallelTests(unittest.TestCase):
    def setUp(self):
        spec=importlib.util.spec_from_file_location('model102_parallel_fixture',ROOT/'102/model.py')
        self.m=importlib.util.module_from_spec(spec);spec.loader.exec_module(self.m)
        self.m.SETTINGS=dict(self.m.SETTINGS,backend='reference',max_active=128,max_memory_mib=16,max_iterations=2,state_cache_size=12)
        self.start=datetime(2025,1,1)
        self.dates=[self.start+timedelta(hours=i) for i in range(120)]
        self.dataset=[dict(event_id=i%3,currency_code='EUR',importance='high',forecast_value=1.,previous_value=1.,old_previous_value=1.,actual_value=1.03,event_time=self.dates[i],date=self.dates[i]) for i in range(0,120,3)]
        ts=np.array([int(t.timestamp()) for t in self.dates],np.int64)
        rates=dict(dates_ns=ts,open=np.ones(120),close=1.+np.resize(np.array([.001,-.001,.002]),120))
        features=self.m.FeatureIndex(self.dataset)
        ctx={(key,):1 for t in ts for key in features.features(int(t),3600)}
        self.di=dict(np_rates=rates,ctx_index=ctx,full_dataset=self.dataset,is_daily=False)
        self.patches=[patch.object(self.m.StateCheckpoints,'from_settings',return_value=None),
            patch.object(self.m,'runtime_settings',return_value=dict(init_workers=4,init_per_worker_mib=2048,init_pool_memory_mib=8192,init_host_reserve_mib=1024,init_snapshot_mib=128)),
            patch.object(self.m,'admission',side_effect=lambda **kw:admission(**kw,available=16384,cpu_limit=4))]
        for p in self.patches:p.start();self.addCleanup(p.stop)

    def call(self,hour=73,var=0,di=None,dataset=None):
        return self.m.model([],self.dataset if dataset is None else dataset,self.dates[hour],var=var,dataset_index=self.di if di is None else di)

    def test_different_cold_keys_overlap_and_match_exact_sequential(self):
        jobs=[(73,0),(97,1)]
        expected=[self.call(*j) for j in jobs]
        self.assertTrue(all(expected),'nonempty native outputs required')
        self.m._STATES.clear();barrier=threading.Barrier(2);train=self.m.train
        def actual_train(*a,**kw):barrier.wait(3);return train(*a,**kw)
        with patch.object(self.m,'train',side_effect=actual_train),ThreadPoolExecutor(2) as pool:
            values=list(pool.map(lambda j:self.call(*j),jobs))
        self.assertEqual(pickle.dumps(values,protocol=5),pickle.dumps(expected,protocol=5))
        self.assertEqual(self.m._STATE_FLIGHTS,{})

    def test_numba_different_cold_keys_exact_fp64(self):
        self.m.SETTINGS['backend']='sparse_numba'
        self.test_different_cold_keys_overlap_and_match_exact_sequential()

    @unittest.skipUnless(os.name=='posix','Actual checkpoint ownership/flock require POSIX')
    def test_old_checkpoint_abi_reuse_and_new_namespace_miss(self):
        # This is the exact canonical7c key namespace. The unchanged engine,
        # storage and checkpoint source hashes are included in the test receipt.
        old_version='mql-eml-102-rc2-06644d095f6c78574b08'
        self.assertNotEqual(self.m.MODEL_CACHE_VERSION,old_version)
        with tempfile.TemporaryDirectory(prefix='brain-102-old-state-') as directory:
            cache=self.m.StateCheckpoints(directory,min_free_bytes=0)
            with patch.object(self.m.StateCheckpoints,'from_settings',return_value=cache):
                with patch.object(self.m,'MODEL_CACHE_VERSION',old_version):
                    expected=self.call()
                    original=next(Path(directory).glob('*.npz'))
                    before=hashlib.sha256(original.read_bytes()).digest()
                    state=next(iter(self.m._STATES.values()))
                    arrays=(state.W.indptr.tobytes(),state.W.indices.tobytes(),state.W.values.tobytes(),state.M.tobytes()) if hasattr(state.W,'indptr') else (state.W.tobytes(),state.M.tobytes())
                    self.m._STATES.clear()
                    with patch.object(self.m,'train',side_effect=AssertionError('old key must restore without fit')):
                        restored=self.call()
                    loaded=next(iter(self.m._STATES.values()))
                    actual=(loaded.W.indptr.tobytes(),loaded.W.indices.tobytes(),loaded.W.values.tobytes(),loaded.M.tobytes()) if hasattr(loaded.W,'indptr') else (loaded.W.tobytes(),loaded.M.tobytes())
                    self.assertEqual(actual,arrays)
                    self.assertEqual(pickle.dumps(restored,protocol=5),pickle.dumps(expected,protocol=5))
                self.m._STATES.clear()
                with patch.object(self.m,'train',wraps=self.m.train) as fit:
                    new_namespace=self.call()
                self.assertEqual(fit.call_count,1)
                self.assertEqual(pickle.dumps(new_namespace,protocol=5),pickle.dumps(expected,protocol=5))
                self.assertEqual(len(list(Path(directory).glob('*.npz'))),2)
                self.assertEqual(hashlib.sha256(original.read_bytes()).digest(),before)

    def test_same_cold_key_trains_once(self):
        entered=threading.Event();release=threading.Event();train=self.m.train
        def actual_train(*a,**kw):entered.set();self.assertTrue(release.wait(3));return train(*a,**kw)
        with patch.object(self.m,'train',side_effect=actual_train) as calls,ThreadPoolExecutor(2) as pool:
            first=pool.submit(self.call,73,0);self.assertTrue(entered.wait(2))
            second=pool.submit(self.call,74,0);release.set()
            values=[first.result(5),second.result(5)]
        self.assertEqual(calls.call_count,1)
        self.assertEqual(self.m._STATE_FLIGHTS,{})
        self.assertEqual(values,[self.call(73,0),self.call(74,0)])

    def test_ready_transform_does_not_wait_for_cold_build(self):
        expected=self.call(73,0);entered=threading.Event();release=threading.Event();train=self.m.train
        def blocked(*a,**kw):entered.set();self.assertTrue(release.wait(3));return train(*a,**kw)
        with patch.object(self.m,'train',side_effect=blocked),ThreadPoolExecutor(2) as pool:
            cold=pool.submit(self.call,97,1);self.assertTrue(entered.wait(2))
            try:self.assertEqual(pool.submit(self.call,73,0).result(1),expected)
            finally:release.set();cold.result(5)

    def test_existing_real_pool_budget_allows_multiple_cold_fits(self):
        from brain_eml.init_batch import runtime_settings
        self.m._TRAIN_ADMISSION=None
        with patch.object(self.m,'runtime_settings',side_effect=runtime_settings),patch.object(self.m,'admission',side_effect=lambda **kw:admission(**kw,available=130*1024,cpu_limit=112)):
            leases=[self.m._cold_build_slot() for _ in range(9)]
            try:
                for lease in leases:lease.__enter__()
                self.assertEqual(self.m._TRAIN_ACTIVE,9)
            finally:
                for lease in reversed(leases):lease.__exit__(None,None,None)
        options=self.m._TRAIN_ADMISSION
        self.assertEqual(options['per_fit_mib'],10240)
        self.assertEqual(options['memory_budget_mib'],327680)
        self.assertEqual(options['reserve_mib'],32768)
        self.assertEqual(self.m._TRAIN_ACTIVE,0)

    def test_lower_available_memory_reduces_live_cold_admission(self):
        available=[16384];entered=threading.Event()
        def reserve():
            with self.m._cold_build_slot():entered.set();return self.m._TRAIN_ACTIVE
        with patch.object(self.m,'admission',side_effect=lambda **kw:admission(**kw,available=available[0],cpu_limit=4)),ThreadPoolExecutor(1) as pool:
            first=self.m._cold_build_slot();first.__enter__()
            try:
                available[0]=3072 # 2048 per-fit +1024 host reserve permits one.
                second=pool.submit(reserve)
                self.assertFalse(entered.wait(.15),'stale initial capacity admitted an extra cold fit')
            finally:first.__exit__(None,None,None)
            self.assertEqual(second.result(2),1)
        self.assertEqual(self.m._TRAIN_ACTIVE,0)

    def test_memory_refusal_releases_failed_flight_without_poisoning_state(self):
        with patch.object(self.m,'admission',side_effect=MemoryError('fixture preserve reserve')):
            with self.assertRaises(MemoryError):self.call()
        self.assertEqual(self.m._STATE_FLIGHTS,{})
        self.assertTrue(self.call())

    def test_real_coordinator_cancellation_waits_for_model_state_publication(self):
        from test_init_cache_client import TREE, actual
        scope=actual(['_env_int'],os=os,asyncio=asyncio,_cf=cf)
        cls=next(n for n in TREE.body if isinstance(n,ast.ClassDef) and n.name=='_RuntimeCoordinator')
        exec(compile(ast.Module(body=[cls],type_ignores=[]),'actual-coordinator','exec'),scope)
        entered=threading.Event();release=threading.Event();train=self.m.train
        def blocked(*a,**kw):entered.set();self.assertTrue(release.wait(3));return train(*a,**kw)
        async def run():
            coordinator=scope['_RuntimeCoordinator'](102,model_limit=2)
            try:
                task=asyncio.create_task(coordinator.run_model(self.call))
                deadline=time.monotonic()+2
                while not entered.is_set():
                    self.assertLess(time.monotonic(),deadline);await asyncio.sleep(.001)
                task.cancel();await asyncio.sleep(.01)
                self.assertFalse(task.done());self.assertEqual(coordinator.model_active,1)
                release.set()
                with self.assertRaises(asyncio.CancelledError):await task
                self.assertEqual(coordinator.model_active,0)
                self.assertEqual(self.m._STATE_FLIGHTS,{})
                self.assertTrue(self.call())
            finally:release.set();coordinator.shutdown()
        with patch.object(self.m,'train',side_effect=blocked):asyncio.run(run())

    def test_failure_is_shared_and_flight_is_released(self):
        error=RuntimeError('fixture cold-fit failure');entered=threading.Event();release=threading.Event()
        def fail(*a,**kw):entered.set();self.assertTrue(release.wait(3));raise error
        with patch.object(self.m,'train',side_effect=fail),ThreadPoolExecutor(2) as pool:
            first=pool.submit(self.call);self.assertTrue(entered.wait(2));second=pool.submit(self.call)
            # The second task may start after release; either path must preserve
            # the same Throwable and clear the failed key instead of caching it.
            release.set()
            for f in (first,second):
                with self.assertRaises(RuntimeError) as caught:f.result(5)
                self.assertIs(caught.exception,error)
        self.assertEqual(self.m._STATE_FLIGHTS,{})
        self.assertTrue(self.call())

    def test_reload_and_feature_cache_eviction_do_not_mix_snapshots(self):
        expected=self.call(73,0)
        revised=[dict(r) for r in self.dataset]
        for row in revised:row['actual_value']=.97
        features=self.m.FeatureIndex(revised,cache_rows=1)
        ts=self.di['np_rates']['dates_ns'];ctx={(key,):1 for t in ts for key in features.features(int(t),3600)}
        revised_di=dict(self.di,full_dataset=revised,ctx_index=ctx)
        other=self.call(73,0,revised_di,revised)
        with ThreadPoolExecutor(4) as pool:
            futures=[pool.submit(self.call,73,0,revised_di,revised),pool.submit(self.call,73,0),pool.submit(self.call,73,0,revised_di,revised),pool.submit(self.call,73,0)]
            self.assertEqual([f.result(5) for f in futures],[other,expected,other,expected])
            dates=list(ts)*3
            parallel=list(pool.map(lambda t:features.features(int(t),3600),dates))
        self.assertEqual(parallel,[features.features(int(t),3600) for t in dates])


if __name__=='__main__':unittest.main()
