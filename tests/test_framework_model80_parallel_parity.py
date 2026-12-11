"""Independent real Model80 batch calls must retain exact FP64 outputs.

Uses the existing synthetic chronological fixture, not production news or rates.
The aim is correctness of parallel dispatch, not a production speed benchmark.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
import pickle
import threading
import unittest
from unittest.mock import patch

from test_model80_batch_prefix import fixture
from test_v74_model80_singleflight import model80


class Model80ParallelParity(unittest.TestCase):
    def test_independent_batches_parallel_match_sequential(self):
        rows,index,base=fixture()
        jobs=[(t,v,[base+timedelta(hours=h) for h in range(500+j,508+j)])
              for j,(t,v) in enumerate([(0,3),(1,5),(3,7),(4,7)])]
        def clear():
            with model80._CACHE_LOCK:
                model80._BATCH_CACHE.clear()
                model80._SINGLE_CACHE.clear()
                model80._RATE_TS_INDEX_CACHE.clear()
        def run(job):
            t,v,dates=job
            return model80.batch_model([],rows,dates,type=t,var=v,dataset_index=index)
        with patch.object(model80,'_nlp_cfg',return_value={'train_cutoff':base-timedelta(days=1)}):
            clear()
            expected=list(map(run,jobs))
            self.assertTrue(all(any(result.values()) for result in expected), 'nonempty outputs required')
            clear()
            compute=model80._compute_all_slots_for_date
            entered=threading.Barrier(4)
            def overlapping(*args,**kwargs):
                entered.wait(5)
                return compute(*args,**kwargs)
            with patch.object(model80,'_compute_all_slots_for_date',side_effect=overlapping),ThreadPoolExecutor(max_workers=4) as pool:
                actual=list(pool.map(run,jobs))
            self.assertEqual(pickle.dumps(actual,protocol=5),pickle.dumps(expected,protocol=5))
            clear()


if __name__=='__main__':unittest.main()
