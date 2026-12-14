"""Batch-local prefix reuse must preserve the original per-date FP64 stream."""
from collections import OrderedDict
from concurrent.futures import Future
from datetime import datetime, timedelta, timezone
import pickle
import time
import unittest

import numpy as np
from tests.test_model80_hotloop_candidate import _module_for, _SOURCE


EXTRA = {'_ctx_reverse', '_current_rows', '_previous_direction', '_mode1_score',
         '_add_code', '_compute_all_slots_for_date', '_dataset_token',
         '_runtime_cache_token', '_cached_cube', '_native_cache_for', 'batch_model'}


def module(source=_SOURCE):
    ns = _module_for(source, extra_functions=EXTRA)
    ns.update(TYPES_RANGE=list(range(5)), Future=Future,
              _BATCH_CACHE=OrderedDict(), _BATCH_FLIGHTS={}, _BATCH_CACHE_MAX=1,
              _NATIVE_PREP_CACHE=OrderedDict(), _NATIVE_PREP_FLIGHTS={},
              _nlp_cfg=lambda: {'train_cutoff': datetime(2000, 1, 1)})
    return ns


class Counted(list):
    visits = 0

    def __getitem__(self, key):
        type(self).visits += 1
        return super().__getitem__(key)

    def __iter__(self):
        # Native preparation visits rows by iteration rather than __getitem__.
        for value in super().__iter__():
            type(self).visits += 1
            yield value


def fixture(daily=False, aware=False):
    base = datetime(2025, 1, 1, tzinfo=timezone.utc if aware else None)
    source = []
    for hour in list(range(0, 480, 4)) + list(range(480, 550)):
        for event in range(3):
            for copy in range(3 if hour >= 480 else 1):
                source.append(dict(date=base+timedelta(hours=hour, minutes=copy*3),
                                   event_type=f'e{event}', quality_score=[.2,.65,1.2][event],
                                   topic_focus=[.2,.5,.8][event], cluster_similarity=.8,
                                   novelty=.4, confirmation_count=event+1))
    source.sort(key=lambda row: row['date'])
    by_key = {f'e{e}': Counted(row for row in source if row['event_type']==f'e{e}') for e in range(3)}
    stamps = np.array([int((base+timedelta(hours=i//2)).timestamp()) for i in range(1200)], dtype=np.int64)
    rates = dict(dates_ns=stamps, open=np.ones(1200), close=np.array(([0.,2.]*600)),
                 t1=np.array(([1e16,1e-9,-1e16,17.25]*300)),
                 ext_min=np.array(([False,True]*600)), ext_max=np.array(([True,False]*600)))
    index = dict(by_key=by_key, key_dates={k:[r['date'] for r in v] for k,v in by_key.items()},
                 ctx_index={str(e):{'id':e+1,'event_type':f'e{e}'} for e in range(3)},
                 full_dataset=source, dates=[r['date'] for r in source], np_rates=rates,
                 dataset_timestamps=np.array([int(r['date'].timestamp()) for r in source]),
                 is_daily=daily, rates_table='fixture')
    return source, index, base


class Model80BatchPrefixTest(unittest.TestCase):
    def compare_dates(self, daily=False, unordered=False, aware=False):
        ns=module(); source,index,base=fixture(daily,aware)
        if aware: ns['_nlp_cfg']=lambda:{'train_cutoff':datetime(2000,1,1,tzinfo=timezone.utc)}
        dates=[base+timedelta(hours=hour,minutes=30 if hour%2 else 0) for hour in range(500,524)]
        if daily: dates=[base+timedelta(days=day) for day in range(20,24)]
        if unordered: dates=dates[::2]+dates[::-2]+dates[:2]
        Counted.visits=0; start=time.perf_counter()
        expected=[ns['_compute_all_slots_for_date'](source,dt,index) for dt in dates]
        old_visits=Counted.visits;old_seconds=time.perf_counter()-start
        Counted.visits=0;start=time.perf_counter();prefixes={};native_cache={}
        actual=[ns['_compute_all_slots_for_date'](source,dt,index,prefixes,native_cache) for dt in dates]
        new_seconds=time.perf_counter()-start;new_visits=Counted.visits
        self.assertEqual(pickle.dumps(actual,protocol=5),pickle.dumps(expected,protocol=5))
        self.assertTrue(any(sum(map(len,cube.values())) for cube in actual),'Vacuous outputs')
        if not aware and not unordered:
            self.assertLess(new_visits,old_visits)
        if aware: self.assertEqual(prefixes,{})
        print(dict(daily=daily,unordered=unordered,aware=aware,bitwise_equal=True,
                   old_visits=old_visits,new_visits=new_visits,
                   old_seconds=round(old_seconds,4),new_seconds=round(new_seconds,4)))

    def test_hourly_all_slots_exact_row_order(self): self.compare_dates()
    def test_daily_all_slots(self): self.compare_dates(daily=True)
    def test_unsorted_repeated_dates_reset_regressing_prefix(self): self.compare_dates(unordered=True)
    def test_timezone_aware_inputs_keep_original_path(self): self.compare_dates(aware=True)

    def test_public_batch_matches_original_and_invalidates_new_snapshot(self):
        ns=module();source,index,base=fixture();dates=[base+timedelta(hours=h) for h in range(500,505)]
        def verify(rows,di):
            expected={dt:ns['_compute_all_slots_for_date'](rows,dt,di) for dt in dates}
            for calc_type in range(5):
                for var in range(8):
                    result=ns['batch_model']([],rows,dates,type=calc_type,var=var,dataset_index=di)
                    self.assertEqual(pickle.dumps(result,protocol=5),pickle.dumps({dt:expected[dt][calc_type,var] for dt in dates},protocol=5))
            self.assertEqual(len(ns['_BATCH_CACHE']),1)
        verify(source,index)
        changed=[dict(row,quality_score=.3) for row in source]
        changed_index=dict(index,full_dataset=changed,by_key={k:Counted(row for row in changed if row['event_type']==k) for k in index['by_key']})
        verify(changed,changed_index)

    def test_failed_batch_does_not_publish_partial_prefix_or_poison_retry(self):
        ns=module();source,index,base=fixture();dates=[base+timedelta(hours=h) for h in range(500,503)]
        original=ns['_compute_all_slots_for_date'];calls=0
        def fail_second(*args):
            nonlocal calls
            calls+=1
            if calls==2: raise RuntimeError('fixture failure after first prefix')
            return original(*args)
        ns['_compute_all_slots_for_date']=fail_second
        with self.assertRaisesRegex(RuntimeError,'fixture failure'):
            ns['batch_model']([],source,dates,type=3,var=7,dataset_index=index)
        self.assertEqual(ns['_BATCH_CACHE'],{})
        self.assertEqual(ns['_BATCH_FLIGHTS'],{})
        ns['_compute_all_slots_for_date']=original
        actual=ns['batch_model']([],source,dates,type=3,var=7,dataset_index=index)
        self.assertEqual(actual,{dt:original(source,dt,index)[3,7] for dt in dates})


if __name__=='__main__': unittest.main()
