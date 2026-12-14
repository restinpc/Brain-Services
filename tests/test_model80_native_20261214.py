"""Ordered native sums must match the original Python FP64 operation stream."""
import os
import asyncio
import threading
import time
import gc
import weakref
from concurrent.futures import ThreadPoolExecutor
from collections import OrderedDict
from pathlib import Path
import pickle
import sys
import unittest
import numpy as np
from datetime import datetime, timedelta
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'80'))
import analog_native
from test_model80_batch_prefix import module,fixture
import request_runtime


class SharedCubeCancellation(unittest.IsolatedAsyncioTestCase):
    async def test_explicitly_disposable_subscribers_cancel_without_publishing_partial_cube(self):
        namespace=module();group=request_runtime.BoundedSingleFlight(retain_on_disconnect=False)
        cache=OrderedDict();flights={};entered=threading.Event();release=threading.Event();finished=threading.Event();calls=[]
        def compute():
            calls.append(1);entered.set()
            try:
                while not release.wait(.005):request_runtime.check_deadline()
                return 42
            finally:finished.set()
        def cube():return namespace['_cached_cube'](cache,flights,1,'same-cube',compute)
        async def caller(key,budget):
            token=request_runtime._DEADLINE.set(time.monotonic()+budget)
            try:return await group.run(key,lambda:request_runtime.run_worker(None,cube))
            finally:request_runtime._DEADLINE.reset(token)
        owner=asyncio.create_task(caller('type0',.04))
        while not entered.is_set():await asyncio.sleep(.001)
        follower=asyncio.create_task(caller('type2',.06))
        try:
            replies=await asyncio.gather(owner,follower,return_exceptions=True)
            self.assertTrue(all(isinstance(reply,RuntimeError) and str(reply)=='SERVICE_REQUEST_DEADLINE' for reply in replies))
            for _ in range(100):
                if finished.is_set() and not flights:break
                await asyncio.sleep(.005)
            self.assertTrue(finished.is_set());self.assertFalse(flights);self.assertFalse(cache)
            self.assertEqual(calls,[1])
        finally:
            release.set();await asyncio.gather(owner,follower,return_exceptions=True)

    async def test_cancelled_http_key_does_not_abort_cube_used_by_another_key(self):
        namespace=module();group=request_runtime.BoundedSingleFlight()
        cache=OrderedDict();flights={};entered=threading.Event();release=threading.Event();calls=[]
        def compute():
            calls.append(1);entered.set()
            while not release.wait(.005):request_runtime.check_deadline()
            request_runtime.check_deadline();return 42
        def cube():return namespace['_cached_cube'](cache,flights,1,'same-cube',compute)
        async def caller(key,budget):
            token=request_runtime._DEADLINE.set(time.monotonic()+budget)
            try:return await group.run(key,lambda:request_runtime.run_worker(None,cube))
            finally:request_runtime._DEADLINE.reset(token)
        owner=asyncio.create_task(caller('type0',.04))
        while not entered.is_set():await asyncio.sleep(.001)
        follower=asyncio.create_task(caller('type2',.5))
        try:
            await asyncio.sleep(.08);release.set()
            with self.assertRaisesRegex(RuntimeError,'SERVICE_REQUEST_DEADLINE'):await owner
            self.assertEqual(await follower,42)
            self.assertEqual(calls,[1])
        finally:
            release.set();await asyncio.gather(owner,follower,return_exceptions=True)


class NativeAnalogParity(unittest.TestCase):
    def test_nine_readers_share_one_readonly_preparation(self):
        rows,index,_=fixture();index['native_snapshot_token']=index['by_key']
        ns=module();barrier=threading.Barrier(9)
        original=analog_native.prepare_snapshot
        def prepare(*args):
            time.sleep(.025)
            return original(*args)
        def read():
            barrier.wait(timeout=5)
            cache=ns['_native_cache_for'](dict(index))
            return cache,tuple(tuple(a.tobytes() for a in c)for c in cache['entries'].values())
        with patch.object(analog_native,'prepare_snapshot',side_effect=prepare)as called:
            with ThreadPoolExecutor(max_workers=9)as pool:values=list(pool.map(lambda _:read(),range(9)))
        self.assertEqual(called.call_count,1)
        self.assertTrue(all(v[1]==values[0][1] for v in values))
        self.assertEqual(len({id(v[0]['entries'])for v in values}),9)
        self.assertFalse(ns['_NATIVE_PREP_FLIGHTS'])
        column=next(iter(values[0][0]['entries'].values()))[0]
        self.assertFalse(column.flags.writeable)
        with self.assertRaises(ValueError):column[0]=0

    def test_refresh_generation_pins_old_reader_then_releases_old_arrays(self):
        rows,index,_=fixture();index['native_snapshot_token']=index['by_key']
        ns=module();old_reader=ns['_native_cache_for'](index)
        old_column=weakref.ref(next(iter(old_reader['entries'].values()))[0])
        old_bits=old_column().tobytes()
        # Framework's refresh contract replaces group/date/source containers.
        rows2,index2,_=fixture();index2['native_snapshot_token']=index2['by_key']
        new_reader=ns['_native_cache_for'](index2)
        self.assertEqual(len(ns['_NATIVE_PREP_CACHE']),1)
        self.assertIs(next(iter(ns['_NATIVE_PREP_CACHE'].values()))['owner'],index2['by_key'])
        self.assertEqual(old_column().tobytes(),old_bits)
        self.assertIsNot(old_column(),next(iter(new_reader['entries'].values()))[0])
        del old_reader;gc.collect()
        self.assertIsNone(old_column(),'evicted generation must not leak arrays')
        self.assertTrue(new_reader['entries'])

    def test_explicit_snapshot_preparation_reused_and_generation_change_rebuilt(self):
        rows,index,base=fixture();index['native_snapshot_token']=index['by_key']
        ns=module();dates=[base+timedelta(hours=h) for h in (500,505,510)]
        original=analog_native.prepare_snapshot
        with patch.object(analog_native,'prepare_snapshot',wraps=original) as prepare:
            ns['batch_model']([],rows,dates,dataset_index=index)
            first=pickle.dumps(list(ns['_BATCH_CACHE'].values()))
            ns['_BATCH_CACHE'].clear()
            ns['batch_model']([],rows,dates,dataset_index=index)
            self.assertEqual(first,pickle.dumps(list(ns['_BATCH_CACHE'].values())))
            self.assertEqual(prepare.call_count,1)
            index2=dict(index,by_key={k:list(v) for k,v in index['by_key'].items()})
            index2['native_snapshot_token']=index2['by_key']
            # A fresh source generation has its own output key as in Framework.
            index2['full_dataset']=list(rows)
            ns['batch_model']([],index2['full_dataset'],dates,dataset_index=index2)
            self.assertEqual(prepare.call_count,2)
        self.assertEqual(len(ns['_NATIVE_PREP_CACHE']),1)

    def test_prepared_snapshot_all_slots_bitwise_and_readonly_arrays(self):
        for daily in (False,True):
            rows,index,base=fixture(daily=daily)
            dates=[base+timedelta(hours=h) for h in (500,505,510)]
            plain,shared=module(),module()
            plain['batch_model']([],rows,dates,dataset_index=index)
            index['native_snapshot_token']=index['by_key']
            shared['batch_model']([],rows,dates,dataset_index=index)
            self.assertEqual(pickle.dumps(list(plain['_BATCH_CACHE'].values())),
                             pickle.dumps(list(shared['_BATCH_CACHE'].values())))
            prepared=next(iter(shared['_NATIVE_PREP_CACHE'].values()))
            for columns in prepared['entries'].values():
                self.assertTrue(all(not c.flags.writeable for c in columns))
            self.assertIs(prepared['owner'],index['by_key'])

    def test_frame_blocks_reuse_exact_conversions_and_evict_within_byte_budget(self):
        units=np.array([-2,-1,0,1,4095,4096,9000],dtype=np.int64)+datetime(2025,1,1).toordinal()*24
        cache=analog_native._FrameTimestampCache()
        expected=np.array([analog_native._frame_timestamp(int(u),False) for u in units])
        original=analog_native._frame_timestamp
        with patch.object(analog_native,'_frame_timestamp',wraps=original) as convert:
            self.assertTrue(np.array_equal(cache.convert(units,False),expected))
            first_calls=convert.call_count
            self.assertEqual(first_calls,len(units))
            self.assertTrue(np.array_equal(cache.convert(units,False),expected))
            self.assertEqual(convert.call_count,first_calls)
        with patch.object(analog_native,'FRAME_CACHE_BYTES',cache.block_bytes):
            cache=analog_native._FrameTimestampCache()
            self.assertTrue(np.array_equal(cache.convert(units,False),expected))
            self.assertLessEqual(cache.bytes,analog_native.FRAME_CACHE_BYTES)
            self.assertTrue(np.array_equal(cache.convert(units,False),expected))

    def test_frame_blocks_isolate_daily_hourly_and_failed_conversion(self):
        cache=analog_native._FrameTimestampCache()
        unit=datetime(2025,1,1).toordinal()
        for daily in (True,False,True):
            units=np.array([unit,unit+1],dtype=np.int64)
            self.assertEqual(cache.convert(units,daily).tolist(),
                             [analog_native._frame_timestamp(int(u),daily) for u in units])
        with self.assertRaises((ValueError,OverflowError)):
            cache.convert(np.array([0],dtype=np.int64),True)
        units=np.array([unit],dtype=np.int64)
        self.assertEqual(cache.convert(units,True)[0],analog_native._frame_timestamp(unit,True))

    def test_civil_frame_dedup_matches_exact_python_historical_dst_and_fold(self):
        previous=os.environ.get('TZ')
        try:
            for zone in ('UTC','Europe/Moscow','America/New_York','Asia/Shanghai'):
                os.environ['TZ']=zone;time.tzset()
                for date in (datetime(1957,1,10,11,59,59,999999),
                             datetime(1969,12,31,23,59,59,999999),
                             datetime(1991,3,31,2,30),datetime(2011,3,27,2,30),
                             datetime(2025,3,9,2,30),datetime(2025,11,2,1,30,fold=1)):
                    for daily in (False,True):
                        for shift in (0,1,12):
                            delta=timedelta(days=shift) if daily else timedelta(hours=shift)
                            shifted=date+delta
                            frame=shifted.replace(hour=0,minute=0,second=0,microsecond=0) if daily else shifted.replace(minute=0,second=0,microsecond=0)
                            unit=date.toordinal() if daily else date.toordinal()*24+date.hour
                            self.assertEqual(analog_native._frame_timestamp(unit+shift,daily),int(frame.timestamp()))
        finally:
            if previous is None:os.environ.pop('TZ',None)
            else:os.environ['TZ']=previous
            time.tzset()

    def test_all_slots_cold_batch_bitwise_original(self):
        source=Path(os.environ['MODEL80_STABILITY_BASELINE']).read_text()
        old,new=module(source),module()
        rows,index,base=fixture()
        dates=[base+timedelta(hours=h,minutes=30 if h%2 else 0) for h in range(500,524)]
        results=[]
        for namespace in (old,new):
            namespace['batch_model']([],rows,dates,dataset_index=index)
            # Cache keys contain process-specific dataset identity, unchanged here.
            results.append(pickle.dumps(list(namespace['_BATCH_CACHE'].values()),protocol=5))
        self.assertEqual(results[0],results[1])
        self.assertTrue(analog_native._kernel.signatures,'native path was not exercised')

    def test_prefix_tail_duplicate_timestamps_large_finite_and_rounding(self):
        old=module(Path(os.environ['MODEL80_STABILITY_BASELINE']).read_text());new=module()
        for daily in (False,True):
            rows,index,base=fixture(daily=daily)
            rates=index['np_rates'];rates['t1'][::3]=3.1872852e41;rates['t1'][1::7]=-5.1e53
            for shift in (0,1,12):
                for ext in ('ext_min','ext_max'):
                    dates=index['key_dates']['e0'];analogs=index['by_key']['e0'];date=base+timedelta(hours=505,minutes=30)
                    kw=dict(is_daily=daily,np_rates=rates,ext_name=ext,start_index=3,stop_index=len(analogs)-2)
                    expected=old['_aggregate_analogs_by_var'](analogs,dates,date,dates[-8],shift,**kw)
                    cache={};actual=new['_aggregate_analogs_by_var'](analogs,dates,date,dates[-8],shift,native_cache=cache,**kw)
                    self.assertEqual(pickle.dumps(expected),pickle.dumps(actual))
                    self.assertLessEqual(cache['peak_bytes'],analog_native.MAX_BYTES)

    def test_pre_epoch_local_and_utc_dates_keep_exact_datetime_semantics(self):
        import time
        previous=os.environ.get('TZ')
        try:
            for zone in ('UTC','Europe/Moscow','America/New_York'):
                os.environ['TZ']=zone;time.tzset()
                rows,index,base=fixture();rows[0]['date']=base.replace(year=1957)
                for key in index['key_dates']:
                    index['key_dates'][key]=[r['date'] for r in index['by_key'][key]]
                old=module(Path(os.environ['MODEL80_STABILITY_BASELINE']).read_text());new=module()
                date=base+timedelta(hours=505,minutes=30)
                expected=old['_compute_all_slots_for_date'](rows,date,index)
                actual=new['_compute_all_slots_for_date'](rows,date,index)
                self.assertEqual(pickle.dumps(expected),pickle.dumps(actual))
        finally:
            if previous is None:os.environ.pop('TZ',None)
            else:os.environ['TZ']=previous
            time.tzset()

    def test_foreign_timezones_keep_reference_path(self):
        rows,index,base=fixture(aware=True)
        self.assertIsNone(analog_native.aggregate(rows,index['dates'],base,None,0,False,index['np_rates'],'ext_min',0,None,None,{},lambda row:255))

    def test_no_parallel_reduction_or_fast_math(self):
        options=analog_native._kernel.targetoptions
        self.assertFalse(options.get('fastmath',False))
        self.assertFalse(options.get('parallel',False))
        self.assertTrue(options['nogil'])
