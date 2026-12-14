"""Ordered native sums must match the original Python FP64 operation stream."""
import os
import asyncio
import threading
import time
from collections import OrderedDict
from pathlib import Path
import pickle
import sys
import unittest
from datetime import datetime, timedelta
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'80'))
import analog_native
from test_model80_batch_prefix import module,fixture
import request_runtime


class SharedCubeCancellation(unittest.IsolatedAsyncioTestCase):
    async def test_last_subscribers_cancel_without_publishing_partial_cube(self):
        namespace=module();group=request_runtime.BoundedSingleFlight()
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
