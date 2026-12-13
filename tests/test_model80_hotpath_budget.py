"""Exact output parity and measured lock-lookup reduction, synthetic history."""
import os
from pathlib import Path
import pickle
import time
import unittest
from datetime import timedelta
from test_model80_batch_prefix import module, fixture
import request_runtime


class Model80HotpathBudget(unittest.TestCase):
    def test_exact_baseline_outputs_with_one_lookup_per_date(self):
        path = os.environ.get('MODEL80_STABILITY_BASELINE', '')
        if not path or not Path(path).is_file():
            self.skipTest('exact pre-change Model80 source required')
        original = module(Path(path).read_text(encoding='utf-8-sig'))
        candidate = module()
        rows, index, base = fixture()
        dates = [base+timedelta(hours=h) for h in range(500, 508)]
        results, counts, seconds = [], [], []
        for namespace in (original, candidate):
            count = [0]
            lookup = namespace['_rate_timestamp_first_index']
            def counted(value):
                count[0] += 1
                return lookup(value)
            namespace['_rate_timestamp_first_index'] = counted
            start = time.perf_counter()
            prefixes = {}
            results.append([namespace['_compute_all_slots_for_date'](rows, d, index, prefixes) for d in dates])
            seconds.append(time.perf_counter()-start)
            counts.append(count[0])
        self.assertEqual(pickle.dumps(results[0], protocol=5), pickle.dumps(results[1], protocol=5))
        self.assertTrue(any(sum(map(len, cube.values())) for cube in results[1]))
        self.assertEqual(counts[1], len(dates))
        self.assertGreater(counts[0], counts[1])
        print(dict(bitwise_equal=True, original_lookups=counts[0], candidate_lookups=counts[1], original_seconds=seconds[0], candidate_seconds=seconds[1]))

    def test_expired_native_work_stops_without_poisoning_batch_cache(self):
        candidate = module()
        rows, index, base = fixture()
        date = base+timedelta(hours=505)
        token = request_runtime._DEADLINE.set(time.monotonic()-1)
        try:
            with self.assertRaisesRegex(RuntimeError, 'SERVICE_REQUEST_DEADLINE'):
                candidate['batch_model']([], rows, [date], type=0, var=3, dataset_index=index)
        finally:
            request_runtime._DEADLINE.reset(token)
        self.assertEqual(candidate['_BATCH_CACHE'], {})
        self.assertEqual(candidate['_BATCH_FLIGHTS'], {})
        self.assertTrue(candidate['batch_model']([], rows, [date], type=0, var=3, dataset_index=index)[date])
