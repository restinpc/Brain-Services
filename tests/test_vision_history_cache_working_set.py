"""Bounded CV working set; real history_for with synthetic history loads."""
from itertools import product
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

import numpy as np

from test_vision_history_cache_replay import load_model


# Sanitized observed key order: public pair/day/type identifiers only. No dates,
# request payloads, result values, node identity or private SQL are fixtures.
KEY_ORDER = (
    (1,1,0),(1,0,0),(4,1,1),(4,1,2),(4,0,0),(1,0,1),(3,1,2),
    (4,1,4),(4,0,3),(3,1,2),(1,0,3),(3,1,1),(1,0,0),(4,1,1),
    (4,1,2),(4,0,0),(3,1,4),(1,0,4),(1,0,1),(4,0,4),(3,0,1),
    (3,0,2),(3,1,4),(1,0,5),(4,1,4),(1,0,6),(1,0,2),(1,0,4),
    (1,0,3),(1,0,5),(1,0,6),(1,0,2),(1,0,6),(1,0,4),(1,0,5),
    (1,0,6),(1,0,5),(1,0,4),(3,0,5),(3,0,3),(3,0,4),(4,0,0),
    (1,0,1),(4,0,1),(4,0,2),(3,0,6),(3,0,0),(4,0,3),(3,0,1),
    (3,0,2),(4,0,4),(1,0,4),(4,0,5),
)
WORKING_SET = tuple(product((1,3,4), (0,1), range(7)))
SUFFIXES = {1:'eur_usd', 3:'btc_usd', 4:'eth_usd'}


def configured(model, capacity=None):
    vc, _ = load_model(model)
    if capacity is not None:
        vc._CACHE_LIMIT = capacity
    clock = [100.0]
    vc.time = SimpleNamespace(monotonic=lambda: clock[0], thread_time=lambda: 0.0)
    vc.index_table_name = lambda algorithm, table: table.replace('brain_rates', f'brain_index{algorithm}')
    vc._fingerprint = Mock(return_value=(3,10))
    vc._load_history = Mock(side_effect=lambda *args: object())
    snapshots = {(p,d):dict(dates_ns=np.array([1,2,3]),t1=np.array([0.1,0.2,0.3]))
                 for p,d in product((1,3,4), (0,1))}
    return vc, clock, snapshots


def lookup(vc, snapshots, key):
    pair, day, algorithm = key
    table = 'brain_rates_'+SUFFIXES[pair]+('_day' if day else '')
    return vc.history_for(snapshots[pair,day],algorithm=algorithm,rates_table=table)


class VisionWorkingSetTests(unittest.TestCase):
    def test_sanitized_observed_order_does_not_rebuild_evicted_histories(self):
        for model in (96,98):
            with self.subTest(model=model):
                previous, _, snapshots = configured(model, capacity=8)
                for key in KEY_ORDER:
                    lookup(previous,snapshots,key)
                self.assertEqual(previous._load_history.call_count,41)
                current, _, snapshots = configured(model)
                self.assertEqual(current._CACHE_LIMIT,len(WORKING_SET))
                for key in KEY_ORDER:
                    lookup(current,snapshots,key)
                self.assertEqual(current._load_history.call_count,len(set(KEY_ORDER)))
                self.assertEqual(current._load_history.call_count,27)

    def test_all_42_keys_share_ready_histories_and_keep_source_refresh(self):
        for model in (96,98):
            with self.subTest(model=model):
                vc, clock, snapshots = configured(model)
                original = {key:lookup(vc,snapshots,key) for key in WORKING_SET}
                self.assertEqual(len(vc._CACHE),42)
                for key in reversed(WORKING_SET):
                    self.assertIs(lookup(vc,snapshots,key),original[key])
                self.assertEqual(vc._fingerprint.call_count,42)
                self.assertEqual(vc._load_history.call_count,42)
                clock[0] += 61
                for key in WORKING_SET:
                    self.assertIs(lookup(vc,snapshots,key),original[key])
                self.assertEqual(vc._fingerprint.call_count,84)
                self.assertEqual(vc._load_history.call_count,42)
                # The same count/max-date guard still rebuilds a changed source.
                clock[0] += 61
                vc._fingerprint.return_value = (4,11)
                changed = lookup(vc,snapshots,WORKING_SET[0])
                self.assertIsNot(changed,original[WORKING_SET[0]])
                self.assertEqual(vc._load_history.call_count,43)

    def test_rates_generation_and_explicit_invalidation_still_replace_histories(self):
        for model in (96,98):
            with self.subTest(model=model):
                vc, _, snapshots = configured(model)
                original = {key:lookup(vc,snapshots,key) for key in WORKING_SET}
                snapshots[1,0]['t1'] = np.array([0.1,0.2,9.0])
                for key in WORKING_SET:
                    result = lookup(vc,snapshots,key)
                    if key[:2] == (1,0):
                        self.assertIsNot(result,original[key])
                    else:
                        self.assertIs(result,original[key])
                self.assertEqual(vc._load_history.call_count,49)
                vc.invalidate()
                self.assertFalse(vc._CACHE)
                for key in WORKING_SET:
                    self.assertIsNot(lookup(vc,snapshots,key),original[key])
                self.assertEqual(vc._load_history.call_count,91)
                self.assertEqual(len(vc._CACHE),42)


if __name__ == '__main__':
    unittest.main()
