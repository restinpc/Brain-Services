import json
import math
from datetime import datetime
import unittest
from test_incident_20261211_services import FakeEngine
import reverse_learning as rl


class ReverseNumericSafety(unittest.IsolatedAsyncioTestCase):
    async def test_invalid_universe_cannot_enter_database(self):
        for value in (float('nan'), float('inf'), -float('inf'), None):
            engine = FakeEngine(); store = rl.ReverseStore(engine, port=8942)
            with self.assertRaises((RuntimeError, ValueError, TypeError)):
                await store.save_universe(pair=4, day_flag=0, control_date=datetime(2026,1,1), params_hash='fixture',
                    universe={'x': value}, precision_val=.95, iterations=1, extremum_cnt=1,
                    history_window=1, active_tail=0, precision_metric='mean', init_mode='mode0', step_size=.1, target_precision=.95)
            self.assertEqual(engine.entries, 0)
            self.assertEqual(store._universe_cache, {})

    async def test_invalid_stored_universe_is_an_error_not_an_empty_model(self):
        for value in (float('nan'), float('inf'), None):
            engine = FakeEngine(row={'universe_json': json.dumps({'x':value}), 'precision_val':.95})
            store = rl.ReverseStore(engine, port=8942)
            with self.assertRaisesRegex(RuntimeError, 'REVERSE_UNIVERSE_INVALID'):
                await store.load_universe(pair=4, day_flag=0, control_date=datetime(2026,1,1), params_hash='fixture')
            self.assertEqual(store._universe_cache, {})

    def test_large_finite_weights_remain_valid_without_clipping(self):
        weights = {'x':-5.1e53,'y':1.1583e39,'z':3.1872852e41}
        before = dict(weights)
        rl._validate_universe(weights,.95)
        self.assertEqual(weights,before)
