from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

import numpy as np

sys.path.insert(1, str(Path(__file__).resolve().parents[1] / "shared"))

import model
from history import ASK_SIZE, BID_SIZE, Grid, NS_MS
from replay import ROUTE_NAMES, load_settings, quality_mask, simulation


def grid_sample():
    prices = np.array([
        [[99.99, 100.00, 1, 1], [99.99, 100.00, 1, 1],
         [100.30, 100.31, 1, 1], [100.30, 100.31, 1, 1]],
        [[100.60, 100.61, 1, 1], [100.60, 100.61, 1, 1],
         [100.30, 100.31, 1, 1], [100.30, 100.31, 1, 1]],
        [[100.60, 100.61, 0.5, 0.5]] * 4,
    ])
    stamps = np.tile(np.arange(4, dtype=np.int64) * 100 * NS_MS, (3, 1))
    return Grid(1, 0, 100, 12, np.array([4, 4, 4]), prices, stamps, np.ones((3, 4), dtype=int))


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.cfg = load_settings()
        self.grid = grid_sample()

    def replay(self, buy=0, sell=1):
        return simulation(self.grid, self.cfg, quality_mask(self.grid, self.cfg), buy, sell, 0, 4)[0]

    def test_round_trip_requires_observed_entry_and_exit_at_delayed_prices(self):
        stats = self.replay()
        self.assertEqual(stats["closed_cycles"], 1)
        expected = 0.01 * (
            100.60 * (1 - 0.00055) - 100 * (1 + 0.0005)
            + 100.30 * (1 - 0.0005) - 100.31 * (1 + 0.00055)
            - 100.30 * 0.0001
        )
        self.assertAlmostEqual(stats["total_closed_net_usdt"], expected, places=6)

    def test_one_leg_is_unwound_and_charged(self):
        self.grid.prices[1, 1, :2] = [100.58, 100.59]
        self.grid.prices[0, 2, :2] = [99.90, 99.91]
        stats = self.replay()
        self.assertEqual(stats["closed_cycles"], 0)
        self.assertEqual(stats["unwound_single_legs"], 1)
        self.assertLess(stats["total_closed_net_usdt"], 0)

    def test_okx_liquidity_is_converted_from_contracts_to_btc(self):
        self.assertEqual(self.replay(sell=2)["entry_size_ticks"], 0)
        self.grid.prices[2, :, [BID_SIZE, ASK_SIZE]] = 1.0
        self.assertEqual(self.replay(sell=2)["entry_size_ticks"], 4)

    def test_invalid_or_future_quotes_do_not_pass_market_quality(self):
        self.grid.quote_ns[0, 0] = 100 * NS_MS
        self.grid.quote_ns[0, 3] = 0
        self.grid.prices[1, 1, :2] = [101, 100]
        cfg = replace(self.cfg, max_quote_age_ms=100)
        ok = quality_mask(self.grid, cfg)
        self.assertFalse(ok[0, 0])
        self.assertFalse(ok[0, 3])
        self.assertFalse(ok[1, 1])

    def test_reconnect_does_not_count_as_order_execution(self):
        self.grid.connections[1, 1] = 2
        stats = self.replay()
        self.assertEqual(stats["closed_cycles"], 0)
        self.assertEqual(stats["one_leg_attempts"], 1)


class BrainTests(unittest.TestCase):
    def setUp(self):
        self.date = datetime(2026, 12, 24, 10)
        self.route = ROUTE_NAMES[0]
        self.index = {"rates_table": model.RATES_TABLE, "ctx_index": {(1,): {
            "id": 1, "event_type": self.route,
        }}}
        self.row = dict(date_dt=self.date, event_type=self.route, net_bps=15.0,
                        closed_cycles=5, filled_cycles=5, one_leg_attempts=0,
                        unclosed_pairs=0, late_exits=0, carried_in=0)
        config = {"model": {"min_cycles": 5}, "replay": {"buffer_bps": 1.0}}
        patcher = patch.object(model, "get_service_config", return_value=config)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_only_the_hour_ending_at_or_before_query_is_visible(self):
        before = self.date - timedelta(seconds=1)
        within = (self.date + timedelta(minutes=10)).replace(tzinfo=timezone.utc)
        after = self.date + timedelta(hours=1)
        dates = [before, within, after]
        result = model.batch_model([], [self.row], dates, dataset_index=self.index)
        self.assertEqual(result, {before: {}, within: {"1_0_0": 3.0}, after: {}})
        self.assertEqual(result[within], model.model([], [self.row], within, dataset_index=self.index))

    def test_unhedged_legs_or_insufficient_cycles_suppress_values(self):
        for field in ("one_leg_attempts", "late_exits", "unclosed_pairs", "carried_in"):
            self.assertEqual(
                model.model([], [dict(self.row, **{field: 1})], self.date, dataset_index=self.index), {},
            )
        self.assertEqual(
            model.model([], [dict(self.row, closed_cycles=1)], self.date, dataset_index=self.index), {},
        )
        self.assertEqual(
            model.model([], [self.row], self.date, dataset_index=dict(self.index, is_daily=True)), {},
        )

    def test_duplicate_capture_hours_are_rejected(self):
        item = dict(self.row, date_dt=self.date.isoformat())
        report = {"captures": [{"hourly": [item]}, {"hourly": [item]}]}
        with self.assertRaisesRegex(ValueError, "Overlapping"):
            model._report_rows(report)


if __name__ == "__main__":
    unittest.main()
