"""Offline checks for the Binance parser schema, Brain weights and time boundaries."""
import asyncio
from contextlib import asynccontextmanager, closing
from datetime import datetime, timedelta
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sqlite3
import sys
import tomllib
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import numpy as np

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "shared"))
sys.path.insert(0, str(HERE.parent / "parser"))
import bynance

SPEC = spec_from_file_location("orderbook_119", HERE / "model.py")
book = module_from_spec(SPEC)
SPEC.loader.exec_module(book)
CFG = tomllib.loads((HERE / "config.toml").read_text(encoding="utf-8"))
BASE = datetime(2026, 3, 1)
H = timedelta(hours=1)
D = timedelta(days=1)


def snapshot(hour, bid=3, ask=1, *, minute=15, uid=None):
    stamp = BASE + hour * H + timedelta(minutes=minute)
    number = hour * 60 + minute if uid is None else uid
    return {"id": number, "timestamp": stamp, "last_update_id": number,
            "bids_json": json.dumps([[10000 - i, bid] for i in range(50)]),
            "asks_json": json.dumps([[10001 + i, ask] for i in range(50)])}


async def stream(rows):
    for row in rows:
        yield row


def events(rows, *, symbol="btcusdt", cutoff=BASE + 15 * D):
    return asyncio.run(book.build_events(symbol, stream(rows), cutoff, CFG["model"]))


def rates_index(names, *, daily=False, n=20, symbol="btc"):
    unit = D if daily else H
    return {
        "rates_table": f"brain_rates_{symbol}_usd" + ("_day" if daily else ""),
        "is_daily": daily,
        "ctx_index": {(i,): {"id": i, "event_type": name} for i, name in enumerate(names, 1)},
        "np_rates": {
            "dates_ns": np.array([int((BASE + i * unit).timestamp()) for i in range(n)]),
            "t1": np.arange(1, n + 1, dtype=float),
            "open": np.ones(n),
            "close": np.full(n, 2.0),
            "ext_max": np.ones(n, dtype=bool),
            "ext_min": np.zeros(n, dtype=bool),
        },
    }


class FeatureTests(unittest.TestCase):
    def test_streaming_parser_to_model(self):
        collector = bynance.BinanceOrderBook("vlad_binance_btcusdt_orderbook", "btcusdt",
                                             db_config={})
        row = snapshot(0)
        collector._install_snapshot(dict(lastUpdateId=10, bids=json.loads(row["bids_json"]),
                                         asks=json.loads(row["asks_json"])))
        collector.process_update(dict(U=11, u=15, b=[["10000", "4"]], a=[]))
        with patch.object(bynance.mysql.connector, "connect") as connect:
            asyncio.run(collector.save_to_db())
        statement, payload = connect.return_value.cursor.return_value.execute.call_args.args
        self.assertIn("INSERT INTO `vlad_binance_btcusdt_orderbook`", statement)
        self.assertEqual(payload["last_update_id"], 15)
        actual = events([dict(payload, id=1, timestamp=BASE)])
        depth = next(e for e in actual if e["event_type"] == "btcusdt_h1_depth_bid")
        self.assertAlmostEqual(depth["value"], (151 - 50) / (151 + 50))

    def test_both_parser_formats_have_same_depth(self):
        row = snapshot(0)
        features = book.snapshot_features(row, 10)
        for key in ("bids_json", "asks_json"):
            levels = json.loads(row[key])
            row[key] = json.dumps([[str(p), str(size)] for p, size in levels] +
                                 [["1", "99999"]] * 450)
        self.assertEqual(book.snapshot_features(row, 10), features)
        self.assertEqual(features["depth"], 0.5)
        self.assertEqual(features["near"], 0.5)
        self.assertEqual(features["wall"], 0.5)
        self.assertAlmostEqual(features["spread_bps"], 10000 / 10000.5)

    def test_invalid_levels_and_spread_are_rejected(self):
        row = snapshot(0)
        for broken in ("[", "null", "[]", None, json.dumps([[100, 1]] * 50)):
            self.assertIsNone(book.snapshot_features(dict(row, bids_json=broken), 10))
        for value in (-1, 0, float("nan"), float("inf")):
            self.assertIsNone(book.snapshot_features(snapshot(0, bid=value), 10))
        self.assertIsNone(book.snapshot_features(row, 0.1))
        crossed = json.dumps([[9999 + i, 1] for i in range(50)])
        self.assertIsNone(book.snapshot_features(dict(row, asks_json=crossed), 10))

    def test_near_depth_and_wall_can_disagree(self):
        row = snapshot(0, bid=1, ask=4)
        levels = json.loads(row["bids_json"])
        for level in levels[:5]:
            level[1] = 10
        row["bids_json"] = json.dumps(levels)
        names = {event["event_type"] for event in events([row])}
        self.assertEqual(names, {"btcusdt_h1_near_bid", "btcusdt_h1_depth_ask", "btcusdt_h1_wall_bid"})

    def test_final_snapshot_per_closed_hour_and_duplicate_update_ids(self):
        rows = [snapshot(0), snapshot(0, 1, 3, minute=59), snapshot(1, uid=59), snapshot(2)]
        actual = events(reversed(rows), cutoff=BASE + 2 * H + timedelta(minutes=59))
        self.assertEqual(len(actual), 4)
        self.assertTrue(all(item["event_type"].endswith("_ask") for item in actual))
        self.assertEqual(actual[0]["source_time"], BASE + timedelta(minutes=59))
        self.assertEqual(actual[0]["date_dt"], BASE + H - timedelta(seconds=1))
        self.assertEqual(actual[0]["pct_change"], -50)

    def test_daily_mean_requires_complete_day_and_enough_hours(self):
        rows = [snapshot(i) for i in range(6)] + [snapshot(i, 1, 3) for i in range(6, 12)]
        rows.extend(snapshot(0, minute=i) for i in range(15))
        for sample, cutoff in [(rows[:11], BASE + D), (rows, BASE + 23 * H)]:
            self.assertFalse(any("_d1_" in e["event_type"] for e in events(sample, cutoff=cutoff)))
        daily = [e for e in events(rows, cutoff=BASE + D) if "_d1_" in e["event_type"]]
        self.assertEqual(len(daily), 3)
        self.assertTrue(all(e["value"] == 0 and e["sample_count"] == 12 for e in daily))
        self.assertEqual(daily[0]["event_type"], "btcusdt_d1_depth_balanced")

    def test_sql_selects_only_last_snapshot_per_closed_hour(self):
        with closing(sqlite3.connect(":memory:")) as db:
            db.create_function("HOUR", 1, lambda value: datetime.fromisoformat(value).hour)
            db.execute("CREATE TABLE raw(id, timestamp, last_update_id, bids_json, asks_json)")
            for i, minute in enumerate((1, 15, 59, 60, 90, 120, 1440)):
                stamp = (BASE + timedelta(minutes=minute)).isoformat(sep=" ")
                db.execute("INSERT INTO raw VALUES (?, ?, ?, '[]', '[]')", (i, stamp, i))
            query = str(book._hourly_query("raw"))
            rows = db.execute(query, {"cutoff": (BASE + 2 * H).isoformat(sep=" ")}).fetchall()
            self.assertEqual([row[0] for row in rows], [2, 4])
        with self.assertRaises(ValueError):
            book._hourly_query("bad`name")


class BrainTests(unittest.TestCase):
    def setUp(self):
        self.config = patch.object(book, "get_service_config", return_value=CFG)
        self.config.start()
        self.addCleanup(self.config.stop)
        self.rows = events([snapshot(i) for i in range(16)])
        self.index = rates_index(["btcusdt_h1_depth_bid", "btcusdt_h1_near_bid",
                                  "btcusdt_h1_agreement_bid", "btcusdt_h1_wall_bid"])
        self.target = BASE + 9 * H

    def score(self, **kwargs):
        return book.model([], self.rows, self.target, dataset_index=self.index, **kwargs)

    def test_current_and_future_outcomes_cannot_influence_weights(self):
        expected = {"1_0_0": 36.0, "1_1_0": -0.666667}
        self.assertEqual(self.score(), expected)
        candles = self.index["np_rates"]
        candles["t1"][8:] = -10000
        candles["ext_max"][8:] = False
        candles["close"][9:] = -5
        self.assertEqual(self.score(), expected)
        self.rows = [row for row in self.rows if row["date_dt"] < self.target]
        self.assertEqual(self.score(), expected)
        candles["t1"][7] = 10
        self.assertEqual(self.score(type=1), {"1_0_0": 38.0})
        self.target -= H
        self.assertEqual(self.score(), {})

    def test_modes_variants_and_batch_match_real_framework_index(self):
        from brain_framework import _build_dataset_index, _State
        state = _State()
        state.dataset_key_field = "event_type"
        state.dataset = [dict(row, date=row["date_dt"]) for row in self.rows]
        _build_dataset_index(state)
        self.index.update(key_field="event_type", key_dates=state.dataset_key_dates)
        dates = [BASE + i * H for i in (9, 3, 14, 19)]
        for var in CFG["cache"]["var_range"]:
            for mode in CFG["cache"]["types_range"]:
                batch = book.batch_model([], [], dates, type=mode, var=var, dataset_index=self.index)
                self.assertEqual(batch[self.target], self.score(type=mode, var=var))
                self.assertEqual(batch[dates[1]], {})
                self.assertEqual(batch[dates[3]], {})
                codes = {f"{var + 1}_{m}_0" for m in (0, 1) if mode in (0, m + 1)}
                self.assertEqual(set(batch[self.target]), codes)
        self.assertEqual(self.score(var=5), {})
        self.assertEqual(self.score(type=4), {})

    def test_daily_context_and_pair_isolation(self):
        self.rows = events([snapshot(i) for i in range(240)], symbol="ethusdt")
        self.target = BASE + 9 * D
        self.index = rates_index(["ethusdt_d1_depth_bid"], daily=True, symbol="eth")
        self.assertEqual(self.score(type=1), {"1_0_0": 36.0})
        for table in ("brain_rates_btc_usd_day", "brain_rates_eur_usd_day"):
            self.index["rates_table"] = table
            self.assertEqual(self.score(), {})

    def test_missing_candles_or_nonfinite_labels_do_not_count(self):
        candles = self.index["np_rates"]
        candles["t1"][2] = np.nan
        self.assertEqual(self.score(), {})
        candles["t1"][2] = 3
        self.index["np_rates"] = {k: np.delete(v, 4) for k, v in candles.items()}
        self.assertEqual(self.score(), {})

    def test_no_fallback_to_stale_or_unavailable_context(self):
        self.rows = [row for row in self.rows if not BASE + 8 * H <= row["date_dt"] < self.target]
        self.assertEqual(self.score(), {})
        self.assertEqual(book.model([], [], self.target), {})

    def test_enrichment_reads_both_sources_and_preserves_data_on_empty_source(self):
        source, dest = MagicMock(), MagicMock()
        writer = AsyncMock()
        dest.begin.return_value.__aenter__.return_value = writer
        data = [[snapshot(0)], [snapshot(1)]]

        @asynccontextmanager
        async def reader(query, params):
            batch = data.pop(0)
            result = MagicMock()
            result.mappings.return_value = stream(batch)
            yield result

        source.connect.return_value.__aenter__.return_value.stream = reader
        config = {**CFG, "dataset": {**CFG["dataset"], "source_engine": "brain"}}
        with patch.object(book, "get_service_config", return_value=config):
            info = asyncio.run(book.enrich_dataset(dest, source))
            self.assertEqual(info["complete_hours"], {"btcusdt": 1, "ethusdt": 1})
            calls = writer.execute.await_args_list
            batches = [call.args[1] for call in calls if len(call.args) == 2]
            self.assertEqual(len(batches[0]), 8)
            self.assertIn("ON DUPLICATE KEY UPDATE", str(calls[-2].args[0]))
            self.assertIn("INSERT IGNORE", str(calls[-1].args[0]))
            self.assertNotIn("TRUNCATE", " ".join(str(call.args[0]) for call in calls))
            dest.reset_mock()
            data.extend([[snapshot(0)], []])
            with self.assertRaisesRegex(ValueError, "ethusdt"):
                asyncio.run(book.enrich_dataset(dest, source))
            dest.begin.assert_not_called()


if __name__ == "__main__":
    unittest.main()
