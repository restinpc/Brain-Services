"""Regression checks for VIX availability and causal calibration."""
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import sqlite3
import sys
import tomllib
import unittest
from unittest.mock import patch

import numpy as np

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "shared"))
SPEC = spec_from_file_location("vix_model_103", HERE / "model.py")
vix = module_from_spec(SPEC)
SPEC.loader.exec_module(vix)

CONFIG = tomllib.loads((HERE / "config.toml").read_text(encoding="utf-8"))
START = date(2025, 1, 2)
BACKFILL = datetime(2025, 1, 10, 15, 30)


def observation(offset, value, loaded_at):
    epoch = loaded_at.replace(tzinfo=timezone.utc).timestamp() if loaded_at else None
    return START + timedelta(days=offset), value, epoch


def load_history(source):
    return vix._build_rows(source, history_window=5, min_history=3)


class VixModelTests(unittest.TestCase):
    def setUp(self):
        self.archive = [observation(day, 10, BACKFILL) for day in range(4)]
        self.source = self.archive + [
            observation(11, 20, datetime(2025, 1, 14, 15, 37)),
            observation(15, 50, datetime(2025, 1, 18, 15, 37)),
            observation(19, 150, datetime(2025, 1, 22, 15, 37)),
        ]

    def test_backfill_calibrates_later_events(self):
        self.assertEqual(load_history(self.archive), [])
        rows = load_history(self.source)
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0]["date_iso"], date(2025, 1, 13))
        self.assertEqual(rows[0]["available_at"], datetime(2025, 1, 14, 15, 37))
        self.assertEqual(rows[0]["event_type"], "vix_spike_up")
        self.assertEqual(rows[0]["level_percentile"], 100.0)

    def test_future_and_late_arrivals_do_not_change_past_events(self):
        expected = load_history(self.source)
        late = observation(12, 1, datetime(2025, 1, 24, 17, 28))
        future = observation(27, 1000, datetime(2025, 1, 30, 18, 28))
        actual = load_history([future, late, *reversed(self.source)])
        self.assertEqual(actual[:len(expected)], expected)
        self.assertEqual(len(actual), len(expected) + 1)

    def test_same_timestamp_excluded_from_calibration(self):
        loaded = datetime(2025, 1, 20, 16)
        rows = load_history(self.archive + [
            observation(12, 1000, loaded),
            observation(13, 1100, loaded),
        ])
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["pct_change"], 10.0)
        self.assertEqual(rows[0]["relative_pct_change"], 1.0)
        self.assertEqual(rows[0]["event_type"], "vix_spike_up")

    def test_flat_and_unavailable_data(self):
        invalid_rows = [
            observation(9, 20, None),
            observation(10, 0, datetime(2025, 1, 13, 10)),
            observation(11, 99, datetime(2025, 1, 12, 10)),
        ]
        rows = load_history(self.archive + invalid_rows + [
            observation(13, 10, datetime(2025, 1, 16, 15)),
        ])
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["event_type"], "vix_flat")
        self.assertEqual(rows[0]["level_percentile"], 50.0)
        self.assertEqual(rows[0]["relative_pct_change"], 0.0)

    def test_normalization_and_event_timing_at_model_entry_point(self):
        enriched_rows = load_history(self.source)
        dataset = self.load_model_dataset(enriched_rows)
        self.assertEqual(len(dataset), 3)
        self.assertEqual(dataset[1]["pct_change"], enriched_rows[1]["relative_pct_change"])
        self.assertEqual(dataset[1]["raw_pct_change"], enriched_rows[1]["pct_change"])
        self.assertEqual(dataset[1]["date"], dataset[1]["available_at"])

        current = enriched_rows[-1]["available_at"]
        with patch.object(vix, "get_service_config", return_value=CONFIG):
            for is_daily in (False, True):
                if is_daily:
                    not_yet = current.replace(hour=0, minute=0)
                    first_frame = not_yet + timedelta(days=1)
                else:
                    not_yet = current.replace(minute=0)
                    first_frame = not_yet + timedelta(hours=1)
                index = self.rates_index(enriched_rows, is_daily)
                self.assertEqual(vix.model([], dataset, not_yet, dataset_index=index), {})
                self.assertEqual(vix.model([], dataset, current, dataset_index=index), {})
                result = vix.model([], dataset, first_frame, type=1, var=2, dataset_index=index)
                self.assertEqual(result, {"1_0_0": 2.5})

    @staticmethod
    def load_model_dataset(enriched_rows):
        with closing(sqlite3.connect(":memory:")) as conn:
            conn.row_factory = sqlite3.Row
            conn.execute("""
                CREATE TABLE sasha_fred_vixcls_enriched (
                    id INTEGER PRIMARY KEY, date_iso TEXT, date_dt TEXT, available_at TEXT,
                    value REAL, pct_change REAL, relative_pct_change REAL,
                    level_percentile REAL, event_type TEXT
                )
            """)
            conn.execute("""
                INSERT INTO sasha_fred_vixcls_enriched (date_dt, event_type)
                VALUES ('2024-01-01 00:00:00', 'vix_spike_up')
            """)
            conn.executemany("""
                INSERT INTO sasha_fred_vixcls_enriched
                    (date_iso, date_dt, available_at, value, pct_change,
                     relative_pct_change, level_percentile, event_type)
                VALUES (:date_iso, :available_at, :available_at, :value, :pct_change,
                        :relative_pct_change, :level_percentile, :event_type)
            """, [
                dict(row, date_iso=row["date_iso"].isoformat(),
                     available_at=row["available_at"].isoformat(sep=" "))
                for row in enriched_rows
            ])
            return [dict(row) for row in conn.execute(CONFIG["dataset"]["query"])]

    @staticmethod
    def rates_index(enriched_rows, is_daily):
        times = [
            row["available_at"].replace(
                hour=0 if is_daily else row["available_at"].hour, minute=0,
            )
            for row in enriched_rows
        ]
        return {
            "is_daily": is_daily,
            "ctx_index": {1: {
                "id": 1, "event_type": "vix_spike_up", "avg_abs_pct_change": 10000,
            }},
            "np_rates": {
                "dates_ns": np.array([int(frame.timestamp()) for frame in times]),
                "t1": np.ones(3),
                "open": np.ones(3),
                "close": np.ones(3),
                "ext_min": np.ones(3, dtype=bool),
            },
        }


if __name__ == "__main__":
    unittest.main()
