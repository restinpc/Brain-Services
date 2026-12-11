import unittest
from datetime import datetime
from pathlib import Path
import sys
import types
import tomllib
from types import SimpleNamespace

try:
    import dotenv  # noqa: F401
except ImportError:
    # This unit exercises pure Framework snapshot identity, not env loading.
    sys.modules["dotenv"] = types.SimpleNamespace(load_dotenv=lambda *a, **k: None)
try:
    import requests  # noqa: F401
except ImportError:
    # Framework imports this only for runtime notifications, unused by this test.
    sys.modules["requests"] = types.SimpleNamespace(post=lambda *a, **k: None)

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "shared"))
from brain_framework import (
    SnapshotDatasetPoller, _invalidate_causal_aux_revision,
    _params_hash, _snapshot_params_hash,
)
from brain_eml.init_batch import Snapshot, still_current


class CausalDatasetPrefix(unittest.TestCase):
    def poller(self, rows):
        poller = object.__new__(SnapshotDatasetPoller)
        poller._rows = {row["id"]: row for row in rows}
        poller._groups = SnapshotDatasetPoller._groups_for(rows)
        poller._blocks = {}
        poller._hash_sql = None
        poller.date_alias = "date"
        poller._prefix_index_key = None
        poller._prefix_index = None
        return poller

    def test_future_only_append_keeps_frozen_prefix_identity(self):
        cutoff = datetime(2026, 11, 30, 0, 0, 0)
        historical = [
            {"id": 1, "date": datetime(2026, 11, 29, 0, 0, 0), "value": "a"},
            {"id": 2, "date": datetime(2026, 11, 30, 0, 0, 0), "value": "b"},
        ]
        before = self.poller(historical).cache_token(asof=cutoff)
        after = self.poller(historical + [
            {"id": 3, "date": datetime(2026, 12, 1, 0, 0, 0), "value": "future"},
        ]).cache_token(asof=cutoff)
        self.assertEqual(before, after)

    def test_historical_edit_insert_and_delete_change_prefix_identity(self):
        cutoff = datetime(2026, 11, 30, 0, 0, 0)
        rows = [
            {"id": 1, "date": datetime(2026, 11, 29, 0, 0, 0), "value": "a"},
            {"id": 2, "date": datetime(2026, 11, 30, 0, 0, 0), "value": "b"},
        ]
        baseline = self.poller(rows).cache_token(asof=cutoff)
        edited = [dict(rows[0]), dict(rows[1], value="changed")]
        inserted = rows + [{"id": 4, "date": datetime(2026, 11, 30, 0, 0, 0), "value": "insert"}]
        deleted = rows[:1]
        for candidate in (edited, inserted, deleted):
            with self.subTest(candidate=candidate):
                self.assertNotEqual(baseline, self.poller(candidate).cache_token(asof=cutoff))

    def test_strict_token_keeps_existing_full_snapshot_semantics(self):
        rows = [
            {"id": 1, "date": datetime(2026, 11, 29), "value": "a"},
            {"id": 2, "date": datetime(2026, 12, 1), "value": "future"},
        ]
        poller = self.poller(rows)
        total = sum(
            int.from_bytes(digest, "big") * (len(bucket) if isinstance(bucket, list) else 1)
            for digest, bucket in poller._groups.items()
        ) % (1 << 256)
        self.assertEqual(poller.cache_token(), f"{len(rows)}:{total:064x}")

    def test_request_and_fill_writer_use_the_same_date_scoped_key(self):
        params = {"type": 2, "var": 1, "param": "P0"}
        revision = "prefix-r2026-11-30"
        expected = _params_hash({**params, "__dataset_snapshot": revision})
        self.assertEqual(_snapshot_params_hash(params, revision), expected)
        with self.assertRaisesRegex(ValueError, "CAUSAL_PREFIX_REQUIRES_VERSIONED_VALUES_CACHE"):
            _snapshot_params_hash(
                params, revision, legacy_compatible=True, require_versioned=True,
            )
        self.assertEqual(_snapshot_params_hash(params, None, legacy_compatible=True), _params_hash(params))

    def test_strict_legacy_mode_keeps_global_revision_compatibility(self):
        params = {"type": 2, "var": 1, "param": "P0"}
        revision = "legacy-global-r1"
        self.assertEqual(
            _snapshot_params_hash(params, revision, legacy_compatible=True),
            _params_hash(params),
        )

    def test_aux_refresh_invalidates_digest_after_in_place_change(self):
        ctx_index = {"event": {"score": 1}}
        state = SimpleNamespace(_causal_aux_revision=("same-object", b"old"), ctx_index=ctx_index)
        ctx_index["event"]["score"] = 2
        self.assertEqual(id(state.ctx_index), id(ctx_index))
        _invalidate_causal_aux_revision(state)
        self.assertIsNone(state._causal_aux_revision)

    def test_prefix_fails_closed_on_missing_date_or_timezone_mismatch(self):
        cutoff = datetime(2026, 11, 30)
        with self.assertRaisesRegex(ValueError, "date is missing"):
            self.poller([{"id": 1, "date": None}]).cache_token(asof=cutoff)
        aware = datetime.fromisoformat("2026-11-30T00:00:00+00:00")
        with self.assertRaisesRegex(ValueError, "timezone mismatch"):
            self.poller([{"id": 1, "date": aware}]).cache_token(asof=cutoff)

    def test_model102_policy_is_operational_and_preserves_checkpoint_inputs(self):
        root = Path(__file__).resolve().parents[1]
        policy = tomllib.loads((root / "102" / "eml_init.toml").read_text())['framework']['dataset']
        self.assertEqual(policy, {
            "snapshot_identity": "causal_prefix",
            "snapshot_asof": "request_date",
            "snapshot_availability": "full_date_assumed",
            "date_field": "date",
        })

    def test_init_snapshot_ignores_only_future_dataset_append(self):
        asof = datetime(2026, 11, 30)
        snapshot = Snapshot(object(), "prefix-r1", (), {}, (), {}, "unchanged-model-version", asof)
        current = SimpleNamespace(dynamic_cache_stale=False,
                                  snapshot_revision_for_asof=lambda cutoff: "prefix-r1")
        self.assertTrue(still_current(snapshot, current))
        historical_edit = SimpleNamespace(dynamic_cache_stale=False,
                                          snapshot_revision_for_asof=lambda cutoff: "prefix-r2")
        self.assertFalse(still_current(snapshot, historical_edit))
        degraded = SimpleNamespace(dynamic_cache_stale=True,
                                   snapshot_revision_for_asof=lambda cutoff: "prefix-r1")
        self.assertFalse(still_current(snapshot, degraded))


if __name__ == "__main__":
    unittest.main()
