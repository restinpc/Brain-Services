from collections import Counter
import importlib.util
import json
from pathlib import Path
import sys
import types
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "100")]
framework = types.ModuleType("brain_framework")
framework.get_service_config = lambda: {}
sys.modules["brain_framework"] = framework
history = types.ModuleType("news_history")
history.history_for = lambda *args, **kwargs: None
history.invalidate = lambda *args, **kwargs: None
sys.modules["news_history"] = history
import model as gdelt

writer_spec = importlib.util.spec_from_file_location("gdelt_projection_writer", ROOT / "parser" / "GDELT.py")
writer = importlib.util.module_from_spec(writer_spec)
writer_spec.loader.exec_module(writer)


class FakeLockResult:
    def __init__(self, value):
        self.value = value

    def scalar_one(self):
        return self.value


class FakeAsyncConnection:
    def __init__(self, values):
        self.values = iter(values)
        self.calls = []

    async def execute(self, statement, params):
        self.calls.append((str(statement), params))
        return FakeLockResult(next(self.values))


class GdeltSourceLockTests(unittest.IsolatedAsyncioTestCase):
    async def test_reader_acquires_and_releases_the_parser_snapshot_lock(self):
        conn = FakeAsyncConnection([1, 1])
        await gdelt._acquire_gdelt_snapshot_lock(conn)
        await gdelt._release_gdelt_snapshot_lock(conn)
        self.assertIn("GET_LOCK", conn.calls[0][0])
        self.assertIn("RELEASE_LOCK", conn.calls[1][0])
        self.assertEqual(conn.calls[0][1]["name"], conn.calls[1][1]["name"])
        self.assertEqual(conn.calls[0][1]["timeout"], gdelt.GDELT_SOURCE_LOCK_TIMEOUT_SECONDS)

    async def test_reader_fails_closed_if_snapshot_lock_is_not_acquired(self):
        conn = FakeAsyncConnection([0])
        with self.assertRaisesRegex(RuntimeError, "GDELT_SOURCE_SNAPSHOT_LOCK_TIMEOUT"):
            await gdelt._acquire_gdelt_snapshot_lock(conn)


class GdeltPayloadProjectionTests(unittest.TestCase):
    def test_jsonl_uses_the_same_compact_policy_without_mutating_identity(self):
        import io
        store = object.__new__(writer.NewsSink)
        store.args = types.SimpleNamespace(recent_hours=0)
        store.out = io.StringIO()
        raw = {"Confidence": "75", "MentionDocTone": "-0.0", "unused_blob": "not-retained"}
        row = writer.record("gdelt", "mention", raw,
                            feature_parse_errors=[{"column": "auxiliary", "error": "invalid"}])
        store.save_rows([row])
        saved = json.loads(store.out.getvalue())
        self.assertEqual(saved["raw_payload"], {"Confidence": "75", "MentionDocTone": "-0.0"})
        self.assertEqual(saved["feature_parse_errors"], row["feature_parse_errors"])
        self.assertEqual(saved["record_key"], writer.digest(["gdelt", "mention", raw]))
        self.assertEqual(row["raw_payload"], raw)

    def test_jsonl_rejects_undecodable_input_before_persisting_source(self):
        import io
        store = object.__new__(writer.NewsSink)
        store.args = types.SimpleNamespace(recent_hours=0)
        store.out = io.StringIO()
        row = writer.record("gdelt", "event", {"_encoding_errors": {"1": "private-original-bytes"}})
        with self.assertRaisesRegex(ValueError, "GDELT_INPUT_ENCODING_INVALID") as raised:
            store.save_rows([row])
        self.assertIn(row["record_key"], str(raised.exception))
        self.assertNotIn("private-original-bytes", str(raised.exception))
        self.assertEqual(store.out.getvalue(), "")

    def test_feature_input_schema_keeps_reader_projection_identical(self):
        old = gdelt._build_source_page_sql("news", "1=1", "available_at", has_cursor=True)
        new = gdelt._build_source_page_sql("news", "1=1", "available_at", has_cursor=True,
                                          payload_column="feature_inputs")
        self.assertEqual(new.replace("JSON_EXTRACT(feature_inputs,", "JSON_EXTRACT(raw_payload,"), old)
        with self.assertRaises(ValueError):
            gdelt._build_source_page_sql("news", "1=1", "available_at", has_cursor=False,
                                         payload_column="unexpected")

    def test_new_storage_never_writes_full_auxiliary_raw_but_keeps_feature_inputs(self):
        store = object.__new__(writer.NewsSink)
        raw = {"Confidence": "75", "MentionDocTone": "-0.0", "unused_blob": "x"*10000}
        row = writer.record("gdelt", "mention", raw,
                            feature_parse_errors=[{"column": "unused_blob", "error": "invalid"}])
        for column in ("feature_inputs", "raw_payload"):
            with self.subTest(payload_column=column):
                store.payload_column = column
                values = dict(zip(writer.DB_COLUMNS, store.row_values(row)))
                self.assertEqual(json.loads(values["raw_payload"]),
                                 {"Confidence": "75", "MentionDocTone": "-0.0"})
                self.assertEqual(json.loads(values["feature_parse_errors"]), row["feature_parse_errors"])
                self.assertEqual(values["record_key"], writer.digest(["gdelt", "mention", raw]))

    def test_compact_schema_rejects_undecodable_input_without_losing_source_bytes(self):
        store = object.__new__(writer.NewsSink)
        raw = {"_encoding_errors": {"1": "private-original-bytes"}}
        row = writer.record("gdelt", "event", raw)
        for column in ("feature_inputs", "raw_payload"):
            with self.subTest(payload_column=column):
                store.payload_column = column
                with self.assertRaisesRegex(ValueError, "GDELT_INPUT_ENCODING_INVALID") as raised:
                    store.row_values(row)
                self.assertIn(row["record_key"], str(raised.exception))
                self.assertNotIn("private-original-bytes", str(raised.exception))
        self.assertEqual(row["raw_payload"], raw)

    def test_query_uses_type_specific_projection_instead_of_full_payload(self):
        sql = gdelt.RAW_PAYLOAD_PROJECTION_SQL
        self.assertIn("JSON_OBJECT", sql)
        for field in (
            "EventRootCode", "GoldsteinScale", "QuadClass", "AvgTone",
            "Confidence", "MentionDocTone", "V2Tone", "Themes", "V2Themes",
        ):
            self.assertIn(field, sql)
        self.assertNotIn("full_text", sql.lower())
        self.assertNotIn("source_url", sql.lower())

    def test_projection_preserves_news_enricher_features_for_all_streams(self):
        fixtures = [
            ("event", {
                "EventRootCode": "14", "GoldsteinScale": -7.5,
                "QuadClass": "4", "AvgTone": "-2.5", "unread_blob": "x" * 10000,
            }),
            ("mention", {
                "Confidence": "75", "MentionDocTone": "3.2",
                "unread_blob": "x" * 10000,
            }),
            ("article_metadata", {
                "V2Tone": "2.0,1.5,3.0,2.5", "Themes": "ECON_INFLATION;WB_442",
                "V2Themes": "ECON_INFLATION,1;WB_442,1", "unread_blob": "x" * 10000,
            }),
        ]
        fields = {
            "event": ("EventRootCode", "GoldsteinScale", "QuadClass", "AvgTone"),
            "mention": ("Confidence", "MentionDocTone"),
            "article_metadata": ("V2Tone", "Themes", "V2Themes"),
        }
        for record_type, raw in fixtures:
            base = {
                "record_key": "stable-key", "provider": "gdelt",
                "record_type": record_type, "publication_id": "publication",
                "event_id": "event-id", "available_at": "2025-02-06T15:30:00Z",
                "loaded_at": "2025-02-06T15:31:00Z", "themes": [],
                "v2_themes": [], "v2_tone": None,
            }
            original = {**base, "raw_payload": json.dumps(raw)}
            projected = {**base, "raw_payload": json.dumps({k: raw[k] for k in fields[record_type]})}
            stored = writer.record("gdelt", record_type, raw)
            self.assertEqual(stored["record_key"], writer.digest(["gdelt", record_type, raw]))
            self.assertEqual(stored["raw_payload"], {k: raw[k] for k in fields[record_type]})
            self.assertNotIn("unread_blob", stored["raw_payload"])
            original_stats, projected_stats = Counter(), Counter()
            original_result = gdelt._observation(original, gdelt._settings(), original_stats)
            projected_result = gdelt._observation(projected, gdelt._settings(), projected_stats)
            self.assertEqual(projected_result, original_result, record_type)
            self.assertEqual(projected_stats, original_stats, record_type)

    def test_projection_preserves_identity_for_distinct_source_observations(self):
        a = {"Confidence": "75", "unused": "first"}
        b = {"Confidence": "75", "unused": "second"}
        first = writer.record("gdelt", "mention", a)
        second = writer.record("gdelt", "mention", b)
        self.assertEqual(first["raw_payload"], second["raw_payload"])
        self.assertNotEqual(first["record_key"], second["record_key"])
        self.assertEqual(a["unused"], "first")

    def test_materialized_gkg_fields_remove_raw_without_changing_features(self):
        raw = {"V2Tone": "-2.0,1,2,3,4,5,6", "Themes": "ECON_INFLATION;custom",
               "V2Themes": "WB_442,3;CUSTOM_DETAIL,9", "unread": "private"}
        base = dict(provider="gdelt", record_type="article_metadata", publication_id="p",
                    available_at="2025-02-06T15:30:00Z", loaded_at="2025-02-06T15:31:00Z",
                    themes=["ECON_INFLATION", "custom"],
                    v2_themes=[{"theme": "WB_442", "offset": 3}, {"theme": "CUSTOM_DETAIL", "offset": 9}],
                    v2_tone={"tone": -2.0})
        stored = writer.record("gdelt", "article_metadata", raw, **{
            k: v for k, v in base.items() if k not in ("provider", "record_type")})
        self.assertEqual(stored["raw_payload"], {})
        original = dict(base, record_key=stored["record_key"], raw_payload=raw)
        for mode in ("provider_time", "first_seen"):
            cfg = gdelt._settings({"availability_mode": mode,
                                   "theme_families": {"custom": ["CUSTOM"], **gdelt.DEFAULT_FAMILIES}})
            before, after = Counter(), Counter()
            self.assertEqual(gdelt._observation(original, cfg, before), gdelt._observation(stored, cfg, after))
            self.assertEqual(before, after)
        self.assertNotIn("unread", stored["raw_payload"])
        self.assertEqual(stored["record_key"], writer.digest(["gdelt", "article_metadata", raw]))

    def test_partial_typed_gkg_preserves_needed_raw_fallbacks(self):
        raw = {"V2Tone": "0,0,0,0,0,0,1", "Themes": "known;MISSING", "V2Themes": "other,4"}
        for row in ({}, {"themes": ["known"]}, {"themes": '"known;MISSING"', "v2_themes": {"theme": "other"}}):
            self.assertEqual(writer.without_materialized_gkg_fields(raw, row), raw)
        partial = writer.without_materialized_gkg_fields(raw, {"v2_tone": {"tone": 0.0}})
        self.assertEqual(partial, {"Themes": "known;MISSING", "V2Themes": "other,4"})
        self.assertEqual(raw["V2Tone"], "0,0,0,0,0,0,1")

    def test_invalid_payload_fails_with_bounded_diagnostics_without_raw_copy(self):
        raw = "private-source-" * 1000
        with self.assertRaisesRegex(ValueError, "GDELT_FEATURE_PAYLOAD_INVALID") as raised:
            writer.feature_payload("event", raw)
        self.assertIn("source_sha256=", str(raised.exception))
        self.assertNotIn("private-source", str(raised.exception))
        self.assertLess(len(str(raised.exception)), 256)
        with self.assertRaisesRegex(ValueError, "GDELT_FEATURE_PAYLOAD_INVALID"):
            writer.feature_payload("new-unreviewed-stream", {})

    def test_payload_projection_preserves_raw_numeric_precision_and_missing_fields(self):
        raw = {"GoldsteinScale": "0.10000000000000002", "AvgTone": "-0.0", "ignored": 1}
        self.assertEqual(writer.feature_payload("event", raw),
                         {"GoldsteinScale": "0.10000000000000002", "AvgTone": "-0.0"})

    def test_incomplete_parse_preserves_full_source_and_explicit_diagnostics(self):
        raw = {"V2Tone": "private-unparsed-value"}
        errors = [{"column": "V2Tone", "index": 0, "value": "private-unparsed-value", "error": "invalid"}]
        row = writer.record("gdelt", "article_metadata", raw, feature_parse_errors=errors)
        self.assertEqual(row['raw_payload'], raw)
        self.assertEqual(row['feature_parse_errors'], errors)
        damaged = {"_encoding_errors": {"1": "original-bytes"}, "unread_field": "retained"}
        row = writer.record("gdelt", "event", damaged)
        self.assertEqual(row['raw_payload'], damaged)

    def test_materialized_fields_do_not_discard_damaged_auxiliary_source(self):
        raw = {"V2Tone": "0,0,0,0,0,0,1", "Themes": "covered", "V2Themes": "covered,1",
               "unparsed_auxiliary": "retained"}
        fields = dict(themes=["covered"], v2_themes=[{"theme": "covered", "offset": 1}],
                      v2_tone={"tone": 0.0}, feature_parse_errors=[{"column": "GCAM", "error": "invalid"}])
        row = writer.record("gdelt", "article_metadata", raw, **fields)
        self.assertEqual(row["raw_payload"], raw)
        self.assertEqual(row["feature_parse_errors"], fields["feature_parse_errors"])

    def test_real_malformed_location_is_retained_without_inventing_coordinates(self):
        raw = dict.fromkeys(writer.GKG_COLUMNS, '')
        raw.update(GKGRECORDID='20261204171500-1',
                   V2Locations='0#Georgia, , Georgia#GG#GG##42#.5#1#GG#684')
        row = writer.normalize('gkg', [raw[c] for c in writer.GKG_COLUMNS])
        self.assertEqual(row['raw_payload'], raw)
        self.assertEqual(row['v2_locations'], [])
        self.assertEqual(row['feature_parse_errors'][0]['column'], 'V2Locations')


    def test_source_page_sql_is_bounded_and_has_stable_keyset_cursor(self):
        sql = gdelt._build_source_page_sql(
            "sasha_gdelt_news", "provider='gdelt' AND available_at IS NOT NULL",
            "available_at", has_cursor=True,
        )
        self.assertIn("id <= :max_id", sql)
        self.assertIn("LIMIT :batch_size", sql)
        self.assertIn("ORDER BY _sort_at, id", sql)
        self.assertIn("available_at > :cursor_time", sql)
        self.assertIn("available_at = :cursor_time AND id > :cursor_id", sql)
        self.assertNotIn("OFFSET", sql.upper())

    def test_reader_and_gdelt_writer_share_snapshot_lock_name(self):
        parser_source = (ROOT / "parser" / "GDELT.py").read_text(encoding="utf-8")
        self.assertIn(
            f'GDELT_SOURCE_LOCK = "{gdelt.GDELT_SOURCE_LOCK}"',
            parser_source,
        )

    def test_source_page_sql_can_start_at_snapshot_high_watermark(self):
        sql = gdelt._build_source_page_sql(
            "sasha_gdelt_news", "provider='gdelt' AND available_at IS NOT NULL",
            "available_at", has_cursor=False,
        )
        self.assertIn("id <= :max_id", sql)
        self.assertNotIn(":cursor_time", sql)
        self.assertNotIn(":cursor_id", sql)

    def test_provider_time_pages_keep_available_index_order(self):
        for has_cursor in (False, True):
            sql = gdelt._build_source_page_sql(
                "sasha_gdelt_news", "provider='gdelt' AND available_at IS NOT NULL",
                "available_at", has_cursor=has_cursor,
            )
            self.assertIn("FROM `sasha_gdelt_news` FORCE INDEX (idx_available)", sql)
            # Only the access path changes; projection, snapshot bound and page
            # ordering retain the existing causal dataset contract.
            self.assertIn(gdelt.RAW_PAYLOAD_PROJECTION_SQL, sql)
            self.assertIn("id <= :max_id", sql)
            self.assertIn("ORDER BY _sort_at, id", sql)
            self.assertIn("LIMIT :batch_size", sql)

    def test_first_seen_expression_does_not_claim_available_index_order(self):
        order = "GREATEST(TIMESTAMPADD(MICROSECOND, :lag_microseconds, available_at), loaded_at)"
        sql = gdelt._build_source_page_sql(
            "sasha_gdelt_news", "provider='gdelt' AND available_at IS NOT NULL AND loaded_at IS NOT NULL",
            order, has_cursor=True,
        )
        self.assertNotIn("FORCE INDEX", sql)
        self.assertIn(order + " AS _sort_at", sql)
        self.assertIn(order + " > :cursor_time", sql)


if __name__ == "__main__":
    unittest.main()
