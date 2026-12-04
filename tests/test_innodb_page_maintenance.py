import importlib.util
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("page_maintenance", Path(__file__).resolve().parents[1] / "parser" / "innodb_page_maintenance.py")
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)


class PageMaintenanceSafetyTests(unittest.TestCase):
    def test_table_and_algorithm_cannot_inject_or_target_ambiguous_names(self):
        for name in ("table", "brain.t;DROP TABLE brain.x", "brain.`t`", "brain.t.x", "brain/../t", "brain." + "x" * 65):
            with self.assertRaises(ValueError):
                m.qualified_table(name)
        self.assertEqual(m.qualified_table("brain.source"), "`brain`.`source`")
        for value in (None, "zlib'", "compressed", "lz4;SELECT 1"):
            with self.assertRaises(ValueError):
                m.algorithm(value)

    def test_denied_guard_prevents_even_connection_access(self):
        def denied():
            raise RuntimeError("BACKUP_WINDOW_BUSY")
        for call in (m.set_compression, m.optimize_local):
            with self.assertRaisesRegex(RuntimeError, "BACKUP_WINDOW_BUSY"):
                call(None, "brain.source", "lz4", guard=denied)

    def test_explicit_active_transaction_is_never_implicitly_committed(self):
        conn = SimpleNamespace(get_autocommit=lambda: True, server_status=1)
        with self.assertRaisesRegex(RuntimeError, "DEDICATED_AUTOCOMMIT"):
            m._inspect(conn, "brain.source")

    def test_metadata_cannot_be_applied_independently_on_a_child(self):
        with patch.object(m, "_inspect", return_value=("`brain`.`source`", 2, "none", "DDL")):
            with self.assertRaisesRegex(RuntimeError, "CANONICAL_WRITER_REQUIRED"):
                m.set_compression(None, "brain.source", "lz4", guard=lambda: None)

    def test_local_rebuild_requires_already_replicated_expected_format(self):
        with patch.object(m, "_inspect", return_value=("`brain`.`source`", 2, "none", "DDL")):
            with self.assertRaisesRegex(RuntimeError, "EXPECTED_COMPRESSION_METADATA_REQUIRED"):
                m.optimize_local(None, "brain.source", "lz4", guard=lambda: None)

    def test_schema_comparison_does_not_ignore_column_or_index_changes(self):
        a = "CREATE TABLE t(id INT PRIMARY KEY) ENGINE=InnoDB AUTO_INCREMENT=1 COMPRESSION='lz4'"
        self.assertEqual(m.schema_contract(a), m.schema_contract(a.replace("AUTO_INCREMENT=1", "AUTO_INCREMENT=9")))
        self.assertNotEqual(m.schema_contract(a), m.schema_contract(a.replace("INT", "BIGINT")))


if __name__ == "__main__":
    unittest.main()
