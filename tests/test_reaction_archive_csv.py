import importlib.util
import io
from pathlib import Path
import sys
import unittest
import warnings
import zipfile


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "parser"))
SPEC = importlib.util.spec_from_file_location(
    "reaction_labels", ROOT / "parser" / "reaction_labels.py"
)
REACTION = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(REACTION)


class ReactionArchiveCsvTests(unittest.TestCase):
    def make_archive(self, entries):
        output = io.BytesIO()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", UserWarning)
            with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as archive:
                for name, body in entries:
                    archive.writestr(name, body)
        output.seek(0)
        return zipfile.ZipFile(output)

    def test_identical_nested_export_duplicate_prefers_root_csv(self):
        name = "EURUSDT-trades-2021-05.csv"
        body = b"1,2,3,4,0.5,true\n"
        with self.make_archive([
            (name, body), ("fsx-data/collector_data/data/spot/monthly/trades/EURUSDT/" + name, body)
        ]) as archive:
            self.assertEqual(name, REACTION.select_binance_trade_csv(
                archive, "data/spot/monthly/trades/EURUSDT/EURUSDT-trades-2021-05.zip"
            ))

    def test_single_nested_expected_csv_is_accepted(self):
        name = "EURUSDT-trades-2021-05.csv"
        with self.make_archive([("publisher/" + name, b"1,2,3,4,0.5,true\n")]) as archive:
            self.assertEqual("publisher/" + name, REACTION.select_binance_trade_csv(
                archive, "data/spot/monthly/trades/EURUSDT/EURUSDT-trades-2021-05.zip"
            ))

    def test_divergent_duplicate_is_rejected(self):
        name = "EURUSDT-trades-2021-05.csv"
        with self.make_archive([(name, b"1,2,3,4,0.5,true\n"), ("nested/" + name, b"1,2,3,4,0.5,false\n")]) as archive:
            with self.assertRaisesRegex(ValueError, "conflicting duplicate"):
                REACTION.select_binance_trade_csv(
                    archive, "data/spot/monthly/trades/EURUSDT/EURUSDT-trades-2021-05.zip"
                )

    def test_unexpected_csv_is_rejected(self):
        with self.make_archive([
            ("EURUSDT-trades-2021-05.csv", b"1,2,3,4,0.5,true\n"),
            ("extra.csv", b"unrelated\n"),
        ]) as archive:
            with self.assertRaisesRegex(ValueError, "only the expected"):
                REACTION.select_binance_trade_csv(
                    archive, "data/spot/monthly/trades/EURUSDT/EURUSDT-trades-2021-05.zip"
                )

    def test_missing_csv_is_rejected(self):
        with self.make_archive([("README.txt", b"archive metadata")]) as archive:
            with self.assertRaisesRegex(ValueError, "only the expected"):
                REACTION.select_binance_trade_csv(
                    archive, "data/spot/monthly/trades/EURUSDT/EURUSDT-trades-2021-05.zip"
                )


if __name__ == "__main__":
    unittest.main()
