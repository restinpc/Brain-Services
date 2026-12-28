"""A damaged unused Extras field must retain bytes without stopping valid GKG."""
import base64
import importlib.util
import io
import json
from pathlib import Path
import unittest
import zipfile

spec = importlib.util.spec_from_file_location("gdelt_encoding_writer", Path(__file__).resolve().parents[1]/"parser"/"GDELT.py")
w = importlib.util.module_from_spec(spec)
spec.loader.exec_module(w)

class AuxiliaryEncodingTests(unittest.TestCase):
    def test_multiline_links_preserve_exact_payload_and_next_row(self):
        row = "\t".join(["20261227204500-236"] + [""] * 25)
        links = "<PAGE_LINKS>a\nb\r\nc</PAGE_LINKS><PAGE_TITLE>d</PAGE_TITLE>"
        parsed = list(w.gkg_fields(io.StringIO(row + "\t" + links + "\n" + row + "\tend\n")))
        self.assertEqual([r[-1] for r in parsed], [links, "end"])
        self.assertEqual([len(r) for r in parsed], [27, 27])
        for tail in ("", row + "\tend\n"):
            with self.assertRaises(ValueError):
                list(w.gkg_fields(io.StringIO(row + "\t<PAGE_LINKS>broken\n" + tail)))
        self.assertEqual(list(w.gkg_fields(io.StringIO("invalid\n"))), [["invalid"]])

    def test_real_archive_decode_preserves_extras_and_all_typed_inputs(self):
        import tempfile
        fields = [b""]*len(w.GKG_COLUMNS)
        fields[0] = b"20261214103000-1"
        fields[1] = b"20261214103000"
        fields[3] = b"example.org"
        fields[4] = b"https://example.org/article"
        fields[7] = b"ECON_INFLATION;"
        fields[8] = b"ECON_INFLATION,5;"
        fields[15] = b"1,2,3,4,5,6,7"
        fields[26] = b"<EXTRAS>bad \xf1 byte</EXTRAS>"
        with tempfile.TemporaryDirectory() as d:
            path = Path(d)/"source.zip"
            with zipfile.ZipFile(path,"w") as z:z.writestr("gkg.tsv",b"\t".join(fields)+b"\n")
            row, = w.archive_rows(path,"gkg")
        original_key = row["record_key"]
        error, = row["feature_parse_errors"]
        self.assertEqual(base64.b64decode(error["source_base64"]),fields[26])
        self.assertEqual(error["column"],"Extras")
        sink = object.__new__(w.NewsSink)
        stored = dict(zip(w.DB_COLUMNS,sink.row_values(row)))
        self.assertEqual(json.loads(stored["feature_parse_errors"]),[error])
        self.assertEqual(json.loads(stored["v2_tone"])["tone"],1)
        self.assertEqual(row["record_key"],original_key)
        sink.out=io.StringIO();sink.args=None
        sink.save_rows([row])
        exported=json.loads(sink.out.getvalue())
        self.assertEqual(exported["feature_parse_errors"],[error])
        self.assertEqual(exported["record_key"],original_key)
        self.assertEqual(w.storage_inputs(row),w.feature_payload("article_metadata",row["raw_payload"]))

    def test_consumed_or_unattested_encoding_errors_still_fail_closed(self):
        for kind,errors in [("article_metadata",{"15":"/w=="}),("article_metadata",{"26":"8Q==","15":"/w=="}),("event",{"26":"8Q=="})]:
            row=w.record("gdelt",kind,{"_encoding_errors":errors})
            with self.assertRaisesRegex(ValueError,"GDELT_INPUT_ENCODING_INVALID"):w.storage_inputs(row)
        row=w.record("gdelt","article_metadata",{"_encoding_errors":{"26":"8Q=="}})
        row["feature_parse_errors"]=[]
        with self.assertRaisesRegex(ValueError,"GDELT_INPUT_ENCODING_INVALID"):w.storage_inputs(row)

    def test_all_unconsumed_auxiliary_columns_retain_exact_bytes(self):
        for index,column in w.GKG_AUXILIARY_ENCODING_FIELDS.items():
            with self.subTest(column=column):
                original=base64.b64encode(b'bad \xed byte').decode()
                raw={'_encoding_errors':{index:original}}
                row=w.record('gdelt','article_metadata',raw)
                self.assertEqual(row['record_key'],w.digest(['gdelt','article_metadata',raw]))
                self.assertEqual(row['feature_parse_errors'],[{'column':column,'error':'INVALID_UTF8','source_base64':original}])
                w.storage_inputs(row)
                row['feature_parse_errors'][0]['source_base64']='wrong'
                with self.assertRaisesRegex(ValueError,'GDELT_INPUT_ENCODING_INVALID'):w.storage_inputs(row)

if __name__ == "__main__":unittest.main()
