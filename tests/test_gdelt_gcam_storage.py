import json
from pathlib import Path
import struct
import sys
import unittest
import zlib

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'parser'))
import GDELT as gdelt
from gdelt_gcam_storage import compressed_column, decode_gcam, encode_gcam


class GcamStorageTests(unittest.TestCase):
    def test_exact_text_and_mysql_framing(self):
        text = '{"c1.1": -0.0, "c2": 1.2345678901234567, "label": "текст"}'
        blob = encode_gcam(text)
        self.assertEqual(struct.unpack('<I', blob[:4])[0], len(text.encode()))
        self.assertEqual(zlib.decompress(blob[4:]).decode(), text)
        self.assertEqual(decode_gcam(blob), text)
        native = struct.pack('<I', len(text.encode())) + zlib.compress(text.encode(), 6)
        self.assertEqual(decode_gcam(native), text)
        self.assertIsNone(decode_gcam(None))

    def test_corruption_and_wrong_format_fail_closed(self):
        value = encode_gcam('{}')
        for bad in (b'', value[:-1], value + b'junk', value + b'.', b'\xff'*4 + value[4:]):
            with self.assertRaises((ValueError, zlib.error)):
                decode_gcam(bad)
        self.assertFalse(compressed_column('json', ''))
        self.assertTrue(compressed_column('longblob', 'brain:gcam:zlib-v1'))
        with self.assertRaises(ValueError):
            compressed_column('longblob', '')

    def test_writer_only_changes_gcam_and_keeps_null(self):
        sink = object.__new__(gdelt.NewsSink)
        row = dict(record_type='article_metadata', gcam={'c1.1': -0.0, 'c2': 123.45678901234567}, raw_payload={})
        legacy = sink.row_values(row)
        sink.gcam_compressed = True
        packed = sink.row_values(row)
        index = gdelt.DB_COLUMNS.index('gcam')
        self.assertEqual(decode_gcam(packed[index]), legacy[index])
        self.assertEqual(packed[:index] + packed[index+1:], legacy[:index] + legacy[index+1:])
        self.assertIn('-0.0', decode_gcam(packed[index]))
        self.assertIsNone(sink.row_values(dict(record_type='article_metadata', raw_payload={}))[index])

    def test_mysql_space_suffix(self):
        text=json.dumps({'v':'x'*24,'n':7})
        self.assertTrue(text.endswith('}'))
        raw=text.encode();native=struct.pack('<I',len(raw))+zlib.compress(raw)+b'.'
        self.assertEqual(decode_gcam(native),text)
        self.assertTrue(encode_gcam(text).endswith(b' .'))
        self.assertEqual(decode_gcam(encode_gcam(text)),text)

    def test_durable_migration_marker_refuses_writer_before_schema_changes(self):
        class Cursor:
            def execute(self,sql,params):
                self.sql=sql
                if 'information_schema.TABLES' not in sql:
                    raise AssertionError('writer continued beyond durable fence')
            def fetchone(self):return ('brain:gcam-migration:20261220',)
        sink=object.__new__(gdelt.NewsSink);sink.table='sasha_gdelt_news'
        with self.assertRaisesRegex(RuntimeError,'GDELT_STORAGE_MIGRATION_IN_PROGRESS'):
            sink.ensure_extended_columns(Cursor())


if __name__ == '__main__':
    unittest.main()
