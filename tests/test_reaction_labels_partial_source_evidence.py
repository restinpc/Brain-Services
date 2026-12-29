import importlib.util
import pathlib
import sys
import unittest
import urllib.error
import hashlib
import lzma
import struct
import tempfile
from datetime import datetime
from unittest.mock import patch

PARSER = pathlib.Path(__file__).resolve().parents[1] / 'parser' / 'reaction_labels.py'
sys.path.insert(0, str(PARSER.parent))
spec = importlib.util.spec_from_file_location('reaction_labels_under_test', PARSER)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class DummyDb:
    pass


class ReactionLabelsPartialEvidenceTest(unittest.TestCase):
    def test_cached_hours_are_verified_and_missing_hour_is_recorded_without_cursor_advance(self):
        import fxcm_h1_parser
        start = datetime(2008, 1, 2, 9)
        body = lzma.compress(struct.pack('>IIIff', 1000, 110001, 110000, 1.0, 1.0))
        sha = hashlib.sha256(body).hexdigest()
        class Cursor:
            def execute(self, *_): pass
            def fetchone(self): return (start,)
            def close(self): pass
        class Db:
            def cursor(self): return Cursor()
        with tempfile.TemporaryDirectory() as temp:
            path = pathlib.Path(temp) / 'cached.bi5'
            path.write_bytes(body)
            empty = pathlib.Path(temp) / 'no_ticks.bi5'
            empty.write_bytes(b'')
            missing = datetime(2008, 1, 4, 7)
            def receipt(db, table, key):
                if key == 'DUKASCOPY:CURSOR': return 'OK', {'cursor': start.isoformat()}
                hour = datetime.fromisoformat(key.split(':', 1)[1])
                if hour == start:
                    return 'OK', {'path': str(empty), 'sha256': hashlib.sha256(b'').hexdigest()}
                return ('OK', {'path': str(path), 'sha256': sha}) if hour < missing else (None, {})
            with patch.object(module, 'get_state', side_effect=receipt), \
                 patch.object(module, 'state') as state, \
                 patch.object(module, 'build_labels') as labels, \
                 patch.object(fxcm_h1_parser, 'fetch_dukascopy_hour', side_effect=urllib.error.URLError('timed out')) as fetch:
                with self.assertRaises(urllib.error.URLError): module.dukascopy(Db())
            self.assertEqual(fetch.call_count, 1, '46 cached hours must not be downloaded')
            self.assertEqual(fetch.call_args.args[0].replace(tzinfo=None), missing)
            labels.assert_not_called()
            state.assert_called_once()
            args = state.call_args.args
            self.assertEqual(args[2:4], ('DUKASCOPY:2008-01-04T07:00:00', 'ERROR'))
            self.assertEqual(args[4]['reused_hours'], 46)
            self.assertEqual(args[4]['period_end_utc'], '2008-01-04T08:00:00')

            with patch.object(module, 'get_state', side_effect=receipt), \
                 patch.object(module, 'state') as state, \
                 patch.object(module, 'save_original') as save, \
                 patch.object(fxcm_h1_parser, 'fetch_dukascopy_hour', return_value=(lzma.compress(b'x'), 'test', 200)):
                with self.assertRaisesRegex(ValueError, 'BI5 payload length'):
                    module.dukascopy(Db())
                save.assert_not_called()
                state.assert_called_once()
                self.assertEqual(state.call_args.args[2:4], ('DUKASCOPY:2008-01-04T07:00:00', 'ERROR'))

            path.write_bytes(b'corrupted')
            with patch.object(module, 'get_state', side_effect=receipt), \
                 patch.object(fxcm_h1_parser, 'fetch_dukascopy_hour') as fetch:
                with self.assertRaisesRegex(ValueError, 'SHA256 mismatch'): module.dukascopy(Db())
            fetch.assert_not_called()

    def test_optional_dukascopy_failure_is_preserved_with_successful_primary_lanes(self):
        def dukascopy_503(db):
            raise urllib.error.HTTPError('https://datafeed.dukascopy.com/history', 503, 'Service Unavailable', {}, None)

        with patch.object(module, 'rates_ticks', return_value={
                'ticks': 100, 'latest_tick': '2026-12-02 12:59:58.872', 'inserted': 8}), \
             patch.object(module, 'recent_trades', return_value={
                'rows_received': 826, 'pages': 1, 'inserted': 357, 'last_trade': '2026-12-02 13:43:08.064'}), \
             patch.object(module, 'dukascopy', side_effect=dukascopy_503), \
             patch.object(module, 'listing', side_effect=lambda path: (
                [('data/spot/monthly/trades/EURUSDT/EURUSDT-trades-2026-10.zip', 123)]
                if 'monthly' in path else [])), \
             patch.object(module, 'get_state', return_value=('OK', {})), \
             patch.object(module, 'state'):
            result = module.run(DummyDb())

        self.assertEqual(result['errors'], ['DUKASCOPY_HISTORY:HTTPError'])
        self.assertEqual(result['source_errors'], [{
            'lane': 'DUKASCOPY_HISTORY',
            'type': 'HTTPError',
            'message': 'HTTP Error 503: Service Unavailable',
        }])
        self.assertEqual(result['MT5_RATES_V2']['ticks'], 100)
        self.assertEqual(result['BINANCE_RECENT']['rows_received'], 826)
        self.assertEqual(result['historical_pending'], 0)


if __name__ == '__main__':
    unittest.main()
