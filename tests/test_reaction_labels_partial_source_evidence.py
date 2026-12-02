import importlib.util
import pathlib
import sys
import unittest
import urllib.error
from unittest.mock import patch

PARSER = pathlib.Path(__file__).resolve().parents[1] / 'parser' / 'reaction_labels.py'
sys.path.insert(0, str(PARSER.parent))
spec = importlib.util.spec_from_file_location('reaction_labels_under_test', PARSER)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class DummyDb:
    pass


class ReactionLabelsPartialEvidenceTest(unittest.TestCase):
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
