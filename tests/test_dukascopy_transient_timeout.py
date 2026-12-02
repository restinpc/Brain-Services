from datetime import datetime, timezone
from pathlib import Path
import sys
from unittest.mock import patch
import unittest

PARSER_DIR = Path(__file__).resolve().parents[1] / "parser"
sys.path.insert(0, str(PARSER_DIR))
import fxcm_h1_parser as parser


class Response:
    status = 200

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def read(self, _limit):
        return b"ticks"

    def geturl(self):
        return "https://datafeed.dukascopy.com/test"


class DukascopyTimeoutRetryTests(unittest.TestCase):
    def test_direct_read_timeout_retries_then_succeeds(self):
        with patch.object(parser.urllib.request, "urlopen", side_effect=[TimeoutError("read timed out"), Response()]) as urlopen, \
             patch.object(parser.time, "sleep") as sleep:
            body, url, status = parser.fetch_dukascopy_hour(datetime(2026, 12, 1, tzinfo=timezone.utc))

        self.assertEqual(body, b"ticks")
        self.assertEqual(url, "https://datafeed.dukascopy.com/test")
        self.assertEqual(status, 200)
        self.assertEqual(urlopen.call_count, 2)
        sleep.assert_called_once_with(1)

    def test_repeated_direct_timeouts_still_fail(self):
        with patch.object(parser.urllib.request, "urlopen", side_effect=TimeoutError("read timed out")) as urlopen, \
             patch.object(parser.time, "sleep") as sleep:
            with self.assertRaisesRegex(TimeoutError, "read timed out"):
                parser.fetch_dukascopy_hour(datetime(2026, 12, 1, tzinfo=timezone.utc))

        self.assertEqual(urlopen.call_count, 3)
        self.assertEqual(sleep.call_count, 2)


if __name__ == "__main__":
    unittest.main()
