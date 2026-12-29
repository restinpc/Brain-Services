from datetime import datetime, timezone
from http.client import IncompleteRead
import os
from pathlib import Path
import sys
from unittest.mock import patch
import unittest

PARSER_DIR = Path(__file__).resolve().parents[1] / "parser"
sys.path.insert(0, str(PARSER_DIR))
import fxcm_h1_parser as parser


class Response:
    status = 200
    headers = {"Content-Length": "5"}

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def read(self, _limit):
        return b"ticks"

    def geturl(self):
        return "https://datafeed.dukascopy.com/test"


@patch.dict(os.environ, HTTP_PROXY_HOST="fixture.invalid", HTTP_PROXY_PORT="8090")
class DukascopyTimeoutRetryTests(unittest.TestCase):
    hour = datetime(2026, 12, 1, tzinfo=timezone.utc)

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
        with patch.dict(os.environ, HTTP_PROXY_HOST=""), \
             patch.object(parser.urllib.request, "build_opener") as build, \
             patch.object(parser.urllib.request, "urlopen", side_effect=TimeoutError("read timed out")) as urlopen, \
             patch.object(parser.time, "sleep") as sleep:
            with self.assertRaisesRegex(TimeoutError, "read timed out"):
                parser.fetch_dukascopy_hour(datetime(2026, 12, 1, tzinfo=timezone.utc))

        self.assertEqual(urlopen.call_count, 3)
        self.assertEqual(sleep.call_count, 2)
        build.assert_not_called()

    def test_only_third_timeout_attempt_uses_configured_proxy(self):
        for error in (TimeoutError("timeout"), parser.urllib.error.URLError(TimeoutError("timeout"))):
            with self.subTest(error=error), \
                 patch.object(parser.urllib.request, "urlopen", side_effect=error) as direct, \
                 patch.object(parser.urllib.request, "build_opener") as build, \
                 patch.object(parser.time, "sleep"):
                via = build.return_value.open
                via.return_value = Response()
                self.assertEqual(parser.fetch_dukascopy_hour(self.hour)[0], b"ticks")
                self.assertEqual(direct.call_count, 2)
                self.assertEqual(build.call_args.args[0].proxies["https"], "http://fixture.invalid:8090")
                via.assert_called_once()
                self.assertEqual(via.call_args.args[0].full_url, direct.call_args.args[0].full_url)
                self.assertEqual(via.call_args.kwargs["timeout"], 30)

    def test_provider_limits_end_attempts_without_rerouting(self):
        for code, headers in ((429, {}), (503, {"Retry-After": "120"})):
            error = parser.urllib.error.HTTPError("https://datafeed.dukascopy.com/test", code, "busy", headers, None)
            with self.subTest(code=code), \
                 patch.object(parser.urllib.request, "urlopen", side_effect=error) as direct, \
                 patch.object(parser.urllib.request, "build_opener") as build, \
                 patch.object(parser.time, "sleep") as sleep:
                with self.assertRaises(parser.urllib.error.HTTPError) as raised:
                    parser.fetch_dukascopy_hour(self.hour)
                self.assertEqual(raised.exception.code, code)
                direct.assert_called_once()
                build.assert_not_called()
                sleep.assert_not_called()

    def test_truncated_body_is_retried_and_never_accepted(self):
        short = Response()
        short.headers = {"Content-Length": "9"}
        with patch.dict(os.environ, HTTP_PROXY_HOST=""), \
             patch.object(parser.urllib.request, "urlopen", side_effect=[short, Response()]) as direct, \
             patch.object(parser.time, "sleep"):
            self.assertEqual(parser.fetch_dukascopy_hour(self.hour)[0], b"ticks")
            self.assertEqual(direct.call_count, 2)
            direct.side_effect = [short] * 3
            with self.assertRaises(IncompleteRead):
                parser.fetch_dukascopy_hour(self.hour)
            self.assertEqual(direct.call_count, 5)


if __name__ == "__main__":
    unittest.main()
