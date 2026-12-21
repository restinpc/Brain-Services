"""Exercise actual BTC recovery/commit ordering and parser proxy configuration."""
import io
import math
import os
import tempfile
import subprocess
import sys
import unittest
from contextlib import redirect_stdout
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock, patch

from test_parser_schema_bootstrap import ROOT, definitions


class ParserMonitorTests(unittest.TestCase):
    def btc_run(self, *, dry_run=False, fail_save=False, fail_fetch=False):
        day = date(2026, 12, 13)
        storage = Mock()
        storage.date_bounds.return_value = (day - timedelta(days=2), day - timedelta(days=1))
        storage.known_dates.return_value = {day - timedelta(days=2), day - timedelta(days=1)}
        if fail_save:
            storage.save.side_effect = RuntimeError('COMMIT_FAILED')
        ns = dict(date=date, timedelta=timedelta, ONE_DAY=timedelta(days=1), math=math,
                  BTC_FIELDS={'metric': 'value'}, QUERIES={}, ETH_PUBLIC_BLOCK_FEEDS=set(),
                  requests=SimpleNamespace(RequestException=OSError), fetch_public=Mock(return_value=[]),
                  bitcoin_block_totals=Mock(return_value={'value': 5.0}))
        if fail_fetch:
            ns['bitcoin_block_totals'].side_effect = OSError('SOURCE_UNAVAILABLE')
        definitions('onchain.py', {'process', 'fill_btc_gaps', 'missing_dates', 'select_rows', 'report_window'}, ns)
        output = io.StringIO()
        dataset = SimpleNamespace(feed='blockchain', field='metric', early_feed=None,
                                  first_day=date(2009, 1, 3), description='daily')
        args = SimpleNamespace(start=day - timedelta(days=2) if dry_run else None)
        error = None
        with redirect_stdout(output):
            try:
                ns['process']('sasha_onchain_btc_daily_tx_count', dataset, args,
                              day + timedelta(days=1), None, SimpleNamespace(project=None),
                              None if dry_run else storage, {})
            except RuntimeError as exc:
                error = str(exc)
        return output.getvalue(), error, storage

    def test_receipt_follows_committed_recovery(self):
        output, error, storage = self.btc_run()
        self.assertIsNone(error)
        storage.save.assert_called_once()
        self.assertIn('BTC fetch/save завершён, покрытие [2026-12-11, 2026-12-14) UTC', output)

    def test_failed_commit_never_emits_receipt(self):
        output, error, _ = self.btc_run(fail_save=True)
        self.assertEqual(error, 'COMMIT_FAILED')
        self.assertNotIn('fetch/save завершён', output)

    def test_missing_source_day_never_emits_receipt(self):
        output, error, _ = self.btc_run(fail_fetch=True)
        self.assertIn('PARTIAL_SOURCE_FETCH', error)
        self.assertNotIn('fetch/save завершён', output)

    def test_dry_run_never_attests_commit(self):
        # Bound the dry-run period; no persisted history is available in this mode.
        output, _, storage = self.btc_run(dry_run=True, fail_fetch=True)
        storage.save.assert_not_called()
        self.assertNotIn('fetch/save завершён', output)

    def test_sec_shared_session_uses_existing_proxy_and_contact_header(self):
        session = SimpleNamespace(headers={}, proxies={})
        ns = dict(os=os, EMAIL='', requests=SimpleNamespace(Session=lambda: session))
        definitions('SEC_EDGAR.py', {'sec_session'}, ns)
        with patch.dict(os.environ, {'SEC_USER_AGENT': 'Test contact', 'HTTP_PROXY_HOST': 'proxy.test', 'HTTP_PROXY_PORT': '3129'}):
            self.assertIs(ns['sec_session'](), session)
        self.assertEqual(session.headers['User-Agent'], 'Test contact')
        self.assertEqual(session.proxies, {'http': 'http://proxy.test:3129', 'https': 'http://proxy.test:3129'})
        session.proxies.clear()
        with patch.dict(os.environ, {'SEC_USER_AGENT': 'Test contact', 'HTTP_PROXY_HOST': ''}):
            ns['sec_session']()
        self.assertEqual(session.proxies, {})

    def test_etherscan_request_uses_proxy_without_changing_query(self):
        get = Mock(return_value=SimpleNamespace(status_code=200, json=lambda: {'status': '1', 'result': {'ethusd': '1'}}))
        ns = dict(requests=SimpleNamespace(get=get), ETHERSCAN_API_KEY='test-only', HTTP_PROXIES={'https': 'http://proxy.test:3128'})
        definitions('etherscan.py', {'fetch_data'}, ns)
        result = ns['fetch_data']({'module': 'stats', 'action': 'ethprice'})
        self.assertEqual(result, {'ethusd': '1'})
        self.assertEqual(get.call_args.kwargs['proxies'], ns['HTTP_PROXIES'])
        self.assertEqual(get.call_args.kwargs['params'], {'chainid': '1', 'module': 'stats', 'action': 'ethprice', 'apikey': 'test-only'})

    def test_growthepie_proxy_preserves_utc_metric_values(self):
        daily = {'details': {'timeseries': {'daily': {'types': ['unix', 'value'],
                 'data': [[1797120000000, 123.0]]}}}}
        get = Mock(return_value=SimpleNamespace(ok=True, json=lambda: daily))
        ns = dict(os=os, datetime=datetime, timezone=timezone, BLOCKCHAIR_ETH_BLOCKS='https://api.blockchair.com/ethereum/blocks')
        definitions('onchain.py', {'fetch_public', 'read_json', 'get_json', 'utc_day'}, ns)
        with patch.dict(os.environ, {'HTTP_PROXY_HOST': 'proxy.test', 'HTTP_PROXY_PORT': '3128'}):
            for field in ('txcount', 'daa'):
                rows = list(ns['fetch_public'](SimpleNamespace(get=get),
                    SimpleNamespace(feed='growthepie', field=field), date(2026, 12, 1), date(2026, 12, 14)))
                self.assertEqual(rows, [(date(2026, 12, 13), 123.0)])
                self.assertTrue(get.call_args.args[0].endswith('/' + field + '.json'))
                self.assertEqual(get.call_args.kwargs['proxies'],
                                 {'http': 'http://proxy.test:3128', 'https': 'http://proxy.test:3128'})

    def test_burn_proxy_preserves_exact_integer_block_sum_and_coverage(self):
        blocks = [{'id': 100, 'time': '2026-12-13 00:00:00', 'gas_used': 21000, 'base_fee_per_gas': 1000000001},
                  {'id': 101, 'time': '2026-12-13 00:00:12', 'gas_used': 22000, 'base_fee_per_gas': 2000000003}]
        get = Mock(return_value=SimpleNamespace(ok=True, status_code=200, json=lambda: {'data': blocks}))
        ns = dict(os=os, date=date, BLOCKCHAIR_ETH_BLOCKS='https://api.blockchair.com/ethereum/blocks', wait_blockchair_slot=Mock())
        definitions('onchain.py', {'execution_burn_from_blocks', 'read_json', 'get_json'}, ns)
        with patch.dict(os.environ, {'HTTP_PROXY_HOST': 'proxy.test', 'HTTP_PROXY_PORT': '3128'}):
            total = ns['execution_burn_from_blocks'](SimpleNamespace(get=get), date(2026, 12, 13), 100, 101)
            self.assertEqual(total, 21000 * 1000000001 + 22000 * 2000000003)
            self.assertIsInstance(total, int)
            self.assertEqual(get.call_args.kwargs['proxies']['https'], 'http://proxy.test:3128')
            blocks.pop()
            with self.assertRaisesRegex(ValueError, 'Неполный список блоков'):
                ns['execution_burn_from_blocks'](SimpleNamespace(get=get), date(2026, 12, 13), 100, 101)

    def test_blockchair_slots_survive_independent_invocations(self):
        clock = [100.0]
        fake_time = SimpleNamespace(monotonic=lambda: clock[0], sleep=lambda seconds: clock.__setitem__(0, clock[0] + seconds))
        with tempfile.TemporaryDirectory() as root, patch('shared.http_rate.time', fake_time), patch('shared.http_rate.tempfile.gettempdir', return_value=root):
            ns = dict(os=os, math=math, time=fake_time, tempfile=SimpleNamespace(gettempdir=lambda: root))
            definitions('onchain.py', {'wait_blockchair_slot'}, ns)
            ns['wait_blockchair_slot']()
            ns['wait_blockchair_slot']()
            self.assertAlmostEqual(clock[0], 102.1)
            # A separately loaded caller shares the same reserved start.
            second = dict(ns)
            definitions('onchain.py', {'wait_blockchair_slot'}, second)
            second['wait_blockchair_slot']()
            self.assertAlmostEqual(clock[0], 104.2)

    def test_blockchair_separate_processes_share_request_limit(self):
        code = '''import ast,math,os,sys,tempfile,time
from types import SimpleNamespace
import shared.http_rate as rate
rate.tempfile=SimpleNamespace(gettempdir=lambda:sys.argv[1])
tree=ast.parse(open(sys.argv[2],encoding='utf-8').read())
body=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='wait_blockchair_slot']
ns=dict(os=os,math=math,time=time,tempfile=SimpleNamespace(gettempdir=lambda:sys.argv[1]))
exec(compile(ast.Module(body=body,type_ignores=[]),'rate_fixture','exec'),ns)
ns['wait_blockchair_slot']()
print(time.monotonic())
'''
        with tempfile.TemporaryDirectory() as root:
            children = [subprocess.Popen([sys.executable, '-c', code, root, str(ROOT / 'onchain.py')],
                        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for _ in range(3)]
            starts = []
            for child in children:
                stdout, stderr = child.communicate(timeout=20)
                self.assertEqual(child.returncode, 0, stderr)
                starts.append(float(stdout.strip()))
            starts.sort()
            self.assertTrue(all(b - a >= 2.0 for a, b in zip(starts, starts[1:])), starts)

    def test_blockchair_retries_reserve_slots_and_payment_errors_stay_errors(self):
        class HttpError(Exception):
            def __init__(self, message, **kwargs):
                super().__init__(message)
        response = SimpleNamespace(ok=True, status_code=200, json=lambda: {'data': []})
        failed = SimpleNamespace(ok=False, status_code=503, close=Mock())
        get = Mock(side_effect=[failed, response])
        wait = Mock()
        ns = dict(os=os, BLOCKCHAIR_ETH_BLOCKS='https://api.blockchair.com/ethereum/blocks', wait_blockchair_slot=wait,
                  requests=SimpleNamespace(ConnectionError=ConnectionError, Timeout=TimeoutError, HTTPError=HttpError))
        definitions('onchain.py', {'read_json'}, ns)
        self.assertEqual(ns['read_json'](SimpleNamespace(get=get), ns['BLOCKCHAIR_ETH_BLOCKS']), {'data': []})
        self.assertEqual(wait.call_count, 2)
        get.side_effect = None
        get.return_value = SimpleNamespace(ok=False, status_code=402)
        with self.assertRaisesRegex(HttpError, 'HTTP 402'):
            ns['read_json'](SimpleNamespace(get=get), ns['BLOCKCHAIR_ETH_BLOCKS'])

    def test_coindesk_primary_and_fallback_keep_proxy_and_http_errors(self):
        class HttpError(Exception):
            def __init__(self, response):
                self.response = response
        primary = SimpleNamespace(status_code=429, url='https://primary.test/rss')
        error = HttpError(primary)
        get = Mock(side_effect=[error, SimpleNamespace(raise_for_status=lambda: None, content=b'<rss/>')])
        requests = SimpleNamespace(get=get, HTTPError=HttpError, Timeout=TimeoutError, ConnectionError=OSError)
        ns = dict(requests=requests, time=SimpleNamespace(sleep=Mock()), urlsplit=__import__('urllib.parse', fromlist=['urlsplit']).urlsplit,
                  RSS_URL=primary.url, FEEDBURNER_RSS_URL='https://fallback.test/rss', REQUEST_TIMEOUT=30,
                  HTTP_PROXIES={'https': 'http://proxy.test:3128'})
        definitions('coindesk_crypto_news.py', {'fetch_rss_url', 'fetch_rss_xml'}, ns)
        with redirect_stdout(io.StringIO()):
            self.assertEqual(ns['fetch_rss_xml'](), b'<rss/>')
        self.assertEqual(get.call_count, 2)
        self.assertTrue(all(call.kwargs['proxies'] == ns['HTTP_PROXIES'] for call in get.call_args_list))
        get.side_effect = HttpError(SimpleNamespace(status_code=403, url=primary.url))
        with self.assertRaises(HttpError):
            ns['fetch_rss_xml']()


if __name__ == '__main__':
    unittest.main()
