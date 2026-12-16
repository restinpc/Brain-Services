"""Actual FRED functions, isolated from CLI credentials, network and MySQL."""
import ast
import contextlib
from datetime import date, datetime, timedelta, timezone
import hashlib
from html import unescape
import io
import json
import math
from pathlib import Path
import re
import sys
import types
import unittest
from unittest.mock import Mock, patch


def load_functions():
    path = Path(__file__).resolve().parents[1] / 'parser/FRED.py'
    tree = ast.parse(path.read_text(encoding='utf-8'))
    names = {'fetch_data', 'dexuseu_fred_rows', '_h10_text', 'parse_h10_eur', 'dexuseu_rows', 'save_rows', 'process'}
    nodes = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in names]
    nodes += [node for node in tree.body if isinstance(node, ast.Assign)
              and any(isinstance(t, ast.Name) and t.id in {'DATASETS', 'H10_EUR_URL'} for t in node.targets)]
    ns = dict(date=date, datetime=datetime, timedelta=timedelta, timezone=timezone,
              unescape=unescape, json=json, math=math, re=re, requests=Mock(), mysql=Mock(),
              DB_CONFIG={}, FRED_API_KEY='fixture-only', ensure_table=Mock(),
              get_latest_date=Mock(return_value=date(2026, 11, 23)))
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), 'exec'), ns)
    return ns


WEEK = [('23-NOV-26', '1.0894'), ('24-NOV-26', '1.0968'), ('25-NOV-26', '1.0979'),
        ('26-NOV-26', 'ND'), ('27-NOV-26', '1.0939')]


def document(rows=None):
    rows = [('20-NOV-26', '1.0981')] + WEEK if rows is None else rows
    return ('<div class="dates">Release Date: Monday, November 30, 2026</div>'
            '<span class="tableunit">(Rates in U.S. dollars per EU euro)</span>'
            '<table class="pubtables" title="Historical Rates for the EU Euro   ">'
            '<thead><th scope=col>Date</th><th scope=col>Rate</th></thead>'
            + ''.join('<tr><th headers="a1">'+d+'</th><td headers="a2">'+v+'</td></tr>' for d,v in rows)
            + '</table>').encode()


class FredFrbTests(unittest.TestCase):
    def setUp(self):
        self.ns = load_functions()
        self.events = []
        self.output = io.StringIO()
        self.out = contextlib.redirect_stdout(self.output)
        self.out.__enter__()
        self.addCleanup(self.out.__exit__, None, None, None)
        self.body = document()
        self.saved = [(date(2026, 11, 23), 1.0894)]
        self.cursor = Mock()
        self.cursor.fetchall.side_effect = lambda: self.saved
        def insert(sql, rows):
            self.events.append(('insert', sql, rows))
            self.cursor.rowcount = len(rows)
        self.cursor.executemany.side_effect = insert
        self.conn = Mock()
        self.conn.cursor.return_value = self.cursor
        self.conn.commit.side_effect = lambda: self.events.append(('commit',))
        self.ns['mysql'].connector.connect.return_value = self.conn
        def preserve(provider, body):
            self.events.append(('preserve', provider, body))
            digest = hashlib.sha256(body).hexdigest()
            return digest, '/fixture/'+provider+'/'+digest+'.bin'
        self.primary = types.SimpleNamespace(
            download=Mock(side_effect=lambda *a, **k: (self.body, dict(status=200,
                url=self.ns['H10_EUR_URL'], network_response_bytes=len(self.body),
                content_length=str(len(self.body)), received_at_utc='2026-12-02T22:00:00Z'))),
            preserve=Mock(side_effect=preserve))
        self.modules = patch.dict(sys.modules, {'model100_primary_sources': self.primary})
        self.modules.start()
        self.addCleanup(self.modules.stop)
        self.response = self.ns['requests'].get.return_value
        self.response.status_code = 200
        self.response.json.return_value = {'observations': []}

    def parse(self, body=None):
        return self.ns['parse_h10_eur'](self.body if body is None else body, date(2026, 12, 2))

    def test_exact_week_geometry_units_release_and_nd(self):
        released, rows = self.parse()
        self.assertEqual(released, date(2026, 11, 30))
        self.assertIsNone(rows[date(2026, 11, 26)])
        self.assertEqual(rows[date(2026, 11, 27)], float('1.0939'))

    def test_malformed_identity_release_values_and_partial_week_rejected(self):
        for body in [self.body.replace(b'per EU euro', b'per U.S. dollar'),
                     self.body.replace(b'EU Euro   ', b'Japanese Yen'),
                     self.body.replace(b'Monday, November 30, 2026', b'Tuesday, November 30, 2026'),
                     self.body.replace(b'Monday, November 30, 2026', b'Monday, December 7, 2026'),
                     self.body.replace(b'1.0939', b'NaN'),
                     self.body.replace(b'1.0939', b'0.0000'),
                     document([('20-NOV-26','1.0981')] + WEEK[:-2] + WEEK[-1:]),
                     document([('20-NOV-26','1.0981')] + WEEK + WEEK[-1:]),
                     self.body.replace(b'</table>', b'')]:
            with self.subTest(body=body[-100:]), self.assertRaises((ValueError, KeyError)):
                self.parse(body)

    def test_actual_process_captures_plan_before_original_insert_and_completion_after_commit(self):
        self.ns['process']('sasha_fred_dexuseu')
        self.assertEqual([e[0] for e in self.events], ['preserve','preserve','insert','commit'])
        plan = json.loads(self.events[1][2])
        self.assertEqual(plan['provider'], 'FRB_H10')
        self.assertEqual(plan['sha256'], hashlib.sha256(self.body).hexdigest())
        expected = [('2026-11-24',1.0968), ('2026-11-25',1.0979), ('2026-11-27',1.0939)]
        self.assertEqual(self.events[2][2], expected)
        self.assertIn('INSERT IGNORE INTO `sasha_fred_dexuseu`', self.events[2][1])
        self.assertEqual(plan['rows_submitted'], [list(row) for row in expected])
        self.assertNotIn('save_success', plan)
        line = next(line for line in self.output.getvalue().splitlines() if line.startswith('FRED_DEXUSEU_RECEIPT '))
        receipt = json.loads(line.split(' ',1)[1])
        self.assertTrue(receipt['save_success'])
        self.assertEqual(receipt['rows_added'], 3)
        self.assertEqual(receipt['fred_observations'], 0)
        self.primary.download.assert_called_once_with(self.ns['H10_EUR_URL'], timeout=30, cap=2_000_000)

    def test_fred_supplied_row_remains_same_float_and_is_not_reported_as_frb_row(self):
        raw = [{'date':'2026-11-24','value':'1.0968'}]
        rows, receipt = self.ns['dexuseu_rows'](raw)
        self.assertEqual(rows[0], ('2026-11-24',float(raw[0]['value'])))
        self.assertEqual(len(receipt['fallback_rows']), 2)

    def test_saved_anchor_and_fred_overlap_mismatch_fail_before_preserve_or_insert(self):
        for saved, raw in [([], []), ([(date(2026,11,23),1.0)], []),
                           ([(date(2026,11,23),1.0894)], [{'date':'2026-11-24','value':'1.0'}])]:
            self.saved = saved
            with self.assertRaises(ValueError):
                self.ns['dexuseu_rows'](raw)
            self.assertEqual(self.events, [])

    def test_older_anchor_full_history_required_and_missing_intermediate_weekday_rejected(self):
        self.saved = [(date(2026,11,13),1.1034)]
        older = [('13-NOV-26','1.1034'), ('16-NOV-26','1.1004'), ('17-NOV-26','1.1016'),
                 ('18-NOV-26','1.0968'), ('19-NOV-26','1.0981'), ('20-NOV-26','1.0981')]
        self.body = document(older + WEEK)
        rows, _ = self.ns['dexuseu_rows']([])
        self.assertEqual(len(rows), 9)
        self.events.clear()
        self.body = document(older[:2] + older[3:] + WEEK)
        with self.assertRaisesRegex(ValueError, 'FRB_H10_HISTORY_GAP'):
            self.ns['dexuseu_rows']([])
        self.assertEqual(self.events, [])

    def test_no_new_rows_accepts_complete_current_release_without_overwrite(self):
        self.saved = [(date(2026,11,27),1.0939)]
        self.ns['get_latest_date'].return_value = date(2026,11,27)
        self.ns['process']('sasha_fred_dexuseu')
        self.cursor.executemany.assert_not_called()
        self.assertIn('"rows_added": 0', self.output.getvalue())

    def test_source_partial_error_wrong_origin_or_raw_store_failure_is_fatal(self):
        self.primary.download.side_effect = TimeoutError('fixture partial download')
        with self.assertRaises(TimeoutError): self.ns['process']('sasha_fred_dexuseu')
        self.assertEqual(self.events, [])
        self.primary.download.side_effect = None
        self.primary.download.return_value = (self.body, {'status':200,'url':'https://example.invalid/'})
        with self.assertRaisesRegex(ValueError, 'FRB_H10_HTTP_OR_ORIGIN'): self.ns['dexuseu_rows']([])
        self.primary.download.return_value = (self.body, dict(status=200,url=self.ns['H10_EUR_URL'],
            network_response_bytes=len(self.body),received_at_utc='fixture'))
        self.primary.preserve.side_effect = OSError('fixture full disk')
        with self.assertRaises(OSError): self.ns['process']('sasha_fred_dexuseu')
        self.cursor.executemany.assert_not_called()
        self.assertNotIn('FRED_DEXUSEU_RECEIPT ', self.output.getvalue())

    def test_failed_save_has_no_completed_receipt(self):
        self.conn.commit.side_effect = RuntimeError('fixture commit failed')
        with self.assertRaises(RuntimeError): self.ns['process']('sasha_fred_dexuseu')
        self.assertNotIn('FRED_DEXUSEU_RECEIPT ', self.output.getvalue())

    def test_fred_http_error_strict_only_for_92_other_series_behavior_retained(self):
        self.response.status_code = 503
        self.response.text = 'fixture'
        with self.assertRaisesRegex(RuntimeError,'FRED_HTTP_503'):
            self.ns['process']('sasha_fred_dexuseu')
        self.ns['process']('sasha_fred_dff')
        self.assertEqual(self.events, [])
        self.primary.download.assert_not_called()

    def test_truncated_http_body_or_network_byte_count_mismatch_fails_before_parse_or_save(self):
        self.primary.download.side_effect = None
        for size, length in [(len(self.body),str(len(self.body)+1)), (len(self.body)-1,None)]:
            self.primary.download.return_value = (self.body, dict(status=200,url=self.ns['H10_EUR_URL'],
                network_response_bytes=size,content_length=length))
            with self.assertRaisesRegex(ValueError,'FRB_H10_INCOMPLETE_RESPONSE'):
                self.ns['process']('sasha_fred_dexuseu')
        self.assertEqual(self.events, [])

    def test_strict_fred_missing_observations_error_json_and_wrong_shape_never_fallback(self):
        for payload in [{}, {'error_code':400,'error_message':'fixture'},
                        {'observations': [], 'error_code':400}, [], {'observations':{}}]:
            self.response.json.return_value = payload
            with self.subTest(payload=payload), self.assertRaises(ValueError):
                self.ns['process']('sasha_fred_dexuseu')
        self.assertEqual(self.events, [])
        self.primary.download.assert_not_called()

    def test_strict_network_error_never_exposes_credential_url(self):
        self.ns['requests'].get.side_effect = RuntimeError('https://fixture.invalid/?api_key=private-fixture-key')
        with self.assertRaisesRegex(RuntimeError,'^FRED_FETCH_FAILED_RuntimeError$') as caught:
            self.ns['process']('sasha_fred_dexuseu')
        self.assertTrue(caught.exception.__suppress_context__)
        self.assertNotIn('private-fixture-key',self.output.getvalue())
        self.primary.download.assert_not_called()

    def test_healthy_fred_primary_is_saved_even_when_frb_is_unavailable(self):
        self.response.json.return_value = {'observations': [{'date':'2026-11-27','value':'1.0939'}]}
        self.primary.download.side_effect = TimeoutError('fixture FRB503')
        self.ns['process']('sasha_fred_dexuseu')
        self.primary.download.assert_not_called()
        self.primary.preserve.assert_not_called()
        self.assertEqual(self.events[0][2], [('2026-11-27',float('1.0939'))])
        self.assertEqual(self.events[-1], ('commit',))
        self.assertIn('"provider": "FRED_API"',self.output.getvalue())
        self.assertNotIn('FRB_H10',self.output.getvalue())

    def test_partial_new_primary_is_saved_without_claiming_full_release_coverage(self):
        self.response.json.return_value = {'observations': [{'date':'2026-11-24','value':'1.0968'}]}
        self.ns['process']('sasha_fred_dexuseu')
        self.primary.download.assert_not_called()
        self.assertEqual(self.events[0][2], [('2026-11-24',1.0968)])
        receipt = json.loads(next(line.split(' ',1)[1] for line in self.output.getvalue().splitlines()
                                 if line.startswith('FRED_DEXUSEU_RECEIPT ')))
        self.assertEqual(receipt['provider'],'FRED_API')
        self.assertNotIn('release_date',receipt)
        self.assertNotIn('coverage_success',receipt)

    def test_invalid_primary_dates_or_nonfinite_values_cannot_skip_to_direct_save(self):
        for stamp,value in [('20261127','1.0939'),('2026-11-31','1.0939'),
                            ('2999-01-01','1.0'),('2026-11-27','NaN'),('2026-11-27',True)]:
            self.response.json.return_value = {'observations': [{'date':stamp,'value':value}]}
            with self.subTest(stamp=stamp,value=value), self.assertRaises((ValueError,TypeError)):
                self.ns['process']('sasha_fred_dexuseu')
        self.assertEqual(self.events, [])
        self.primary.download.assert_not_called()


    def test_incomplete_transport_retries_without_preserving_partial_body(self):
        good = self.primary.download.side_effect()
        self.primary.download.side_effect = [TimeoutError('partial HTTP 200'), good]
        rows, receipt = self.ns['dexuseu_rows']([])
        self.assertEqual(self.primary.download.call_count, 2)
        self.assertEqual(self.events[0][2], self.body)
        self.assertNotEqual(rows, [])

    def test_repeated_transport_failure_preserves_nothing(self):
        self.primary.download.side_effect = TimeoutError('partial HTTP 200')
        with self.assertRaises(TimeoutError):self.ns['dexuseu_rows']([])
        self.assertEqual(self.primary.download.call_count, 2)
        self.primary.preserve.assert_not_called()

if __name__ == '__main__':
    unittest.main()
