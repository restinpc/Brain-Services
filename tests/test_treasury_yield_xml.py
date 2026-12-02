import io
import runpy
import sys
import types
import unittest
from contextlib import redirect_stdout
from datetime import date
from pathlib import Path
from unittest.mock import Mock, patch


ROOT = Path(__file__).resolve().parents[1]
ATOM = '''<feed xmlns="http://www.w3.org/2005/Atom"
 xmlns:m="http://schemas.microsoft.com/ado/2007/08/dataservices/metadata"
 xmlns:d="http://schemas.microsoft.com/ado/2007/08/dataservices">
 <entry><content><m:properties>{}</m:properties></content></entry></feed>'''


class DatabaseError(Exception):
    pass


class TreasuryYieldXmlTests(unittest.TestCase):
    def setUp(self):
        # No installed transport/DB packages, dotenv, credentials or network needed.
        self.connector = types.ModuleType('mysql.connector')
        self.connector.Error = DatabaseError
        self.connector.connect = Mock()
        mysql = types.ModuleType('mysql')
        mysql.connector = self.connector
        requests = types.ModuleType('requests')
        self.session = Mock()
        requests.Session = Mock(return_value=self.session)
        adapters = types.ModuleType('requests.adapters')
        adapters.HTTPAdapter = Mock()
        retry = types.ModuleType('urllib3.util.retry')
        retry.Retry = Mock()
        dotenv = types.ModuleType('dotenv')
        dotenv.load_dotenv = Mock()
        modules = {'requests': requests, 'requests.adapters': adapters,
                   'mysql': mysql, 'mysql.connector': self.connector,
                   'urllib3.util.retry': retry, 'dotenv': dotenv}
        argv = ['data_gov.py', 'vlad_treasury_nominal_yield', 'host', '3306', 'user', 'pass', 'db']
        with patch.dict(sys.modules, modules), patch.object(sys, 'argv', argv):
            ns = runpy.run_path(str(ROOT / 'parser' / 'data_gov.py'), run_name='treasury_test')
        self.g = ns['download_and_parse_xml'].__globals__

    def response(self, xml, status=200):
        response = Mock(text=xml, status_code=status)
        if status >= 400:
            response.raise_for_status.side_effect = RuntimeError(f'HTTP {status}')
        self.session.get.return_value = response
        return response

    def fetch(self, code='daily_treasury_yield_curve', year=2026):
        with redirect_stdout(io.StringIO()):
            return self.g['download_and_parse_xml'](code, year)

    def test_nominal_archive_preserves_dates_values_nulls_and_columns(self):
        self.response(ATOM.format('<d:Id>42</d:Id><d:NEW_DATE>2026-12-01T00:00:00</d:NEW_DATE>'
                                 '<d:BC_1_5MONTH>4.32</d:BC_1_5MONTH><d:BC_10YEAR>5.06</d:BC_10YEAR>'
                                 '<d:BC_30YEAR>5.41</d:BC_30YEAR><d:BC_30YEARDISPLAY>5.41</d:BC_30YEARDISPLAY>'
                                 '<d:BC_20YEAR m:null="true"/>'))
        rows = self.fetch()
        self.assertEqual(rows, [{'record_date': '2026-12-01', 'BC_1_5MONTH': 4.32,
                                 'BC_10YEAR': 5.06, 'BC_30YEAR': 5.41,
                                 'BC_30YEARDISPLAY': 5.41, 'BC_20YEAR': None}])
        args, kwargs = self.session.get.call_args
        self.assertTrue(args[0].endswith('/par-yield-curve-rates-2026.xml'))
        self.assertIsNone(kwargs['params'])
        self.session.close.assert_called_once()

    def test_real_archive_preserves_source_id_and_full_numeric_precision(self):
        self.response(ATOM.format('<d:DailyTreasuryRealYieldCurveRateDataId>123</d:DailyTreasuryRealYieldCurveRateDataId>'
                                 '<d:NEW_DATE>2026-12-01T00:00:00</d:NEW_DATE><d:TC_10YEAR>2.880448</d:TC_10YEAR>'))
        rows = self.fetch('daily_treasury_real_yield_curve')
        self.assertEqual(rows[0]['TC_10YEAR'], float('2.880448'))
        self.assertEqual(rows[0]['DailyTreasuryRealYieldCurveRateDataId'], 123.0)
        self.assertTrue(self.session.get.call_args.args[0].endswith('/par-real-yield-curve-rates-2026.xml'))

    def test_http404_is_not_successful_empty_data(self):
        self.response('not found', 404)
        with self.assertRaisesRegex(RuntimeError, 'HTTP 404'):
            self.fetch()
        self.session.close.assert_called_once()

    def test_http500_is_not_successful_empty_data(self):
        self.response('server error', 500)
        with self.assertRaisesRegex(RuntimeError, 'HTTP 500'):
            self.fetch()

    def test_timeout_propagates(self):
        self.session.get.side_effect = TimeoutError('timeout')
        with self.assertRaises(TimeoutError):
            self.fetch()
        self.session.close.assert_called_once()

    def test_invalid_or_wrong_schema_xml_is_not_empty_success(self):
        for xml in ['<broken', '<html/>', ATOM.format('<d:BC_10YEAR>5.06</d:BC_10YEAR>'),
                    '<feed xmlns="http://www.w3.org/2005/Atom"><entry/></feed>']:
            with self.subTest(xml=xml):
                self.response(xml)
                with self.assertRaises(Exception):
                    self.fetch()

    def test_valid_empty_atom_is_explicit_success(self):
        self.response('<feed xmlns="http://www.w3.org/2005/Atom"/>')
        self.assertEqual(self.fetch(), [])

    def test_pre2023_legacy_request_contract_retained(self):
        self.response('<feed xmlns="http://www.w3.org/2005/Atom"/>')
        self.fetch(year=2022)
        self.assertEqual(self.session.get.call_args.args[0], self.g['BASE_TREASURY_URL'])
        self.assertEqual(self.session.get.call_args.kwargs['params'],
                         {'data': 'daily_treasury_yield_curve', 'field_tdr_date_value': 2022})

    def test_current_incremental_filter_still_saves_only_new_dates(self):
        rows = [{'record_date': d, 'BC_10YEAR': 5.06}
                for d in ['2026-11-30', '2026-12-01']]
        save = Mock()
        with patch.dict(self.g, {'get_latest_date_from_db': Mock(return_value=date(2026, 11, 30)),
                                 'download_and_parse_xml': Mock(side_effect=[[], rows]),
                                 'save_to_db_incremental': save, 'time': Mock()}), redirect_stdout(io.StringIO()):
            self.g['process_data_type']('vlad_treasury_nominal_yield',
                                        self.g['DATA_TYPES_CONFIG']['vlad_treasury_nominal_yield'], 2026)
        self.assertEqual(save.call_args.args[0], [rows[1]])

    def test_failed_year_aborts_before_any_partial_save_or_false_no_change(self):
        save = Mock()
        output = io.StringIO()
        with patch.dict(self.g, {'get_latest_date_from_db': Mock(return_value=date(2026, 11, 30)),
                                 'download_and_parse_xml': Mock(side_effect=RuntimeError('HTTP 404')),
                                 'save_to_db_incremental': save, 'time': Mock()}), redirect_stdout(output):
            with self.assertRaisesRegex(RuntimeError, 'HTTP 404'):
                self.g['process_data_type']('vlad_treasury_nominal_yield',
                                            self.g['DATA_TYPES_CONFIG']['vlad_treasury_nominal_yield'], 2026)
        save.assert_not_called()
        self.assertNotIn('Новых данных нет', output.getvalue())

    def test_db_read_failure_does_not_trigger_full_history_reload(self):
        self.connector.connect.side_effect = DatabaseError('read failed')
        with redirect_stdout(io.StringIO()), self.assertRaises(DatabaseError):
            self.g['get_latest_date_from_db']('vlad_treasury_nominal_yield')

    def test_db_write_failure_rolls_back_and_propagates(self):
        conn = self.connector.connect.return_value
        cursor = conn.cursor.return_value
        cursor.fetchall.return_value = [('id',), ('record_date',), ('BC_10YEAR',)]
        cursor.executemany.side_effect = DatabaseError('write failed')
        with redirect_stdout(io.StringIO()), self.assertRaises(DatabaseError):
            self.g['save_to_db_incremental']([{'record_date': '2026-12-01', 'BC_10YEAR': 5.06}],
                                            'vlad_treasury_nominal_yield')
        conn.rollback.assert_called_once()
        conn.commit.assert_not_called()


if __name__ == '__main__':
    unittest.main()
