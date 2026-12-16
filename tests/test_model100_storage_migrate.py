import unittest
from tools.model100_storage_migrate import connection_options


class OptionsTest(unittest.TestCase):
    def test_connector_outer_quotes_only(self):
        old=dict(host='"127.0.0.1"',port='"3306"',user="'fixture'",password='"fixture-value"')
        actual=connection_options(old)
        self.assertEqual(actual,dict(host='127.0.0.1',port=3306,user='fixture',password='fixture-value'))
        self.assertEqual(old['port'],'"3306"')

    def test_embedded_quotes_and_unquoted_values_preserved(self):
        self.assertEqual(connection_options(dict(user='fixture',password='a"b')),dict(user='fixture',password='a"b'))

    def test_unsupported_defaults_fail_closed(self):
        with self.assertRaisesRegex(RuntimeError,'UNSUPPORTED_DEFAULTS_OPTIONS'):
            connection_options({'unreviewed':'fixture'})
