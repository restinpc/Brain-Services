import math
import os
import unittest
from unittest.mock import patch
from pymysql.converters import conversions,convert_datetime
from db_runtime import mysql_conversions,_mysql_datetime


class MysqlDatetimeDecode(unittest.TestCase):
    def test_exact_default_parser_values_types_and_invalid_dates(self):
        for raw in ('2026-12-13 22:00:00','1957-01-10 11:32:16',
                    '2026-12-13 22:00:00.123456','0000-00-00 00:00:00',
                    '2026-02-31 10:00:00','2026-12-13','invalid'):
            for value in (raw,raw.encode()):
                old=convert_datetime(value);new=_mysql_datetime(value)
                self.assertEqual(type(old),type(new));self.assertEqual(old,new)

    def test_only_datetime_converters_change_no_precision_or_global_mutation(self):
        candidate=mysql_conversions()
        for key,value in conversions.items():
            if value is convert_datetime:self.assertIs(candidate[key],_mysql_datetime)
            else:self.assertIs(candidate[key],value)
        with patch.dict(os.environ,{'MYSQL_DATETIME_CACHE':'0'}):
            self.assertEqual(mysql_conversions(),conversions)

    def test_repeated_values_are_bounded_and_immutable(self):
        _mysql_datetime.cache_clear()
        self.assertIs(_mysql_datetime('2026-12-13 22:00:00'),_mysql_datetime('2026-12-13 22:00:00'))
        for i in range(9000):_mysql_datetime('invalid-'+str(i))
        self.assertLessEqual(_mysql_datetime.cache_info().currsize,8192)

    def test_all_public_factories_use_independent_conversion_maps(self):
        import common
        engines = []
        with patch('sqlalchemy.ext.asyncio.create_async_engine', return_value=object()) as create, \
             patch('db_runtime.install_disconnect_handler'):
            engines.extend(common.build_engines())
            engines.append(common.build_cache_engine())
        maps = [call.kwargs['connect_args']['conv'] for call in create.call_args_list]
        self.assertEqual(len(maps), 4)
        self.assertEqual(len({id(mapping) for mapping in maps}), 4)
        for mapping in maps:
            for key, converter in conversions.items():
                self.assertIs(mapping[key], _mysql_datetime if converter is convert_datetime else converter)
