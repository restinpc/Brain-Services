"""Exercise the actual schema functions and bootstrap before provider failures."""
import argparse
import ast
import io
import hashlib
import json
import os
import re
import unittest
from contextlib import closing, redirect_stderr
from datetime import date, timedelta
from pathlib import Path
from itertools import islice
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1] / 'parser'


def definitions(name, symbols, namespace):
    tree = ast.parse((ROOT / name).read_text(encoding='utf-8'))
    selected = []
    for node in tree.body:
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
            name = node.targets[0].id
            if name in {'COMPANY_FILINGS', 'SCHEDULED_LOOKBACK_DAYS', 'WEO_TABLE', 'WEO_VINTAGES_TABLE',
                        'DEFAULT_FACT_CIKS', 'BULK'}:
                namespace[name] = ast.literal_eval(node.value)
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in symbols:
            if isinstance(node, ast.ClassDef):
                selected.extend(n for n in node.body if isinstance(n, ast.FunctionDef) and n.name == 'ensure_table')
            else:
                selected.append(node)
    module = ast.Module(body=[ast.ImportFrom(module='__future__', names=[ast.alias(name='annotations')], level=0), *selected], type_ignores=[])
    exec(compile(ast.fix_missing_locations(module), name, 'exec'), namespace)


class Cursor:
    def __init__(self, exists=False):
        self.exists, self.queries = exists, []

    def execute(self, query, params=None):
        self.queries.append(query)

    def fetchone(self):
        return ('BASE TABLE',) if self.exists else None

    def fetchall(self):
        return [(name,) for name in ('vintage', 'source_url', 'unit', 'scale', 'country', 'series_key', 'frequency', 'indicator', 'dataset', 'source', 'status', 'observation_status', 'currency', 'source_time', 'metadata')]

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass


class Connection:
    def __init__(self, cursor):
        self.cur, self.commits = cursor, 0

    def cursor(self):
        return self.cur

    def commit(self):
        self.commits += 1

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass


class ProviderFailure(Exception):
    pass


def db_arguments(parser):
    for name in ('host', 'port', 'user', 'password', 'database'):
        parser.add_argument(name, nargs='?')


class BootstrapTests(unittest.TestCase):
    def test_sec_existing_schema_read_ends_before_atomic_archive_transaction(self):
        class TransactionCursor(Cursor):
            def execute(self, query, params=None):
                super().execute(query, params)
                if query.startswith('SELECT '):
                    connection.active = True

            def executemany(self, query, rows):
                self.queries.append(query)

        class TransactionConnection(Connection):
            active = False
            def commit(self):
                super().commit()
                self.active = False

            def start_transaction(self):
                if self.active:
                    raise RuntimeError('Transaction already in progress')
                self.active = True

        cursor = TransactionCursor(exists=True)
        connection = TransactionConnection(cursor)
        namespace = dict(closing=closing, hashlib=hashlib, json=json, islice=islice)
        definitions('SEC_Data.py', ['table_sql', 'compact', 'store_rows'], namespace)
        count = namespace['store_rows'](connection, 'fixture_table', iter([('key', None, 'fixture', {'value': 1})]), 'archive')
        self.assertEqual(count, 1)
        self.assertEqual(connection.commits, 2)
        self.assertFalse(connection.active)
        self.assertEqual(sum(q.startswith('DELETE FROM') for q in cursor.queries), 1)

    def namespace(self, cursor):
        connection = Connection(cursor)
        namespace = dict(argparse=argparse, os=os, re=re, date=date, timedelta=timedelta, Path=Path, closing=closing,
                         __doc__='fixture', canonical_cik=str, add_db_arguments=db_arguments,
                         connect_db=lambda args: connection, load_dotenv=lambda: None)
        namespace['mysql'] = SimpleNamespace(connector=SimpleNamespace(connect=lambda **kw: connection))
        return namespace, connection

    def test_existing_schema_avoids_ddl_and_missing_schema_keeps_its_primary_key(self):
        for file, function, symbols in [('SEC_EDGAR.py', 'ensure_table', ['ensure_table']),
                                        ('SEC_Data.py', 'table_sql', ['table_sql']),
                                        ('onchain.py', 'ensure_table', ['MySQLStorage'])]:
            for exists in (False, True):
                with self.subTest(file=file, exists=exists):
                    cursor = Cursor(exists)
                    namespace, _ = self.namespace(cursor)
                    definitions(file, symbols, namespace)
                    args = (None, cursor, 'fixture_table', 'fixture description') if file == 'onchain.py' else (cursor, 'fixture_table')
                    namespace[function](*args)
                    ddl = [q for q in cursor.queries if 'CREATE TABLE' in q]
                    self.assertEqual(len(ddl), 0 if exists else 1)
                    if ddl:
                        self.assertIn('PRIMARY KEY', ddl[0])
                        self.assertIn('ENGINE=InnoDB', ddl[0])
                        self.assertIn('SET SESSION lock_wait_timeout=1', cursor.queries)

    def test_sec_provider_failure_after_automatic_schema(self):
        cases = [('SEC_Data.py', 'run', ['table_sql', 'run'], 'sasha_sec_companyfacts'),
                 ('SEC_EDGAR.py', 'main', ['ensure_table', 'main'], 'sasha_sec_company_filings')]
        for file, function, symbols, table in cases:
            with self.subTest(file=file):
                cursor = Cursor()
                namespace, connection = self.namespace(cursor)
                def unavailable():
                    raise ProviderFailure('offline')
                namespace.update(TABLES=[table], DATASETS={}, sec_session=unavailable)
                definitions(file, symbols, namespace)
                argv = [table, 'host', '3306', 'user', 'fixture', 'database']
                with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as result:
                    namespace[function](argv + ['--since', 'invalid'])
                self.assertEqual(result.exception.code, 2)
                with self.assertRaises(ProviderFailure):
                    namespace[function](argv + ['--dry-run'])
                self.assertEqual(cursor.queries, [])
                with self.assertRaises(ProviderFailure):
                    namespace[function](argv)
                self.assertEqual(connection.commits, 1)
                self.assertEqual(sum('CREATE TABLE' in q for q in cursor.queries), 1)

    def test_imf_provider_outage_occurs_after_schema_commit(self):
        cursor = Cursor()
        namespace, connection = self.namespace(cursor)
        tree = ast.parse((ROOT / 'IMF.py').read_text(encoding='utf-8'))
        metadata = next(n for n in tree.body if isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id == 'METADATA_COLUMNS' for t in n.targets))
        namespace['METADATA_COLUMNS'] = ast.literal_eval(metadata.value)
        cursor.fetchall = lambda: [(name,) for name in namespace['METADATA_COLUMNS']]
        def unavailable():
            raise ProviderFailure('fixture provider unavailable')
        namespace.update(DATASETS={'sasha_imf_cpi': {}}, make_session=unavailable)
        definitions('IMF.py', ['ensure_table', 'run'], namespace)
        with self.assertRaises(ProviderFailure):
            namespace['run'](['sasha_imf_cpi', 'host', '3306', 'user', 'fixture', 'database'])
        self.assertEqual(connection.commits, 1)
        self.assertTrue(any('CREATE TABLE' in q for q in cursor.queries))

    def test_existing_imf_metadata_alter_has_a_bounded_wait(self):
        cursor = Cursor(exists=True)
        cursor.fetchall = lambda: []
        namespace, _ = self.namespace(cursor)
        namespace['METADATA_COLUMNS'] = {'vintage': "VARCHAR(16) NOT NULL DEFAULT ''"}
        definitions('IMF.py', ['ensure_table'], namespace)
        namespace['ensure_table'](cursor, 'fixture_table')
        self.assertFalse(any('CREATE TABLE' in q for q in cursor.queries))
        self.assertLess(cursor.queries.index('SET SESSION lock_wait_timeout=1'),
                        next(i for i, q in enumerate(cursor.queries) if q.startswith('ALTER TABLE')))

    def test_onchain_schema_is_prepared_before_history_or_provider_access(self):
        cursor = Cursor()
        namespace, connection = self.namespace(cursor)
        definitions('onchain.py', ['MySQLStorage', 'process'], namespace)
        class Storage:
            config = {}
            def ensure_table(self, cursor, table, description):
                return namespace['ensure_table'](self, cursor, table, description)
            def date_bounds(self, table):
                raise ProviderFailure('fixture history/provider boundary')
        with self.assertRaises(ProviderFailure):
            namespace['process']('fixture_table', SimpleNamespace(description='fixture'), None, None, None, None, Storage(), {})
        self.assertEqual(connection.commits, 1)
        self.assertTrue(any('CREATE TABLE' in q for q in cursor.queries))


if __name__ == '__main__':
    unittest.main()
