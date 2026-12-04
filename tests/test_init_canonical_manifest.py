"""Canonical Init manifest contract; actual helper, async fake SQL, no service startup."""
import ast
import copy
import datetime
import decimal
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
import zlib

from fastapi import HTTPException


SOURCE = Path(__file__).resolve().parents[1] / 'shared/service_init.py'
TREE = ast.parse(SOURCE.read_text(encoding='utf-8'))
# Load the real pure helper without importing unrelated Unix worker/HTTP lifecycle code.
NAMES = {'canonical', 'digest', 'canonical_plan'}
SCOPE = dict(datetime=datetime, decimal=decimal, hashlib=hashlib, json=json,
             zlib=zlib, HTTPException=HTTPException)
exec(compile(ast.Module(body=[node for node in TREE.body
                             if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                             and node.name in NAMES], type_ignores=[]), str(SOURCE), 'exec'), SCOPE)
canonical_plan = SCOPE['canonical_plan']
canonical = SCOPE['canonical']
digest = SCOPE['digest']
CURRENT = '0' * 64
LIMIT = 1024 * 1024


class Result:
    def __init__(self, value=None):
        self.value = value

    def fetchone(self):
        return self.value

    def scalar_one(self):
        return self.value


class Session:
    def __init__(self, engine, transaction):
        self.engine = engine
        self.transaction = transaction

    async def __aenter__(self):
        if self.transaction:
            if self.engine.read_only:
                raise AssertionError('Child attempted a write transaction')
            self.before = dict(self.engine.rows)
        return self

    async def __aexit__(self, kind, value, traceback):
        if self.transaction and kind is not None:
            self.engine.rows = self.before

    async def execute(self, statement, params=None):
        sql = str(statement)
        params = dict(params or {})
        self.engine.calls.append((sql, params))
        if self.engine.read_only and not sql.startswith('SELECT '):
            raise AssertionError('Child attempted SQL mutation: ' + sql)
        if sql == 'SELECT @@session.lock_wait_timeout':
            return Result(self.engine.lock_timeout)
        if sql.startswith('SET SESSION lock_wait_timeout='):
            self.engine.lock_timeout = int(sql.rsplit('=', 1)[1])
            return Result()
        if sql.startswith('CREATE TABLE IF NOT EXISTS brain_service_init_manifest '):
            self.engine.table_exists = True
            return Result()
        if sql.startswith('SELECT sha256,payload FROM brain_service_init_manifest '):
            if not self.engine.table_exists:
                error = RuntimeError('Table does not exist')
                error.orig = SimpleNamespace(args=(1146, 'missing manifest table'))
                raise error
            value = self.engine.rows.get(self.engine.key(params))
            if not self.transaction and params['part'] == -1 and self.engine.header_read_hook:
                await self.engine.header_read_hook()
            return Result(value)
        if sql.startswith('INSERT IGNORE INTO brain_service_init_manifest VALUES '):
            self.engine.rows.setdefault(self.engine.key(dict(params, part=params.get('part', -1))),
                                        (params['sha256'], bytes(params['payload'])))
            return Result()
        if sql.startswith('UPDATE brain_service_init_manifest SET sha256='):
            key = self.engine.key(dict(params, part=-1))
            if self.engine.rows.get(key, (None,))[0] == params['previous']:
                self.engine.rows[key] = (params['sha256'], bytes(params['payload']))
            return Result()
        if sql.startswith('INSERT INTO brain_service_init_manifest VALUES '):
            if 'ON DUPLICATE KEY UPDATE' not in sql:
                raise AssertionError('Unexpected mutable-row SQL')
            self.engine.rows[self.engine.key(dict(params, part=-1))] = (
                params['sha256'], bytes(params['payload']))
            return Result()
        raise AssertionError('Unexpected SQL: ' + sql)


class Engine:
    def __init__(self):
        self.rows = {}
        self.calls = []
        self.table_exists = False
        self.read_only = False
        self.lock_timeout = 63
        self.header_read_hook = None

    @staticmethod
    def key(params):
        return (params['service_id'], params['run'], params['manifest'], params['part'])

    def begin(self):
        return Session(self, True)

    def connect(self):
        return Session(self, False)


def prepared(count=513):
    start = datetime.datetime(2026, 1, 1)
    tasks = [dict(pair=1, day=index % 2, type=index % 3, var=index % 2,
                  param='EUR/€-' + str(index),
                  date=(start + datetime.timedelta(hours=index)).isoformat(' '))
             for index in range(count)]
    locators = [dict(table='vlad_values_cache_svc9102_fw216rc1',
                     service_url='http://localhost:9102',
                     params_hash=digest(dict(task, __dataset_snapshot='prefix-' + str(index))))
                for index, task in enumerate(tasks)]
    return dict(identity={'service': 9102, 'revision': 'frozen-causal-prefix',
                          'sequence': 9007199254740993,
                          'exact': decimal.Decimal('0.123456789012345678901')},
                tasks=tasks, cache_locators=locators, cache_namespace='namespace-a',
                worker_host='192.0.2.1', summary={'tasks': count, 'date_to': '2026-01-22'})


class CanonicalManifestTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.engine = Engine()
        self.cfg = dict(node_index=0, run='a' * 32, config_sha='b' * 64,
                        jobs=[1001, 1002, 1003, 1004])
        self.child = dict(self.cfg, node_index=2)

    def header_key(self):
        return (9102, self.cfg['run'], CURRENT, -1)

    def header(self):
        return json.loads(zlib.decompress(self.engine.rows[self.header_key()][1]))

    def page_key(self, part=0):
        return (9102, self.cfg['run'], self.header()['manifest'], part)

    def replace_row(self, key, value):
        raw = canonical(value).encode()
        self.engine.rows[key] = (hashlib.sha256(raw).hexdigest(), zlib.compress(raw))

    async def publish(self, value=None):
        value = prepared() if value is None else value
        await canonical_plan(self.engine, 9102, self.cfg, prepared=value)
        return value

    async def read_only(self, cfg=None, cached=None):
        self.engine.read_only = True
        self.engine.calls.clear()
        return await canonical_plan(self.engine, 9102, cfg or self.child, cached=cached)

    async def test_publish_pages_and_child_reads_exact_plan_keys_identity(self):
        value = await self.publish()
        header = self.header()
        self.assertEqual(len(header['page_hashes']), 3)
        self.assertEqual([len(json.loads(zlib.decompress(self.engine.rows[self.page_key(i)][1]))['tasks'])
                          for i in range(3)], [256, 256, 1])
        insertions = [params for sql, params in self.engine.calls if sql.startswith('INSERT')]
        self.assertEqual([params.get('part', -1) for params in insertions], [0, 1, 2, -2, -1])
        self.assertEqual(self.engine.lock_timeout, 63)
        result = await self.read_only()
        self.assertEqual(canonical(result['identity']), canonical(value['identity']))
        for field in ('tasks', 'cache_locators', 'summary', 'cache_namespace', 'worker_host'):
            self.assertEqual(result[field], value[field])
        self.assertEqual(result['_manifest_id'], header['manifest'])
        self.assertTrue(all(sql.startswith('SELECT ') for sql, _ in self.engine.calls))

    async def test_child_cannot_publish_even_before_table_exists(self):
        with self.assertRaisesRegex(PermissionError, 'INIT_PLAN_B1_ONLY'):
            await canonical_plan(self.engine, 9102, self.child, prepared=prepared(1))
        self.assertEqual(self.engine.calls, [])
        self.assertFalse(self.engine.table_exists)

    async def test_cold_child_missing_table_is_wait_not_ddl(self):
        with self.assertRaises(HTTPException) as raised:
            await self.read_only()
        self.assertEqual(raised.exception.status_code, 503)
        self.assertIn('Waiting for B1', raised.exception.detail)
        self.assertTrue(all(sql.startswith('SELECT ') for sql, _ in self.engine.calls))

    async def test_missing_header_and_different_jobs_or_config_wait(self):
        await self.publish()
        for cfg in (dict(self.child, jobs=[2001, 2002, 2003, 2004]),
                    dict(self.child, config_sha='c' * 64)):
            with self.subTest(cfg=cfg), self.assertRaises(HTTPException) as raised:
                await self.read_only(cfg)
            self.assertEqual(raised.exception.status_code, 503)
        self.engine.rows.pop(self.header_key())
        with self.assertRaises(HTTPException) as raised:
            await self.read_only()
        self.assertEqual(raised.exception.status_code, 503)

    async def test_same_jobs_changed_identity_or_tasks_fail_closed(self):
        value = await self.publish()
        before = dict(self.engine.rows)
        for field in ('identity', 'tasks'):
            changed = copy.deepcopy(value)
            if field == 'identity':
                changed[field]['revision'] = 'edited-history'
            else:
                changed[field][0]['date'] = '2025-12-31 23:00:00'
            with self.subTest(field=field), self.assertRaisesRegex(RuntimeError, 'INIT_CANONICAL_PLAN_CHANGED'):
                await canonical_plan(self.engine, 9102, self.cfg, prepared=changed)
            self.assertEqual(self.engine.rows, before)

    async def test_same_jobs_changed_cache_locator_cannot_reuse_old_manifest(self):
        value = await self.publish()
        before = dict(self.engine.rows)
        changed = copy.deepcopy(value)
        changed['cache_locators'][0]['params_hash'] = 'd' * 64
        with self.assertRaises(RuntimeError):
            await canonical_plan(self.engine, 9102, self.cfg, prepared=changed)
        self.assertEqual(self.engine.rows, before)

    async def test_new_jobs_publish_new_attempt_without_mutating_previous_pages(self):
        old = await self.publish()
        old_id = old['_manifest_id']
        old_pages = {key: value for key, value in self.engine.rows.items() if key[2] == old_id}
        next_cfg = dict(self.cfg, jobs=[2001, 2002, 2003, 2004])
        next_plan = prepared(257)
        await canonical_plan(self.engine, 9102, next_cfg, prepared=next_plan)
        self.assertNotEqual(next_plan['_manifest_id'], old_id)
        self.assertEqual({key: self.engine.rows[key] for key in old_pages}, old_pages)
        result = await self.read_only(dict(next_cfg, node_index=3))
        self.assertEqual(result['tasks'], next_plan['tasks'])
        with self.assertRaises(HTTPException) as raised:
            await self.read_only(self.child)
        self.assertEqual(raised.exception.status_code, 503)

    async def test_missing_changed_checksum_and_truncated_pages_fail_closed(self):
        await self.publish()
        initial = dict(self.engine.rows)
        key = self.page_key()
        checksum, payload = initial[key]
        changed_page = json.loads(zlib.decompress(payload))
        changed_page['cache_locators'][0]['params_hash'] = 'd' * 64
        raw = canonical(changed_page).encode()
        mutations = {
            'missing': None,
            'checksum': ('f' * 64, payload),
            'truncated': (checksum, payload[:-2]),
            'appended-stream': (checksum, payload + b'not part of compressed page'),
            'valid-but-not-header-page': (hashlib.sha256(raw).hexdigest(), zlib.compress(raw)),
        }
        for name, row in mutations.items():
            self.engine.rows = dict(initial)
            if row is None:
                self.engine.rows.pop(key)
            else:
                self.engine.rows[key] = row
            with self.subTest(case=name), self.assertRaises(RuntimeError):
                await self.read_only()

    async def test_manifest_header_self_hash_is_verified(self):
        await self.publish()
        header = self.header()
        header['total'] += 1
        self.replace_row(self.header_key(), header)
        with self.assertRaisesRegex(RuntimeError, 'INIT_MANIFEST_IDENTITY_INVALID'):
            await self.read_only()

    async def test_incomplete_locators_cannot_publish(self):
        value = prepared(2)
        value['cache_locators'].pop()
        with self.assertRaisesRegex(RuntimeError, 'INIT_CACHE_LOCATORS_INCOMPLETE'):
            await self.publish(value)
        self.assertFalse(any(sql.startswith('INSERT') for sql, _ in self.engine.calls))

    async def test_page_bound_uses_uncompressed_utf8_bytes(self):
        value = prepared(1)
        value['tasks'][0]['param'] = '€' * 360000
        self.assertGreater(len(canonical({'tasks': value['tasks'],
                                         'cache_locators': value['cache_locators']}).encode()), LIMIT)
        with self.assertRaisesRegex(RuntimeError, 'INIT_MANIFEST_PAGE_TOO_LARGE'):
            await self.publish(value)
        self.assertFalse(any(sql.startswith('INSERT') for sql, _ in self.engine.calls))

    async def test_small_page_near_byte_bound_roundtrips(self):
        value = prepared(1)
        value['tasks'][0]['param'] = '€' * 340000
        await self.publish(value)
        result = await self.read_only()
        self.assertEqual(result['tasks'], value['tasks'])

    async def test_decompressed_oversize_page_cannot_be_read(self):
        await self.publish()
        raw = canonical({'tasks': ['x' * (LIMIT + 1)], 'cache_locators': []}).encode()
        self.engine.rows[self.page_key()] = (hashlib.sha256(raw).hexdigest(), zlib.compress(raw))
        with self.assertRaises(RuntimeError):
            await self.read_only()

    async def test_oversize_header_cannot_publish_an_unreadable_manifest(self):
        value = prepared(1)
        value['summary']['oversize'] = 'x' * (LIMIT + 1)
        with self.assertRaises(RuntimeError):
            await self.publish(value)
        self.assertFalse(any(sql.startswith('INSERT') for sql, _ in self.engine.calls))

    async def test_cached_child_plan_still_checks_current_binding(self):
        await self.publish()
        cached = await self.read_only()
        self.assertIs(await self.read_only(cached=cached), cached)
        self.assertEqual(len(self.engine.calls), 1)
        with self.assertRaises(HTTPException) as raised:
            await self.read_only(dict(self.child, config_sha='c' * 64), cached=cached)
        self.assertEqual(raised.exception.status_code, 503)


if __name__ == '__main__':
    unittest.main()
