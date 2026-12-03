"""Large canonical identity storage; reuse the accepted actual-helper SQL fixture."""
import copy
import hashlib
import json
import unittest
import zlib

import test_init_canonical_manifest as contract


class LargeIdentityTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.engine = contract.Engine()
        self.cfg = dict(node_index=0, run='c' * 32, config_sha='d' * 64,
                        jobs=[2001, 2002, 2003, 2004])
        self.child = dict(self.cfg, node_index=3)

    def key(self, manifest=contract.CURRENT, part=-1):
        return (9102, self.cfg['run'], manifest, part)

    def header(self):
        return json.loads(zlib.decompress(self.engine.rows[self.key()][1]))

    def store(self, key, value):
        raw = contract.canonical(value).encode('utf-8')
        self.engine.rows[key] = (hashlib.sha256(raw).hexdigest(), zlib.compress(raw))

    async def publish_large(self):
        value = contract.prepared(3)
        # Unicode, JSON escapes and exact numeric/string identities cross fragments.
        # The actual oversized field is the weight dictionary, not the URL map.
        # This is generated metadata, not production weights or a source dataset.
        piece = '€𐐷"\\\n\x01' * 24
        value['identity']['weights'] = [f'weight-{i:06d}' for i in range(100000)]
        value['identity']['url_map'] = {}
        value['identity']['fragment_boundary'] = piece * 1100
        self.assertGreater(len(contract.canonical(value['identity']['weights']).encode('utf-8')),
                           contract.LIMIT)
        self.assertGreater(len(contract.canonical(value['identity']).encode('utf-8')),
                           contract.LIMIT)
        await contract.canonical_plan(self.engine, 9102, self.cfg, prepared=value)
        return value

    async def read_only(self):
        before = copy.deepcopy(self.engine.rows)
        self.engine.read_only = True
        self.engine.calls.clear()
        try:
            return await contract.canonical_plan(self.engine, 9102, self.child)
        finally:
            self.assertEqual(self.engine.rows, before)
            self.assertTrue(all(sql.startswith('SELECT ') for sql, _ in self.engine.calls))

    async def test_large_identity_roundtrips_exactly_in_bounded_existing_pages(self):
        value = await self.publish_large()
        header = self.header()
        self.assertEqual(header['version'], 3)
        self.assertNotIn('identity', header)
        self.assertEqual(header['identity_sha256'], contract.digest(value['identity']))
        self.assertGreater(len(header['identity_page_hashes']), 1)
        fragments = []
        for index, checksum in enumerate(header['identity_page_hashes']):
            key = self.key(header['manifest'], -2 - index)
            row_sha, payload = self.engine.rows[key]
            raw = zlib.decompress(payload)
            self.assertEqual(row_sha, checksum)
            self.assertEqual(hashlib.sha256(raw).hexdigest(), checksum)
            fragment = json.loads(raw)['identity_fragment']
            self.assertLessEqual(len(fragment), 65536)
            fragments.append(fragment)
        self.assertEqual(''.join(fragments), contract.canonical(value['identity']))
        for checksum, payload in self.engine.rows.values():
            raw = zlib.decompress(payload)
            self.assertLessEqual(len(raw), contract.LIMIT)
            self.assertLessEqual(len(payload), contract.LIMIT)
            self.assertEqual(hashlib.sha256(raw).hexdigest(), checksum)
        inserts = [p for sql, p in self.engine.calls if sql.startswith('INSERT')]
        self.assertEqual(inserts[-1].get('part', -1), -1, 'header is published last')
        result = await self.read_only()
        self.assertEqual(contract.canonical(result['identity']),
                         contract.canonical(value['identity']))
        self.assertEqual(contract.digest(result['identity']), header['identity_sha256'])
        for field in ('tasks', 'cache_locators', 'summary', 'cache_namespace', 'worker_host'):
            self.assertEqual(result[field], value[field])
        self.assertEqual(result['_manifest_id'], header['manifest'])

    async def test_missing_or_tampered_identity_fragment_fails_closed(self):
        await self.publish_large()
        original = dict(self.engine.rows)
        header = self.header()
        key = self.key(header['manifest'], -2)
        checksum, payload = original[key]
        changed = json.loads(zlib.decompress(payload))
        changed['identity_fragment'] += 'tampered'
        raw = contract.canonical(changed).encode('utf-8')
        mutations = {
            'missing': None,
            'truncated-compression': (checksum, payload[:-2]),
            # A self-consistent SQL row must still match the immutable header hash.
            'valid-row-changed-fragment': (hashlib.sha256(raw).hexdigest(), zlib.compress(raw)),
        }
        for label, replacement in mutations.items():
            with self.subTest(case=label):
                self.engine.rows = dict(original)
                if replacement is None:
                    del self.engine.rows[key]
                else:
                    self.engine.rows[key] = replacement
                with self.assertRaises(RuntimeError):
                    await self.read_only()

    async def test_legacy_v2_header_with_embedded_identity_remains_readable(self):
        value = contract.prepared(2)
        page = dict(tasks=value['tasks'], cache_locators=value['cache_locators'])
        checksum = contract.digest(page)
        # Historical V2 wire fixture, not a second implementation of publication.
        header = dict(service_id=9102, run=self.cfg['run'], config_sha=self.cfg['config_sha'],
                      jobs=self.cfg['jobs'], version=2, identity=value['identity'],
                      identity_sha256=contract.digest(value['identity']),
                      plan_hash=contract.digest(value['tasks']), total=len(value['tasks']),
                      summary=value['summary'], locators_sha256=contract.digest(value['cache_locators']),
                      cache_namespace=value['cache_namespace'], worker_host=value['worker_host'],
                      page_hashes=[checksum])
        header['manifest'] = contract.digest(header)
        self.store(self.key(header['manifest'], 0), page)
        self.store(self.key(), header)
        self.engine.table_exists = True
        result = await self.read_only()
        self.assertEqual(contract.canonical(result['identity']),
                         contract.canonical(value['identity']))
        self.assertEqual(result['tasks'], value['tasks'])
        self.assertEqual(result['cache_locators'], value['cache_locators'])
        self.assertEqual(result['_manifest_id'], header['manifest'])


if __name__ == '__main__':
    unittest.main()
