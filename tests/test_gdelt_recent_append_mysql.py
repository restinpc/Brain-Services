"""Opt-in concurrent snapshot/append test on a separate, non-binlogged MySQL.

No production configuration is loaded. Uses only its own random schema.
"""
import importlib.util
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
import uuid


@unittest.skipUnless(os.environ.get('BRAIN_GDELT_APPEND_TEST_SOCKET'), 'isolated MySQL socket required')
class RecentAppendMysqlTest(unittest.TestCase):
    def test_append_preserves_frozen_snapshot_and_revisions_remain_locked(self):
        import mysql.connector
        path = Path(__file__).resolve().parents[1] / 'parser' / 'GDELT.py'
        spec = importlib.util.spec_from_file_location('gdelt_append_integration', path)
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        m.GDELT_SOURCE_LOCK = 'codex:gdelt-test:' + uuid.uuid4().hex
        m.GDELT_SOURCE_LOCK_TIMEOUT_SECONDS = 0
        options = dict(unix_socket=os.environ['BRAIN_GDELT_APPEND_TEST_SOCKET'], user='root',
                       autocommit=False, charset='utf8mb4', time_zone='+00:00')
        db = mysql.connector.connect(**options)
        reader = mysql.connector.connect(**options)
        schema = 'codex_gdelt_append_' + uuid.uuid4().hex[:12]
        created = False
        try:
            with db.cursor() as c:
                c.execute('SELECT @@skip_networking,@@log_bin,@@server_id')
                isolated, binlog, server_id = c.fetchone()
                self.assertEqual((isolated, binlog), (1, 0), 'requires a separate isolated instance')
                self.assertNotIn(server_id, (1, 2, 3, 4), 'production server IDs forbidden')
                c.execute('CREATE DATABASE `' + schema + '`')
                created = True
            db.database = schema
            reader.database = schema
            store = object.__new__(m.NewsSink)
            store.conn, store.out = db, None
            store.table, store.state = 'source', 'source_state'
            store.args = SimpleNamespace(recent_hours=1, batch_size=128)
            store.ensure_table()
            def row(value):
                return m.record('gdelt', 'article_metadata', {'V2Tone': value},
                                available_at=m.timestamp('20261204030000'))
            first, second, third = row('1'), row('2'), row('3')
            first['date_iso'] = first['available_at'].date()
            store.save_rows([first])
            with reader.cursor() as c:
                c.execute('SELECT GET_LOCK(%s,0)', (m.GDELT_SOURCE_LOCK,))
                self.assertEqual(c.fetchone()[0], 1)
                c.execute('SELECT MAX(id) FROM source')
                high_water = c.fetchone()[0]
                c.execute('SELECT * FROM source WHERE id<=%s ORDER BY id', (high_water,))
                before = c.fetchall()
            reader.commit()
            store.save_rows([second])
            store.save_rows([first, second])
            with reader.cursor() as c:
                c.execute('SELECT * FROM source WHERE id<=%s ORDER BY id', (high_water,))
                self.assertEqual(c.fetchall(), before)
                c.execute('SELECT COUNT(*) FROM source')
                self.assertEqual(c.fetchone()[0], 2)
            reader.commit()
            correction = dict(first, headline='corrected')
            with self.assertRaisesRegex(RuntimeError, 'GDELT_SOURCE_SNAPSHOT_LOCK_TIMEOUT'):
                store.consume('mixed-unit', [correction, third])
            with db.cursor() as c:
                c.execute('SELECT COUNT(*) FROM source_state')
                self.assertEqual(c.fetchone()[0], 0, 'partial archive cannot checkpoint')
                c.execute('SELECT COUNT(*) FROM source')
                self.assertEqual(c.fetchone()[0], 3, 'new rows survive a deferred revision')
            db.commit()
            with reader.cursor() as c:
                c.execute('SELECT RELEASE_LOCK(%s)', (m.GDELT_SOURCE_LOCK,))
                self.assertEqual(c.fetchone()[0], 1)
            reader.commit()
            store.consume('mixed-unit', [correction, third])
            with db.cursor() as c:
                c.execute('SELECT COUNT(*) FROM source')
                self.assertEqual(c.fetchone()[0], 3)
                c.execute('SELECT rows_read FROM source_state')
                self.assertEqual(c.fetchone()[0], 2)
                c.execute('SELECT headline,loaded_at FROM source WHERE id=%s', (high_water,))
                headline, loaded_at = c.fetchone()
                self.assertEqual(headline, 'corrected')
                self.assertEqual(loaded_at, before[0][20])
            print('REAL_MYSQL_APPEND_SNAPSHOT_REPLAY_PASS rows=3')
        finally:
            reader.close()
            db.rollback()
            if created:
                with db.cursor() as c:
                    c.execute('DROP DATABASE `' + schema + '`')
            db.close()


if __name__ == '__main__':
    unittest.main()
