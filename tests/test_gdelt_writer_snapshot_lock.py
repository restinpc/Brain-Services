import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch
from tempfile import TemporaryDirectory
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("gdelt_writer", ROOT / "parser" / "GDELT.py")
gdelt_writer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gdelt_writer)


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, sql, params=None):
        self.conn.events.append(("execute", sql, params))
        if self.conn.fail_get_lock and "GET_LOCK" in sql:
            raise FakeDatabaseError(3024)

    def executemany(self, sql, values):
        self.conn.events.append(("executemany", sql, len(values)))
        if self.conn.fail_insert:
            raise RuntimeError("simulated insert failure")

    def fetchone(self):
        return (1,)

    def fetchall(self):
        return self.conn.existing


class FakeConnection:
    def __init__(self, fail_insert=False, fail_get_lock=False):
        self.events = []
        self.fail_insert = fail_insert
        self.fail_get_lock = fail_get_lock
        self.existing = []

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.events.append(("commit",))

    def rollback(self):
        self.events.append(("rollback",))

    def close(self):
        self.events.append(("close",))


class FakeDatabaseError(Exception):
    def __init__(self, errno):
        super().__init__("fake SQL failure; query and args must not be logged")
        self.errno = errno


class GdeltWriterSnapshotLockTests(unittest.TestCase):
    def test_recent_run_fetches_newest_hour_then_oldest_gaps_with_existing_budget(self):
        entries = [dict(stamp=f'20261204{i:02d}0000', kind='gkg', md5=str(i),
                        url=f'https://data.gdeltproject.org/gdeltv2/{i}.zip') for i in range(12)]
        consumed = []
        sink = SimpleNamespace(completed=lambda unit: False,
                               consume=lambda unit, rows: consumed.append(unit[1]))
        with TemporaryDirectory() as temp:
            manifest = Path(temp) / 'manifest.txt'
            manifest.write_text('fixture')
            args = SimpleNamespace(manifest_file=manifest, manifest_cache=None,
                                   start=None, end=None, streams='gkg', recent_hours=24,
                                   archive_dir=None, max_units=8)
            with patch.object(gdelt_writer, 'http_session'), \
                 patch.object(gdelt_writer, 'manifest_entries', return_value=iter(entries[::-1])), \
                 patch.object(gdelt_writer, 'download'), \
                 patch.object(gdelt_writer, 'verify_file'), \
                 patch.object(gdelt_writer, 'archive_rows', return_value=[]):
                gdelt_writer.process(args, sink)
        self.assertEqual(consumed, [entries[i]['url'] for i in (11,10,9,8,0,1,2,3)])

    def make_store(self, fail_insert=False, fail_get_lock=False, recent=False):
        store = object.__new__(gdelt_writer.NewsSink)
        store.conn = FakeConnection(fail_insert, fail_get_lock)
        store.table = "sasha_gdelt_news"
        store.out = None
        store.args = type("Args", (), {"recent_hours": 1 if recent else 0})()
        row = {column: None for column in gdelt_writer.DB_COLUMNS}
        row["record_key"] = "record-key"
        row["provider"] = "gdelt"
        row["record_type"] = "event"
        row["raw_payload"] = {}
        return store, row

    def test_source_writer_holds_snapshot_lock_through_commit(self):
        store, row = self.make_store()
        store.save_rows([row])
        events = store.conn.events
        lock_index = next(i for i, e in enumerate(events) if e[0] == "execute" and "GET_LOCK" in e[1])
        insert_index = next(i for i, e in enumerate(events) if e[0] == "executemany")
        commit_index = next(i for i, e in enumerate(events) if e[0] == "commit")
        release_index = next(i for i, e in enumerate(events) if e[0] == "execute" and "RELEASE_LOCK" in e[1])
        self.assertLess(lock_index, insert_index)
        self.assertLess(insert_index, commit_index)
        self.assertLess(commit_index, release_index)

    def test_source_writer_releases_lock_after_rolling_back_failed_batch(self):
        store, row = self.make_store(fail_insert=True)
        with self.assertRaisesRegex(RuntimeError, "GDELT_DB_PHASE=upsert"):
            store.save_rows([row])
        events = store.conn.events
        rollback_index = next(i for i, e in enumerate(events) if e[0] == "rollback")
        release_index = next(i for i, e in enumerate(events) if e[0] == "execute" and "RELEASE_LOCK" in e[1])
        self.assertLess(rollback_index, release_index)

    def test_recent_session_does_not_time_out_advisory_lock_select(self):
        connection = FakeConnection()
        gdelt_writer.configure_recent_session(connection)
        settings = [event[1] for event in connection.events if event[0] == "execute"]
        self.assertEqual(settings, ["SET SESSION MAX_EXECUTION_TIME=1000,lock_wait_timeout=2,innodb_lock_wait_timeout=2"])

    def test_recent_session_disables_timeout_only_around_bounded_get_lock(self):
        store, row = self.make_store(recent=True)
        gdelt_writer.configure_recent_session(store.conn)
        with patch.object(store, 'append_recent_rows', return_value=[row]):
            store.save_rows([row])
        statements = [event[1] for event in store.conn.events if event[0] == "execute"]
        get_lock = next(i for i, sql in enumerate(statements) if "GET_LOCK" in sql)
        self.assertEqual(statements[get_lock - 1], "SET SESSION MAX_EXECUTION_TIME=0")
        self.assertEqual(statements[get_lock + 1], "SET SESSION MAX_EXECUTION_TIME=1000")
        self.assertEqual(statements[get_lock + 2].split()[0], "SELECT")
        self.assertEqual(statements[-1], "SELECT RELEASE_LOCK(%s)")

    def test_lock_timeout_error_logs_phase_elapsed_and_errno_without_sql_or_args(self):
        store, _ = self.make_store(fail_get_lock=True, recent=True)
        gdelt_writer.configure_recent_session(store.conn)
        with patch.object(store, 'append_recent_rows', return_value=[self.make_store()[1]]):
            with self.assertRaises(RuntimeError) as caught:
                store.save_rows([])
        message = str(caught.exception)
        self.assertRegex(message, r"GDELT_DB_PHASE=lock_acquire elapsed_ms=\d+ cause=FakeDatabaseError mysql_errno=3024")
        self.assertNotIn("GET_LOCK", message)
        self.assertNotIn("brain:sasha_gdelt_news", message)
        statements = [event[1] for event in store.conn.events if event[0] == "execute"]
        self.assertEqual(statements[-1], "SET SESSION MAX_EXECUTION_TIME=1000")

    def test_new_recent_identity_is_appended_without_waiting_for_snapshot_reader(self):
        store, row = self.make_store(fail_get_lock=True, recent=True)
        store.save_rows([row, row])
        events = store.conn.events
        self.assertFalse(any('GET_LOCK' in str(e) for e in events))
        inserts = [e for e in events if e[0] == 'executemany']
        self.assertEqual(len(inserts), 1)
        self.assertEqual(inserts[0][2], 1)
        self.assertNotIn('IGNORE', inserts[0][1])
        self.assertNotIn('DUPLICATE', inserts[0][1])
        self.assertEqual(events[-1], ('commit',))

    def test_identical_recent_identity_is_not_rewritten(self):
        store, row = self.make_store(fail_get_lock=True, recent=True)
        columns = [c for c in gdelt_writer.DB_COLUMNS if c != 'raw_payload']
        store.conn.existing = [tuple(row[c] for c in columns)]
        store.save_rows([row])
        self.assertFalse(any(e[0] == 'executemany' or 'GET_LOCK' in str(e)
                             for e in store.conn.events))

    def test_revision_still_fails_closed_when_snapshot_lock_cannot_be_acquired(self):
        store, row = self.make_store(fail_get_lock=True, recent=True)
        old = dict(row, headline='old')
        columns = [c for c in gdelt_writer.DB_COLUMNS if c != 'raw_payload']
        store.conn.existing = [tuple(old[c] for c in columns)]
        with self.assertRaisesRegex(RuntimeError, 'GDELT_DB_PHASE=lock_acquire'):
            store.save_rows([row])
        self.assertFalse(any(e[0] == 'executemany' for e in store.conn.events))

    def test_append_failure_rolls_back_and_never_uses_ignore(self):
        store, row = self.make_store(fail_insert=True, recent=True)
        with self.assertRaisesRegex(RuntimeError, 'GDELT_DB_PHASE=append'):
            store.save_rows([row])
        self.assertEqual(store.conn.events[-1], ('rollback',))
