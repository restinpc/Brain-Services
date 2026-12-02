import importlib.util
from pathlib import Path
import unittest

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


class FakeConnection:
    def __init__(self, fail_insert=False, fail_get_lock=False):
        self.events = []
        self.fail_insert = fail_insert
        self.fail_get_lock = fail_get_lock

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
        with self.assertRaises(RuntimeError) as caught:
            store.save_rows([])
        message = str(caught.exception)
        self.assertRegex(message, r"GDELT_DB_PHASE=lock_acquire elapsed_ms=\d+ cause=FakeDatabaseError mysql_errno=3024")
        self.assertNotIn("GET_LOCK", message)
        self.assertNotIn("brain:sasha_gdelt_news", message)
        statements = [event[1] for event in store.conn.events if event[0] == "execute"]
        self.assertEqual(statements[-1], "SET SESSION MAX_EXECUTION_TIME=1000")
