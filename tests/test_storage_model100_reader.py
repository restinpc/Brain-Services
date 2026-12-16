"""Reader transaction ownership without network, credentials or Framework."""
import importlib.util
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'101'),str(ROOT/'shared')]
spec=importlib.util.spec_from_file_location('storage_reader_under_test',ROOT/'101/brain_reader.py')
reader=importlib.util.module_from_spec(spec);spec.loader.exec_module(reader)


class Cursor:
    def __init__(self,db,rows):self.db=db;self.rows=rows;self.closed=False
    def execute(self,*args):pass
    def __iter__(self):return iter(self.rows)
    def close(self):self.closed=True;self.db.events.append('cursor_closed')


class Connection:
    def __init__(self,rows):self.events=[];self.cur=Cursor(self,rows);self.closed=False
    def start_transaction(self,**kwargs):
        assert kwargs==dict(readonly=True);self.events.append('begin')
    def cursor(self,**kwargs):return self.cur
    def rollback(self):self.events.append('rollback')
    def close(self):self.closed=True;self.events.append('connection_closed')


class ReaderOwnership(unittest.TestCase):
    def run_select(self,db,adapter=None,limit=1):
        reader._tls.conn=db
        with patch.object(reader,'_connect',return_value=db):
            return reader._select('SELECT',(),limit,row_adapter=adapter)
    def tearDown(self):reader._tls.conn=None
    def test_adapter_runs_after_drain_before_rollback(self):
        db=Connection([dict(a=1)])
        def adapt(conn,rows):
            self.assertTrue(conn.cur.closed)
            self.assertEqual(conn.events,['begin','cursor_closed'])
            return [dict(a=2)]
        self.assertEqual(self.run_select(db,adapt),[dict(a=2)])
        self.assertEqual(db.events,['begin','cursor_closed','rollback'])
    def test_adapter_corruption_closes_failed_connection(self):
        db=Connection([dict(a=1)])
        def fail(*args):raise ValueError('CORRUPT_PAYLOAD')
        with self.assertRaisesRegex(ValueError,'CORRUPT_PAYLOAD'):self.run_select(db,fail)
        self.assertTrue(db.closed);self.assertIsNone(reader._tls.conn)
        self.assertEqual(db.events,['begin','cursor_closed','connection_closed'])
    def test_bounded_stream_violation_discards_connection(self):
        db=Connection([dict(a=1),dict(a=2)])
        with self.assertRaisesRegex(ValueError,'READ_BOUND_EXCEEDED'):self.run_select(db)
        self.assertTrue(db.closed);self.assertIsNone(reader._tls.conn)
    def test_inline_rows_do_not_require_new_payload_tables(self):
        rows=[dict(rich_context=None),dict(rich_context='{}')]
        self.assertEqual(reader._hydrate_contexts(None,rows),rows)
    def test_unknown_format_never_falls_back_to_inline(self):
        with self.assertRaisesRegex(ValueError,'UNKNOWN_CONTEXT_STORAGE'):
            reader._hydrate_contexts(None,[dict(storage_format='unknown')])
        with self.assertRaisesRegex(ValueError,'UNKNOWN_CONTEXT_STORAGE'):
            reader._hydrate_contexts(None,[dict(storage_format='model100-object-v1',rich_context='{}')])


if __name__=='__main__':unittest.main()
