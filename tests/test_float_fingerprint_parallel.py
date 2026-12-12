MODULE_NAME = 'brain_services_float_to_double'
"""Exact V1 parity, bounded parallel dispatch and worker failure propagation."""
import importlib
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'bin'))
m=importlib.import_module(MODULE_NAME)
_original_fingerprint_rows=m.fingerprint_rows
def crash_hash_worker(rows,metadata):
    import multiprocessing,os
    if multiprocessing.current_process().name != 'MainProcess':os._exit(17)
    return _original_fingerprint_rows(rows,metadata)
META=[{'COLUMN_NAME':'f','DATA_TYPE':'double'},{'COLUMN_NAME':'b','DATA_TYPE':'varbinary'}]
def rows():
    values=(None,-0.0,5e-324,1.1583e39,3.1872852e41,-1.25)
    return [(values[i%len(values)],None if i%7==0 else '0061ff62') for i in range(5003)]
class ParallelFingerprintTests(unittest.TestCase):
    def test_exact_v1_all_worker_counts(self):
        data=rows();expected=m.fingerprint_rows(iter(data),META)
        for workers in (1,4,8,16,32):
            with self.subTest(workers=workers):
                self.assertEqual(expected,m.fingerprint_rows_parallel(iter(data),META,workers))
    def test_empty_and_small_stream(self):
        for data in ([],rows()[:3]):
            self.assertEqual(m.fingerprint_rows(iter(data),META),m.fingerprint_rows_parallel(iter(data),META,4))
    def test_multiset_order_and_duplicate_multiplicity(self):
        data=rows()
        self.assertEqual(m.fingerprint_rows(iter(data),META),m.fingerprint_rows_parallel(iter(reversed(data)),META,4))
        self.assertNotEqual(m.fingerprint_rows(iter(data[:-1]),META),m.fingerprint_rows_parallel(iter(data),META,4))
    def test_worker_failure_never_returns_partial_digest(self):
        data=rows();data[4097]=(float('inf'),'61')
        with self.assertRaises(m.MigrationError):m.fingerprint_rows_parallel(iter(data),META,4)
    def test_input_stream_failure_is_not_masked(self):
        def broken():
            yield from rows()
            raise RuntimeError('synthetic read failure')
        with self.assertRaisesRegex(RuntimeError,'synthetic read failure'):
            m.fingerprint_rows_parallel(broken(),META,4)
    def test_worker_process_death_fails_closed(self):
        from concurrent.futures.process import BrokenProcessPool
        from unittest.mock import patch
        with patch.object(m,'fingerprint_rows',crash_hash_worker):
            with self.assertRaises(BrokenProcessPool):
                m.fingerprint_rows_parallel(iter(rows()),META,4)
    def test_invalid_worker_count_rejected(self):
        with self.assertRaises(m.MigrationError):m.MysqlStore(None,fingerprint_workers=3)
if __name__=='__main__':unittest.main()
