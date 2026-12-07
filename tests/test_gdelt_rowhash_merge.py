"""Rolling native hash comparison for the current-production restore delta."""
import sys,unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'parser'))
from gdelt_tablespace_delta import iter_changed_ids

class RowHashMergeTests(unittest.TestCase):
    def test_insert_revision_delete_and_primary_key_move(self):
        a,b,c='a'*64,'b'*64,'c'*64
        old=[(2,a),(5,a),(9,b),(15,c)]
        new=[(1,c),(2,a),(5,b),(16,c)]
        self.assertEqual(list(iter_changed_ids(iter(old),iter(new))),[1,5,9,15,16])

    def test_empty_and_unchanged_sources(self):
        row=(2,'a'*64)
        self.assertEqual(list(iter_changed_ids([],[])),[])
        self.assertEqual(list(iter_changed_ids([row],[row])),[])
        self.assertEqual(list(iter_changed_ids([row],[])),[2])
        self.assertEqual(list(iter_changed_ids([],[row])),[2])

    def test_rejects_duplicate_out_of_order_and_invalid_fingerprints(self):
        a='a'*64
        for rows in [[(2,a),(2,a)],[(5,a),(2,a)],[(0,a)],[(True,a)],[(2,'bad')]]:
            with self.subTest(rows=rows),self.assertRaises(ValueError):
                list(iter_changed_ids(rows,[]))
            with self.subTest(actual=rows),self.assertRaises(ValueError):
                list(iter_changed_ids([],rows))
