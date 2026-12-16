import datetime
import decimal
import unittest
from shared.storage_model100_migration import records_equal


class ParityTests(unittest.TestCase):
    def test_object_order_json_representation_only(self):
        self.assertTrue(records_equal({'rich_context':'{"b":[1,1.0],"a":null}'},{'rich_context':{'a':None,'b':[1,1.0]}}))

    def test_numerical_types_bits_and_sequence_order_preserved(self):
        for a,b in [(1,True),(1,1.0),(0.0,-0.0),([1,2],[2,1]),(decimal.Decimal('1.0'),decimal.Decimal('1.00'))]:
            self.assertFalse(records_equal({'provenance':{'x':a}},{'provenance':{'x':b}}))

    def test_extra_columns_and_naive_aware_clocks_rejected(self):
        self.assertFalse(records_equal({'x':None},{'x':None,'y':None}))
        d=datetime.datetime(2026,1,1)
        self.assertFalse(records_equal({'formed_at_utc':d},{'formed_at_utc':d.replace(tzinfo=datetime.timezone.utc)}))

    def test_non_json_text_remains_byte_equivalent(self):
        self.assertFalse(records_equal({'row_hash':'{}'},{'row_hash':'{ }'}))
