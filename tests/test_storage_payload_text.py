import hashlib
import unittest
from shared.storage_payloads import PayloadStore,StorageConflict,payload_bytes


class Cursor:
    def __init__(self,body):self.body=body
    def __enter__(self):return self
    def __exit__(self,*args):pass
    def execute(self,sql,parameters):self.sql=sql;self.parameters=parameters
    def executemany(self,sql,parameters):self.sql=sql
    def fetchone(self):return (7,self.body)
    def fetchall(self):
        sha=hashlib.sha256(payload_bytes(self.body)).digest()
        return [(7,self.body,sha)] if self.sql.startswith('SELECT id,body') else [(7,self.parameters[0],self.body)]


class DB:
    autocommit=False
    def __init__(self,body):self.body=body
    def cursor(self):return Cursor(self.body)


class PayloadTextTests(unittest.TestCase):
    def test_exact_unicode_without_normalization_or_rounding(self):
        text='{"emoji":"🧠","decomposed":"é","composed":"é","n":0.12345678901234567}'
        self.assertEqual(payload_bytes(text),text.encode())
        self.assertNotEqual(payload_bytes('é'),payload_bytes('é'))
        for body in (text,text.encode(),bytearray(text.encode())):
            store=PayloadStore(DB(body),'isolated')
            self.assertEqual(store.put_blob(text.encode()),7)
            self.assertEqual(store.put_blobs([text.encode(),text.encode()]),[7,7])
            self.assertEqual(store.read_blob(7),text.encode())

    def test_collision_guard_still_compares_full_bytes(self):
        store=PayloadStore(DB('é'),'isolated')
        with self.assertRaises(StorageConflict):store.put_blob('é'.encode())
        with self.assertRaises(StorageConflict):store.put_blobs(['é'.encode()])

    def test_invalid_unicode_is_not_replaced(self):
        with self.assertRaises(UnicodeEncodeError):payload_bytes('\ud800')
        self.assertEqual(payload_bytes(b'\xff'),b'\xff')


if __name__=='__main__':unittest.main()
