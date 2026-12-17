import datetime as dt
import decimal
import hashlib
import unittest
from shared.storage_payloads import EMPTY_VALUES_CODECS,PayloadStore,StorageConflict,encode,payload_bytes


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


class ValuesCursor:
    def __init__(self,db):self.db=db;self.sql='';self.parameters=()
    def __enter__(self):return self
    def __exit__(self,*args):pass
    def execute(self,sql,parameters=()):
        self.sql=sql;self.parameters=tuple(parameters)
        db=self.db
        if sql.startswith('INSERT') and 'brain_storage_payload(sha,body)' in sql:
            sha,body=self.parameters
            db.insert_payload(body)
        elif sql.startswith('INSERT') and 'brain_storage_ref' in sql:
            source,key_sha,key_body,metadata,payload_id=self.parameters[:5]
            db.refs.setdefault((source,key_sha),(key_body,metadata,payload_id,()))
        elif sql.startswith('UPDATE') and 'SET payload_id' in sql:
            payload_id,source,key_sha=self.parameters
            key_body,metadata,_,scope=db.refs[(source,key_sha)]
            db.refs[(source,key_sha)]=(key_body,metadata,payload_id,scope)
            db.updates.append((source,key_sha,payload_id))
    def executemany(self,sql,parameters):
        self.sql=sql
        if 'brain_storage_payload(sha,body)' in sql:
            for _,body in parameters:self.db.insert_payload(body)
    def fetchone(self):
        sql,params,db=self.sql,self.parameters,self.db
        if 'FOR SHARE' in sql:
            identity=params[0]
            return (db.read_body(identity),db.payloads[identity][0])
        if 'FOR UPDATE' in sql:
            row=db.refs[(params[0],params[1])]
            return (row[0],row[2])
        if sql.startswith('SELECT key_body,payload_id'):
            row=db.refs.get((params[0],params[1]))
            return None if row is None else (row[0],row[2])
        if sql.startswith('SELECT id,body'):
            identity=db.by_sha[params[0]]
            return (identity,db.read_body(identity))
        raise AssertionError(sql)
    def fetchall(self):
        sql,params,db=self.sql,self.parameters,self.db
        if sql.startswith('SELECT id,body,sha'):
            return [(i,db.read_body(i),db.payloads[i][0]) for i in params]
        if 'r.key_body' in sql:
            source,wanted=params[0],set(params[1:])
            return [(sha,key_body,metadata,db.read_body(pid),db.payloads[pid][0])
                    for (s,sha),(key_body,metadata,pid,_) in db.refs.items()
                    if s==source and sha in wanted]
        raise AssertionError(sql)


class ValuesDB:
    autocommit=False

    def __init__(self,codec='bytes'):
        self.codec=codec
        self.payloads={}
        self.by_sha={}
        self.refs={}
        self.tamper={}
        self.updates=[]

    def insert_payload(self,body):
        body=bytes(body)
        sha=hashlib.sha256(body).digest()
        if sha in self.by_sha:return self.by_sha[sha]
        identity=len(self.payloads)+1
        self.payloads[identity]=(sha,body)
        self.by_sha[sha]=identity
        return identity

    def insert_ref(self,source,key,metadata,payload_id):
        key_raw=encode(key)
        self.refs[(source,hashlib.sha256(key_raw).digest())]=(key_raw,encode(metadata),payload_id,())

    def read_body(self,identity):
        _,body=self.payloads[identity]
        if identity in self.tamper:body=self.tamper[identity]
        if self.codec=='str':return body.decode('utf-8')
        if self.codec=='memoryview':return memoryview(body)
        return body

    def cursor(self):return ValuesCursor(self)


class ValuesTextTests(unittest.TestCase):
    KEY={'signal':'fx','version':3,'params':{'k':0.1}}
    BODY='{"hit":"🧠","n":0.12345678901234567}'.encode('utf-8')
    METADATA={'score':0.5,'ok':True,'missing':None,'blob':b'\x00\xff','count':7,
              'ratio':decimal.Decimal('1.10'),'at':dt.datetime(2026,12,17,8,30,fold=1),
              'day':dt.date(2026,12,17),'seq':(1,2.5,'x')}

    def test_get_many_bytes_memoryview_and_str_are_exact(self):
        key_sha=hashlib.sha256(encode(self.KEY)).digest()
        for codec in ('bytes','memoryview','str'):
            db=ValuesDB(codec)
            identity=db.insert_payload(self.BODY)
            db.insert_ref(b'src',self.KEY,self.METADATA,identity)
            store=PayloadStore(db,'isolated')
            got=store.get_many(b'src',[self.KEY])
            self.assertEqual(len(got),1)
            metadata,body=got[0]
            self.assertEqual(body,self.BODY)
            self.assertEqual(metadata,self.METADATA)
            self.assertEqual(hashlib.sha256(body).digest(),db.payloads[identity][0])
            self.assertEqual(db.refs[(b'src',key_sha)][2],identity)

    def test_get_many_refuses_corrupt_body(self):
        for codec in ('bytes','memoryview','str'):
            db=ValuesDB(codec)
            identity=db.insert_payload(self.BODY)
            db.insert_ref(b'src',self.KEY,self.METADATA,identity)
            db.tamper[identity]=b'{"hit":"x","n":1}'
            store=PayloadStore(db,'isolated')
            with self.assertRaises(StorageConflict) as caught:
                store.get_many(b'src',[self.KEY])
            self.assertEqual(str(caught.exception),'PAYLOAD_READ_SHA_MISMATCH')

    def test_put_values_refs_replaces_empty_codec(self):
        key_sha=hashlib.sha256(encode(self.KEY)).digest()
        for empty in EMPTY_VALUES_CODECS:
            for codec in ('bytes','memoryview','str'):
                db=ValuesDB(codec)
                empty_id=db.insert_payload(empty)
                new_id=db.insert_payload(b'{"hit":1}')
                db.insert_ref(b'src',self.KEY,self.METADATA,empty_id)
                store=PayloadStore(db,'isolated')
                store.publish_first(b'src',self.KEY,self.METADATA,b'{"hit":1}',replace_empty=True)
                self.assertEqual(db.updates,[(b'src',key_sha,new_id)])
                ref=db.refs[(b'src',key_sha)]
                self.assertEqual(ref[2],new_id)
                self.assertEqual(ref[1],encode(self.METADATA))
                self.assertEqual(db.payloads[new_id][1],b'{"hit":1}')
                self.assertEqual(store.get_many(b'src',[self.KEY]),[(self.METADATA,b'{"hit":1}')])

    def test_put_values_refs_keeps_existing_without_replacement(self):
        key_sha=hashlib.sha256(encode(self.KEY)).digest()
        for replace_empty,existing in ((False,b'{}'),(True,b'{"keep":1}'),(False,b'{"keep":1}')):
            for codec in ('bytes','memoryview','str'):
                db=ValuesDB(codec)
                identity=db.insert_payload(existing)
                db.insert_ref(b'src',self.KEY,self.METADATA,identity)
                store=PayloadStore(db,'isolated')
                store.publish_first(b'src',self.KEY,self.METADATA,b'{"hit":1}',replace_empty=replace_empty)
                self.assertEqual(db.updates,[])
                self.assertEqual(len(db.payloads),1)
                self.assertEqual(db.refs[(b'src',key_sha)][2],identity)

    def test_put_values_refs_replace_empty_refuses_corrupt_existing_body(self):
        db=ValuesDB('bytes')
        identity=db.insert_payload(b'{}')
        db.insert_ref(b'src',self.KEY,self.METADATA,identity)
        db.tamper[identity]=b'{} '
        store=PayloadStore(db,'isolated')
        with self.assertRaises(StorageConflict) as caught:
            store.publish_first(b'src',self.KEY,self.METADATA,b'{"hit":1}',replace_empty=True)
        self.assertEqual(str(caught.exception),'PAYLOAD_READ_SHA_MISMATCH')
        self.assertEqual(db.updates,[])


if __name__=='__main__':unittest.main()
