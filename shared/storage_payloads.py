"""Exact immutable payloads and references. No implicit DDL, commits, GC or retries.

This repository is transport independent: callers keep existing cache keys, codec,
feature dictionaries, versions and numerical processing. A reference is immutable;
mutable heads belong to the owning application's transaction/CAS protocol.
"""
import base64
import datetime as dt
import decimal
import hashlib
import json
import re
import struct


class StorageConflict(ValueError):
    pass


EMPTY_VALUES_CODECS=(b'{}',b'[]',b'z:eJyrrgUAAXUA+Q==',b'z:eJyLjgUAARUAuQ==')


def payload_bytes(value):
    """Keep the byte contract for BLOB and explicitly UTF-8 TEXT pools.

    MySQL drivers decode TEXT to str. Strict UTF-8 encoding recovers the exact
    stored bytes; every caller still verifies SHA or full-byte equality. This
    does not decode application codecs or normalize Unicode/JSON/numbers.
    """
    return value.encode('utf-8', errors='strict') if isinstance(value, str) else bytes(value)


def pack(value):
    """Typed ordered metadata; distinguish NULL, absence, float bits and Decimal."""
    if value is None: return ['null']
    if isinstance(value, bool): return ['bool', value]
    if isinstance(value, int): return ['int', str(value)]
    if isinstance(value, float): return ['float', struct.pack('>d',value).hex()]
    if isinstance(value, decimal.Decimal): return ['decimal', str(value)]
    if isinstance(value, bytes): return ['bytes', base64.b64encode(value).decode('ascii')]
    if isinstance(value, str): return ['str', value]
    if isinstance(value, dt.datetime): return ['datetime', value.isoformat(), value.fold]
    if isinstance(value, dt.date): return ['date', value.isoformat()]
    if isinstance(value, tuple): return ['tuple', [pack(x) for x in value]]
    if isinstance(value, list): return ['list', [pack(x) for x in value]]
    if isinstance(value, dict): return ['dict', [[pack(k), pack(v)] for k, v in value.items()]]
    raise TypeError('UNSUPPORTED_STORAGE_METADATA_TYPE')


def unpack(value):
    tag = value[0]
    if tag == 'null': return None
    if tag == 'bool': return bool(value[1])
    if tag == 'int': return int(value[1])
    if tag == 'float': return struct.unpack('>d',bytes.fromhex(value[1]))[0]
    if tag == 'decimal': return decimal.Decimal(value[1])
    if tag == 'bytes': return base64.b64decode(value[1], validate=True)
    if tag == 'str': return value[1]
    if tag == 'datetime': return dt.datetime.fromisoformat(value[1]).replace(fold=value[2])
    if tag == 'date': return dt.date.fromisoformat(value[1])
    if tag == 'tuple': return tuple(unpack(x) for x in value[1])
    if tag == 'list': return [unpack(x) for x in value[1]]
    if tag == 'dict': return {unpack(k): unpack(v) for k, v in value[1]}
    raise ValueError('UNKNOWN_STORAGE_METADATA_TAG')


def encode(value):
    return json.dumps(pack(value), ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode('utf-8')


def decode(raw):
    return unpack(json.loads(raw))


class PayloadStore:
    """DB-API MySQL repository; connection must have autocommit disabled.

    All public writes are in the caller's transaction. On any failure caller MUST
    roll back the entire unit of work. Unknown commit outcomes are never replayed.
    Only SHA256-exact byte payloads share storage; interpretation stays in metadata.
    """
    def __init__(self, connection, schema, *, max_payload_bytes=64 * 1024**2):
        if not re.fullmatch(r'[A-Za-z0-9_]{1,64}', schema):
            raise ValueError('INVALID_STORAGE_SCHEMA')
        self.db = connection
        self.schema = schema
        self.prefix = f'`{schema}`.'
        self.max_payload_bytes = max_payload_bytes

    def _transaction(self):
        auto = self.db.get_autocommit() if hasattr(self.db, 'get_autocommit') else self.db.autocommit
        if auto: raise RuntimeError('STORAGE_REQUIRES_CALLER_TRANSACTION')

    def ddl(self):
        p = self.prefix
        return (
            f'''CREATE TABLE {p}brain_storage_payload (
                id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
                sha BINARY(32) NOT NULL UNIQUE,
                body LONGBLOB NOT NULL
            ) ENGINE=InnoDB ROW_FORMAT=DYNAMIC''',
            f'''CREATE TABLE {p}brain_storage_ref (
                source VARBINARY(96) NOT NULL,
                key_sha BINARY(32) NOT NULL,
                key_body MEDIUMBLOB NOT NULL,
                metadata LONGBLOB NOT NULL,
                payload_id BIGINT UNSIGNED NOT NULL,
                signal_id BIGINT NULL,
                rate_id BIGINT NULL,
                pair_id INT NULL,
                day_flag TINYINT NULL,
                at_time DATETIME(6) NULL,
                PRIMARY KEY(source,key_sha),
                INDEX signal_rate(source,signal_id,rate_id),
                INDEX pair_time(source,pair_id,day_flag,at_time),
                FOREIGN KEY(payload_id) REFERENCES {p}brain_storage_payload(id)
            ) ENGINE=InnoDB ROW_FORMAT=DYNAMIC''',
        )

    def put_blob(self, body):
        self._transaction()
        if not isinstance(body, bytes): raise TypeError('PAYLOAD_MUST_BE_BYTES')
        if len(body) > self.max_payload_bytes: raise ValueError('STORAGE_PAYLOAD_LIMIT')
        sha = hashlib.sha256(body).digest()
        with self.db.cursor() as c:
            # Do not INSERT IGNORE: truncations/data errors must abort publication.
            c.execute(f'INSERT INTO {self.prefix}brain_storage_payload(sha,body) VALUES(%s,%s) '
                      'ON DUPLICATE KEY UPDATE sha=sha', (sha, body))
            c.execute(f'SELECT id,body FROM {self.prefix}brain_storage_payload WHERE sha=%s FOR SHARE', (sha,))
            identity, old = c.fetchone()
        if payload_bytes(old) != body: raise StorageConflict('PAYLOAD_SHA_COLLISION')
        return identity

    def put(self, source, key, metadata, body, *, scope=None):
        return self.put_many([(source,key,metadata,body,scope)])[0]

    def put_many(self,rows):
        """Publish <=512 immutable logical rows with one upload per unique blob."""
        self._transaction()
        rows=list(rows)
        if len(rows)>512:raise ValueError('STORAGE_WRITE_BATCH_LIMIT')
        prepared=[];seen={};batch_bytes=0
        for source,key,metadata,body,scope in rows:
            source=source.encode('ascii') if isinstance(source,str) else source
            if not isinstance(source,bytes) or not 1<=len(source)<=96:raise ValueError('INVALID_STORAGE_SOURCE')
            key_raw,meta_raw=encode(key),encode(metadata)
            batch_bytes+=len(key_raw)+len(meta_raw)+len(body)
            if batch_bytes>128*1024**2:raise ValueError('STORAGE_WRITE_BYTE_LIMIT')
            if len(key_raw)>1024**2:raise ValueError('STORAGE_KEY_LIMIT')
            key_sha=hashlib.sha256(key_raw).digest();scope=scope or {}
            if set(scope)-{'signal_id','rate_id','pair_id','day_flag','at_time'}:raise ValueError('UNKNOWN_STORAGE_SCOPE')
            scope_values=tuple(scope.get(k) for k in ['signal_id','rate_id','pair_id','day_flag','at_time'])
            original=(key_raw,meta_raw,body,*scope_values)
            if (source,key_sha) in seen and seen[source,key_sha]!=original:
                raise StorageConflict('IMMUTABLE_REFERENCE_CONFLICT')
            seen[source,key_sha]=original
            prepared.append((source,key_sha,key_raw,meta_raw,scope_values))
        ids=self.put_blobs([r[3] for r in rows])
        expected={(source,sha):(key,meta,identity,*scope)
                  for (source,sha,key,meta,scope),identity in zip(prepared,ids)}
        with self.db.cursor() as c:
            c.executemany(f'''INSERT INTO {self.prefix}brain_storage_ref
                (source,key_sha,key_body,metadata,payload_id,signal_id,rate_id,pair_id,day_flag,at_time)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON DUPLICATE KEY UPDATE key_sha=key_sha''',
                [(source,sha,*expected[source,sha]) for source,sha in sorted(expected)])
            for source in sorted({s for s,_ in expected}):
                hashes=[sha for s,sha in expected if s==source]
                c.execute(f'''SELECT key_sha,key_body,metadata,payload_id,signal_id,rate_id,pair_id,day_flag,at_time
                    FROM {self.prefix}brain_storage_ref WHERE source=%s AND key_sha IN ('''+
                    ','.join(['%s']*len(hashes))+') FOR SHARE',[source]+hashes)
                actual=c.fetchall()
                if len(actual)!=len(hashes):raise StorageConflict('MISSING_STORAGE_REFERENCE')
                for sha,key,meta,identity,*scope in actual:
                    if (bytes(key),bytes(meta),identity,*scope)!=expected[source,bytes(sha)]:
                        raise StorageConflict('IMMUTABLE_REFERENCE_CONFLICT')
        return ids

    def get(self, source, key):
        return self.get_many(source, [key])[0]

    def compare_and_swap(self,source,key,expected_metadata,expected_body,new_metadata,new_body):
        """Explicit canonical CAS only; preserves existing logical key and scope.

        Not an automatic cache repair policy. Callers must retain their current
        ownership/admission/preimage checks. Returns False without publication on
        stale preimage. Any exception requires caller rollback, never retry commit.
        """
        self._transaction();source=source.encode('ascii') if isinstance(source,str) else source
        key_raw=encode(key);key_sha=hashlib.sha256(key_raw).digest()
        with self.db.cursor() as c:
            c.execute(f'SELECT key_body,metadata,payload_id FROM {self.prefix}brain_storage_ref '
                      'WHERE source=%s AND key_sha=%s FOR UPDATE',(source,key_sha))
            row=c.fetchone()
            if row is None:return False
            actual_key,actual_metadata,old_id=row
            if bytes(actual_key)!=key_raw:raise StorageConflict('REFERENCE_SHA_COLLISION')
            if bytes(actual_metadata)!=encode(expected_metadata) or self.read_blob(old_id,current=True)!=expected_body:return False
            new_id=self.put_blob(new_body)
            c.execute(f'UPDATE {self.prefix}brain_storage_ref SET payload_id=%s,metadata=%s '
                      'WHERE source=%s AND key_sha=%s AND payload_id=%s',
                      (new_id,encode(new_metadata),source,key_sha,old_id))
            if c.rowcount not in (0,1):raise StorageConflict('REFERENCE_CAS_ROWCOUNT')
        return True

    def publish_first(self,source,key,metadata,body,*,replace_empty=False):
        """Legacy values INSERT IGNORE policy, optionally repair exact empty codecs.

        The logical reference key includes the full version/parameter context.
        A racing populated winner is preserved. No replay on unknown commits.
        """
        self._transaction();source=source.encode('ascii') if isinstance(source,str) else source
        if not 1<=len(source)<=96:raise ValueError('INVALID_STORAGE_SOURCE')
        key_raw=encode(key);sha=hashlib.sha256(key_raw).digest()
        if len(key_raw)>1024**2:raise ValueError('STORAGE_KEY_LIMIT')
        if not isinstance(body,bytes):raise TypeError('PAYLOAD_MUST_BE_BYTES')
        if len(body)>self.max_payload_bytes:raise ValueError('STORAGE_PAYLOAD_LIMIT')
        with self.db.cursor() as c:
            # A replay of an already populated cache must not insert discarded
            # candidate bodies. The locking publication below still decides any
            # race/empty repair. No automatic GC or deletion is performed.
            c.execute(f'SELECT key_body,payload_id FROM {self.prefix}brain_storage_ref '
                      'WHERE source=%s AND key_sha=%s',(source,sha))
            existing=c.fetchone()
            if existing is not None:
                if bytes(existing[0])!=key_raw:raise StorageConflict('REFERENCE_SHA_COLLISION')
                if not replace_empty or self.read_blob(existing[1]) not in EMPTY_VALUES_CODECS:return
        payload_id=self.put_blob(body)
        with self.db.cursor() as c:
            c.execute(f'INSERT INTO {self.prefix}brain_storage_ref '
                      '(source,key_sha,key_body,metadata,payload_id) VALUES(%s,%s,%s,%s,%s) '
                      'ON DUPLICATE KEY UPDATE key_sha=key_sha',(source,sha,key_raw,encode(metadata),payload_id))
            c.execute(f'SELECT key_body,payload_id FROM {self.prefix}brain_storage_ref '
                      'WHERE source=%s AND key_sha=%s FOR UPDATE',(source,sha))
            actual,old_id=c.fetchone()
            if bytes(actual)!=key_raw:raise StorageConflict('REFERENCE_SHA_COLLISION')
            if replace_empty and old_id!=payload_id:
                # Current locking read: an earlier RR snapshot may precede the winner.
                old=self.read_blob(old_id,current=True)
                if bytes(old) in EMPTY_VALUES_CODECS:
                    c.execute(f'UPDATE {self.prefix}brain_storage_ref SET payload_id=%s '
                              'WHERE source=%s AND key_sha=%s',(payload_id,source,sha))

    def read_blob(self, identity, *, current=False):
        return self.read_blobs([identity],current=current)[identity]

    def read_blobs(self, identities, *, current=False):
        # Snapshot reads stay unchanged. A writer's locked current reference
        # can point to a body committed after that writer's earlier RR read.
        if current:self._transaction()
        identities=list(dict.fromkeys(identities));out={}
        with self.db.cursor() as c:
            for start in range(0,len(identities),512):
                part=identities[start:start+512]
                c.execute(f'SELECT id,body,sha FROM {self.prefix}brain_storage_payload WHERE id IN ('+
                          ','.join(['%s']*len(part))+(') FOR SHARE' if current else ')'),part)
                for identity,body,sha in c.fetchall():
                    body=payload_bytes(body)
                    if hashlib.sha256(body).digest()!=bytes(sha):raise StorageConflict('PAYLOAD_READ_SHA_MISMATCH')
                    out[identity]=bytes(body)
        if set(identities)!=set(out):raise StorageConflict('MISSING_STORAGE_PAYLOAD')
        return out

    def put_blobs(self,bodies):
        """Transaction-local bulk ingestion. Return IDs in input order."""
        self._transaction();bodies=list(bodies);unique={}
        if sum(len(body) for body in bodies)>128*1024**2:raise ValueError('STORAGE_WRITE_BYTE_LIMIT')
        for body in bodies:
            if not isinstance(body,bytes):raise TypeError('PAYLOAD_MUST_BE_BYTES')
            if len(body)>self.max_payload_bytes:raise ValueError('STORAGE_PAYLOAD_LIMIT')
            sha=hashlib.sha256(body).digest()
            if sha in unique and unique[sha]!=body:raise StorageConflict('PAYLOAD_SHA_COLLISION')
            unique[sha]=body
        # Stable lock order across writers reduces avoidable deadlocks.
        hashes=sorted(unique);found={}
        with self.db.cursor() as c:
            for start in range(0,len(hashes),128):
                part=hashes[start:start+128]
                c.executemany(f'INSERT INTO {self.prefix}brain_storage_payload(sha,body) VALUES(%s,%s) '
                              'ON DUPLICATE KEY UPDATE sha=sha',[(sha,unique[sha]) for sha in part])
                c.execute(f'SELECT id,sha,body FROM {self.prefix}brain_storage_payload WHERE sha IN ('+
                          ','.join(['%s']*len(part))+') FOR SHARE',part)
                for identity,sha,body in c.fetchall():
                    if payload_bytes(body)!=unique[bytes(sha)]:raise StorageConflict('PAYLOAD_SHA_COLLISION')
                    found[bytes(sha)]=identity
        if set(found)!=set(unique):raise StorageConflict('MISSING_STORAGE_PAYLOAD')
        return [found[hashlib.sha256(body).digest()] for body in bodies]

    def get_many(self, source, keys):
        """Bounded JOIN; no cross-call mutable object cache, hashes checked on read."""
        if len(keys) > 512: raise ValueError('STORAGE_READ_BATCH_LIMIT')
        if not keys: return []
        source = source.encode('ascii') if isinstance(source,str) else source
        raw_keys = [encode(k) for k in keys]
        hashes = [hashlib.sha256(k).digest() for k in raw_keys]
        unique = list(dict.fromkeys(hashes))
        with self.db.cursor() as c:
            c.execute(f'''SELECT r.key_sha,r.key_body,r.metadata,p.body,p.sha
                FROM {self.prefix}brain_storage_ref r
                JOIN {self.prefix}brain_storage_payload p ON p.id=r.payload_id
                WHERE r.source=%s AND r.key_sha IN ('''+','.join(['%s']*len(unique))+')',
                [source]+unique)
            found={bytes(r[0]):r for r in c.fetchall()}
        out=[]
        for raw,sha in zip(raw_keys,hashes):
            if sha not in found: out.append(None);continue
            _,actual,metadata,body,body_sha=found[sha];body=payload_bytes(body)
            if bytes(actual)!=raw: raise StorageConflict('REFERENCE_SHA_COLLISION')
            if hashlib.sha256(body).digest()!=bytes(body_sha): raise StorageConflict('PAYLOAD_READ_SHA_MISMATCH')
            out.append((decode(bytes(metadata)),bytes(body)))
        return out
