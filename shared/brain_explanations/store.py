"""Immutable compressed artifacts in the existing SUPER MySQL connection pool.

DDL is an explicit deployment migration; never run it from Init or /values.
Children only read. No credentials, connection factories or extra service.
"""
import json
import zlib
import asyncio
from collections import OrderedDict
from .contracts import EvidenceError, canonical, digest

TABLE = 'brain.brain_explanation_artifact'


class ArtifactStore:
    def __init__(self, engine, *, writer=False, max_bytes=2097152):
        self.engine=engine;self.writer=writer;self.max_bytes=max_bytes
        self.known=OrderedDict()

    async def put(self, kind, identity, document):
        if not self.writer:raise EvidenceError('read-only evidence consumer')
        from sqlalchemy import text
        def encode():
            raw=canonical(document)
            if len(raw)>self.max_bytes:raise EvidenceError('artifact size budget exceeded')
            return len(raw),digest(document),zlib.compress(raw,3)
        size,sha,payload=await asyncio.to_thread(encode)
        key=digest([kind,identity])
        if key in self.known:
            if self.known[key]!=sha:raise EvidenceError('immutable artifact collision')
            self.known.move_to_end(key);return key
        async with self.engine.begin() as conn:
            await conn.execute(text('INSERT IGNORE INTO '+TABLE+' (artifact_key,kind,payload_sha256,raw_bytes,payload) VALUES (:key,:kind,:sha,:size,:payload)'),
                {'key':key,'kind':kind,'sha':sha,'size':size,'payload':payload})
            row=(await conn.execute(text('SELECT payload_sha256 FROM '+TABLE+' WHERE artifact_key=:key'),{'key':key})).first()
            if not row or row[0]!=sha:raise EvidenceError('immutable artifact collision')
        self.known[key]=sha
        while len(self.known)>4096:self.known.popitem(last=False)
        return key

    async def get(self,key):
        if not isinstance(key,str) or len(key)!=64 or any(c not in '0123456789abcdef' for c in key):
            raise EvidenceError('invalid artifact key')
        from sqlalchemy import text
        async with self.engine.connect() as conn:
            row=(await conn.execute(text('SELECT payload_sha256,raw_bytes,payload FROM '+TABLE+' WHERE artifact_key=:key'),{'key':key})).first()
        if not row:return None
        sha,size,payload=row
        if size>self.max_bytes:raise EvidenceError('artifact decode budget exceeded')
        decoder=zlib.decompressobj();raw=decoder.decompress(payload,self.max_bytes+1)
        if len(raw)!=size or not decoder.eof or decoder.unused_data or decoder.unconsumed_tail:
            raise EvidenceError('artifact compression integrity')
        document=json.loads(raw)
        if digest(document)!=sha:raise EvidenceError('artifact content integrity')
        return document

    async def latest(self,kind):
        from sqlalchemy import text
        async with self.engine.connect() as conn:
            row=(await conn.execute(text('SELECT artifact_key FROM '+TABLE+' WHERE kind=:kind ORDER BY created_at DESC,artifact_key DESC LIMIT 1'),{'kind':kind})).first()
        return (row[0],await self.get(row[0])) if row else (None,None)

