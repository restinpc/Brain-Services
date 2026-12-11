"""Streaming, disk-backed verified export index. No training or DB writes to Brain.
Build one pinned version/mode per file. A rejected row is never served.
SQLite stores original bytes, so checks can be reproduced without fabricated data.
"""
from __future__ import annotations
import argparse, gzip, hashlib, json, sqlite3, zlib, os, re
from pathlib import Path
from collections import Counter
from functools import lru_cache
from concurrent.futures import ProcessPoolExecutor
from export_contract import Context as VerifiedContext, ContractError, digest, utc
from model100_core import Context
from event_layers import regime,before_hour

_SCHEMA=None

def _init(schema):
    global _SCHEMA
    _SCHEMA=schema

def _verify(line):
    raw=json.loads(line); at=raw['cutoff_utc']
    try:
        c=VerifiedContext.from_export(raw,_SCHEMA)
        x=Context(c.cutoff,c.mode,c.version,c.schema_hash,tuple(c.values.values()),tuple(int(v is None) for v in c.values.values()),tuple(c.values),c.groups)
        r=regime(x)
        return (at,zlib.compress(line,1),json.dumps(r.__dict__) if r else None,None)
    except (ContractError,ValueError,TypeError,KeyError) as e:
        return (at,None,None,type(e).__name__+':'+str(e))

def selected(path,version,mode):
    # The export writes identity columns first, but accept arbitrary column order.
    pattern=re.compile(rb'"dataset_version"\s*:\s*"([^"]+)"\s*,\s*"mode"\s*:\s*"([^"]+)"')
    with gzip.open(path,'rb') as f:
        for line in f:
            m=pattern.search(line[:400]); ident=tuple(x.decode() for x in m.groups()) if m else None
            if ident is None:
                r=json.loads(line);ident=(r['dataset_version'],r['mode'])
            if ident==(version,mode):yield line

def build(features, schema_path, version, mode, output, workers=2):
    schema=json.loads(Path(schema_path).read_text()); output=Path(output); tmp=Path(str(output)+'.partial')
    if output.exists() or tmp.exists():raise ContractError('INDEX_ALREADY_EXISTS')
    db=sqlite3.connect(tmp);db.executescript('CREATE TABLE meta(k TEXT PRIMARY KEY,v TEXT NOT NULL); CREATE TABLE ctx(cutoff TEXT PRIMARY KEY,blob BLOB NOT NULL,regime TEXT); CREATE TABLE rejected(cutoff TEXT PRIMARY KEY,reason TEXT NOT NULL);')
    count=Counter(); h=hashlib.sha256(); batch=[]
    try:
        # Bounded batches prevent executor eager submission from retaining the entire history.
        with ProcessPoolExecutor(max_workers=workers,initializer=_init,initargs=(schema,)) as pool:
            def flush(items):
                for at,blob,r,err in pool.map(_verify,items,chunksize=4):
                    if err:db.execute('INSERT INTO rejected VALUES (?,?)',(at,err));count[err]+=1
                    else:db.execute('INSERT INTO ctx VALUES (?,?,?)',(at,blob,r));count['verified']+=1
                db.commit()
            for line in selected(features,version,mode):
                h.update(line);batch.append(line);count['total']+=1
                if len(batch)>=64:flush(batch);batch.clear()
                if count['total']%1000==0:print(dict(count),flush=True)
            if batch:flush(batch)
        if count['total']==0:raise ContractError('EMPTY_HISTORY')
        meta=dict(version=version,mode=mode,schema_hash=digest(schema),selected_jsonl_sha256=h.hexdigest(),counts=dict(count),status='COMPLETE_WITH_REJECTIONS' if count['verified']!=count['total'] else 'COMPLETE')
        db.executemany('INSERT INTO meta VALUES (?,?)',[(k,json.dumps(v)) for k,v in meta.items()]);db.commit();db.close();tmp.rename(output);return meta
    except BaseException:
        db.close();raise

class DiskProvider:
    def __init__(self,path,schema_path,version,mode):
        self.path=Path(path).resolve(); self.db=sqlite3.connect(self.path.as_uri()+'?mode=ro',uri=True);self.schema=json.loads(Path(schema_path).read_text());self.version=version;self.mode=mode
        meta={k:json.loads(v) for k,v in self.db.execute('SELECT k,v FROM meta')}
        if (meta['version'],meta['mode'],meta['schema_hash'])!=(version,mode,digest(self.schema)):raise ContractError('INDEX_IDENTITY_MISMATCH')
        self.meta=meta
    def dates(self):
        return (utc(x[0]) for x in self.db.execute('SELECT cutoff FROM ctx ORDER BY cutoff'))
    @staticmethod
    def key(at):return utc(at).replace(tzinfo=None).isoformat()
    def __call__(self,at,mode,version):
        if (mode,version)!=(self.mode,self.version):raise ContractError('INDEX_IDENTITY_MISMATCH')
        r=self.db.execute('SELECT blob FROM ctx WHERE cutoff=?',(self.key(at),)).fetchone()
        if r is None:return None
        c=VerifiedContext.from_export(json.loads(zlib.decompress(r[0])),self.schema)
        v=[c.values[k] for k in self.schema['feature_order']]
        return dict(verified=True,cutoff_utc=c.cutoff,mode=mode,dataset_version=version,schema_hash=c.schema_hash,feature_values=v,missing_masks=[int(x is None) for x in v],rich_context=c.groups)
    @lru_cache(maxsize=16384)
    def regime_before(self,at):
        from event_layers import Regime
        r=self.db.execute('SELECT regime FROM ctx WHERE cutoff=?',(self.key(before_hour(at)),)).fetchone()
        return Regime(**json.loads(r[0])) if r and r[0] else None

def main():
    p=argparse.ArgumentParser();p.add_argument('--features',required=True);p.add_argument('--schema',required=True);p.add_argument('--version',required=True);p.add_argument('--mode',choices=['RESEARCH','STRICT_ASOF'],required=True);p.add_argument('--output',required=True);p.add_argument('--workers',type=int,default=2);a=p.parse_args();print(json.dumps(build(a.features,a.schema,a.version,a.mode,a.output,a.workers),indent=2))
if __name__=='__main__':main()
