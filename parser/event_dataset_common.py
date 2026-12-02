"""Persistence contract for the two native event parsers; no model mutations."""
from __future__ import annotations
import hashlib
import json
import math
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

VERSION='event-datasets-v1'
ROOT=Path('/home/model100-data/event-datasets')
TABLES=('vlad_reaction_labels','vlad_market_surprise')

def now(): return datetime.now(timezone.utc).replace(tzinfo=None)
def canonical(v): return json.dumps(v,sort_keys=True,separators=(',',':'),default=str,allow_nan=False)
def digest(v): return hashlib.sha256(canonical(v).encode()).hexdigest()
def eligible(end,received,cutoff,mode):
    if mode not in ('STRICT_ASOF','RESEARCH'):raise ValueError('unknown cutoff policy')
    return end<=cutoff and (mode=='RESEARCH' or received<=cutoff)

def ddl(table):
    if table not in TABLES:raise ValueError('unregistered event dataset')
    return [f'''CREATE TABLE IF NOT EXISTS `{table}` (
      provider varchar(32) NOT NULL,event_key varchar(160) NOT NULL,
      window_name varchar(64) NOT NULL,revision_sha256 char(64) NOT NULL,
      event_time datetime(6) NOT NULL,window_end datetime(6) NOT NULL,
      first_received_at_utc datetime(6) NOT NULL,last_seen_at_utc datetime(6) NOT NULL,
      payload_json json NOT NULL,quality_json json NOT NULL,
      PRIMARY KEY(provider,event_key,window_name,revision_sha256),
      KEY ix_event_time(event_time),KEY ix_asof(window_end,first_received_at_utc)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin''',f'''
    CREATE TABLE IF NOT EXISTS `{table}_state` (
      source_key varchar(190) NOT NULL PRIMARY KEY,status varchar(32) NOT NULL,
      last_attempt_at_utc datetime(6) NOT NULL,last_success_at_utc datetime(6) NULL,
      detail_json json NOT NULL
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin''']

def state(db,table,key,status,detail):
    success=now() if status in ('OK','EMPTY_CONFIRMED','UP_TO_DATE') else None
    c=db.cursor();c.execute(f'''INSERT INTO `{table}_state` VALUES(%s,%s,%s,%s,%s)
      ON DUPLICATE KEY UPDATE status=VALUES(status),last_attempt_at_utc=VALUES(last_attempt_at_utc),
      last_success_at_utc=COALESCE(VALUES(last_success_at_utc),last_success_at_utc),detail_json=VALUES(detail_json)''',
      (key,status,now(),success,canonical(detail)));db.commit();c.close()

def get_state(db,table,key):
    c=db.cursor();c.execute(f'SELECT status,detail_json FROM `{table}_state` WHERE source_key=%s',(key,))
    row=c.fetchone();c.close();return (row[0],json.loads(row[1])) if row else (None,{})

def write_rows(db,table,rows):
    c=db.cursor();count=0
    sql=f'''INSERT INTO `{table}` VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
       ON DUPLICATE KEY UPDATE last_seen_at_utc=VALUES(last_seen_at_utc)'''
    stamp=now()
    for r in rows:
        data={**r['payload'],'parser_version':VERSION}
        rev=digest({'data':data,'quality':r.get('quality',{})})
        c.execute(sql,(r['provider'],r['event_key'],r['window'],rev,r['event_time'],r['window_end'],
                       stamp,stamp,canonical(data),canonical(r.get('quality',{}))))
        count+=int(c.rowcount==1)
    db.commit();c.close();return count

def safe_path(provider,key,suffix):
    return ROOT/provider/(hashlib.sha256(key.encode()).hexdigest()+suffix)

def save_original(provider,body):
    # Existing immutable original store verifies cached bytes and fsyncs writes.
    from model100_primary_sources import preserve
    return preserve(provider,body)

def fetch(url,cap=20_000_000):
    from model100_primary_sources import download
    return download(url,timeout=35,cap=cap)

def cached_fetch(db,table,key,url,cap=20_000_000):
    _,old=get_state(db,table,key)
    headers={}
    if old.get('etag'):headers['If-None-Match']=old['etag']
    elif old.get('last_modified'):headers['If-Modified-Since']=old['last_modified']
    import model100_primary_sources as primary
    # B1 direct ECB TLS times out; existing sanctioned egress succeeds. Reuse
    # its exact origin-scoped proxy and retain transport provenance.
    primary.PROXY_ORIGINS=primary.PROXY_ORIGINS|frozenset(('www.ecb.europa.eu',))
    download=primary.download
    body,meta=download(url,timeout=35,cap=cap,conditional_headers=headers)
    if meta['status']==304:
        body=Path(old['path']).read_bytes()
        if hashlib.sha256(body).hexdigest()!=old['sha256']:raise ValueError('original digest mismatch')
    sha,path=save_original(key.split(':')[0],body)
    return body,dict(url=url,path=path,sha256=sha,etag=meta.get('etag') or old.get('etag'),
                     last_modified=meta.get('last_modified') or old.get('last_modified'),
                     http_status=meta['status'],bytes=len(body))

def connect_native(argv,table):
    if len(argv)<6 or argv[0]!=table:raise ValueError('native parser target/arguments mismatch')
    import mysql.connector
    db=mysql.connector.connect(host=argv[1],port=int(argv[2]),user=argv[3],password=argv[4],
                               database=argv[5],connection_timeout=15,autocommit=False)
    c=db.cursor();c.execute("SET time_zone='+00:00'");c.execute('SET SESSION innodb_lock_wait_timeout=5')
    c.execute('SELECT @@server_id');identity=c.fetchone()[0]
    if identity!=1:raise RuntimeError('B1 canonical writer required')
    # Reuse the native parser fence verifier; its target constant is local to
    # this short-lived parser process, never to the running feature service.
    import model100_feature_store_parser as native
    native.TABLE=table;native.require_fence()
    c.execute('SELECT GET_LOCK(%s,0)',('brain:event:'+table,))
    if c.fetchone()[0]!=1:raise RuntimeError('event parser already running')
    c.close();return db

def cli(table,run):
    db=connect_native(sys.argv[1:],table)
    run_key='HISTORY_RUN' if table=='vlad_reaction_labels' and os.environ.get('BRAIN_REACTION_HISTORY_ONLY')=='1' else 'RUN'
    try:
        out=run(db)
        state(db,table,run_key,'OK' if not out.get('errors') else 'PARTIAL',out)
        print(canonical(out))
        if out.get('errors'):raise SystemExit(1)
    except Exception as e:
        db.rollback();state(db,table,run_key,'ERROR',{'type':type(e).__name__,'message':str(e)[:240]});raise
    finally:db.close()
