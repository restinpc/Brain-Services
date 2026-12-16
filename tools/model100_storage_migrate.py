#!/usr/bin/env python3
"""Explicit, bounded Model100 shadow copy. Never switch or delete a table.

Existing application readers/writers stay unchanged while this tool constructs
and verifies the shadow. Each committed batch is independently resumable; final
writer fencing and gap/parity validation are mandatory before any later switch.
Only aggregate measurements are emitted. Never print DB errors or credentials.
"""
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import socket
import sys
import time

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from shared.model100_feature_store import TABLE
from shared.storage_payloads import PayloadStore,StorageConflict
from shared.storage_model100 import table_layout
from shared.storage_model100_migration import create_shadow,copy_next,missing_keys

SCHEMA='brain'
SHADOW='brain_storage_model100_shadow_20261216'
POOL=('brain_storage_payload','brain_storage_ref')
LOCK='brain-storage-model100-shadow-20261216'


def emit(value):
    print(json.dumps(value,default=str,sort_keys=True),flush=True)


def connection_options(values):
    """Normalize outer option-file quotes, as MySQL/PyMySQL parsers do.

    Connector/Python 9.6 retains these quotes. Values remain in process memory;
    neither this function nor its caller emits or persists the mapping.
    """
    allowed={'host','port','user','password','unix_socket','ssl_ca','ssl_cert','ssl_key'}
    if set(values)-allowed:raise RuntimeError('UNSUPPORTED_DEFAULTS_OPTIONS')
    out={}
    for k,v in values.items():
        if isinstance(v,str) and len(v)>1 and v[0]==v[-1] and ord(v[0]) in (34,39):v=v[1:-1]
        out[k]=int(v) if k=='port' else v
    return out


def tables(db):
    with db.cursor() as c:
        c.execute('SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s AND TABLE_NAME IN (%s,%s,%s)',(SCHEMA,SHADOW,*POOL))
        return {r[0] for r in c.fetchall()}


def guard(db):
    with db.cursor() as c:
        c.execute('SELECT @@hostname,@@datadir,@@log_bin,@@read_only,@@super_read_only,DATABASE(),@@session.sql_log_bin')
        host,datadir,logbin,ro,sro,schema,session_binlog=c.fetchone()
    if host!='techno-kur-brain01.local' or socket.gethostname()!=host or schema!=SCHEMA:
        raise RuntimeError('AUTHORITATIVE_NODE_MISMATCH')
    if not logbin or not session_binlog or ro or sro:raise RuntimeError('WRITABLE_BINLOGGING_REQUIRED')
    if table_layout(db,TABLE) is not None:raise RuntimeError('SOURCE_ALREADY_SWITCHED')
    db.rollback()
    source=Path(datadir)/SCHEMA/(TABLE+'.ibd')
    free=os.statvfs(datadir).f_bavail*os.statvfs(datadir).f_frsize
    if free<max(120*1024**3,2*source.stat().st_size+16*1024**3):
        raise RuntimeError('SHADOW_SPACE_BUDGET')
    return Path(datadir)


def measure(db,datadir):
    names=(TABLE,SHADOW,*POOL);result={}
    with db.cursor() as c:
        for table in names:
            c.execute('SELECT TABLE_ROWS,DATA_LENGTH,INDEX_LENGTH FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s',(SCHEMA,table))
            row=c.fetchone()
            if row is None:continue
            p=datadir/SCHEMA/(table+'.ibd');st=p.stat()
            result[table]=dict(rows_approx=row[0],data_bytes=row[1],index_bytes=row[2],file_bytes=st.st_size,allocated_bytes=st.st_blocks*512)
    db.rollback()
    fs=os.statvfs(datadir)
    return dict(tables=result,filesystem_available_bytes=fs.f_bavail*fs.f_frsize)


def prepare(db):
    if tables(db):raise RuntimeError('EXISTING_SHADOW_OR_POOL_REQUIRES_INSPECTION')
    # Each DDL is explicit. No cleanup on a partial failure: retain evidence.
    create_shadow(db,SCHEMA,SHADOW)
    with db.cursor() as c:
        for ddl in PayloadStore(db,SCHEMA).ddl():c.execute(ddl)
    db.commit()


def copy(db,max_batches,max_seconds,pause):
    import resource
    if tables(db)!={SHADOW,*POOL}:raise RuntimeError('SHADOW_NOT_PREPARED')
    with db.cursor() as c:
        c.execute(f'SELECT dataset_version,mode,cutoff_utc FROM `{SHADOW}` ORDER BY dataset_version DESC,mode DESC,cutoff_utc DESC LIMIT 1')
        after=c.fetchone()
    db.rollback();started=time.monotonic();cpu=time.process_time();rows=0;batches=0;complete=False
    while batches<max_batches and time.monotonic()-started<max_seconds:
        if os.getloadavg()[0]>(os.cpu_count() or 1)*1.25:raise RuntimeError('HOST_LOAD_GUARD')
        result=copy_next(db,SCHEMA,TABLE,SHADOW,after=after)
        db.commit()  # Persisted PK is read from the shadow on resume.
        if not result['rows']:complete=True;break
        after=result['after'];rows+=result['rows'];batches+=1
        emit(dict(phase='COPY_BATCH_VERIFIED',rows=result['rows'],copied_this_run=rows,batches=batches,after=after,wall_seconds=time.monotonic()-started))
        if pause:time.sleep(pause)
    # A row inserted behind the cursor is NOT copied here. Cutover must hold
    # the native writer lease and resolve all such gaps explicitly.
    with db.cursor() as c:
        c.execute(f'SELECT COUNT(*) FROM `{SHADOW}`');count=c.fetchone()[0]
    db.rollback()
    return dict(copied_this_run=rows,shadow_rows_exact=count,batches=batches,wall_seconds=time.monotonic()-started,cpu_seconds=time.process_time()-cpu,max_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,scan_complete=complete,cutover_ready=False)


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('action',choices=['status','prepare','copy'])
    p.add_argument('--defaults-file',required=True)
    p.add_argument('--execute',action='store_true')
    p.add_argument('--max-batches',type=int,default=4)
    p.add_argument('--max-seconds',type=int,default=1800)
    p.add_argument('--pause',type=float,default=.25)
    a=p.parse_args(argv)
    if a.action!='status' and not a.execute:p.error('--execute required')
    if not 1<=a.max_batches<=100000 or not 1<=a.max_seconds<=7200 or not .1<=a.pause<=60:p.error('bounded copy arguments required')
    import mysql.connector
    from mysql.connector.optionfiles import read_option_files
    options=connection_options(read_option_files(option_files=a.defaults_file,option_groups=['client']))
    db=mysql.connector.connect(**options,database=SCHEMA,autocommit=False,connection_timeout=10,time_zone='+00:00')
    locked=False
    try:
        datadir=guard(db)
        with db.cursor() as c:
            c.execute('SET SESSION innodb_lock_wait_timeout=3')
            c.execute('SET SESSION lock_wait_timeout=3')
            c.execute('SELECT GET_LOCK(%s,0)',(LOCK,));locked=c.fetchone()[0]==1
        if not locked:raise RuntimeError('MIGRATION_ALREADY_RUNNING')
        before=measure(db,datadir)
        if a.action=='prepare':prepare(db);result=dict(phase='SHADOW_PREPARED')
        elif a.action=='copy':result=dict(phase='SHADOW_COPY_PAUSED',**copy(db,a.max_batches,a.max_seconds,a.pause))
        else:result=dict(phase='STATUS')
        emit(dict(action=a.action,result=result,before=before,after=measure(db,datadir),source_table_unchanged=True,source_switched=False,old_table_deleted=False,production_bytes_freed=0,at_utc=datetime.datetime.now(datetime.timezone.utc).isoformat()))
    finally:
        try:db.rollback()
        finally:db.close()  # Releases only this tool's advisory lock.


if __name__=='__main__':
    try:main()
    except Exception as exc:
        # Connector errors can include SQL/value fragments; never emit them.
        reason=str(exc) if type(exc) is RuntimeError and str(exc).replace('_','').isalnum() else 'SEE_PRIVATE_OPERATOR_DIAGNOSTIC'
        emit(dict(phase='FAILED_NO_SWITCH',error_type=type(exc).__name__,reason=reason))
        sys.exit(1)
