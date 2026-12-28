#!/usr/bin/env python3
"""Explicit Model100 activation/rollback under the existing native writer fence.

No backup restore, binlog purge, source edits, implicit deletion or service stop.
Only aggregate/hash evidence is persisted. Final old-table removal is a separate
explicit action, accepted only after a fresh successful post-switch verification.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
import stat
import statistics
import subprocess
import sys
import time
import urllib.request

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from tools.model100_storage_migrate import connection_options,emit,measure,SCHEMA,SHADOW
from shared.model100_feature_store import TABLE,SETS,parsed
from shared.storage_model100 import table_layout,table_name
from shared.storage_model100_cutover import catch_up,parity,switch,rollback
from shared.storage_payloads import encode

RETAINED='brain_storage_model100_inline_20261216'
REJECTED='brain_storage_model100_rejected_20261216'


def native_fence(pid,start):
    p=Path('/run/lock/brain-native-parser-writers')/(hashlib.sha256(TABLE.encode()).hexdigest()+'.lock')
    st=p.lstat()
    if not stat.S_ISREG(st.st_mode) or st.st_uid!=0:raise RuntimeError('UNTRUSTED_NATIVE_LEASE')
    process=Path('/proc')/str(pid)
    if process.joinpath('stat').read_text().rpartition(') ')[2].split()[19]!=start:
        raise RuntimeError('FENCE_OWNER_IDENTITY_CHANGED')
    if b'storage-prod-model100-writer-fence' not in process.joinpath('cmdline').read_bytes().split(b'\0'):
        raise RuntimeError('FENCE_OWNER_COMMAND_MISMATCH')
    for line in Path('/proc/locks').read_text().splitlines():
        f=line.split()
        if len(f)<6 or f[1]!='FLOCK' or int(f[4])!=pid:continue
        major,minor,inode=f[5].split(':')
        if (int(major,16),int(minor,16),int(inode))==(os.major(st.st_dev),os.minor(st.st_dev),st.st_ino):return
    raise RuntimeError('NATIVE_WRITER_FENCE_NOT_HELD')


def consumer_ready():
    with urllib.request.urlopen('http://127.0.0.1:8964/',timeout=10) as r:health=json.load(r)
    expected=hashlib.sha256((ROOT/'101/brain_reader.py').read_bytes()).hexdigest()
    found=[]
    def walk(v):
        if isinstance(v,dict):
            if 'context_storage_reader_sha256' in v:found.append(v['context_storage_reader_sha256'])
            for item in v.values():walk(item)
        elif isinstance(v,list):
            for item in v:walk(item)
    walk(health)
    if found!=[expected]:raise RuntimeError('LOADED_CONSUMER_STORAGE_READER_NOT_VERIFIED')
    return expected


def register(db):
    from shared.model100_rich_runtime import DATASET,code_hash
    from shared.model100_rich_context import contract
    from shared.storage_model100_generation import generation_record
    previous='model100-h1-v2full-native-20261222-storage-v3'
    if DATASET!='model100-h1-v2full-native-20261228-storage-v4':raise RuntimeError('UNEXPECTED_NEW_WRITER')
    with db.cursor(dictionary=True) as c:
        c.execute(f'SELECT * FROM `{SETS}`');registry=c.fetchall()
        prepared=[]
        for mode in ('RESEARCH','STRICT_ASOF'):
            parent=[r for r in registry if r['dataset_version']==previous and r['mode']==mode]
            if len(parent)!=1:raise RuntimeError('WRITER_PARENT_MISSING')
            if parent[0]['builder_code_sha256']!='8389d5cb65e55e371df7d2f2d541b5367220470f7745b167ad857c0b0b1366c9':
                raise RuntimeError('WRITER_PARENT_HASH_MISMATCH')
            existing=[r for r in registry if r['dataset_version']==DATASET and r['mode']==mode]
            if existing:
                if existing[0]['builder_code_sha256']!=code_hash() or parsed(existing[0]['status_json']).get('history_source_version')!=previous:
                    raise RuntimeError('IMMUTABLE_WRITER_REGISTRATION_CONFLICT')
                continue
            prepared.append(generation_record(parent[0],registry,DATASET,code_hash(),contract()))
        for record in prepared:
            columns=list(record)
            c.execute(f'INSERT INTO `{SETS}` ('+','.join('`'+k+'`' for k in columns)+') VALUES ('+','.join(['%s']*len(columns))+')',tuple(record[k] for k in columns))
    db.commit()
    return dict(new_generation=DATASET,new_modes=len(prepared),builder_sha256=code_hash(),previous_generations_unchanged=True)


def exact(v):
    if isinstance(v,dict):return {k:exact(v[k]) for k in sorted(v)}
    if isinstance(v,list):return [exact(x) for x in v]
    if isinstance(v,tuple):return tuple(exact(x) for x in v)
    return v


def reader_probe(db,inline,factored):
    """Use the actual native reader and Encoder, without loading service env."""
    from itertools import product
    sys.path.insert(0,str(ROOT/'101'))
    sys.path.insert(1,str(ROOT/'shared'))
    import brain_reader as reader
    from model100_core import Context,Encoder
    from shared.model100_h1_features import clock
    with db.cursor() as c:
        keys=[]
        for mode in ('RESEARCH','STRICT_ASOF'):
            c.execute(f'SELECT dataset_version,mode,cutoff_utc FROM {table_name(SCHEMA,inline)} WHERE dataset_version=%s AND mode=%s AND rich_sha256 IS NOT NULL ORDER BY cutoff_utc DESC LIMIT 4',('model100-h1-v2full-native-20261201e',mode))
            keys.extend(c.fetchall())
    db.rollback()
    if len(keys)!=8:raise RuntimeError('REPRESENTATIVE_CONTEXTS_MISSING')
    native_select=reader._select;reader._connect=lambda:db;reader._tls.conn=db
    def load(table):
        reader._select=lambda sql,args,limit,**kw:native_select(sql.replace(TABLE,table),args,limit,**kw)
        return [reader.get_context(at,mode,version) for version,mode,at in keys]
    result=[];timings={};cpus={}
    try:
        for table in (inline,factored):
            reader._tls.rich_reader=None
            t=time.perf_counter();cpu=time.process_time();values=load(table)
            timings[table]=dict(first_ms=(time.perf_counter()-t)*1000)
            cpus[table]=dict(first_ms=(time.process_time()-cpu)*1000)
            result.append(values)
        if encode(exact(result[0]))!=encode(exact(result[1])):raise RuntimeError('ACTUAL_READER_CONTEXT_PARITY_FAILED')
        successes=errors=0
        for old,new in zip(*result):
            for profile,kind,var in product(('P'+str(i) for i in range(8)),range(5),(3,5,7)):
                outputs=[]
                for r in (old,new):
                    c=Context(clock(r['cutoff_utc']),r['mode'],r['dataset_version'],r['schema_hash'],tuple(r['feature_values']),tuple(r['missing_masks']),tuple(r['verified_schema']['feature_order']),r['rich_context'])
                    try:outputs.append(('ok',Encoder(c).encode(profile,kind,var)))
                    except Exception as exc:outputs.append(('error',(type(exc).__name__,str(exc))))
                if encode(exact(outputs[0]))!=encode(exact(outputs[1])):raise RuntimeError('MODEL_ENCODER_PARITY_FAILED')
                if outputs[0][0]=='ok':successes+=1
                else:errors+=1
        walls={inline:[],factored:[]};cpu_times={inline:[],factored:[]}
        for i in range(5):
            for table in ((inline,factored) if i%2==0 else (factored,inline)):
                t=time.perf_counter();cpu=time.process_time();load(table)
                walls[table].append((time.perf_counter()-t)*1000);cpu_times[table].append((time.process_time()-cpu)*1000)
        wall_ratio=statistics.median(walls[factored])/statistics.median(walls[inline])
        cpu_ratio=statistics.median(cpu_times[factored])/statistics.median(cpu_times[inline])
        return dict(context_pairs=8,model_success_pairs=successes,identical_error_pairs=errors,all_values_types_float_bits_equal=True,reader_wall_ms=walls,reader_cpu_ms=cpu_times,first_reader_ms=timings,first_cpu_ms=cpus,warm_wall_ratio=wall_ratio,warm_cpu_ratio=cpu_ratio,performance_pass=wall_ratio<=1.25 and cpu_ratio<=1.25)
    finally:
        reader._select=native_select;reader._tls.rich_reader=None;db.rollback()


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('action',choices=['register','upgrade-shadow','verify-before','cutover','verify-after','rollback','finalize'])
    p.add_argument('--defaults-file',required=True);p.add_argument('--execute',action='store_true')
    p.add_argument('--expected-head',required=True);p.add_argument('--fence-pid',required=True,type=int);p.add_argument('--fence-start',required=True)
    p.add_argument('--receipt',required=True)
    a=p.parse_args(argv)
    if not a.execute:p.error('--execute required')
    os.umask(0o077)
    head=subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip()
    if head!=a.expected_head:raise RuntimeError('SOURCE_HEAD_MISMATCH')
    native_fence(a.fence_pid,a.fence_start)
    import mysql.connector
    from mysql.connector.optionfiles import read_option_files
    options=connection_options(read_option_files(option_files=a.defaults_file,option_groups=['client']))
    db=mysql.connector.connect(**options,database=SCHEMA,autocommit=False,connection_timeout=10,time_zone='+00:00')
    try:
        with db.cursor() as c:
            c.execute('SELECT @@hostname,@@datadir,@@log_bin,@@session.sql_log_bin');host,datadir,binlog,session_binlog=c.fetchone()
            if host!=socket.gethostname() or host!='techno-kur-brain01.local' or not binlog or not session_binlog:raise RuntimeError('AUTHORITATIVE_BINLOGGING_REQUIRED')
            c.execute('SET SESSION lock_wait_timeout=3');c.execute('SET SESSION innodb_lock_wait_timeout=3')
            c.execute("SELECT GET_LOCK('model100-h1-feature-store',0)")
            if c.fetchone()[0]!=1:raise RuntimeError('NATIVE_SQL_WRITER_BUSY')
            if a.action!='register':
                c.execute("SELECT GET_LOCK('brain-storage-model100-shadow-20261216',0)")
                if c.fetchone()[0]!=1:raise RuntimeError('BACKFILL_STILL_RUNNING')
        if a.action=='register':result=register(db)
        elif a.action=='upgrade-shadow':
            from shared.storage_model100_migration import upgrade_legacy_column
            result=upgrade_legacy_column(db,SCHEMA,SHADOW)
            db.commit()
        elif a.action in ('verify-before','cutover'):
            consumer=consumer_ready()
            added=catch_up(db,SCHEMA,TABLE,SHADOW)
            proof=parity(db,SCHEMA,TABLE,SHADOW)
            if a.action=='verify-before':
                probe=reader_probe(db,TABLE,SHADOW)
                result=dict(proof=proof,probe=probe,added_rows=added,consumer_sha256=consumer)
            else:
                previous=json.loads(Path(a.receipt).read_text())
                if previous.get('action')!='verify-before' or previous.get('head')!=head or not previous.get('result',{}).get('probe',{}).get('performance_pass'):
                    raise RuntimeError('VERIFIED_PRE_SWITCH_RECEIPT_REQUIRED')
                with db.cursor() as c:
                    c.execute('SELECT COUNT(*) FROM information_schema.KEY_COLUMN_USAGE WHERE REFERENCED_TABLE_SCHEMA=%s AND REFERENCED_TABLE_NAME=%s',(SCHEMA,TABLE))
                    if c.fetchone()[0]:raise RuntimeError('INCOMING_FOREIGN_KEYS_CHANGED')
                db.rollback();result=switch(db,SCHEMA,TABLE,SHADOW,RETAINED)
        elif a.action=='verify-after':
            consumer=consumer_ready()
            if table_layout(db,TABLE) is None:raise RuntimeError('SOURCE_NOT_SWITCHED')
            db.rollback();proof=parity(db,SCHEMA,RETAINED,TABLE,allow_target_extra=True)
            probe=reader_probe(db,RETAINED,TABLE)
            from shared.model100_feature_store import decode_row
            from shared.model100_rich_store import insert_contexts
            with db.cursor(dictionary=True) as c:
                c.execute(f'SELECT * FROM {table_name(SCHEMA,RETAINED)} WHERE dataset_version=%s AND mode=%s ORDER BY cutoff_utc DESC LIMIT 1',('model100-h1-v2full-native-20261201e','RESEARCH'))
                row=c.fetchone()
                c.execute(f'SELECT schema_json FROM `{SETS}` WHERE dataset_version=%s AND mode=%s',(row['dataset_version'],row['mode']))
                schema=parsed(c.fetchone()['schema_json'])
            replay=insert_contexts(db,[(decode_row(row,schema),parsed(row['rich_context']))],schema,version=row['dataset_version'])
            if replay!=dict(inserted=0,unchanged=1):raise RuntimeError('NATIVE_WRITER_REPLAY_CHANGED_HISTORY')
            result=dict(proof=proof,probe=probe,consumer_sha256=consumer,native_writer_replay=replay)
        elif a.action=='rollback':result=rollback(db,SCHEMA,TABLE,RETAINED,REJECTED)
        else:
            previous=json.loads(Path(a.receipt).read_text())
            if previous.get('action')!='verify-after' or previous.get('head')!=head or not previous.get('result',{}).get('probe',{}).get('performance_pass') or time.time()-previous.get('at_epoch',0)>600:
                raise RuntimeError('FRESH_POST_SWITCH_VERIFICATION_REQUIRED')
            consumer_ready()
            if table_layout(db,TABLE) is None:raise RuntimeError('SOURCE_NOT_FACTORED')
            db.rollback();proof=parity(db,SCHEMA,RETAINED,TABLE,allow_target_extra=True)
            native_fence(a.fence_pid,a.fence_start)
            old_path=Path(datadir)/SCHEMA/(RETAINED+'.ibd');old_stat=old_path.stat()
            available_before=os.statvfs(datadir).f_bavail*os.statvfs(datadir).f_frsize
            with db.cursor() as c:c.execute(f'DROP TABLE {table_name(SCHEMA,RETAINED)}')
            db.commit()
            result=dict(**proof,exact_old_table_removed=RETAINED,removed_file_bytes=old_stat.st_size,removed_allocated_bytes=old_stat.st_blocks*512,available_before_drop=available_before)
        receipt=dict(action=a.action,head=head,at_epoch=time.time(),result=result,source_dimensions=measure(db,Path(datadir)),binlogs_purged=False,full_backup_restore_attempted=False)
        path=Path(a.receipt);path.parent.mkdir(parents=True,exist_ok=True)
        path.with_suffix('.tmp').write_text(json.dumps(receipt,default=str,sort_keys=True));path.with_suffix('.tmp').replace(path)
        emit(receipt)
        if result.get('probe',{}).get('performance_pass') is False:return 2
    finally:
        try:db.rollback()
        finally:db.close()


if __name__=='__main__':
    try:sys.exit(main())
    except Exception as exc:
        reason=str(exc) if type(exc) is RuntimeError and str(exc).replace('_','').isalnum() else 'PRIVATE_DIAGNOSTIC_REQUIRED'
        emit(dict(phase='ACTION_FAILED',error_type=type(exc).__name__,reason=reason));sys.exit(1)
