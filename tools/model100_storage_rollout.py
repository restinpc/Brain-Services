#!/usr/bin/env python3
"""One approved Model100 migration, bounded copy -> checks -> switch -> checks.

No source deployment, restart, backup restore, binlog cleanup or other tables.
Any failed precheck keeps the inline source. A failed postcheck restores the
retained inline source, including all new rows, before returning an error.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import time
import urllib.parse
import urllib.request

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from tools.model100_storage_migrate import emit,TABLE,SHADOW,POOL


def application_hashes(urls,date):
    query=urllib.parse.urlencode(dict(pair=1,day=0,date=date,type=4,var=3,param='P0'))
    result=[]
    for url in urls:
        started=time.monotonic()
        with urllib.request.urlopen(url+'/',timeout=10) as r:health=json.load(r)
        if health.get('status')!='ok':raise RuntimeError('APPLICATION_NOT_HEALTHY')
        meta=health.get('metadata',{})
        if meta.get('compute_worker') and (not meta.get('np_built') or meta.get('dynamic_dataset',{}).get('last_error')):
            raise RuntimeError('COMPUTE_DATA_NOT_READY')
        with urllib.request.urlopen(url+'/values?'+query,timeout=60) as r:value=json.load(r)
        if value.get('status')!='ok' or not isinstance(value.get('payLoad'),dict) or not value['payLoad']:
            raise RuntimeError('NONEMPTY_APPLICATION_VALUES_REQUIRED')
        raw=json.dumps(value['payLoad'],sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()
        result.append(dict(node_url=url,payload_sha256=hashlib.sha256(raw).hexdigest(),values=len(value['payLoad']),wall_seconds=time.monotonic()-started,pid=meta.get('pid')))
    if len({r['payload_sha256'] for r in result})!=1:raise RuntimeError('NODE_APPLICATION_RESULTS_DIFFER')
    return result


def command(args):
    """Stream only the child CLI's aggregate JSON; retain its exact exit code."""
    child=subprocess.Popen([sys.executable,*args],cwd=ROOT,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    last=None
    for line in child.stdout:
        print(line,end='',flush=True)
        if line.startswith('{'):last=json.loads(line)
    rc=child.wait()
    if rc!=0:raise RuntimeError('CHILD_OPERATION_FAILED_'+str(rc))
    if last is None:raise RuntimeError('CHILD_RECEIPT_MISSING')
    return last


def head_guard(expected):
    actual=subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip()
    if actual!=expected or subprocess.run(['git','diff','--quiet','HEAD','--'],cwd=ROOT).returncode:
        raise RuntimeError('DEPLOYED_SOURCE_CHANGED')


def main(argv=None):
    import fcntl
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--defaults-file',required=True);p.add_argument('--expected-head',required=True)
    p.add_argument('--receipts',required=True);p.add_argument('--execute',action='store_true')
    p.add_argument('--node-url',action='append',required=True)
    p.add_argument('--fence-marker',choices=['storage-prod-model100-writer-fence'],required=True)
    a=p.parse_args(argv)
    if not a.execute:p.error('--execute required')
    if len(a.node_url)!=4 or len(set(a.node_url))!=4 or any(not re.fullmatch(r'http://(?:127\.0\.0\.1|192\.168\.188\.[0-9]{1,3}):8964',u) for u in a.node_url):
        p.error('four explicit Brain model endpoints required')
    os.umask(0o077);folder=Path(a.receipts);folder.mkdir(parents=True,exist_ok=True)
    head_guard(a.expected_head)
    with urllib.request.urlopen(a.node_url[0]+'/',timeout=10) as r:health=json.load(r)
    date=health['metadata']['dynamic_dataset']['source_last_cutoff']
    before=application_hashes(a.node_url,date)
    folder.joinpath('application-before.json').write_text(json.dumps(dict(date=date,checks=before)))
    deadline=time.monotonic()+6*3600
    while True:
        head_guard(a.expected_head)
        report=command([str(ROOT/'tools/model100_storage_migrate.py'),'copy','--defaults-file',a.defaults_file,'--execute','--max-batches','100000','--max-seconds','1800'])
        if report['result']['scan_complete']:break
        if time.monotonic()>deadline:raise RuntimeError('COPY_TIME_BUDGET_NO_SWITCH')
    # Keep only this existing parser's lease; model training remains online.
    path=Path('/run/lock/brain-native-parser-writers')/(hashlib.sha256(TABLE.encode()).hexdigest()+'.lock')
    st=path.lstat()
    if not stat.S_ISREG(st.st_mode) or st.st_uid!=0 or st.st_nlink!=1:raise RuntimeError('UNTRUSTED_NATIVE_LEASE')
    fd=os.open(path,os.O_RDWR|os.O_NOFOLLOW)
    if os.fstat(fd).st_ino!=st.st_ino:raise RuntimeError('NATIVE_LEASE_CHANGED')
    until=time.monotonic()+120
    while True:
        try:fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB);break
        except BlockingIOError:
            if time.monotonic()>until:os.close(fd);raise RuntimeError('NATIVE_WRITER_BUSY_NO_SWITCH')
            time.sleep(1)
    start=Path('/proc/self/stat').read_text().rpartition(') ')[2].split()[19]
    common=['--defaults-file',a.defaults_file,'--execute','--expected-head',a.expected_head,'--fence-pid',str(os.getpid()),'--fence-start',start]
    receipt=folder/'verification.json'
    def action(name):
        head_guard(a.expected_head)
        return command([str(ROOT/'tools/model100_storage_activate.py'),name,*common,'--receipt',str(receipt)])
    switched=False;finalized=False
    try:
        proof=action('verify-before')
        dims=proof['source_dimensions']['tables']
        original=dims[TABLE]['allocated_bytes']
        proposed=sum(dims[t]['allocated_bytes'] for t in (SHADOW,*POOL))
        if proposed>=original:raise RuntimeError('NO_MEASURED_PHYSICAL_SAVING_NO_SWITCH')
        action('cutover');switched=True
        action('verify-after')
        after=application_hashes(a.node_url,date)
        if [r['payload_sha256'] for r in before]!=[r['payload_sha256'] for r in after]:
            raise RuntimeError('HTTP_MODEL_RESULTS_CHANGED')
        folder.joinpath('application-after.json').write_text(json.dumps(dict(date=date,checks=after)))
        completed=action('finalize');finalized=True
        result=dict(phase='PRODUCTION_MODEL100_COMPLETE',source_head=a.expected_head,source_rows_exact=completed['result']['target_rows_exact'],old_file_allocated_bytes=completed['result']['removed_allocated_bytes'],proposed_store_allocated_bytes=proposed,table_allocated_reduction_bytes=original-proposed,table_allocated_reduction_percent=(original-proposed)*100/original,application_payloads_equal=True,application_before=before,application_after=after,finalize=completed)
        folder.joinpath('complete.json').write_text(json.dumps(result,sort_keys=True));emit(result)
    except Exception:
        # Inspect a lost/failed cutover receipt before deciding how to undo it.
        # No blind retry and never roll back a finalized/deleted backup table.
        if not finalized:
            from mysql.connector.optionfiles import read_option_files
            import mysql.connector
            from tools.model100_storage_migrate import connection_options
            from tools.model100_storage_activate import RETAINED,SCHEMA
            from shared.storage_model100 import table_layout
            db=mysql.connector.connect(**connection_options(read_option_files(option_files=a.defaults_file,option_groups=['client'])),database=SCHEMA,autocommit=False)
            try:
                location=table_layout(db,TABLE);db.rollback()
                with db.cursor() as c:
                    c.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s',(SCHEMA,RETAINED));has_backup=c.fetchone()[0]==1
                db.rollback()
            finally:db.close()
            if location is not None and has_backup:action('rollback')
        raise
    finally:os.close(fd)


if __name__=='__main__':
    try:main()
    except Exception as exc:
        reason=str(exc) if type(exc) is RuntimeError and re.fullmatch('[A-Z0-9_]+',str(exc)) else 'PRIVATE_DIAGNOSTIC_REQUIRED'
        emit(dict(phase='ROLLOUT_STOPPED',error_type=type(exc).__name__,reason=reason));sys.exit(1)
