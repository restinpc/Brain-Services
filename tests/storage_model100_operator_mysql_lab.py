"""Exercise the exact operator switch, gap catchup and rollback on real rows."""
import json
import argparse
import re
import time
from pathlib import Path
from tests.storage_model100_cutover_mysql_lab import connect,SOURCE,TABLE,SETS
from shared.storage_payloads import PayloadStore,StorageConflict
from shared.storage_model100_migration import create_shadow,copy_next,fingerprint,records_equal
from shared.storage_model100_cutover import parity,catch_up,switch,rollback

SCHEMA='storage_prod_lab_model100_operator_v1'


def main():
    global SCHEMA
    p=argparse.ArgumentParser();p.add_argument('--schema',default=SCHEMA);a=p.parse_args()
    if not re.fullmatch('storage_prod_lab_model100_operator_v[0-9]+',a.schema):raise ValueError('ISOLATED_OPERATOR_SCHEMA_REQUIRED')
    SCHEMA=a.schema
    db=connect()
    with db.cursor() as c:c.execute(f'CREATE DATABASE `{SCHEMA}`')
    db.database=SCHEMA
    with db.cursor() as c:
        for table in (SETS,TABLE):
            c.execute(f'SHOW CREATE TABLE `{SOURCE}`.`{table}`');ddl=c.fetchone()[1]
            ddl=ddl.replace(f'CREATE TABLE `{table}`',f'CREATE TABLE `{SCHEMA}`.`{table}`',1).replace(f'`{SOURCE}`.',f'`{SCHEMA}`.')
            c.execute(ddl);c.execute(f'INSERT INTO `{table}` SELECT * FROM `{SOURCE}`.`{table}`')
        for ddl in PayloadStore(db,SCHEMA).ddl():c.execute(ddl)
    create_shadow(db,SCHEMA,'shadow');db.commit()
    after=None
    while True:
        r=copy_next(db,SCHEMA,TABLE,'shadow',after=after);db.commit()
        if not r['rows']:break
        after=r['after']
    with db.cursor() as c:
        c.execute('SELECT dataset_version,mode,cutoff_utc FROM shadow ORDER BY dataset_version,mode,cutoff_utc LIMIT 1');key=c.fetchone()
        c.execute('DELETE FROM shadow WHERE dataset_version=%s AND mode=%s AND cutoff_utc=%s',key)
    db.commit()
    try:parity(db,SCHEMA,TABLE,'shadow');raise AssertionError('MISSING_KEY_ACCEPTED')
    except StorageConflict:db.rollback()
    assert catch_up(db,SCHEMA,TABLE,'shadow')==1
    assert parity(db,SCHEMA,TABLE,'shadow')['source_rows_exact']==144
    assert switch(db,SCHEMA,TABLE,'shadow','inline_backup')['target_rows_exact']==144
    with db.cursor() as c:
        c.execute('DELETE FROM inline_backup WHERE dataset_version=%s AND mode=%s AND cutoff_utc=%s',key)
    db.commit()
    assert rollback(db,SCHEMA,TABLE,'inline_backup','factor_rejected')['new_rows_restored']==1
    with db.cursor(dictionary=True) as c:
        c.execute(f'SELECT * FROM `{SOURCE}`.`{TABLE}` ORDER BY dataset_version,mode,cutoff_utc');original=c.fetchall()
        c.execute(f'SELECT * FROM `{TABLE}` ORDER BY dataset_version,mode,cutoff_utc');restored=c.fetchall()
    assert [fingerprint(r) for r in original]==[fingerprint(r) for r in restored]
    old_t=time.process_time()
    for a,b in zip(original,restored):assert fingerprint(a)==fingerprint(b)
    old_cpu=time.process_time()-old_t;new_t=time.process_time()
    for a,b in zip(original,restored):assert records_equal(a,b)
    new_cpu=time.process_time()-new_t
    db.rollback();db.close()
    result=dict(real_rows=144,missing_key_rejected=True,late_key_catchup=1,atomic_switch=True,rollback_new_row_restored=1,all_original_values_exact=True,old_parity_cpu_seconds=old_cpu,new_parity_cpu_seconds=new_cpu)
    Path('/home/brain-td08-lab/transfer/'+SCHEMA+'.json').write_text(json.dumps(result))
    print(json.dumps(result))


if __name__=='__main__':main()
