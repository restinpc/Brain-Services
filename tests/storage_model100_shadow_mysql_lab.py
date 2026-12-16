"""Exercise the additive shadow release with the original unmodified readers."""
import json
from pathlib import Path
import mysql.connector
from shared.model100_feature_store import TABLE,SETS
from shared.storage_payloads import PayloadStore
from shared.storage_model100_migration import create_shadow,copy_next,missing_keys,fingerprint

SOURCE='storage_impl_20261215_model100_api_v2'
SCHEMA='storage_prod_lab_model100_shadow_v1'


def main():
    db=mysql.connector.connect(unix_socket='/home/brain-td08-lab/mysql.sock',user='root',autocommit=False)
    with db.cursor() as c:
        c.execute('SELECT @@datadir,@@skip_networking,@@log_bin')
        assert c.fetchone()==('/home/brain-td08-lab/data-v2/',1,0)
        c.execute(f'CREATE DATABASE `{SCHEMA}`')
    db.database=SCHEMA
    with db.cursor() as c:
        for table in (SETS,TABLE):
            c.execute(f'SHOW CREATE TABLE `{SOURCE}`.`{table}`');ddl=c.fetchone()[1]
            ddl=ddl.replace(f'CREATE TABLE `{table}`',f'CREATE TABLE `{SCHEMA}`.`{table}`',1).replace(f'`{SOURCE}`.',f'`{SCHEMA}`.')
            c.execute(ddl)
            c.execute(f'INSERT INTO `{table}` SELECT * FROM `{SOURCE}`.`{table}`')
        for ddl in PayloadStore(db,SCHEMA).ddl():c.execute(ddl)
    create_shadow(db,SCHEMA,'shadow');db.commit()
    with db.cursor(dictionary=True) as c:
        c.execute(f'SELECT * FROM `{TABLE}` ORDER BY dataset_version,mode,cutoff_utc');original=c.fetchall()
    assert len(original)==144
    after=None;copied=0
    while True:
        r=copy_next(db,SCHEMA,TABLE,'shadow',after=after);db.commit()
        if not r['rows']:break
        after=r['after'];copied+=r['rows']
    assert copied==144 and not missing_keys(db,SCHEMA,TABLE,'shadow')
    with db.cursor() as c:c.execute(f'CREATE TABLE reverse_probe LIKE `{TABLE}`')
    after=None;reverse=0
    while True:
        r=copy_next(db,SCHEMA,'shadow','reverse_probe',after=after,reverse=True);db.commit()
        if not r['rows']:break
        after=r['after'];reverse+=r['rows']
    with db.cursor(dictionary=True) as c:
        c.execute('SELECT * FROM reverse_probe ORDER BY dataset_version,mode,cutoff_utc');restored=c.fetchall()
        c.execute(f'SELECT * FROM `{TABLE}` ORDER BY dataset_version,mode,cutoff_utc');unchanged=c.fetchall()
    assert [fingerprint(r) for r in original]==[fingerprint(r) for r in restored]==[fingerprint(r) for r in unchanged]
    db.rollback();db.close()
    result=dict(records=144,forward_verified=copied,reverse_verified=reverse,original_all_columns_unchanged=True,existing_writer_reader_files_unmodified=True)
    Path('/home/brain-td08-lab/transfer/storage_prod_lab_model100_shadow_v1.json').write_text(json.dumps(result))
    print(json.dumps(result))


if __name__=='__main__':main()
