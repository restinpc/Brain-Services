"""Read only eight current contexts; test inside the existing isolated lab.

Source uses the already configured backup MySQL defaults-file, never reads or
prints its contents. All source SQL is bounded SELECT/SHOW. Private values stay
inside Brain-1; stdout and the saved evidence contain only aggregate checks.
"""
import json
from itertools import product
from pathlib import Path
import re
import subprocess
from tests.storage_model100_cutover_mysql_lab import connect,exact,DATADIR
from shared.model100_h1_features import canonical,clock
from shared.model100_feature_store import TABLE,SETS
from shared.storage_payloads import PayloadStore,encode
from shared.storage_model100_migration import create_shadow,copy_next
import brain_reader
from model100_core import Context,Encoder

SCHEMA='storage_prod_lab_model100_current_v1'
VERSION='model100-h1-v2full-native-20261201e'
AUTH='/var/tmp/brain-online-full-innodb-20261004T0608Z/client.cnf'


def source(sql):
    if sql.split()[0].upper() not in ('SELECT','SHOW'):raise ValueError('READ_ONLY_SOURCE')
    cmd=['mysql','--defaults-extra-file='+AUTH,'--database=brain','--batch','--raw',
         '--skip-column-names','--skip-reconnect','--connect-timeout=5',
         "--init-command=SET SESSION time_zone='+00:00', max_execution_time=1500",'-e',sql]
    p=subprocess.run(cmd,capture_output=True,timeout=20)
    if p.returncode:raise RuntimeError('BOUNDED_SOURCE_READ_FAILED:'+str(p.returncode))
    if len(p.stdout)>16*1024**2:raise ValueError('SOURCE_BYTE_CAP')
    return p.stdout.decode('utf-8').splitlines()


def rows(table,where):
    columns=[x for x in source(f"SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA='brain' AND TABLE_NAME='{table}' ORDER BY ORDINAL_POSITION")]
    if not columns or any(not re.fullmatch('[a-zA-Z0-9_]+',x) for x in columns):raise ValueError('UNEXPECTED_SOURCE_SCHEMA')
    fields=','.join("'"+x+"',`"+x+'`' for x in columns)
    return [json.loads(x) for x in source(f'SELECT JSON_OBJECT({fields}) FROM `{table}` '+where)]


def insert(db,table,records):
    with db.cursor() as c:
        c.execute('SELECT COLUMN_NAME,DATA_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s',(SCHEMA,table))
        types=dict(c.fetchall())
        for original in records:
            record=dict(original)
            for k,v in record.items():
                if v is not None and types[k]=='json':record[k]=canonical(v)
                elif v is not None and types[k] in ('datetime','timestamp'):record[k]=clock(v).replace(tzinfo=None)
            columns=list(record)
            c.execute('INSERT INTO `'+table+'` ('+','.join('`'+k+'`' for k in columns)+') VALUES ('+','.join(['%s']*len(columns))+')',tuple(record[k] for k in columns))


def main():
    assert source('SELECT @@hostname')[0]=='techno-kur-brain01.local','SOURCE_HOST_GUARD'
    registry=rows(SETS,f"WHERE dataset_version='{VERSION}' ORDER BY mode LIMIT 3")
    assert len(registry)==2
    current=[]
    for mode in ('RESEARCH','STRICT_ASOF'):
        batch=rows(TABLE,f"WHERE dataset_version='{VERSION}' AND mode='{mode}' ORDER BY cutoff_utc DESC LIMIT 4")
        assert len(batch)==4
        current.extend(batch)
    byte_count=sum(len(canonical(r).encode()) for r in current)
    assert byte_count<=16*1024**2
    db=connect()
    with db.cursor() as c:c.execute(f'CREATE DATABASE `{SCHEMA}`')
    db.database=SCHEMA
    with db.cursor() as c:
        c.execute("SET SESSION time_zone='+00:00'")
        for table in (SETS,TABLE):
            ddl='\n'.join(source(f'SHOW CREATE TABLE `{table}`')).split('\t',1)[1]
            ddl=ddl.replace(f'CREATE TABLE `{table}`',f'CREATE TABLE `{SCHEMA}`.`{table}`',1)
            ddl=ddl.replace('REFERENCES `brain`.','REFERENCES `'+SCHEMA+'`.')
            c.execute(ddl)
    insert(db,SETS,registry);insert(db,TABLE,current);db.commit()
    with db.cursor() as c:
        for ddl in PayloadStore(db,SCHEMA).ddl():c.execute(ddl)
    create_shadow(db,SCHEMA,'shadow');db.commit()
    result=copy_next(db,SCHEMA,TABLE,'shadow');assert result['rows']==8;db.commit()
    brain_reader._tls.conn=db;brain_reader._connect=lambda:db
    pairs=[]
    for variant in ('inline','factored'):
        if variant=='factored':
            with db.cursor() as c:c.execute(f'RENAME TABLE `{TABLE}` TO legacy_inline,shadow TO `{TABLE}`')
            db.commit()
        values=[brain_reader.get_context(r['cutoff_utc'],r['mode'],r['dataset_version']) for r in current]
        pairs.append(values)
    assert encode(exact(pairs[0]))==encode(exact(pairs[1]))
    success=errors=0
    for old,new in zip(*pairs):
        for profile,kind,var in product(('P'+str(i) for i in range(8)),range(5),(3,5,7)):
            results=[]
            for r in (old,new):
                c=Context(clock(r['cutoff_utc']),r['mode'],r['dataset_version'],r['schema_hash'],tuple(r['feature_values']),
                          tuple(r['missing_masks']),tuple(r['verified_schema']['feature_order']),r['rich_context'])
                try:results.append(('ok',Encoder(c).encode(profile,kind,var)))
                except Exception as e:results.append(('error',(type(e).__name__,str(e))))
            assert encode(exact(results[0]))==encode(exact(results[1]))
            if results[0][0]=='ok':success+=1
            else:errors+=1
    db.rollback()
    tables=['legacy_inline',TABLE,'brain_storage_payload','brain_storage_ref']
    with db.cursor() as c:
        c.execute('FLUSH TABLES '+','.join('`'+t+'`' for t in tables)+' FOR EXPORT')
        try:physical={t:(Path(DATADIR)/SCHEMA/(t+'.ibd')).stat().st_blocks*512 for t in tables}
        finally:c.execute('UNLOCK TABLES')
    db.close()
    report=dict(current_production_records=8,current_source_version=VERSION,source_read_only=True,
                source_payload_bytes=byte_count,actual_reader_all_values_types_float_bits_equal=True,
                encoder_success_pairs=success,identical_error_pairs=errors,settings_per_context=120,
                physical_allocated_bytes=physical,
                factored_total_bytes=sum(v for k,v in physical.items() if k!='legacy_inline'),
                production_database_changes=False,namespace=SCHEMA)
    Path('/home/brain-td08-lab/transfer/storage_prod_lab_model100_current_v1.json').write_text(json.dumps(report))
    print(json.dumps(report))


if __name__=='__main__':main()
