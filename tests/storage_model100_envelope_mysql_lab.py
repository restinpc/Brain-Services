"""Bounded real mixed-format fixture, kept inside Brain-1's isolated instance."""
import argparse
import asyncio
from contextlib import aclosing
from itertools import product
import json
from pathlib import Path
import re
import sys

import mysql.connector
from mysql.connector.optionfiles import read_option_files
from sqlalchemy import URL
from sqlalchemy.ext.asyncio import create_async_engine

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'101'),str(ROOT/'shared')]
from tools.model100_storage_migrate import connection_options
from shared.model100_feature_store import TABLE,SETS,parsed
from shared.model100_h1_features import canonical,clock
from shared.storage_payloads import PayloadStore,encode
from shared.storage_model100_migration import create_shadow,copy_next,upgrade_legacy_column,records_equal
from shared.storage_model100 import export_records
from shared.model100_rich_store import get_context_range
from shared.model100_rich_context import GROUPS
import brain_reader
from model100_core import Context,Encoder
from tests.storage_model100_cutover_mysql_lab import exact

SOCKET='/home/brain-td08-lab/mysql.sock'
DATADIR='/home/brain-td08-lab/data-v2/'
VERSION='model100-h1-v2full-20261109b'
MODE='RESEARCH'


def lab(schema=None):
    db=mysql.connector.connect(unix_socket=SOCKET,user='root',database=schema,autocommit=False)
    with db.cursor() as c:
        c.execute('SELECT @@datadir,@@skip_networking,@@log_bin')
        assert c.fetchone()==(DATADIR,1,0),'ISOLATION_GUARD'
    db.rollback();return db


def insert(db,table,records):
    with db.cursor() as c:
        for r in records:
            fields=list(r)
            c.execute('INSERT INTO `'+table+'` ('+','.join('`'+f+'`' for f in fields)+') VALUES ('+
                      ','.join(['%s']*len(fields))+')',tuple(r[f] for f in fields))


def outcome(call):
    try:return ('ok',call())
    except Exception as error:return ('error',type(error).__name__,str(error))


async def main():
    p=argparse.ArgumentParser();p.add_argument('--schema',required=True);a=p.parse_args()
    assert re.fullmatch('storage_prod_lab_model100_envelope_v[0-9]+',a.schema),'OWNED_NAMESPACE'
    options=connection_options(read_option_files(option_files='/var/tmp/brain-online-full-innodb-20261004T0608Z/client.cnf',option_groups=['client']))
    source=mysql.connector.connect(**options,database='brain',autocommit=False,connection_timeout=10)
    with source.cursor() as c:
        c.execute('SELECT @@hostname,@@log_bin')
        assert c.fetchone()==('techno-kur-brain01.local',1),'SOURCE_GUARD'
    source.rollback();source.start_transaction(readonly=True)
    ddls={};registry=[];records=[]
    with source.cursor(dictionary=True) as c:
        c.execute(f'SELECT * FROM `{SETS}` WHERE dataset_version=%s AND mode=%s',(VERSION,MODE));registry=c.fetchall()
        c.execute(f'SELECT cutoff_utc FROM `{TABLE}` FORCE INDEX(PRIMARY) '
                  'WHERE dataset_version=%s AND mode=%s AND cutoff_utc>=%s ORDER BY cutoff_utc LIMIT 16',
                  (VERSION,MODE,'2026-11-11 11:00:00'))
        keys=[r['cutoff_utc'] for r in c.fetchall()]
        assert len(keys)==16
        for key in keys:
            c.execute(f'SELECT * FROM `{TABLE}` WHERE dataset_version=%s AND mode=%s AND cutoff_utc=%s',(VERSION,MODE,key))
            records.append(c.fetchone())
    with source.cursor() as c:
        for table in (SETS,TABLE):
            c.execute('SHOW CREATE TABLE `'+table+'`');ddls[table]=c.fetchone()[1]
    source.rollback();source.close()
    assert sum(len(canonical(r['rich_context']).encode()) for r in records)<=16*1024**2,'FIXTURE_BYTE_LIMIT'
    legacy=sum('_brain_storage_codec' in parsed(r['rich_context']) for r in records)
    assert 0<legacy<len(records),'MIXED_REAL_FORMATS_REQUIRED'
    db=lab()
    with db.cursor() as c:c.execute('CREATE DATABASE `'+a.schema+'`')
    db.database=a.schema
    with db.cursor() as c:
        for table in (SETS,TABLE):
            c.execute(ddls[table].replace('CREATE TABLE `'+table+'`',f'CREATE TABLE `{a.schema}`.`{table}`',1)
                      .replace('REFERENCES `brain`.',f'REFERENCES `{a.schema}`.'))
    insert(db,SETS,registry);insert(db,TABLE,records);db.commit()
    with db.cursor() as c:
        for ddl in PayloadStore(db,a.schema).ddl():c.execute(ddl)
    create_shadow(db,a.schema,'shadow');db.commit()
    # Upgrade exactly the pre-existing production shadow layout, without a rebuild.
    with db.cursor() as c:c.execute('ALTER TABLE shadow DROP COLUMN rich_context, ALGORITHM=INSTANT')
    assert upgrade_legacy_column(db,a.schema,'shadow')==dict(added_legacy_envelope_column=True)
    db.commit()
    assert upgrade_legacy_column(db,a.schema,'shadow')==dict(added_legacy_envelope_column=False)
    db.rollback()
    result=copy_next(db,a.schema,TABLE,'shadow');assert result['rows']==16;db.commit()
    restored=export_records(db,[(r['dataset_version'],r['mode'],r['cutoff_utc']) for r in records],a.schema,'shadow',rich_as_object=True)
    assert all(records_equal(x,y) for x,y in zip(records,restored)),'EVERY_COLUMN_EXACT'
    db.rollback()
    brain_reader._tls.conn=None;brain_reader._connect=lambda:lab(a.schema)
    engine=create_async_engine(URL.create('mysql+aiomysql',username='root',database=a.schema,query={'unix_socket':SOCKET}),pool_size=1,max_overflow=0)
    native=[];api=[]
    for variant in ('inline','factored'):
        if variant=='factored':
            with db.cursor() as c:c.execute(f'RENAME TABLE `{TABLE}` TO inline_backup,shadow TO `{TABLE}`')
            db.commit()
        brain_reader.schema.cache_clear()
        native.append([outcome(lambda r=r:brain_reader.get_context(r['cutoff_utc'],r['mode'],r['dataset_version'])) for r in records])
        cases=[]
        for record in (records[0],records[-1]):
            for groups in ((),GROUPS,(GROUPS[0],)):
                try:
                    result=[]
                    async with aclosing(get_context_range(engine,record['cutoff_utc'],record['cutoff_utc'],MODE,VERSION,groups,True)) as stream:
                        async for row in stream:result.append(row)
                    cases.append(('ok',result))
                except Exception as error:cases.append(('error',type(error).__name__,str(error)))
        api.append(cases)
    await engine.dispose()
    if brain_reader._tls.conn is not None:brain_reader._tls.conn.close();brain_reader._tls.conn=None
    assert encode(exact(native[0]))==encode(exact(native[1])),'ACTUAL_NATIVE_READER_PARITY'
    assert encode(exact(api[0]))==encode(exact(api[1])),'ACTUAL_NUMERIC_FULL_PARTIAL_API_PARITY'
    success=errors=reader_errors=0
    for left,right in zip(*native):
        if left[0]=='error':reader_errors+=1;continue
        for profile,kind,var in product(('P'+str(i) for i in range(8)),range(5),(3,5,7)):
            outcomes=[]
            for item in (left[1],right[1]):
                context=Context(clock(item['cutoff_utc']),item['mode'],item['dataset_version'],item['schema_hash'],
                                tuple(item['feature_values']),tuple(item['missing_masks']),tuple(item['verified_schema']['feature_order']),item['rich_context'])
                outcomes.append(outcome(lambda:Encoder(context).encode(profile,kind,var)))
            assert encode(exact(outcomes[0]))==encode(exact(outcomes[1])),'MODEL101_ENCODER_BITWISE_PARITY'
            if outcomes[0][0]=='ok':success+=1
            else:errors+=1
    db.close()
    report=dict(state='PASS',real_records=16,preexisting_gzip_envelopes=legacy,all_original_columns_values_hashes_preserved=True,
                existing_encoded_payloads_not_recompressed=True,actual_native_reader_parity=True,
                identical_preexisting_reader_errors=reader_errors,encoder_success_pairs=success,identical_encoder_errors=errors,
                actual_api_cases=len(api[0]),numeric_full_partial_api_parity=True,instant_shadow_upgrade_and_replay=True,
                production_database_changes=False)
    Path('/home/brain-td08-lab/transfer/'+a.schema+'.json').write_text(json.dumps(report))
    print(json.dumps(report),flush=True)


if __name__=='__main__':asyncio.run(main())
