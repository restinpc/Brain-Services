"""Explicit isolated cutover test. Uses only the previously accepted 144 rows.

No production connection, environment file, service startup or raw payload output.
Run once with a new --schema storage_prod_lab_* on the guarded lab socket.
"""
import argparse
import asyncio
from collections import Counter
from contextlib import aclosing
import importlib
from itertools import product
import json
from pathlib import Path
import re
import statistics
import sys
import time

import mysql.connector
from sqlalchemy import URL
from sqlalchemy.ext.asyncio import create_async_engine
from shared.model100_feature_store import TABLE,SETS,decode_row,parsed
from shared.model100_h1_features import digest,clock
from shared.model100_rich_context import GROUPS
from shared import model100_rich_store as store
from shared.storage_model100 import FORMAT,import_records,export_records,table_layout
from shared.storage_payloads import PayloadStore,encode
from shared.storage_model100_migration import create_shadow,copy_next,missing_keys,fingerprint

SOCKET='/home/brain-td08-lab/mysql.sock'
DATADIR='/home/brain-td08-lab/data-v2/'
SOURCE='storage_impl_20261215_model100_api_v2'


def exact(value):
    # JSON object member order has no contract; list order and scalar types,
    # including every float bit, do. MySQL JSON and canonical JSON order their
    # object members differently. Do not compare their serialization order.
    if isinstance(value,dict):return {k:exact(value[k]) for k in sorted(value)}
    if isinstance(value,list):return [exact(v) for v in value]
    if isinstance(value,tuple):return tuple(exact(v) for v in value)
    return value


def connect(schema=None):
    db=mysql.connector.connect(unix_socket=SOCKET,user='root',autocommit=False,database=schema)
    with db.cursor() as c:
        c.execute('SELECT @@datadir,@@skip_networking,@@log_bin')
        assert c.fetchone()==(DATADIR,1,0),'ISOLATION_GUARD'
    db.rollback();return db


async def main():
    p=argparse.ArgumentParser();p.add_argument('--schema',required=True);args=p.parse_args()
    schema=args.schema
    assert re.fullmatch('storage_prod_lab_[a-z0-9_]{1,40}',schema),'LAB_NAMESPACE_REQUIRED'
    db=connect()
    with db.cursor() as c:c.execute(f'CREATE DATABASE `{schema}`')
    db.database=schema
    with db.cursor() as c:
        for table in (SETS,TABLE):
            c.execute(f'SHOW CREATE TABLE `{SOURCE}`.`{table}`');ddl=c.fetchone()[1]
            ddl=ddl.replace(f'CREATE TABLE `{table}`',f'CREATE TABLE `{schema}`.`{table}`',1)
            ddl=ddl.replace(f'`{SOURCE}`.',f'`{schema}`.')
            c.execute(ddl)
        c.execute(f'INSERT INTO `{SETS}` SELECT * FROM `{SOURCE}`.`{SETS}`')
        c.execute(f'INSERT INTO `{TABLE}` SELECT * FROM `{SOURCE}`.`{TABLE}`')
        for ddl in PayloadStore(db,schema).ddl():c.execute(ddl)
    create_shadow(db,schema,'shadow')
    db.commit()
    with db.cursor(dictionary=True) as c:
        c.execute(f'SELECT * FROM `{TABLE}` ORDER BY dataset_version,mode,cutoff_utc');records=c.fetchall()
    assert len(records)==144
    after=None;copied=0
    while True:
        result=copy_next(db,schema,TABLE,'shadow',after=after);db.commit()
        if not result['rows']:break
        copied+=result['rows'];after=result['after']
    assert copied==144 and not missing_keys(db,schema,TABLE,'shadow')
    db.rollback()
    assert table_layout(db,TABLE) is None;db.rollback()
    assert table_layout(db,'shadow')==(schema,'shadow');db.rollback()
    # A reader transaction must prevent a concurrent format switch.
    with db.cursor() as c:c.execute(f'SELECT 1 FROM `{TABLE}` LIMIT 0');c.fetchall()
    other=connect(schema);blocked=False
    try:
        with other.cursor() as c:
            c.execute('SET SESSION lock_wait_timeout=1')
            try:c.execute(f'RENAME TABLE `{TABLE}` TO legacy_inline,shadow TO `{TABLE}`')
            except mysql.connector.Error as error:
                assert error.errno==1205;blocked=True
    finally:other.close();db.rollback()
    assert blocked
    # Exercise the actual production Model101 reader, not an injected provider.
    reader=importlib.import_module('brain_reader');reader._tls.conn=db
    reader._connect=lambda:db
    before={};times={};schemas={}
    with db.cursor(dictionary=True) as c:
        c.execute(f'SELECT dataset_version,mode,schema_json FROM `{SETS}`')
        schemas={(r['dataset_version'],r['mode']):parsed(r['schema_json']) for r in c.fetchall()}
    db.rollback()
    for variant in ('inline','factored'):
        if variant=='factored':
            with db.cursor() as c:c.execute(f'RENAME TABLE `{TABLE}` TO legacy_inline,shadow TO `{TABLE}`')
            db.commit()
        reader_seconds=0.
        for row in records:
            identity=(row['dataset_version'],row['mode'],row['cutoff_utc'])
            started=time.perf_counter()
            actual=reader.get_context(identity[2],identity[1],identity[0])
            reader_seconds+=time.perf_counter()-started
            if variant=='inline':before[identity]=actual
            else:assert encode(exact(actual))==encode(exact(before[identity])),'ACTUAL_READER_PARITY'
        times[variant]=reader_seconds*1000
    from model100_core import Context,Encoder
    successes=errors=0
    for row_index,row in enumerate(records):
        identity=(row['dataset_version'],row['mode'],row['cutoff_utc'])
        pair=[before[identity],reader.get_context(identity[2],identity[1],identity[0])]
        profiles=tuple('P'+str(i) for i in range(8))
        settings=product(profiles,range(5),(3,5,7)) if row_index%24 in (0,23) else ((p,4,3) for p in profiles)
        for profile,kind,var in settings:
            results=[]
            for response in pair:
                context=Context(clock(response['cutoff_utc']),response['mode'],response['dataset_version'],response['schema_hash'],
                                tuple(response['feature_values']),tuple(response['missing_masks']),
                                tuple(response['verified_schema']['feature_order']),response['rich_context'])
                try:results.append(('ok',Encoder(context).encode(profile,kind,var)))
                except Exception as error:results.append(('error',(type(error).__name__,str(error))))
            assert encode(exact(results[0]))==encode(exact(results[1])),'MODEL101_ENCODER_PARITY'
            if results[0][0]=='ok':successes+=1
            else:errors+=1
    # Reconstruct every original column, including formed_at and JSON hashes.
    for offset in range(0,len(records),16):
        batch=records[offset:offset+16]
        actual=export_records(db,[(r['dataset_version'],r['mode'],r['cutoff_utc']) for r in batch],schema,TABLE)
        for old,new in zip(batch,actual):
            assert set(old)==set(new)
            for col in old:
                if col in ('rich_context','feature_values','missing_masks','provenance'):
                    assert encode(exact(parsed(old[col])))==encode(exact(parsed(new[col]))),col
                else:assert encode(old[col])==encode(new[col]),col
    db.rollback()
    # The real native writer selects the new layout without an environment switch.
    with db.cursor() as c:
        c.execute(f'CREATE TABLE writer_probe LIKE `{TABLE}`')
    sample=records[:2];s=schemas[sample[0]['dataset_version'],sample[0]['mode']]
    inputs=[(decode_row(r,s),parsed(r['rich_context'])) for r in sample]
    original=store.TABLE;store.TABLE='writer_probe'
    try:
        assert store.insert_contexts(db,inputs,s,sample[0]['dataset_version'])==dict(inserted=2,unchanged=0)
        assert store.insert_contexts(db,inputs,s,sample[0]['dataset_version'])==dict(inserted=0,unchanged=2)
    finally:store.TABLE=original
    # pool_size=1 proves the auto-reader does not acquire a second connection.
    engine=create_async_engine(URL.create('mysql+aiomysql',username='root',database=schema,query={'unix_socket':SOCKET}),pool_size=1,max_overflow=0,pool_timeout=2)
    cases=outputs=0
    for identity,s in schemas.items():
        rows=[r for r in records if (r['dataset_version'],r['mode'])==identity]
        if not rows:continue
        for groups in (GROUPS,('news','macro'),('price',),()):
            for numeric in (True,False):
                out=[r async for r in store.get_context_range(engine,rows[0]['cutoff_utc'],rows[-1]['cutoff_utc'],identity[1],identity[0],groups,numeric)]
                old=store.TABLE;store.TABLE='legacy_inline'
                try:expected=[r async for r in store.get_context_range(engine,rows[0]['cutoff_utc'],rows[-1]['cutoff_utc'],identity[1],identity[0],groups,numeric)]
                finally:store.TABLE=old
                assert encode(exact(out))==encode(exact(expected)),'AUTO_API_PARITY';cases+=1;outputs+=len(out)
    row=records[-1]
    async with aclosing(store.get_context_range(engine,row['cutoff_utc'],row['cutoff_utc'],row['mode'],row['dataset_version'])) as stream:
        await anext(stream)
    assert engine.pool.checkedout()==0,'CONNECTION_LEAK'
    await engine.dispose();db.rollback()
    # Reverse the complete live format into a separate inline table; preserve
    # every column and catch up keys independently of the forward scan cursor.
    with db.cursor() as c:c.execute('CREATE TABLE rollback_probe LIKE legacy_inline')
    after=None;reversed_rows=0
    while True:
        result=copy_next(db,schema,TABLE,'rollback_probe',after=after,reverse=True);db.commit()
        if not result['rows']:break
        reversed_rows+=result['rows'];after=result['after']
    assert reversed_rows==144 and not missing_keys(db,schema,TABLE,'rollback_probe')
    with db.cursor(dictionary=True) as c:
        c.execute('SELECT * FROM rollback_probe ORDER BY dataset_version,mode,cutoff_utc');reversed_records=c.fetchall()
    assert [fingerprint(r) for r in records]==[fingerprint(r) for r in reversed_records]
    db.rollback()
    with db.cursor() as c:c.execute(f'RENAME TABLE `{TABLE}` TO factored_retained,rollback_probe TO `{TABLE}`')
    db.commit()
    for row in records:
        identity=(row['dataset_version'],row['mode'],row['cutoff_utc'])
        value=reader.get_context(identity[2],identity[1],identity[0])
        assert encode(exact(value))==encode(exact(before[identity])),'ACTUAL_READER_AFTER_ROLLBACK'
    db.rollback();db.close()

    result=dict(records=144,actual_model101_reader_pairs=144,original_column_values_types_hashes_preserved=True,
                metadata_lock_prevents_mixed_layout=blocked,native_auto_writer_insert_and_replay=True,
                auto_api_cases=cases,api_outputs=outputs,pool_size_one_and_early_close=True,
                bounded_migration_rows=copied,reverse_migration_rows=reversed_rows,actual_reader_after_reverse=True,
                model101_bitwise_success_pairs=successes,identical_model101_error_pairs=errors,
                reader_total_ms=times,production_changes=False,namespace=schema)
    path=Path('/home/brain-td08-lab/transfer')/(schema+'.json');path.write_text(json.dumps(result));print(json.dumps(result))


if __name__=='__main__':asyncio.run(main())
