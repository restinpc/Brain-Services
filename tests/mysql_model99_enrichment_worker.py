"""Full Model99 SQL enrichment on the exact owned offline MySQL, synthetic rows."""
import ast
import asyncio
import hashlib
import json
import os
from pathlib import Path
import sys
import threading
from datetime import datetime, timedelta
from unittest.mock import patch

import pymysql
import aiomysql.cursors
from sqlalchemy import text
from sqlalchemy.engine import URL
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine

from test_model89_enrichment_eventloop import binary, rebuild
from test_model99_enrichment_eventloop import corpus, model, ROOT

SOCKET = '/tmp/brain-double-20261211/mysql/mysql-v2.sock'
UUID = '47ab8db2-f599-11f1-9d40-b083fe2f5e41'
DATADIR = '/tmp/brain-double-20261211/mysql/data-v2/'


async def probe_stage_batch(ns, engine):
    values = [-100.00000000000001, 1e308, -1e308, -0.0, 5e-324]
    rows = [dict(date_dt=datetime(2026, 1, 1)+timedelta(seconds=i),
                 event_type=('quote_\'\\_雪_'+str(i)).ljust(96, '雪'),
                 value=values[i % len(values)], pct_change=values[-1-i % len(values)],
                 source_time=datetime(2025, 1, 1), event_count=i+1)
            for i in range(500)]
    original_execute = aiomysql.cursors.Cursor.execute
    packets = []
    async def audited(cursor, query, *args, **kwargs):
        raw = query.encode() if isinstance(query, str) else bytes(query)
        if raw.startswith(b'INSERT INTO `probe_stage`'):
            packets.append(len(raw))
        return await original_execute(cursor, query, *args, **kwargs)
    async with engine.connect() as conn:
        await conn.exec_driver_sql('CREATE TEMPORARY TABLE probe_stage LIKE enriched99')
        await conn.commit()
        try:
            with patch.object(aiomysql.cursors.Cursor, 'execute', audited):
                async with conn.begin():
                    await ns['_model99_insert_stage_batch'](conn, 'probe_stage', rows, 1000)
            # One driver INSERT call preserves the whole-batch warning check.
            assert len(packets) == 1 and packets[0] < aiomysql.cursors.Cursor.max_stmt_length
            saved = (await conn.execute(text('SELECT * FROM probe_stage ORDER BY id'))).all()
            await conn.commit()
            digest = hashlib.sha256(json.dumps(binary([list(r) for r in saved]),
                separators=(',', ':')).encode()).hexdigest()
            bad = [dict(r, date_dt=datetime(2026, 2, 1)+timedelta(seconds=i))
                   for i, r in enumerate(rows)]
            bad[250]['date_dt'] = None
            rejected = False
            try:
                async with conn.begin():
                    await ns['_model99_insert_stage_batch'](conn, 'probe_stage', bad, 2000)
            except IntegrityError as error:
                assert error.orig.args[0] == 1048
                rejected = True
            assert rejected, 'invalid batch was accepted'
            stable = (await conn.execute(text('SELECT * FROM probe_stage ORDER BY id'))).all()
            assert binary([list(r) for r in stable]) == binary([list(r) for r in saved])
            await conn.commit()
            return dict(rows=500, sha256=digest, driver_insert_execute_calls=len(packets),
                        driver_query_input_bytes=packets[0], invalid_batch_rollback=True)
        finally:
            if conn.in_transaction(): await conn.rollback()
            await conn.exec_driver_sql('DROP TEMPORARY TABLE probe_stage')


def load_real(candidate, db):
    ns = model(candidate)
    path = ROOT/'99/model.py' if candidate else ROOT/'tests/fixtures/model99/model-fc312d5.py'
    tree = ast.parse(path.read_text(encoding='utf-8-sig'))
    methods = [n for n in tree.body if isinstance(n, ast.AsyncFunctionDef)
               and n.name.startswith('_model99_')]
    exec(compile(ast.Module(body=methods, type_ignores=[]), str(path), 'exec'), ns)
    ns['get_service_config'] = lambda: {
        'dataset': {'parser_table': 'source99', 'enriched_table': 'enriched99', 'source_engine': 'vlad'},
        'model': {'availability_mode': 'event_time'},
    }
    return ns


async def exercise(db, candidate):
    engine = create_async_engine(URL.create('mysql+aiomysql', username='root',
        database=db, query={'unix_socket': SOCKET, 'charset': 'utf8mb4'}), pool_size=3, max_overflow=0)
    ns = load_real(candidate, db)
    try:
        async with engine.begin() as conn:
            await conn.execute(text('''CREATE TABLE source99 (
                id BIGINT PRIMARY KEY AUTO_INCREMENT, usgs_id VARCHAR(64),
                event_time DATETIME, magnitude DOUBLE, latitude DOUBLE,
                longitude DOUBLE, depth_km DOUBLE, event_type VARCHAR(32),
                status VARCHAR(32), loaded_at DATETIME) ENGINE=InnoDB'''))
            source = corpus(240)
            columns = list(source[0])
            await conn.execute(text('INSERT INTO source99 ('+','.join(columns)+') VALUES ('+
                ','.join(':'+c for c in columns)+')'), source)
        first = await ns['enrich_dataset'](engine, engine)
        async with engine.connect() as conn:
            rows = (await conn.execute(text('SELECT * FROM enriched99 ORDER BY id'))).all()
        digest = hashlib.sha256(json.dumps(binary([list(r) for r in rows]),
            separators=(',', ':')).encode()).hexdigest()
        second = await ns['enrich_dataset'](engine, engine)
        assert second['updated'] == second['inserted'] == second['deleted'] == 0
        async with engine.connect() as conn:
            after = (await conn.execute(text('SELECT * FROM enriched99 ORDER BY id'))).all()
        assert binary([list(r) for r in rows]) == binary([list(r) for r in after])
        batch_proof = await probe_stage_batch(ns, engine)
        if candidate:
            entered, release = threading.Event(), threading.Event()
            original = ns['build_enriched_rows']
            def blocked(*args, **kwargs):
                entered.set()
                assert release.wait(5), 'worker drain expired'
                return original(*args, **kwargs)
            ns['build_enriched_rows'] = blocked
            fn = rebuild(ns, engine)
            scope = fn.__globals__; scope['text'] = text
            scope['s'].ENRICHED_TABLE = db+'.enriched99'
            lock_name = 'brain:dataset-pipeline:'+hashlib.sha256((db+'.enriched99').encode()).hexdigest()[:40]
            task = asyncio.create_task(fn())
            try:
                for _ in range(500):
                    if entered.is_set(): break
                    await asyncio.sleep(.005)
                assert entered.is_set()
                task.cancel(); await asyncio.sleep(.02); task.cancel(); await asyncio.sleep(.02)
                assert not task.done()
                async with engine.connect() as conn:
                    assert (await conn.execute(text('SELECT IS_USED_LOCK(:k)'), {'k': lock_name})).scalar_one() is not None
            finally:
                release.set(); await asyncio.gather(task, return_exceptions=True)
            assert task.cancelled()
            async with engine.connect() as conn:
                assert (await conn.execute(text('SELECT IS_USED_LOCK(:k)'), {'k': lock_name})).scalar_one() is None
                stable = (await conn.execute(text('SELECT * FROM enriched99 ORDER BY id'))).all()
                assert binary([list(r) for r in stable]) == binary([list(r) for r in rows])
            assert engine.sync_engine.pool.checkedout() == 0
        return dict(candidate=candidate, rows=len(rows), sha256=digest, first=first,
                    repeat_noop=True, cancel_actual_mysql_lease=candidate,
                    batch_proof=batch_proof)
    finally:
        await engine.dispose()


def main():
    if os.getenv('BRAIN_FLOAT_TEST_SOCKET') != SOCKET:
        raise RuntimeError('EXPLICIT_OWN_OFFLINE_SOCKET_REQUIRED')
    c = pymysql.connect(user='root', unix_socket=SOCKET, autocommit=True)
    names = ['m99_worker_20261216_'+str(os.getpid())+'_'+str(i) for i in range(2)]
    created = []
    try:
        with c.cursor() as q:
            q.execute('SELECT @@server_uuid,@@skip_networking,@@log_bin,@@datadir')
            assert q.fetchone() == (UUID, 1, 0, DATADIR), 'ISOLATION_IDENTITY_MISMATCH'
            for name in names:
                q.execute('SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name=%s', (name,))
                assert q.fetchone()[0] == 0
            for name in names:
                q.execute('CREATE DATABASE `'+name+'`')
                created.append(name)
        rows = [asyncio.run(exercise(name, bool(i))) for i, name in enumerate(names)]
        assert rows[0]['sha256'] == rows[1]['sha256']
        assert rows[0]['batch_proof']['sha256'] == rows[1]['batch_proof']['sha256']
        print(json.dumps(dict(stage='PASS', cases=rows, production_db_connections=0)), flush=True)
    finally:
        if created:
            with c.cursor() as q:
                q.execute('SELECT @@server_uuid,@@skip_networking,@@log_bin,@@datadir')
                assert q.fetchone() == (UUID, 1, 0, DATADIR), 'CLEANUP_IDENTITY_MISMATCH'
                for name in created:
                    assert name.startswith('m99_worker_20261216_'+str(os.getpid())+'_')
                    q.execute('DROP DATABASE `'+name+'`')
        c.close()


if __name__ == '__main__':
    main()
