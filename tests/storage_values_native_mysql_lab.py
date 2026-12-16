"""Native cache/Framework SQL contract on bounded real, already isolated rows.

No production connection, environment file, HTTP transport or service startup.
Only aggregate hashes/sizes/timing leave the guarded laboratory.
From a worktree set BRAIN_SERVER_STORAGE_LIB to Brain-Server/runtime/python;
the packaged laboratory bundle uses its server/runtime/python directory.
"""
import argparse
import ast
import asyncio
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import statistics
import sys
import time
import types
from unittest.mock import patch

import mysql.connector
from sqlalchemy import URL, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'shared'))
sys.path.insert(0, os.environ.get('BRAIN_SERVER_STORAGE_LIB', str(ROOT / 'server/runtime/python')))
# The actual response functions, with no common.py configuration/startup side effects.
tree = ast.parse((ROOT / 'shared/common.py').read_text())
functions = [n for n in tree.body if isinstance(n, ast.FunctionDef)
             and n.name in ('ok_response', 'err_response')]
common = types.ModuleType('common')
exec(compile(ast.Module(body=functions, type_ignores=[]), '<actual-response-functions>', 'exec'), common.__dict__)
sys.modules['common'] = common

import cache_helper as ch
from db_runtime import connection_scope
from storage_values_native import insert_rows, delete_rows, layout
from values_storage_migration import prepare, copy_next, COLUMNS
from storage_payloads import encode

SOCKET = '/home/brain-td08-lab/mysql.sock'
DATADIR = '/home/brain-td08-lab/data-v2/'
PRIOR = 'storage_architecture_20261215_v1'


def connect(schema=None):
    db = mysql.connector.connect(unix_socket=SOCKET, user='root', database=schema, autocommit=False)
    with db.cursor() as c:
        c.execute('SELECT @@datadir,@@skip_networking,@@log_bin')
        if c.fetchone() != (DATADIR, 1, 0):
            raise RuntimeError('ISOLATED_VALUES_LAB_GUARD')
        c.execute('SET SESSION lock_wait_timeout=2')
    db.rollback()
    return db


def physical(db, schema, tables):
    db.commit()
    sizes = {}
    with db.cursor() as c:
        for table in tables:
            c.execute(f'FLUSH TABLES `{table}`')  # Owned new laboratory tables only.
            p = Path(DATADIR) / schema / (table + '.ibd')
            st = p.stat()
            sizes[table] = dict(allocated_bytes=st.st_blocks * 512, file_bytes=st.st_size)
    return sizes


async def endpoint(engine, table, real):
    kwargs = dict(engine_vlad=engine, service_url='isolated-values-native', pair=1, day=0,
                  date='2026-01-01 01:00:00', extra_params={'type': 0, 'var': 1, 'param': None}, table_name=table)
    responses = []
    responses.append(await ch.cached_values(**kwargs, compute_fn=lambda: real))
    responses.append(await ch.cached_values(**kwargs, compute_fn=lambda: (_ for _ in ()).throw(AssertionError('CACHE_MISS'))))
    kwargs['date'] = '2026-01-01 02:00:00'
    original = {'precise': 1.2345678901234567, 'negative_zero': -0.0, 'large': 1.1583e39}
    responses.append(await ch.cached_values(**kwargs, compute_fn=lambda: original))
    responses.append(await ch.cached_values(**kwargs, compute_fn=lambda: None))
    assert encode(responses[-2]['payLoad']) == encode(original)
    assert encode(responses[-1]['payLoad']) == encode(ch._rj_decode(ch._rj_encode(original)))
    kwargs['date'] = '2026-01-01 03:00:00'
    with patch.object(ch, '_EMPTY_RECHECK_SECONDS', 0):
        responses.append(await ch.cached_values(**kwargs, compute_fn=lambda: {}))
        responses.append(await ch.cached_values(**kwargs, compute_fn=lambda: original))
        responses.append(await ch.cached_values(**kwargs, compute_fn=lambda: None))
    kwargs['date'] = '2026-01-01 04:00:00'
    calls = []
    async def compute():
        calls.append(1)
        await asyncio.sleep(.01)
        return original
    concurrent = await asyncio.gather(*(ch.cached_values(**kwargs, compute_fn=compute) for _ in range(4)))
    assert len(calls) == 1 and all(encode(r) == encode(concurrent[0]) for r in concurrent)
    responses.append(concurrent)
    kwargs['date'] = '2026-01-01 05:00:00'
    responses.append(await ch.cached_values(**kwargs, compute_fn=lambda: (_ for _ in ()).throw(AssertionError('PROXY_COMPUTE')),
                                            compute_on_miss=False, miss_fn=lambda: original))
    return responses


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--schema', required=True)
    args = parser.parse_args()
    schema = args.schema
    if not re.fullmatch('storage_prod_lab_values_native_v[0-9]+', schema):
        raise ValueError('OWNED_VALUES_NAMESPACE')
    db = connect()
    with db.cursor() as c:
        c.execute(f'CREATE DATABASE `{schema}` CHARACTER SET utf8mb4')
    db.database = schema
    with db.cursor() as c:
        c.execute(f'SHOW CREATE TABLE `{PRIOR}`.values8904_original')
        source_ddl = c.fetchone()[1]
        for name in ('baseline', 'values_live'):
            c.execute(source_ddl.replace('CREATE TABLE `values8904_original`', f'CREATE TABLE `{name}`', 1))
            c.execute(f'INSERT INTO `{name}` SELECT * FROM `{PRIOR}`.values8904_original ORDER BY id LIMIT 256')
        c.execute('SELECT * FROM baseline ORDER BY id')
        originals = [tuple(row) for row in c.fetchall()]
    db.commit()
    assert originals
    prepare(db, schema, 'values_live', 'values_refs', 'candidate_view')
    db.commit()
    after = 0
    while True:
        result = copy_next(db, schema, 'values_live', 'values_refs', 'candidate_view', after=after)
        db.commit()
        if not result['rows']:
            break
        after = result['after']
    # Writers are absent in this isolated fixture. Production requires its own fence.
    with db.cursor() as c:
        c.execute("SELECT AUTO_INCREMENT FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s AND TABLE_NAME='values_live'", (schema,))
        counter = c.fetchone()[0]
        c.execute(f'ALTER TABLE values_refs AUTO_INCREMENT={int(counter)}')
        c.execute('RENAME TABLE values_live TO inline_backup, candidate_view TO values_live')
        c.execute('SELECT * FROM values_live ORDER BY id')
        assert originals == [tuple(row) for row in c.fetchall()]
    db.commit()
    sizes = physical(db, schema, ('baseline', 'values_refs', 'brain_storage_payload'))
    real = ch._rj_decode(originals[0][7])
    engine = create_async_engine(URL.create('mysql+aiomysql', username='root', database=schema,
                                           query={'unix_socket': SOCKET}), pool_size=2, max_overflow=0)
    before = await endpoint(engine, 'baseline', real)
    after_responses = await endpoint(engine, 'values_live', real)
    assert encode(before) == encode(after_responses)

    # Exact first-winner policy, including all original metadata and timestamp.
    key = dict(url='isolated-values-native', pair=1, day=0, dv=ch._parse_dt('2026-01-01 01:00:00'),
               ph=ch.cache_hash({'type': 0, 'var': 1, 'param': None}), pj='{"changed":true}', rj='{"changed":2}')
    async with engine.begin() as conn:
        blob_count = (await conn.execute(text('SELECT COUNT(*) FROM brain_storage_payload'))).scalar_one()
        old = (await conn.execute(text('SELECT * FROM values_live WHERE service_url=:url AND date_val=:dv'), key)).fetchone()
        await insert_rows(conn, 'values_live', [key], repair_empty=True)
        new = (await conn.execute(text('SELECT * FROM values_live WHERE service_url=:url AND date_val=:dv'), key)).fetchone()
        assert tuple(old) == tuple(new)
        assert blob_count == (await conn.execute(text('SELECT COUNT(*) FROM brain_storage_payload'))).scalar_one()
    async with engine.connect() as conn:
        pool_before = (await conn.execute(text('SELECT COUNT(*) FROM brain_storage_payload'))).scalar_one()
    strict_key = dict(key, rj='{"must_rollback":true}')
    try:
        async with engine.begin() as conn:
            await insert_rows(conn, 'values_live', [strict_key], strict=True)
        raise AssertionError('STRICT_INIT_DUPLICATE_ACCEPTED')
    except IntegrityError:
        pass
    async with engine.connect() as conn:
        assert pool_before == (await conn.execute(text('SELECT COUNT(*) FROM brain_storage_payload'))).scalar_one()

    # Same native clear filter/count. Immutable payload collection is deliberately separate.
    async with engine.begin() as conn:
        deleted = await delete_rows(conn, 'values_live', 'service_url=:url AND date_val=:dv', key)
        baseline_deleted = await delete_rows(conn, 'baseline', 'service_url=:url AND date_val=:dv', key)
        assert deleted == baseline_deleted == 1

    def rename_blocked():
        other = connect(schema)
        try:
            with other.cursor() as c:
                c.execute('SET SESSION lock_wait_timeout=1')
                c.execute('RENAME TABLE values_live TO unexpected_name')
            raise AssertionError('VIEW_MDL_NOT_HELD')
        except mysql.connector.Error as error:
            if error.errno != 1205:
                raise
            return True
        finally:
            other.close()
    async with engine.begin() as conn:
        assert await layout(conn, 'values_live')
        assert await asyncio.to_thread(rename_blocked)

    # Actual native fill/strict-Init batch writer, including transaction commit.
    write_measurements = {}
    for table in ('baseline', 'values_live'):
        wall = []; cpu = []
        for repetition in range(6):
            batch = []
            for index, row in enumerate(originals[:16]):
                batch.append(dict(url='isolated-write-' + str(repetition), pair=row[2], day=row[3], dv=row[4],
                                  ph=row[5], pj=row[6], rj=row[7]))
            started = time.perf_counter(); cpu_started = time.process_time()
            async with engine.begin() as conn:
                inserted = await insert_rows(conn, table, batch, strict=True)
                assert inserted == len(batch)
            wall.append((time.perf_counter() - started) * 1000)
            cpu.append((time.process_time() - cpu_started) * 1000)
        write_measurements[table] = dict(rows_per_batch=16, wall_median_ms=statistics.median(wall[1:]),
                                         cpu_median_ms=statistics.median(cpu[1:]))

    # Framework backtest and Init use these unchanged point/range/stream projections.
    measurements = {}
    query = 'SELECT * FROM {table} WHERE id<=:last ORDER BY id'
    samples={table:dict(wall=[],cpu=[]) for table in ('baseline','values_live')}
    async with engine.connect() as conn:
        for repetition in range(20):
            for table in (('baseline','values_live') if repetition%2==0 else ('values_live','baseline')):
                started=time.perf_counter();cpu_started=time.process_time()
                result=(await conn.execute(text(query.format(table=table)),{'last':originals[-1][0]})).fetchall()
                samples[table]['wall'].append((time.perf_counter()-started)*1000)
                samples[table]['cpu'].append((time.process_time()-cpu_started)*1000)
                assert [tuple(row) for row in result]==originals
    for table in ('baseline', 'values_live'):
        async with engine.connect() as conn:
            stream = await conn.stream(text(query.format(table=table)), {'last': originals[-1][0]})
            streamed = []
            async for partition in stream.partitions(32):
                streamed.extend(tuple(row) for row in partition)
            await stream.close()
            assert streamed == originals
        measurements[table] = dict(interleaved=True,wall_median_ms=statistics.median(samples[table]['wall'][2:]),
                                  cpu_median_ms=statistics.median(samples[table]['cpu'][2:]))
    await engine.dispose()
    # Local rollback preserves post-switch inserts, repairs and deletes as exact SQL rows.
    with db.cursor() as c:
        c.execute('DELETE b FROM inline_backup b LEFT JOIN values_live v ON b.id=v.id WHERE v.id IS NULL')
        fields = ','.join('`' + f + '`' for f in COLUMNS)
        update = ','.join('`' + f + '`=VALUES(`' + f + '`)' for f in COLUMNS if f != 'id')
        c.execute(f'INSERT INTO inline_backup ({fields}) SELECT {fields} FROM values_live WHERE TRUE ON DUPLICATE KEY UPDATE {update}')
        c.execute('SELECT * FROM values_live ORDER BY id'); logical = [tuple(row) for row in c.fetchall()]
        c.execute('SELECT * FROM inline_backup ORDER BY id'); assert logical == [tuple(row) for row in c.fetchall()]
    db.commit()
    with db.cursor() as c:
        c.execute('RENAME TABLE values_live TO rejected_shared_view, inline_backup TO values_live')
        c.execute('SELECT * FROM values_live ORDER BY id'); assert logical == [tuple(row) for row in c.fetchall()]
    db.commit(); db.close()
    baseline_bytes = sizes['baseline']['allocated_bytes']
    shared_bytes = sizes['values_refs']['allocated_bytes'] + sizes['brain_storage_payload']['allocated_bytes']
    result = dict(state='PASS', source_rows_exact=len(originals), all_original_sql_columns_bytes_exact=True,
                  native_cached_values_response_hash=hashlib.sha256(encode(before)).hexdigest(),
                  native_miss_hit_precision_empty_repair_singleflight_proxy_parity=True,
                  strict_init_duplicate_rollback=True, first_winner_all_metadata_preserved=True,
                  populated_replay_does_not_store_discarded_payload=True,
                  clear_filter_count_parity=True, point_range_stream_reads_exact=True, mdl_blocks_rename=True,
                  rollback_preserves_current_logical_rows=True, physical=sizes,
                  baseline_allocated_bytes=baseline_bytes, shared_allocated_bytes=shared_bytes,
                  physical_reduction_percent=(1 - shared_bytes / baseline_bytes) * 100,
                  full_sample_read=measurements, strict_init_write=write_measurements,
                  max_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                  production_changes=False, limitations=['Bounded frozen sample; no production cutover',
                      'Framework SQL/helper contract exercised; no full service training run',
                      'Migration catchup/fence and native production writer rollout still required'])
    Path('/home/brain-td08-lab/transfer/' + schema + '.json').write_text(json.dumps(result))
    print(json.dumps(result), flush=True)


if __name__ == '__main__':
    asyncio.run(main())
