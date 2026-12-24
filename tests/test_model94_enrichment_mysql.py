"""Exact Model94 full/incremental enrichment on an explicitly offline MySQL."""
import asyncio
from datetime import datetime
import importlib.util
import json
import os
from pathlib import Path
import sys
from types import ModuleType
from unittest.mock import patch
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'tests'))
sys.path.insert(0, str(ROOT / 'shared'))
from test_model94_enrichment_eventloop import BASELINE, binary, corpus, _cooperative_partitions


async def exercise(socket, schema, candidate):
    from sqlalchemy import text
    from sqlalchemy.engine import URL
    from sqlalchemy.ext.asyncio import create_async_engine
    cfg = {'dataset': dict(parser_table='source94', markets_table='markets94',
                          prices_table='prices94', enriched_table='enriched94',
                          map_table='map94', state_table='state94'),
           'cache': {'date_from': '2026-03-01'}, 'model': {'chunk_days': 7}}
    framework = ModuleType('brain_framework')
    framework.get_service_config = lambda: cfg
    framework.run_standard_model = lambda *a, **k: None
    framework._cooperative_partitions = _cooperative_partitions
    history = ModuleType('pressure_history')
    history.invalidate = lambda: None
    path = ROOT / '94/model.py' if candidate else BASELINE
    spec = importlib.util.spec_from_file_location('offline_model94_' + str(candidate), path)
    module = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, {'brain_framework': framework, 'pressure_history': history,
                                 spec.name: module}):
        spec.loader.exec_module(module)
    engine = create_async_engine(URL.create('mysql+aiomysql', username='root',
        database=schema, query={'unix_socket': socket}), pool_size=2, max_overflow=0)
    try:
        async with engine.begin() as conn:
            await conn.execute(text('CREATE TABLE markets94(condition_id VARCHAR(66) PRIMARY KEY,'
                'question VARCHAR(200),end_date DATE,tags TEXT) ENGINE=InnoDB'))
            await conn.execute(text('CREATE TABLE prices94(condition_id VARCHAR(66),'
                'price_timestamp DATETIME,price DOUBLE,INDEX stamp(price_timestamp)) ENGINE=InnoDB'))
            await conn.execute(text('INSERT INTO markets94 VALUES(:id,:q,:end,:tags)'),
                [dict(id=str(i),q='Will Ethereum be above $4000?',end='2026-03-20',tags='') for i in range(96)])
            await conn.execute(text('INSERT INTO prices94 VALUES(:condition_id,:price_timestamp,:price)'), corpus(96, 55))
        results = []
        for expected_mode in ('full', 'incremental'):
            stats = await module.enrich_dataset(engine, engine)
            assert stats['mode'] == expected_mode
            async with engine.connect() as conn:
                stored = (await conn.execute(text('SELECT date_dt,value,pct_change,event_type,family,'
                    'feature,condition_id,signature,horizon_hours,orientation,market_count '
                    'FROM enriched94 ORDER BY id'))).all()
            assert stored
            results.append(binary((stats, [tuple(row) for row in stored])))
        assert engine.sync_engine.pool.checkedout() == 0
        if candidate:
            original = module._cooperative_partitions
            async def cancel_after_first_batch(result):
                async for part in original(result):
                    yield part
                    raise asyncio.CancelledError()
            with patch.object(module, '_cooperative_partitions', cancel_after_first_batch):
                try:
                    await module._load_price_chunk(engine, 'prices94', 'source94', 'map94',
                        datetime(2026, 3, 1), datetime(2026, 3, 4))
                except asyncio.CancelledError:
                    pass
                else:
                    raise AssertionError('MID_STREAM_CANCELLATION_NOT_OBSERVED')
            assert engine.sync_engine.pool.checkedout() == 0
            async with engine.connect() as conn:
                assert (await conn.execute(text('SELECT 1'))).scalar_one() == 1
            assert engine.sync_engine.pool.checkedout() == 0
        return results
    finally:
        await engine.dispose()


def main():
    import pymysql
    socket = os.environ.get('BRAIN_FLOAT_TEST_SOCKET', '')
    assert socket.startswith('/tmp/'), 'EXPLICIT_OFFLINE_SOCKET_REQUIRED'
    connection = pymysql.connect(user='root', unix_socket=socket, autocommit=True)
    schemas = []
    try:
        with connection.cursor() as q:
            q.execute('SELECT @@server_uuid,@@skip_networking,@@log_bin')
            assert q.fetchone() == ('47ab8db2-f599-11f1-9d40-b083fe2f5e41', 1, 0)
        results = []
        for candidate in (False, True):
            schema = 'brain_m94_loop_' + uuid.uuid4().hex
            with connection.cursor() as q:
                q.execute('CREATE DATABASE `' + schema + '`')
            schemas.append(schema)
            results.append(asyncio.run(exercise(socket, schema, candidate)))
        assert results[0] == results[1], 'FULL_OR_INCREMENTAL_SQL_FP64_PARITY_FAILURE'
        print(json.dumps({'model94_mysql_parity': 'PASS', 'cases': 3,
                          'production_connections': 0, 'skips': 0}))
        return 0
    finally:
        for schema in schemas:
            assert schema.startswith('brain_m94_loop_')
            with connection.cursor() as q:
                q.execute('DROP DATABASE `' + schema + '`')
        connection.close()


if __name__ == '__main__':
    raise SystemExit(main())
