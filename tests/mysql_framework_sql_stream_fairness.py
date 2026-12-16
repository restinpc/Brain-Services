"""Synthetic, UUID-guarded offline MySQL parity/cancellation; no app imports."""
import asyncio
from datetime import date, datetime
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import statistics
import struct
import sys
import time
import types
import uuid

sys.path.insert(0, str(Path(__file__).parent))
from test_framework_sql_stream_fairness import methods


def fingerprint(index):
    def value(v):
        if isinstance(v, float):
            return ['float64', struct.pack('!d', v).hex()]
        if isinstance(v, (date, datetime)):
            return [type(v).__name__, v.isoformat()]
        return [type(v).__name__, str(v)]
    rows = [[list(k), [[name, value(v)] for name, v in row.items()]]
            for k, row in index.items()]
    return hashlib.sha256(json.dumps(rows, ensure_ascii=False,
                                    separators=(',', ':')).encode()).hexdigest()


def make_state(engine):
    return types.SimpleNamespace(engine_vlad=engine, CTX_TABLE='ctx_rows',
        CTX_QUERY='SELECT * FROM ctx_rows ORDER BY id', CTX_KEY_COLUMNS=['code'],
        ctx_index={('previous',): {'value': 9}}, ctx_row_count=1, NODE_NAME='offline')


async def exercise(engine):
    from sqlalchemy import text
    checks, timings, digests = [], [], []
    for _ in range(5):
        pair = []
        for baseline in (True, False):
            s = make_state(engine)
            lags, stop = [], asyncio.Event()
            async def tick():
                while not stop.is_set():
                    before = time.monotonic()
                    await asyncio.sleep(.005)
                    lags.append(max(0, time.monotonic() - before - .005))
            ticker = asyncio.create_task(tick())
            await asyncio.sleep(0)
            start = time.monotonic()
            try:
                await methods(baseline, text=text).ctx(s, strict=True)
            finally:
                stop.set()
                await ticker
            pair.append({'baseline': baseline, 'seconds': time.monotonic() - start,
                         'loop_lag_max': max(lags, default=0),
                         'rows': s.ctx_row_count, 'digest': fingerprint(s.ctx_index)})
            assert s.ctx_row_count == 16385
            assert engine.sync_engine.pool.checkedout() == 0
        assert pair[0]['digest'] == pair[1]['digest'], pair
        digests.append(pair[0]['digest'])
        timings.append(pair)
    assert len(set(digests)) == 1
    checks.append('five_paired_raw_types_order_duplicate_keys_fp64_equal')

    # Close may be waiting for unread packets when another cancellation arrives.
    # The outer connection must remain owned until cursor cleanup completes.
    entered, release, first_part = asyncio.Event(), asyncio.Event(), asyncio.Event()
    evidence = {'cursor_closed': False, 'connection_exited': False}
    class WrappedConnection:
        def __init__(self):
            self.manager = engine.connect()
        async def __aenter__(self):
            self.conn = await self.manager.__aenter__()
            return self
        async def __aexit__(self, *args):
            evidence['connection_exited'] = True
            return await self.manager.__aexit__(*args)
        @property
        def closed(self):
            return self.conn.closed
        @property
        def invalidated(self):
            return self.conn.invalidated
        async def get_raw_connection(self):
            return await self.conn.get_raw_connection()
        async def stream(self, *args, **kwargs):
            result = await self.conn.stream(*args, **kwargs)
            class WrappedResult:
                def mappings(self):
                    return self
                async def partitions(self, size):
                    async for part in result.mappings().partitions(size):
                        first_part.set()
                        yield part
                async def close(self):
                    entered.set()
                    await release.wait()
                    await result.close()
                    evidence['cursor_closed'] = True
            return WrappedResult()
    s = make_state(types.SimpleNamespace(connect=WrappedConnection))
    previous = s.ctx_index
    task = asyncio.create_task(methods(text=text).ctx(s, strict=True))
    await first_part.wait()
    task.cancel()
    await entered.wait()
    task.cancel()
    await asyncio.sleep(.01)
    assert not evidence['connection_exited'] and not task.done(), evidence
    release.set()
    try:
        await task
    except asyncio.CancelledError:
        pass
    else:
        raise AssertionError('CANCELLATION_WAS_SWALLOWED')
    assert evidence == {'cursor_closed': True, 'connection_exited': True}, evidence
    assert s.ctx_index is previous and s.ctx_row_count == 1
    assert engine.sync_engine.pool.checkedout() == 0
    checks.append('repeated_cancel_real_cursor_owned_until_closed_no_partial_publication')

    s = make_state(engine)
    s.CTX_KEY_COLUMNS = ['missing_column']
    try:
        await methods(text=text).ctx(s, strict=True)
    except KeyError:
        pass
    else:
        raise AssertionError('SCHEMA_MISMATCH_WAS_ACCEPTED')
    assert s.ctx_index == {} and engine.sync_engine.pool.checkedout() == 0
    checks.append('schema_mismatch_fails_closed_pool_zero')
    return {'status': 'PASS', 'checks': checks, 'rows': 32769,
            'contexts': 16385, 'fp64_types_order_sha256': digests[0],
            'five_paired_timings': timings, 'pool_checkedout': 0,
            'production_database_connections': 0}


def main():
    import pymysql
    from sqlalchemy.engine import URL
    from sqlalchemy.ext.asyncio import create_async_engine
    sock = os.environ.get('BRAIN_FLOAT_TEST_SOCKET')
    assert sock == '/tmp/brain-double-20261211/mysql/mysql-v2.sock'
    control = pymysql.connect(user='root', unix_socket=sock, autocommit=True)
    database = 'brain_stream_fairness_' + uuid.uuid4().hex
    created = False
    def guard():
        with control.cursor() as q:
            q.execute('SELECT @@server_uuid,@@skip_networking,@@log_bin,@@port,@@datadir')
            got = q.fetchone()
        assert got == ('47ab8db2-f599-11f1-9d40-b083fe2f5e41', 1, 0, 0,
                       '/tmp/brain-double-20261211/mysql/data-v2/'), got
    try:
        guard()
        with control.cursor() as q:
            q.execute('CREATE DATABASE `' + database + '`')
            created = True
            q.execute('CREATE TABLE `' + database + '`.ctx_rows ('
                      'id BIGINT PRIMARY KEY, code VARCHAR(32), f32 FLOAT NULL,'
                      'f64 DOUBLE NULL, exact_value DECIMAL(40,18), d DATE,'
                      'dt DATETIME(6), note VARCHAR(64)) ENGINE=InnoDB')
            statement = 'INSERT INTO `' + database + '`.ctx_rows VALUES (%s,%s,%s,%s,%s,%s,%s,%s)'
            batch = []
            for i in range(32769):
                batch.append((i, 'k' + str(i // 2), None if i % 3 == 0 else 3e38,
                    [1e308, -100.00000000000001, -0.0, 5e-324][i % 4],
                    Decimal('12345678901234567890.123456789012345678'),
                    date(2026, 3, 1 + i % 28), datetime(2026, 3, 1, 12, 3, 4, i),
                    'quote\" slash\\ Ω中'))
                if len(batch) == 500:
                    q.executemany(statement, batch)
                    batch.clear()
            if batch:
                q.executemany(statement, batch)
        async def run():
            engine = create_async_engine(URL.create('mysql+aiomysql', username='root',
                database=database, query={'unix_socket': sock}), pool_size=2, max_overflow=0)
            try:
                return await exercise(engine)
            finally:
                await engine.dispose()
        result = asyncio.run(run())
    finally:
        if created:
            guard()
            with control.cursor() as q:
                q.execute('DROP DATABASE `' + database + '`')
        control.close()
    result['owned_schema_removed'] = True
    print(json.dumps(result), flush=True)


if __name__ == '__main__':
    main()
