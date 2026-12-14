#!/usr/bin/env python3
"""Real async factories/pool/rollback test on an explicitly isolated MySQL only.

BRAIN_FLOAT_TEST_SOCKET=/absolute/path/isolated.sock python3 tests/test_db_runtime_mysql.py
Creates only a synthetic brain_runtime_lab_* schema; never loads application .env.
Exit 77 is an unconfigured test, not a PASS.
"""
import asyncio
import importlib.metadata
import json
import math
import os
from pathlib import Path
import secrets
import sys
from unittest.mock import patch


def main():
    socket = os.environ.get('BRAIN_FLOAT_TEST_SOCKET', '')
    if not socket.startswith('/'):
        print('SKIP: BRAIN_FLOAT_TEST_SOCKET is not configured')
        return 77
    import pymysql
    from sqlalchemy import text
    from sqlalchemy.engine import ExceptionContext

    connection = pymysql.connect(user='root', unix_socket=socket, autocommit=True)
    schema = 'brain_runtime_lab_' + secrets.token_hex(6)
    created = False
    checks = 0
    def check(value, label):
        nonlocal checks
        if not value:
            raise AssertionError(label)
        checks += 1
    try:
        with connection.cursor(pymysql.cursors.DictCursor) as cursor:
            cursor.execute('SELECT @@skip_networking AS offline,@@log_bin AS binlog,@@version AS version,@@max_connections AS max_connections')
            identity = cursor.fetchone()
            if identity['offline'] != 1 or identity['binlog'] != 0:
                raise RuntimeError('ISOLATED_MYSQL_WITH_NETWORKING_AND_BINLOG_OFF_REQUIRED')
            cursor.execute('CREATE DATABASE `' + schema + '`')
            created = True
            cursor.execute('CREATE TABLE `' + schema + '`.probe (id INT PRIMARY KEY,value DOUBLE NULL) ENGINE=InnoDB')
        config = {'MODE':'dev', 'CACHE_POOL_SIZE':'10', 'CACHE_MAX_OVERFLOW':'10'}
        for prefix in ('DB','MASTER','SUPER'):
            config.update({prefix+'_SOCKET':socket, prefix+'_USER':'root',
                           prefix+'_PASSWORD':'', prefix+'_NAME':schema})
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'shared'))
        with patch.dict(os.environ, config):
            from common import build_engines, build_cache_engine
            from db_runtime import execute_query, connection_scope

            async def exercise():
                engines = [*build_engines(), build_cache_engine()]
                sizes = []
                try:
                    check('invalidate_pool_on_disconnect' in ExceptionContext.__annotations__,
                          'public disconnect context attribute exists in installed SQLAlchemy')
                    for index, engine in enumerate(engines, 1):
                        pool = engine.sync_engine.pool
                        sizes.append(pool.size())
                        check(pool.checkedout() == 0, 'pool initially has no lease')
                        value = 1.1583e39 if index % 2 else 3.1872852e41
                        async with connection_scope(engine, transaction=True) as conn:
                            check(pool.checkedout() == 1, 'one exclusive lease while transaction runs')
                            await conn.execute(text('INSERT INTO probe VALUES (:id,:value)'),
                                               {'id':index, 'value':value})
                        check(pool.checkedout() == 0, 'commit returns connection')
                        class RollbackProbe(Exception):
                            pass
                        try:
                            async with connection_scope(engine, transaction=True) as conn:
                                await conn.execute(text('UPDATE probe SET value=0 WHERE id=:id'), {'id':index})
                                raise RollbackProbe()
                        except RollbackProbe:
                            pass
                        check(pool.checkedout() == 0, 'body failure rolls back and returns connection')
                        async with connection_scope(engine) as conn:
                            stored = (await conn.execute(text('SELECT value FROM probe WHERE id=:id'),
                                                         {'id':index})).scalar_one()
                            check(math.isfinite(stored) and stored == value, 'rollback preserves committed DOUBLE')
                        check(pool.checkedout() == 0, 'read returns connection')
                    check(sizes == [20,5,3,10], 'original pool capacities preserved')
                    owners={};seen=set()
                    async def parallel_read(index):
                        async with connection_scope(engines[0]) as conn:
                            driver=(await conn.get_raw_connection()).driver_connection
                            identity_key=id(driver)
                            check(identity_key not in owners,'one driver socket has exactly one task owner')
                            owners[identity_key]=asyncio.current_task();seen.add(identity_key)
                            try:
                                value = (await conn.execute(text('SELECT :id, CONNECTION_ID(), SLEEP(.05)'), {'id':index})).first()
                                check(owners[identity_key] is asyncio.current_task(),'connection owner remains stable during query')
                                return value[0]
                            finally:owners.pop(identity_key)
                    # The existing private lab intentionally has a small server
                    # connection limit. Keep its guard and production pools intact.
                    concurrency = min(12, max(2, identity['max_connections']-6))
                    tasks = [asyncio.create_task(parallel_read(i)) for i in range(concurrency)]
                    await asyncio.sleep(.02)
                    for task in tasks[::2]:
                        task.cancel()
                        task.cancel()
                    values = await asyncio.gather(*tasks, return_exceptions=True)
                    check(all(isinstance(value,asyncio.CancelledError) if i%2==0 else value==i for i,value in enumerate(values)),
                          'parallel cancelled reads never share packet streams')
                    check(engines[0].sync_engine.pool.checkedout() == 0, 'all cancelled and completed reads return or invalidate leases')
                    check(not owners and len(seen)>=2,'parallel tasks used distinct owned sockets without leaked owners')
                    with patch.dict(os.environ, {'MYSQL_QUERY_TIMEOUT':'.02'}):
                        try:
                            async with connection_scope(engines[0]) as conn:
                                await execute_query(conn,text('SELECT SLEEP(.2)'))
                            raise AssertionError('stalled query exceeded its deadline')
                        except RuntimeError as error:
                            check(str(error)=='DB_QUERY_TIMEOUT','query timeout has an explicit phase code')
                            checks_before_recovery = engines[0].sync_engine.pool.checkedout()
                            check(checks_before_recovery == 0, 'query deadline completes invalidation and cleanup')
                    async with connection_scope(engines[0]) as conn:
                        check((await conn.execute(text('SELECT 42'))).scalar_one() == 42,
                              'pool recovers after concurrent cancellations')
                    from cache_helper import ensure_cache_table, cached_values
                    cache_engine = engines[-1]
                    await ensure_cache_table(cache_engine, table_name='values_probe')
                    computations = []
                    expected = {'finite':3.1872852e41, 'negative':-5.1e53}
                    async def compute():
                        computations.append(1)
                        check(cache_engine.sync_engine.pool.checkedout() == 0,
                              'SQL cache read lease released before long computation')
                        await asyncio.sleep(.04)
                        return expected
                    async def values():
                        return await cached_values(cache_engine, 'synthetic-model80', 4, 0,
                            '2026-09-02 23:00:00', {}, compute, table_name='values_probe')
                    # The background computation has no HTTP request context.
                    with patch.dict(os.environ, {'VALUES_REQUEST_TIMEOUT':'.01'}):
                        replies = await asyncio.gather(*[values() for _ in range(concurrency)])
                    check(len(computations) == 1, 'real SQL cold cache misses compute one exact key once')
                    check(all(reply['payLoad'] == expected for reply in replies),
                          'SQL cache followers retain exact finite large values')
                    check((await values())['payLoad'] == expected and len(computations) == 1,
                          'real SQL warmed key returns without recomputation')
                    async with connection_scope(cache_engine) as conn:
                        check((await conn.execute(text('SELECT COUNT(*) FROM values_probe'))).scalar_one() == 1,
                              'one derived cache row committed')
                    check(cache_engine.sync_engine.pool.checkedout() == 0,
                          'SQL cache leaves no checked-out connection')
                    return sizes
                finally:
                    for engine in engines:
                        await engine.dispose()
            sizes = asyncio.run(exercise())
        with connection.cursor() as cursor:
            cursor.execute('SELECT COUNT(*) FROM `' + schema + '`.probe')
            check(cursor.fetchone()[0] == 4, 'each admitted transaction commits exactly once')
        print(json.dumps({'status':'PASS','checks':checks,'mysql':identity['version'],
              'drivers':{name:importlib.metadata.version(name) for name in ('SQLAlchemy','aiomysql','PyMySQL')},
              'pool_sizes':sizes,'production_writes':0}))
        return 0
    finally:
        if created:
            with connection.cursor() as cursor:
                cursor.execute('DROP DATABASE `' + schema + '`')
        connection.close()


if __name__ == '__main__':
    raise SystemExit(main())
