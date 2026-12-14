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
            cursor.execute('SELECT @@skip_networking AS offline,@@log_bin AS binlog,@@version AS version')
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
            from db_runtime import connection_scope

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
