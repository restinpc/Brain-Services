"""Real offline MySQL: stalled rollback invalidates a socket, then SELECT retries.

No production connection and no training operation. The synthetic cache row is
created through a separate lab-only control connection.
"""
import asyncio
from datetime import datetime
import json
import os
from pathlib import Path
import sys
from unittest.mock import patch
import uuid


def main():
    import pymysql
    socket = os.environ.get('BRAIN_FLOAT_TEST_SOCKET', '')
    assert socket.startswith('/tmp/'), 'EXPLICIT_OFFLINE_SOCKET_REQUIRED'
    control = pymysql.connect(user='root', unix_socket=socket, autocommit=True)
    with control.cursor() as q:
        q.execute('SELECT @@server_uuid,@@skip_networking,@@log_bin')
        assert q.fetchone() == ('47ab8db2-f599-11f1-9d40-b083fe2f5e41', 1, 0)
        schema = 'brain_cache_cleanup_' + uuid.uuid4().hex
        q.execute('CREATE DATABASE `' + schema + '`')
        q.execute('CREATE TABLE `' + schema + '`.cache_row ('
            'service_url VARCHAR(100),pair INT,day_flag INT,date_val DATETIME,'
            'params_hash VARCHAR(40),result_json TEXT) ENGINE=InnoDB')
        q.execute('INSERT INTO `' + schema + '`.cache_row VALUES '
            '(\'fixture\',1,0,\'2025-01-01\',\'hash\',\'{"x":1.1583e39}\')')
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'shared'))
    import cache_helper as ch
    from sqlalchemy import event
    from sqlalchemy.engine import URL
    from sqlalchemy.ext.asyncio import create_async_engine
    from db_runtime import connection_scope, install_disconnect_handler
    from pymysql.constants import COMMAND
    if os.environ.get('BRAIN_CLEANUP_BASELINE') == '1':
        import ast
        import db_runtime
        baseline = Path(__file__).resolve().parents[1] / 'baseline-db_runtime.py'
        tree = ast.parse(baseline.read_text())
        function = next(n for n in tree.body if isinstance(n, ast.AsyncFunctionDef)
                        and n.name == 'connection_scope')
        exec(compile(ast.Module(body=[function], type_ignores=[]), str(baseline), 'exec'), db_runtime.__dict__)
        ch.connection_scope = db_runtime.connection_scope

    async def exercise():
        engine = create_async_engine(URL.create('mysql+aiomysql', username='root',
            database=schema, query={'unix_socket': socket}), pool_size=1,
            max_overflow=0, pool_pre_ping=True)
        install_disconnect_handler(engine)
        statements = []
        event.listen(engine.sync_engine, 'before_cursor_execute',
            lambda conn, cursor, statement, params, context, many: statements.append(statement))
        try:
            async with connection_scope(engine) as conn:
                driver = (await conn.get_raw_connection()).driver_connection
                first_id = driver.thread_id()
            calls = []

            async def stalled_rollback():
                calls.append({'closed_before':bool(driver.closed), 'sent':False})
                await driver._execute_command(COMMAND.COM_QUERY, 'ROLLBACK')
                calls[-1]['sent'] = True
                # The isolated server replies, but deliberately stall its ACK
                # consumer. The actual cleanup watchdog must close this socket.
                reader = driver._reader
                await reader.readexactly(1024 * 1024)

            driver.rollback = stalled_rollback
            with patch.dict(os.environ, {'MYSQL_CLEANUP_TIMEOUT': '.03', 'MYSQL_ACQUIRE_TIMEOUT': '.2'}):
                result = await ch._cache_get(engine, 'fixture', 1, 0,
                    datetime(2025, 1, 1), 'hash', table_name='cache_row')
            assert result == {'x': 1.1583e39}, result
            # Pool cleanup can invoke rollback again after invalidation. It must
            # not send a second command or reuse the failed socket.
            assert sum(call['sent'] for call in calls) == 1, calls
            assert all(call['sent'] or call['closed_before'] for call in calls), calls
            assert driver.closed, 'FAILED_SOCKET_RETURNED_TO_POOL'
            reads = [s for s in statements if 'FROM `cache_row`' in s]
            assert len(reads) == 2, reads
            assert engine.sync_engine.pool.checkedout() == 0
            async with connection_scope(engine) as conn:
                replacement = (await conn.get_raw_connection()).driver_connection
                assert replacement.thread_id() != first_id
            assert engine.sync_engine.pool.checkedout() == 0
            print(json.dumps({'status': 'PASS', 'same_select_count': len(reads),
                'failed_socket_invalidated': True, 'new_connection': True,
                'checkedout': 0, 'training_calls': 0, 'production_connections': 0}))
        finally:
            await engine.dispose()

    try:
        asyncio.run(exercise())
    finally:
        with control.cursor() as q:
            q.execute('DROP DATABASE `' + schema + '`')
        control.close()


if __name__ == '__main__':
    main()
