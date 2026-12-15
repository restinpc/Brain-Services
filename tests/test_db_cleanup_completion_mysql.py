"""Actual aiomysql pool reborrow during a delayed cleanup notification.

Only SELECT on an explicitly offline, binlog-disabled isolated MySQL. No tables
or credentials from application configuration are read or written.
"""
import asyncio
import json
import os
from pathlib import Path
import sys
import time
from unittest.mock import patch


def main():
    socket = os.environ.get('BRAIN_FLOAT_TEST_SOCKET', '')
    if not socket.startswith('/tmp/'):
        raise RuntimeError('EXPLICIT_ISOLATED_MYSQL_SOCKET_REQUIRED')
    import pymysql
    from sqlalchemy import text
    from sqlalchemy.engine import URL
    from sqlalchemy.ext.asyncio import create_async_engine
    control = pymysql.connect(user='root', unix_socket=socket, autocommit=True)
    try:
        with control.cursor() as q:
            q.execute('SELECT @@server_uuid,@@skip_networking,@@log_bin')
            uuid, offline, binlog = q.fetchone()
        if not offline or binlog or uuid == '11760cb1-e0a0-11f0-a010-b083fe2f5e41':
            raise RuntimeError('ISOLATED_OFFLINE_MYSQL_REQUIRED')
    finally:
        control.close()
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'shared'))
    from db_runtime import _finish_cleanup

    async def exercise():
        # pre_ping=False makes reborrow itself non-I/O; the actual socket is
        # verified with SELECT before the timer starts and after it is overdue.
        engine = create_async_engine(URL.create('mysql+aiomysql', username='root',
            database='information_schema', query={'unix_socket': socket}),
            pool_size=1, max_overflow=0, pool_pre_ping=False, pool_timeout=1)
        second = None
        try:
            first = await engine.connect()
            assert (await first.execute(text('SELECT 1'))).scalar_one() == 1
            # Model the completed transaction case: returning this connection
            # requires no pending rollback packet when cleanup finishes.
            await first.commit()
            driver = (await first.get_raw_connection()).driver_connection
            loop = asyncio.get_running_loop()
            call_later = loop.call_later
            expiry = []

            def cleanup_timer(delay, callback, *args, **kwargs):
                # Control only delivery order of the actual production timer.
                # The SQL socket, cleanup, pool release and reborrow are real.
                if callback.__qualname__ == '_finish_cleanup.<locals>.expire':
                    expiry.append(callback)
                    return call_later(3600, lambda: None)
                return call_later(delay, callback, *args, **kwargs)

            async def close_and_reborrow():
                nonlocal second
                await first.close()
                second = await engine.connect()
                assert (await second.get_raw_connection()).driver_connection is driver
                # All cleanup and the second checkout have completed. Only
                # notification of the completed task is delayed by loop work.
                assert len(expiry) == 1
                loop.call_soon(time.sleep, .02)  # Actual .01s deadline passes.
                loop.call_soon(expiry[0])  # Deliver before observer notification.
                return second

            with patch.object(loop, 'call_later', cleanup_timer):
                result = await _finish_cleanup(close_and_reborrow(), driver, timeout=.01)
            assert result is second and not driver.closed
            assert (await second.execute(text('SELECT 1'))).scalar_one() == 1
            await second.close()
            second = None
            assert engine.sync_engine.pool.checkedout() == 0
            return dict(status='PASS', same_driver_reborrowed=True,
                        completed_cleanup_preserved=True, socket_healthy=True,
                        pool_checkedout=0, production_database_connections=0)
        finally:
            if second is not None:
                await second.close()
            await engine.dispose()

    print(json.dumps(asyncio.run(exercise())))


if __name__ == '__main__':
    main()
