"""Real pool reuse while SQLAlchemy's nested close observer is still pending.

No application configuration is loaded. Uses only SELECT on an explicitly
offline, binlog-disabled isolated MySQL. The timer delivery is controlled;
AsyncConnection close, checkout and driver socket are real.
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
    from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine
    control = pymysql.connect(user='root', unix_socket=socket, autocommit=True)
    try:
        with control.cursor() as q:
            q.execute('SELECT @@server_uuid,@@skip_networking,@@log_bin')
            uuid, offline, binlog = q.fetchone()
        if not offline or binlog or uuid in {
            '11760cb1-e0a0-11f0-a010-b083fe2f5e41',
            'dd094eea-58de-11f0-a7c8-b083fe2f5e4e',
            '7369e865-5688-11f0-a2c5-b083fe2f5e5b',
            '70a480f6-92ee-11f0-ad26-b083fe2f5e68',
        }:
            raise RuntimeError('ISOLATED_OFFLINE_MYSQL_REQUIRED')
    finally:
        control.close()
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'shared'))
    from db_runtime import connection_scope

    async def exercise():
        engine = create_async_engine(URL.create('mysql+aiomysql', username='root',
            database='information_schema', query={'unix_socket': socket}),
            pool_size=1, max_overflow=0, pool_pre_ping=False, pool_timeout=1)
        loop = asyncio.get_running_loop()
        original_timer = loop.call_later
        original_exit = AsyncConnection.__aexit__
        expiry = []
        first = second = driver = None

        def capture_expiry(delay, callback, *args, **kwargs):
            if callback.__qualname__ == '_finish_cleanup.<locals>.expire':
                expiry.append(callback)
                return original_timer(3600, lambda: None)
            return original_timer(delay, callback, *args, **kwargs)

        async def nested_exit(owner, *exc):
            nonlocal second
            await original_exit(owner, *exc)
            if owner is first:
                assert owner.closed
                second = await engine.connect()
                assert (await second.get_raw_connection()).driver_connection is driver
                assert len(expiry) == 1
                # The outer AsyncExitStack task has not returned yet, although
                # the inner SQLAlchemy close task released this exact socket.
                time.sleep(.02)
                expiry[0]()
                await asyncio.sleep(0)

        try:
            with patch.object(loop, 'call_later', capture_expiry), \
                 patch.object(AsyncConnection, '__aexit__', nested_exit), \
                 patch.dict(os.environ, {'MYSQL_CLEANUP_TIMEOUT': '.005'}):
                async with connection_scope(engine) as first:
                    driver = (await first.get_raw_connection()).driver_connection
                    assert (await first.execute(text('SELECT 1'))).scalar_one() == 1
                    await first.commit()
            assert second is not None and not driver.closed
            assert (await second.execute(text('SELECT 1'))).scalar_one() == 1
            await second.close()
            second = None
            assert engine.sync_engine.pool.checkedout() == 0
            return dict(status='PASS', nested_close_observer_pending=True,
                        same_driver_reborrowed=True, socket_healthy=True,
                        pool_checkedout=0, production_database_connections=0)
        finally:
            if second is not None:
                await second.close()
            await engine.dispose()

    print(json.dumps(asyncio.run(exercise())))


if __name__ == '__main__':
    main()
