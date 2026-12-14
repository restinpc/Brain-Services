"""Loopback fault injection against an explicitly isolated socket-only MySQL.

No application tables or working data are read. Fake TCP peers never receive
production credentials; the relay's only destination is the verified lab socket.
"""
import asyncio
import json
import os
from pathlib import Path
import sys
import secrets
from unittest.mock import patch


def main():
    socket = os.environ.get('BRAIN_FLOAT_TEST_SOCKET', '')
    if not socket.startswith('/tmp/'):
        print('SKIP: explicit isolated MySQL socket required')
        return 77
    import pymysql
    from sqlalchemy import text
    from sqlalchemy.engine import URL
    from sqlalchemy.ext.asyncio import create_async_engine
    from sqlalchemy.exc import InternalError
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'shared'))
    from db_runtime import connection_scope, install_disconnect_handler
    control = pymysql.connect(user='root', unix_socket=socket, autocommit=True)
    with control.cursor() as cursor:
        cursor.execute('SELECT @@skip_networking,@@global.log_bin,@@server_uuid')
        offline, binlog, identity = cursor.fetchone()
    if offline != 1 or binlog != 0:
        raise RuntimeError('ISOLATED_MYSQL_REQUIRED')
    schema='brain_transport_fault_lab_'+secrets.token_hex(5)
    with control.cursor() as cursor:
        cursor.execute('CREATE DATABASE `'+schema+'`')
        cursor.execute('CREATE TABLE `'+schema+'`.counter(value INT NOT NULL) ENGINE=InnoDB')
        cursor.execute('INSERT INTO `'+schema+'`.counter VALUES(1)')
    checks = 0
    def check(value, label):
        nonlocal checks
        if not value: raise AssertionError(label)
        checks += 1
    def engine(url):
        result = create_async_engine(url, pool_size=1, max_overflow=0,
            pool_pre_ping=True, pool_recycle=900, pool_timeout=.2,
            connect_args={'connect_timeout':1})
        install_disconnect_handler(result)
        return result

    async def stalled_handshake():
        disconnected = asyncio.Event()
        async def handler(reader, writer):
            try: await reader.read()
            finally:
                writer.close(); await writer.wait_closed(); disconnected.set()
        server = await asyncio.start_server(handler, '127.0.0.1', 0)
        db = engine(URL.create('mysql+aiomysql',username='synthetic',host='127.0.0.1',port=server.sockets[0].getsockname()[1]))
        try:
            with patch.dict(os.environ, {'MYSQL_ACQUIRE_TIMEOUT':'.05'}):
                try:
                    async with connection_scope(db, attempts=1):
                        raise AssertionError('stalled greeting was admitted')
                except RuntimeError as error:
                    check(str(error)=='DB_CONNECT_ACQUIRE_TIMEOUT','stalled authentication has bounded acquire error')
                    check(json.loads(error.__notes__[0].split(' ',1)[1])['phase']=='server_greeting','silent server is greeting wait, not pool exhaustion/authentication')
            await asyncio.wait_for(disconnected.wait(), 1)
            check(db.sync_engine.pool.checkedout()==0,'stalled authentication leaves no checkout')
        finally:
            await db.dispose(); server.close(); await server.wait_closed()

    async def packet_faults(bad_connections, stall_command=None):
        attempts = 0
        handlers = set()
        stall_enabled=stall_command in ('SET_NAMES','AUTHENTICATION')
        drop_commit_ack=False
        updates=0
        cleanup_blocked=asyncio.Event()
        async def pump(reader, writer):
            while True:
                data = await reader.read(65536)
                if not data: return
                writer.write(data); await writer.drain()
        async def handler(reader, writer):
            nonlocal attempts
            attempts += 1
            handlers.add(asyncio.current_task()); peer=None; tasks=[]
            try:
                if attempts <= bad_connections or (stall_enabled and stall_command=='AUTHENTICATION'):
                    # Forward a genuine isolated-server greeting and client
                    # login. Corrupt only its authentication reply, reproducing
                    # the incident's exact got 1 / expected 2 phase, before SQL.
                    remote, peer = await asyncio.open_unix_connection(socket)
                    async def packet(stream):
                        head=await stream.readexactly(4)
                        return head,await stream.readexactly(int.from_bytes(head[:3],'little'))
                    head,payload=await packet(remote)
                    writer.write(head+payload);await writer.drain()
                    head,payload=await packet(reader)
                    peer.write(head+payload);await peer.drain()
                    head,payload=await packet(remote)
                    if stall_command=='AUTHENTICATION':
                        cleanup_blocked.set();await reader.read();return
                    writer.write(head[:3]+b'\x01'+payload);await writer.drain();return
                remote, peer = await asyncio.open_unix_connection(socket)
                async def client_packets():
                    nonlocal drop_commit_ack,updates
                    while True:
                        try:
                            header=await reader.readexactly(4)
                            payload=await reader.readexactly(int.from_bytes(header[:3],'little'))
                        except asyncio.IncompleteReadError:return
                        if payload.startswith(b'\x03UPDATE '):updates+=1
                        if stall_enabled and payload.startswith(b'\x03SET NAMES ') and stall_command=='SET_NAMES':
                            cleanup_blocked.set();await reader.read();return
                        if stall_enabled and payload==b'\x03ROLLBACK' and stall_command=='ROLLBACK':
                            cleanup_blocked.set()
                            await reader.read()  # Wait for the client's bounded force-close.
                            return
                        if stall_enabled and payload==b'\x03COMMIT' and stall_command=='COMMIT':
                            drop_commit_ack=True
                        peer.write(header+payload);await peer.drain()
                async def server_packets():
                    nonlocal drop_commit_ack
                    while True:
                        try:
                            header=await remote.readexactly(4)
                            payload=await remote.readexactly(int.from_bytes(header[:3],'little'))
                        except asyncio.IncompleteReadError:return
                        if drop_commit_ack:
                            drop_commit_ack=False;cleanup_blocked.set();continue
                        writer.write(header+payload);await writer.drain()
                tasks=[asyncio.create_task(client_packets() if stall_command else pump(reader,peer)),asyncio.create_task(server_packets() if stall_command else pump(remote,writer))]
                await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            finally:
                for task in tasks: task.cancel()
                await asyncio.gather(*tasks,return_exceptions=True)
                if peer is not None:peer.close(); await peer.wait_closed()
                writer.close(); await writer.wait_closed();handlers.discard(asyncio.current_task())
        server = await asyncio.start_server(handler,'127.0.0.1',0)
        db=engine(URL.create('mysql+aiomysql',username='root',host='127.0.0.1',port=server.sockets[0].getsockname()[1]))
        try:
            if stall_command in ('SET_NAMES','AUTHENTICATION'):
                with patch.dict(os.environ, {'MYSQL_ACQUIRE_TIMEOUT':'.05'}):
                    try:
                        async with connection_scope(db,attempts=1):
                            raise AssertionError('stalled initialization was admitted')
                    except RuntimeError as error:
                        expected='session_init' if stall_command=='SET_NAMES' else 'authentication'
                        check(str(error)=='DB_CONNECT_ACQUIRE_TIMEOUT' and cleanup_blocked.is_set(),'controlled '+expected+' deadline reproduced')
                        check(json.loads(error.__notes__[0].split(' ',1)[1])['phase']==expected,'phase distinguishes '+expected+' from checkout/TCP/SQL')
                check(db.sync_engine.pool.checkedout()==0,'cancelled initialization leaves no checkout')
                stall_enabled=False
                async with connection_scope(db) as connection:
                    check((await connection.execute(text('SELECT 42'))).scalar_one()==42,'pool recovers after '+expected+' timeout')
                check(attempts==2,'failed initialization is not replayed within one attempt')
            elif stall_command:
                with patch.dict(os.environ, {'MYSQL_CLEANUP_TIMEOUT':'.05'}):
                    started=asyncio.get_running_loop().time()
                    try:
                        async with connection_scope(db,transaction=stall_command=='COMMIT') as connection:
                            check((await connection.execute(text('SELECT 42'))).scalar_one()==42,'one admitted read before cleanup fault')
                            if stall_command=='COMMIT':
                                await connection.execute(text('UPDATE `'+schema+'`.counter SET value=value+1'))
                            stall_enabled=True
                        raise AssertionError('stalled cleanup completed without an error')
                    except RuntimeError as error:
                        check(str(error).startswith('DB_CLEANUP_TIMEOUT') and cleanup_blocked.is_set(),'cleanup deadline reports unknown outcome explicitly')
                    check(asyncio.get_running_loop().time()-started<1,'stalled '+stall_command+' socket terminated within cleanup budget')
                check(db.sync_engine.pool.checkedout()==0,'stalled cleanup returns its invalidated lease')
                stall_enabled=False
                async with connection_scope(db) as connection:
                    check((await connection.execute(text('SELECT 42'))).scalar_one()==42,'pool recovers after '+stall_command+' response loss')
                check(attempts==2,'failed cleanup was not automatically replayed')
                if stall_command=='COMMIT':
                    with control.cursor() as cursor:
                        cursor.execute('SELECT value FROM `'+schema+'`.counter')
                        check(cursor.fetchone()[0]==2 and updates==1,'lost COMMIT acknowledgement did not replay the committed update')
            elif bad_connections == 2:
                async with connection_scope(db,attempts=3) as connection:
                    row=(await connection.execute(text('SELECT @@server_uuid,42'))).first()
                    check(row[0]==identity and row[1]==42,'retry reaches only verified isolated MySQL')
                check(attempts==3,'two failed handshakes followed by one admitted connection')
            else:
                try:
                    async with connection_scope(db,attempts=3):
                        raise AssertionError('bad packet sequence was admitted')
                except InternalError as error:
                    check('packet sequence number wrong' in str(error).lower(),'real aiomysql packet sequence error reproduced')
                    check('got 1 expected 2' in str(error),'exact authentication sequence from incident reproduced')
                check(attempts==3,'failed handshake retries are bounded at three')
            check(db.sync_engine.pool.checkedout()==0,'packet failures never leak checked-out connection')
        finally:
            await db.dispose(); server.close(); await server.wait_closed()
            if handlers:
                await asyncio.wait_for(asyncio.gather(*list(handlers),return_exceptions=True),1)

    async def stalled_pre_ping():
        db=engine(URL.create('mysql+aiomysql',username='root',query={'unix_socket':socket}))
        try:
            async with connection_scope(db) as connection:
                await connection.execute(text('SELECT 1'))
                driver=(await connection.get_raw_connection()).driver_connection
            entered=asyncio.Event()
            async def ping(*args,**kwargs):
                entered.set(); await asyncio.Event().wait()
            with patch.object(driver,'ping',ping), patch.dict(os.environ, {'MYSQL_ACQUIRE_TIMEOUT':'.05'}):
                try:
                    async with connection_scope(db,attempts=1):
                        raise AssertionError('stalled pre-ping was admitted')
                except RuntimeError as error:
                    check(str(error)=='DB_CONNECT_ACQUIRE_TIMEOUT' and entered.is_set(),'existing socket pre-ping deadline reproduced')
                    check(json.loads(error.__notes__[0].split(' ',1)[1])['phase']=='pre_ping','pre-ping is not new TCP or checkout saturation')
            check(db.sync_engine.pool.checkedout()==0 and driver.closed,'cancelled pre-ping discards affected socket')
            async with connection_scope(db) as connection:
                check((await connection.execute(text('SELECT 42'))).scalar_one()==42,'pool recovers after pre-ping cancellation')
        finally:await db.dispose()

    async def stalled_pool_checkout():
        db=engine(URL.create('mysql+aiomysql',username='root',query={'unix_socket':socket}))
        try:
            async with connection_scope(db):
                with patch.dict(os.environ,{'MYSQL_ACQUIRE_TIMEOUT':'.05'}):
                    try:
                        async with connection_scope(db,attempts=1):
                            raise AssertionError('occupied single-connection pool admitted another lease')
                    except RuntimeError as error:
                        check(str(error)=='DB_CONNECT_ACQUIRE_TIMEOUT','pool wait respects acquisition policy')
                        check(json.loads(error.__notes__[0].split(' ',1)[1])['phase']=='pool_checkout','occupied pool classified separately from wire initialization')
                check(db.sync_engine.pool.checkedout()==1,'original owner retains its sole connection')
            check(db.sync_engine.pool.checkedout()==0,'owner completion releases pool after rejected waiter')
        finally:await db.dispose()

    async def run():
        await stalled_handshake()
        await stalled_pool_checkout()
        await packet_faults(0,'AUTHENTICATION')
        await packet_faults(0,'SET_NAMES')
        await packet_faults(2)
        await packet_faults(99)
        await packet_faults(0,'ROLLBACK')
        await packet_faults(0,'COMMIT')
        await stalled_pre_ping()
    try:asyncio.run(run())
    finally:
        with control.cursor() as cursor:cursor.execute('DROP DATABASE `'+schema+'`')
        control.close()
    print(json.dumps(dict(status='PASS',checks=checks,production_writes=0)))
    return 0


if __name__=='__main__':raise SystemExit(main())
