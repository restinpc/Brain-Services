"""Synthetic FLOAT/DOUBLE reads and writes through the deployed DB runtime."""
import asyncio
import os
from pathlib import Path
import sys
import uuid

import pymysql
from sqlalchemy import text

socket = os.environ.get('BRAIN_FLOAT_TEST_SOCKET')
if not socket or not socket.startswith('/'):
    raise SystemExit(77)
db = pymysql.connect(unix_socket=socket,user='root',autocommit=True)
with db.cursor() as q:
    q.execute('SELECT @@skip_networking,@@log_bin')
    assert q.fetchone() == (1,0), 'ISOLATED_MYSQL_REQUIRED'
schema = 'brain_mixed_services_lab_' + uuid.uuid4().hex[:12]
with db.cursor() as q:
    q.execute('CREATE DATABASE `' + schema + '`')
for prefix in ('DB','MASTER','SUPER'):
    for key,value in dict(HOST='localhost',PORT='3306',USER='root',PASSWORD='',NAME=schema,SOCKET=socket).items():
        os.environ[prefix+'_'+key] = value
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from common import _service_engine
from db_runtime import connection_scope
from dataset_indexer import _SKIP_TYPES

async def check():
    engine = _service_engine('DB',size=2,overflow=0)
    checks = 0
    try:
        assert 'float' not in _SKIP_TYPES and 'double' not in _SKIP_TYPES
        for typ in ('FLOAT','DOUBLE'):
            name='vlad_mixed_'+typ.lower()
            async with connection_scope(engine,transaction=True) as conn:
                await conn.execute(text(f'CREATE TABLE `{name}` (id INT PRIMARY KEY,value {typ} NULL DEFAULT NULL) ENGINE=InnoDB'))
                await conn.execute(text(f'INSERT INTO `{name}` VALUES (1,0.5),(2,NULL)'))
            async with connection_scope(engine) as conn:
                rows=(await conn.execute(text(f'SELECT id,value FROM `{name}` ORDER BY id'))).all()
                assert rows == [(1,0.5),(2,None)]
                metadata=(await conn.execute(text('SELECT DATA_TYPE,IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=:name AND COLUMN_NAME="value"'),{'name':name})).one()
                assert metadata == (typ.lower(),'YES')
            checks += 2
        async with connection_scope(engine,transaction=True) as conn:
            await conn.execute(text('CREATE TABLE brain_input80_res_4 (id INT PRIMARY KEY,value DOUBLE NULL) ENGINE=InnoDB'))
            for key,value in enumerate((1.1583e39,3.1872852e41,None),1):
                await conn.execute(text('INSERT INTO brain_input80_res_4 VALUES (:id,:value)'),{'id':key,'value':value})
        async with connection_scope(engine) as conn:
            values=(await conn.execute(text('SELECT value FROM brain_input80_res_4 ORDER BY id'))).scalars().all()
            assert values == [1.1583e39,3.1872852e41,None]
        checks += 1
        return checks
    finally:
        await engine.dispose()
try:
    checks=asyncio.run(check())
    print({'status':'PASS','checks':checks,'production_writes':0})
finally:
    with db.cursor() as q:
        q.execute('DROP DATABASE `' + schema + '`')
    db.close()
