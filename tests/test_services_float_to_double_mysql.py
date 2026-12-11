#!/usr/bin/env python3
"""Opt-in integration test. Only use an isolated MySQL with networking/binlog OFF.
BRAIN_FLOAT_TEST_SOCKET=/absolute/path/mysql.sock python3 tests/test_float_to_double_mysql.py
Never reads application config or connects via TCP. Exit 77 = not configured.
"""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import secrets
import tempfile


def main():
    socket=os.environ.get('BRAIN_FLOAT_TEST_SOCKET','')
    if not socket.startswith('/'):
        print('SKIP: BRAIN_FLOAT_TEST_SOCKET is not configured');return 77
    import pymysql
    spec=importlib.util.spec_from_file_location('float_migration',Path(__file__).resolve().parents[1]/'bin/brain_services_float_to_double.py')
    m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
    db=pymysql.connect(user='root',unix_socket=socket,autocommit=True,charset='utf8mb4')
    schema='brain_services_float_lab_'+secrets.token_hex(6);created=False;checks=0
    def check(ok,msg):
        nonlocal checks
        if not ok:raise AssertionError(msg)
        checks+=1
    class Store(m.MysqlStore):
        crash=False
        alters=0
        def execute(self,sql,args=()):
            super().execute(sql,args)
            if sql.startswith('ALTER TABLE'):
                self.alters+=1
                if self.crash:
                    self.crash=False
                    raise ConnectionError('synthetic interruption after committed ALTER')
    store=Store(db)
    try:
        isolation=store.rows('SELECT @@skip_networking AS offline,@@log_bin AS binlog')[0]
        if int(isolation['offline'])!=1 or int(isolation['binlog'])!=0:
            raise RuntimeError('ISOLATED_MYSQL_WITH_NETWORKING_AND_BINLOG_OFF_REQUIRED')
        store.execute('CREATE DATABASE '+m.qid(schema));created=True;db.select_db(schema)
        store.execute("SET SESSION sql_mode='STRICT_ALL_TABLES,NO_ENGINE_SUBSTITUTION'")
        store.execute("CREATE TABLE brain_probe (id INT NOT NULL AUTO_INCREMENT PRIMARY KEY, code VARBINARY(32) NOT NULL UNIQUE, value FLOAT NULL DEFAULT NULL, fact FLOAT NOT NULL DEFAULT 0, label VARCHAR(50) DEFAULT 'float, double') ENGINE=InnoDB AUTO_INCREMENT=41")
        store.execute("INSERT INTO brain_probe(id,code,value,fact) VALUES (1,'fraction',0.1,0.2),(2,'tiny',-1.401298464324817e-45,0),(3,'null',NULL,0),(4,'large',3.206040156843048e23,0)")
        store.execute('CREATE TABLE brain_legacy (id INT PRIMARY KEY, value FLOAT NULL) ENGINE=MyISAM')
        store.execute('INSERT INTO brain_legacy VALUES (1,0.1),(2,NULL)')
        store.execute('CREATE TABLE external_untouched (id INT PRIMARY KEY, value FLOAT NULL)')
        tables_before=store.rows('SHOW TABLES')
        fingerprint=store.fingerprint('brain_probe')
        try:store.execute('UPDATE brain_probe SET value=1e39 WHERE id=1');raise AssertionError('FLOAT overflow not rejected')
        except pymysql.err.DataError as e:check(e.args[0]==1264,'expected strict FLOAT overflow')
        identity=store.identity()
        with tempfile.TemporaryDirectory() as temp:
            args=argparse.Namespace(writers_stopped=True,expect_server_uuid=identity['server_uuid'],journal=str(Path(temp)/'migration.json'),prefix='brain_',table=[])
            store.crash=True
            try:m.run_apply(store,identity,args);raise AssertionError('expected injected interruption')
            except ConnectionError:pass
            check(json.loads(Path(args.journal).read_text())['status']=='STOPPED','interruption journal persisted')
            result=m.run_apply(store,identity,args)
            check(result['status']=='COMPLETE','complete after resume')
            check(store.alters==2,'exactly one ALTER per migrated table')
            check(store.fingerprint('brain_probe')==fingerprint,'all original numeric bits, NULL and nonnumeric data unchanged')
            check(store.rows('SHOW TABLES')==tables_before,'no additional/backup tables created')
            check(not store.inventory('brain_',[]),'all application FLOAT columns gone')
            check(store.metadata('external_untouched')[1]['DATA_TYPE']=='float','out-of-scope table unchanged')
            repeat=m.run_apply(store,identity,args)
            check(repeat['status']=='COMPLETE' and store.alters==2,'repeat is no-op')
            store.execute('UPDATE brain_probe SET value=CASE id WHEN 1 THEN 1.1583e39 WHEN 2 THEN 1e-200 WHEN 4 THEN 3.1872852e41 ELSE value END')
            check(store.rows('SELECT COUNT(*) AS n FROM brain_probe WHERE ABS(value)>3.4028234663852886e38')[0]['n']==2,'incident values fit DOUBLE')
            check(store.rows('SELECT value FROM brain_probe WHERE id=2')[0]['value']!=0.0,'tiny DOUBLE preserved')
            check(store.rows('SELECT value FROM brain_probe WHERE id=3')[0]['value'] is None,'NULL preserved after wide updates')
        with tempfile.TemporaryDirectory() as temp:
            for prefix in ('vlad_', 'sasha_'):
                name=prefix+'probe'
                store.execute('CREATE TABLE '+m.qid(name)+' (id INT PRIMARY KEY, value FLOAT NULL) ENGINE=InnoDB')
                store.execute('INSERT INTO '+m.qid(name)+' VALUES (1,0.1),(2,NULL)')
                store.execute('CREATE TABLE '+m.qid(name+'_unselected')+' (id INT PRIMARY KEY, value FLOAT NULL) ENGINE=InnoDB')
                before=store.fingerprint(name)
                args=argparse.Namespace(writers_stopped=True,expect_server_uuid=identity['server_uuid'],journal=str(Path(temp)/(prefix+'journal.json')),prefix=prefix,table=[name])
                result=m.run_apply(store,identity,args)
                check(result['status']=='COMPLETE','service scope completed')
                check(store.fingerprint(name)==before,'service values preserved')
                check(not store.inventory(prefix, [name]),'service FLOAT removed')
                check(store.metadata(name+'_unselected')[1]['DATA_TYPE']=='float','unselected same-prefix table remains untouched')
            name='macro_usa_gdp_growth'
            store.execute('CREATE TABLE '+m.qid(name)+' (id INT PRIMARY KEY, value FLOAT NULL) ENGINE=InnoDB')
            store.execute('INSERT INTO '+m.qid(name)+' VALUES (1,0.1),(2,NULL)')
            before=store.fingerprint(name)
            code=m.main(['--socket',socket,'--user','root','--database',schema,'--prefix',name,'--table',name,
                         '--apply','--writers-stopped','--expect-server-uuid',identity['server_uuid'],
                         '--journal',str(Path(temp)/'exact-project.json')])
            check(code==0 and store.fingerprint(name)==before,'exact project CLI preserves values and NULL')
        print(json.dumps({'status':'PASS','checks':checks,'mysql':identity['version'],'production_writes':0}))
        return 0
    finally:
        if created:
            store.execute('UNLOCK TABLES')
            store.execute('DROP DATABASE '+m.qid(schema))
        db.close()

if __name__=='__main__':raise SystemExit(main())
