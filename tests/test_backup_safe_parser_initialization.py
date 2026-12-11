"""Run actual parser initializers on a private MySQL while DDL is fenced."""
import ast,datetime,json,os,re,subprocess,tempfile,textwrap
from pathlib import Path
from types import SimpleNamespace
import pymysql
from backup_ddl_guard import BackupDdlGuard
from backup_system import create_dump_auth_fd
SOCKET='/var/tmp/brain-backup-lock-canary-20261128T2223Z/mysql.sock'
REPO=Path(__file__).resolve().parents[1]
TARGETS={
 'parser/model100_primary_sources.py':('ensure_schema','vlad_model100_primary_source_records'),
 'parser/binance_orderbook.py':('ensure_table','vlad_binance_btcusdt_orderbook'),
 'parser/WorldMonitor_ais_maritime.py':('ensure_table','vlad_wm_ais_snapshot'),
 'parser/WorldMonitor_military_flights.py':('ensure_table','vlad_wm_military_flights'),
 'parser/WorldMonitor_market_quotes.py':('ensure_table','vlad_wm_market_quotes'),
 'parser/GDELT_events.py':('ensure_table','vlad_gdelt_geo_events')}
def main():
 with tempfile.TemporaryDirectory(prefix='brain-parser-backup-noop-') as temporary:
  work=Path(temporary);recorded=[]
  control=pymysql.connect(user='root',unix_socket=SOCKET,autocommit=True)
  with control.cursor() as q:
   q.execute('SELECT @@datadir');assert str(q.fetchone()[0]).startswith('/var/tmp/brain-backup-lock-canary-'),'PRODUCTION_SOURCE_FORBIDDEN'
   q.execute('CREATE DATABASE IF NOT EXISTS backup_parser_noop_fixture')
   q.execute('CREATE TABLE IF NOT EXISTS backup_parser_noop_fixture.brain_config (name VARCHAR(40) PRIMARY KEY,value VARCHAR(40)) ENGINE=InnoDB')
   q.execute("INSERT INTO backup_parser_noop_fixture.brain_config VALUES ('backup','0') ON DUPLICATE KEY UPDATE value='0'")
   for table in [table for _,table in TARGETS.values()]+['vlad_model100_missing_probe']:q.execute('DROP TABLE IF EXISTS backup_parser_noop_fixture.'+table)
  class Cursor:
   def __init__(self,raw):self.raw=raw
   def execute(self,sql,*a,**kw):recorded.append(sql);return self.raw.execute(sql,*a,**kw)
   def __getattr__(self,name):return getattr(self.raw,name)
  class Connection:
   def __init__(self):
    self.raw=pymysql.connect(user='root',unix_socket=SOCKET,database='backup_parser_noop_fixture',autocommit=False)
    with self.raw.cursor() as q:q.execute('SET SESSION lock_wait_timeout=1')
   def cursor(self,*a,**kw):return Cursor(self.raw.cursor(*a,**kw))
   def __getattr__(self,name):return getattr(self.raw,name)
  initializers=[]
  for filename,(name,table) in TARGETS.items():
   source=(REPO/filename).read_text();tree=ast.parse(source);lines=source.splitlines(True)
   names=[name]+(['_table_exists','_is_backup_running'] if filename.endswith('GDELT_events.py') else [])
   namespace=dict(TABLE=table,AUTO_MIGRATE=False,log=lambda *a:None,
     mysql=SimpleNamespace(connector=SimpleNamespace(Error=pymysql.MySQLError)),
     _safe_identifier=lambda value:chr(96)+value+chr(96))
   nodes={}
   for function in names:
    found=[node for node in ast.walk(tree) if isinstance(node,ast.FunctionDef) and node.name==function]
    assert len(found)==1,(filename,function)
    node=found[0];nodes[function]=node
    exec(compile(textwrap.dedent(''.join(lines[node.lineno-1:node.end_lineno])),filename,'exec'),namespace)
   if filename.endswith('model100_primary_sources.py'):
    def initialize(namespace=namespace):
     c=Connection()
     try:namespace['ensure_schema'](c)
     finally:c.close()
   elif filename.endswith('binance_orderbook.py'):
    def initialize(namespace=namespace,table=table):
     c=Connection()
     try:namespace['ensure_table'](c,table)
     finally:c.close()
   else:
    tuple_connection=any(isinstance(node,ast.Assign) and any(isinstance(t,ast.Tuple) for t in node.targets)
     and isinstance(node.value,ast.Call) and isinstance(node.value.func,ast.Attribute)
     and node.value.func.attr=='get_db_connection' for node in ast.walk(nodes[name]))
    def connect(self,paired=tuple_connection):
     c=Connection();return (c,c.cursor()) if paired else c
    attributes={key:namespace[key] for key in names};attributes.update(get_db_connection=connect)
    instance=type('FixtureParser',(),attributes)();instance.table_name=table
    def initialize(instance=instance):instance.ensure_table()
   initialize();initializers.append((filename,initialize))
  assert len([sql for sql in recorded if re.match(r'\s*CREATE TABLE',sql,re.I)])==len(TARGETS),'FIRST_RUN_CREATION_MISSING'
  recorded.clear();fd=create_dump_auth_fd(('[client]\nuser=root\npassword=\nsocket='+SOCKET+'\n').encode())
  try:
   args=['mysql','--defaults-file=/proc/self/fd/'+str(fd),'--host=localhost','--protocol=SOCKET','--socket='+SOCKET]
   with BackupDdlGuard(fd,work,lambda **_:None,client_args=args):
    for filename,initialize in initializers:initialize()
    assert not any(re.match(r'\s*(CREATE|ALTER|DROP|TRUNCATE|RENAME|OPTIMIZE)\b',sql,re.I) for sql in recorded),'NOOP_DDL_QUEUED'
    # Missing schema still reaches the server's backup fence and retries whole initialization later.
    namespace=dict(TABLE='vlad_model100_missing_probe')
    source=(REPO/'parser/model100_primary_sources.py').read_text();node=[n for n in ast.walk(ast.parse(source)) if isinstance(n,ast.FunctionDef) and n.name=='ensure_schema'][0]
    exec(compile(textwrap.dedent(''.join(source.splitlines(True)[node.lineno-1:node.end_lineno])),str(REPO),'exec'),namespace)
    connection=Connection()
    try:
     try:namespace['ensure_schema'](connection);raise AssertionError('MISSING_DDL_ESCAPED_FENCE')
     except pymysql.err.OperationalError as error:assert error.args[0]==1205,error
    finally:connection.close()
   connection=Connection()
   try:namespace['ensure_schema'](connection)
   finally:connection.close()
   with control.cursor() as q:
    q.execute("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA='backup_parser_noop_fixture' AND TABLE_NAME='vlad_model100_missing_probe'")
    assert q.fetchone()[0]==1,'MISSING_SCHEMA_NOT_RESTORED_AFTER_BACKUP'
   result=dict(state='PASS',production_access=False,initializers=len(initializers),existing_tables_no_ddl=True,
               missing_table_deferred=True,gdelt_real_backup_lock_detected=True)
   print(json.dumps(result,sort_keys=True))
  finally:os.close(fd);control.close()
if __name__=='__main__':main()
