"""Fresh schema factory guards with a stateful DDL/transaction test double."""
import ast,hashlib
from pathlib import Path
from types import SimpleNamespace
import unittest
ROOT=Path(__file__).resolve().parents[1]
tree=ast.parse((ROOT/'shared/storage_values_bootstrap.py').read_text(encoding='utf-8-sig'))
body=[n for n in tree.body if not isinstance(n,(ast.Import,ast.ImportFrom,ast.If))]
helper=ast.parse((ROOT/'shared/cache_helper.py').read_text(encoding='utf-8-sig'))
fn=next(n for n in helper.body if isinstance(n,ast.FunctionDef) and n.name=='_ddl_for_table')
scope=dict(hashlib=hashlib,re=__import__('re'),FORMAT='values-exact-v1',REGISTRY='brain_storage_values_layout',ident=lambda s:'`'+s+'`' if __import__('re').fullmatch('[A-Za-z0-9_]{1,64}',s) else (_ for _ in ()).throw(ValueError('identifier')),PayloadStore=lambda *a:SimpleNamespace(ddl=lambda:('CREATE TABLE brain_storage_payload (id fake)',)))
exec(compile(ast.Module(body=body+[fn],type_ignores=[]),'<actual bootstrap>','exec'),scope)


class Result:
 def __init__(self,rows):self.rows=rows
 def fetchall(self):return self.rows
 def close(self):pass


class DB:
 def __init__(self):self.kinds={};self.registry={};self.sql=[];self.views={};self.commits=0;self.rolled=0;self.locks=0;self.fail=None;self.invalidated=False
 def in_transaction(self):return False
 def commit(self):self.commits+=1
 def rollback(self):self.rolled+=1
 def invalidate(self):self.invalidated=True
 def exec_driver_sql(self,sql,args=()):
  sql=sql.strip();self.sql.append(sql)
  if self.fail and self.fail in sql:raise OSError('injected unknown outcome')
  if sql=='SELECT DATABASE()':return Result([('fixture',)])
  if 'SELECT TABLE_TYPE' in sql:return Result([(self.kinds[args[0]],)] if args[0] in self.kinds else [])
  if 'GET_LOCK' in sql:self.locks+=1;return Result([(1,)])
  if 'RELEASE_LOCK' in sql:self.locks-=1;return Result([(1,)])
  if 'SELECT COLUMN_NAME' in sql:
   if args[0]=='brain_storage_payload':return Result([('id','bigint','bigint unsigned','NO','auto_increment',None),('sha','binary','binary(32)','NO','',None),('body','longblob','longblob','NO','',None)])
   cols=scope['REGISTRY_COLUMNS'];types=['varchar(64)','varchar(64)','varchar(32)','binary(32)','bigint','varchar(48)','binary(32)'];return Result([(c,t.split('(')[0],t,'YES' if c=='trigger_tag' else 'NO','','ascii' if t.startswith('varchar') else None) for c,t in zip(cols,types)])
  if sql.startswith('SHOW INDEX FROM `brain_storage_values_layout`'):return Result([('registry',0,'PRIMARY',1,'logical_table',None,None,None)])
  if sql.startswith('SHOW INDEX'):return Result([('pool',0,'PRIMARY',1,'id',None,None,None),('pool',0,'sha',1,'sha',None,None,None)])
  if sql.startswith('CREATE TABLE'):
   name=sql.split()[2].strip('`').split('.')[-1].strip('`');self.kinds[name]='BASE TABLE';return Result([])
  if 'SELECT logical_table' in sql:return Result([(args[0],)] if args[0] in self.registry else [])
  if 'SELECT COLLATION_NAME' in sql:return Result([('utf8mb4_0900_ai_ci',)])
  if sql.startswith('CREATE ALGORITHM'):
   name=sql.split(' VIEW `')[1].split('`')[0];self.kinds[name]='VIEW';self.views[name]=sql.split(' AS ',1)[1];return Result([])
  if 'SELECT VIEW_DEFINITION' in sql:return Result([(self.views[args[0]],)])
  if sql.startswith('INSERT INTO `brain_storage_values_layout`'):self.registry[args[0]]=args;return Result([])
  if 'SELECT l.ref_table' in sql:
   r=self.registry.get(args[0]);return Result([(r[1],r[2],r[3],self.views[args[0]])] if r else [])
  raise AssertionError(sql)


class FreshValuesTests(unittest.TestCase):
 def create(self,db,name):return scope['bootstrap'](db,name,scope['_ddl_for_table'](name))
 def test_existing_text_pool_reuses_direct_utf8_read_path(self):
  class TextPool(DB):
   def exec_driver_sql(self,sql,args=()):
    result=super().exec_driver_sql(sql,args)
    if 'SELECT COLUMN_NAME' in sql and args[0]=='brain_storage_payload':
     result.rows[-1]=('body','longtext','longtext','NO','','utf8mb4')
    return result
  for db,expression in ((DB(),'CONVERT(p.body USING utf8mb4)'),(TextPool(),'p.body COLLATE')):
   self.create(db,'new')
   view=next(q for q in db.sql if q.startswith('CREATE ALGORITHM'))
   self.assertIn(expression,view)
   if isinstance(db,TextPool):self.assertNotIn('CONVERT(',view)
 def test_fresh_ordinary_n2_n3_all_schema_driven(self):
  db=DB()
  for name in ('vlad_values_cache_svc9991','arbitrary_complex_n2_cache','complex_n3_any_identifier'):
   result=self.create(db,name);self.assertEqual(result['layout'],'values-exact-v1');self.assertTrue(result['created']);self.assertEqual(db.kinds[name],'VIEW')
   ddl=next(q for q in db.sql if q.startswith('CREATE TABLE `'+result['ref_table']+'`'))
   self.assertIn('AUTO_INCREMENT',ddl);self.assertIn('UNIQUE KEY uq_cache',ddl);self.assertIn('FOREIGN KEY (payload_id)',ddl);self.assertNotIn('result_json MEDIUMTEXT',ddl)
  self.assertEqual(sum('CREATE TABLE ' in q and 'brain_storage_payload' in q and not 'FOREIGN KEY' in q for q in db.sql),1)
  self.assertEqual(db.locks,0);self.assertEqual(db.commits,3)
 def test_existing_inline_is_not_changed(self):
  db=DB();db.kinds['old']='BASE TABLE';self.assertEqual(self.create(db,'old')['layout'],'inline');self.assertFalse(any(q.startswith('CREATE') for q in db.sql))
 def test_idempotent_registered_view(self):
  db=DB();self.create(db,'new');commits=db.commits;self.assertFalse(self.create(db,'new')['created']);self.assertEqual(db.commits,commits)
 def test_forged_view_fails_closed(self):
  db=DB();db.kinds['new']='VIEW'
  with self.assertRaisesRegex(RuntimeError,'EXISTING_VIEW_UNVERIFIED'):self.create(db,'new')
 def test_partial_ref_does_not_get_deleted_or_reused(self):
  db=DB();refs='fvalues_'+hashlib.sha256(b'fixture.new').hexdigest()[:16]+'_ref';db.kinds[refs]='BASE TABLE'
  with self.assertRaisesRegex(RuntimeError,'PARTIAL_LAYOUT_REQUIRES_OPERATOR'):self.create(db,'new')
  self.assertFalse(any('DROP ' in q for q in db.sql));self.assertEqual(db.locks,0)
 def test_unknown_ddl_outcome_never_replayed(self):
  db=DB();db.fail='CREATE ALGORITHM'
  with self.assertRaisesRegex(RuntimeError,'CREATION_INCOMPLETE_NO_REPLAY'):self.create(db,'new')
  self.assertEqual(sum(q.startswith('CREATE ALGORITHM') for q in db.sql),1);self.assertEqual(db.commits,0);self.assertEqual(db.locks,0)
 def test_explicit_generated_names_do_not_reuse_existing_global_base(self):
  import asyncio,sys
  from unittest.mock import patch
  from types import ModuleType
  fn=next(n for n in helper.body if isinstance(n,ast.AsyncFunctionDef) and n.name=='ensure_cache_table')
  fn.decorator_list=[];db=DB();db.kinds['vlad_values_cache']='BASE TABLE';seen=[]
  module=ModuleType('storage_values_bootstrap')
  async def transport(engine,table,ddl):seen.append(table);return scope['bootstrap'](db,table,ddl)
  module.ensure_fresh_cache=transport
  ctx=dict(AsyncEngine=object,_DEFAULT_CACHE_TABLE='vlad_values_cache',_ddl_for_table=scope['_ddl_for_table'])
  exec(compile(ast.Module(body=[fn],type_ignores=[]),'<actual ensure_cache_table>','exec'),ctx)
  with patch.dict(sys.modules,{'storage_values_bootstrap':module}):
   for port in (31001,31002,31003):asyncio.run(ctx['ensure_cache_table'](None,'vlad_values_cache_svc'+str(port)))
  self.assertEqual(len(seen),3);self.assertEqual(db.kinds['vlad_values_cache'],'BASE TABLE')
  self.assertTrue(all(db.kinds[t]=='VIEW' for t in seen))
 def test_bad_pool_capability_fails_no_inline_fallback(self):
  class Bad(DB):
   def exec_driver_sql(self,sql,args=()):
    if sql=='SHOW INDEX FROM brain_storage_payload':return Result([('pool',0,'PRIMARY',1,'id',None,None,None),('pool',0,'sha_plus_body',1,'sha',None,None,None),('pool',0,'sha_plus_body',2,'body',None,None,None)])
    return super().exec_driver_sql(sql,args)
  db=Bad()
  with self.assertRaisesRegex(RuntimeError,'POOL_INDEX_MISMATCH'):self.create(db,'new')
  self.assertFalse(any(q.startswith('CREATE ALGORITHM') for q in db.sql))
 def test_startup_fresh_contract_errors_propagate_inline_errors_keep_old_behavior(self):
  import asyncio
  for path in ('shared/brain_framework.py','33/server.py','34/server.py'):
   tree=ast.parse((ROOT/path).read_text(encoding='utf-8-sig'))
   block=next(n for n in ast.walk(tree) if isinstance(n,ast.Try) and any(isinstance(c,ast.Call) and isinstance(c.func,ast.Name) and c.func.id=='ensure_cache_table' for x in n.body for c in ast.walk(x)))
   fn=ast.AsyncFunctionDef(name='exercise',args=ast.arguments(posonlyargs=[],args=[],kwonlyargs=[],kw_defaults=[],defaults=[]),body=[block],decorator_list=[])
   mod=ast.fix_missing_locations(ast.Module(body=[fn],type_ignores=[]))
   for error,raises in [(RuntimeError('VALUES_FRESH_CREATION_INCOMPLETE_NO_REPLAY'),True),(OSError('old inline connection failure'),False)]:
    async def ensure(*args):raise error
    ctx=dict(ensure_cache_table=ensure,engine_vlad=None,s=SimpleNamespace(engine_cache=None,cache_table='new',NODE_NAME='test'),NODE_NAME='test',log=lambda *a,**k:None)
    exec(compile(mod,'<actual startup guard>','exec'),ctx)
    if raises:
     with self.assertRaisesRegex(RuntimeError,'VALUES_FRESH_'):asyncio.run(ctx['exercise']())
    else:asyncio.run(ctx['exercise']())
 def test_template_calls_common_factory_no_model_id_enablement(self):
  source=(ROOT/'shared/cache_helper.py').read_text(encoding='utf-8-sig');start=source.index('async def ensure_cache_table(');end=source.index('async def load_service_url',start)
  self.assertIn('ensure_fresh_cache(engine_vlad, table_name, _ddl_for_table(table_name))',source[start:end])
  self.assertNotIn('SERVICE_ID',source[start:end]);self.assertNotIn('model_id',source[start:end])

if __name__=='__main__':unittest.main()
