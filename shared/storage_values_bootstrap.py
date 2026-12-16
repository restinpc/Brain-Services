"""Create missing /values caches in the exact shared layout from birth.

Existing inline tables are never migrated. DDL implicitly commits in MySQL:
partial/unknown creation fails closed without deleting artifacts or retrying.
One schema lease serializes cooperating factories until registry commit.
"""
import hashlib
import re
if __package__:
 from .db_runtime import connection_scope,run_sync_query
 from .storage_payloads import PayloadStore
 from .storage_values_native import FORMAT,REGISTRY,ident
else:
 from db_runtime import connection_scope,run_sync_query
 from storage_payloads import PayloadStore
 from storage_values_native import FORMAT,REGISTRY,ident

COLUMNS=('id','service_url','pair','day_flag','date_val','params_hash','params_json','result_json','created_at')
REGISTRY_COLUMNS=('logical_table','ref_table','format_version','view_sha256','copy_cursor','trigger_tag','source_ddl_sha256')


def _rows(db,sql,args=()):
 result=db.exec_driver_sql(sql,tuple(args))
 try:return list(result.fetchall())
 finally:result.close()


def _execute(db,sql,args=()):
 result=db.exec_driver_sql(sql,tuple(args));result.close()


def _kind(db,table):
 rows=_rows(db,'SELECT TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s',(table,))
 return rows[0][0] if rows else None


def _columns(db,table):
 return _rows(db,'SELECT COLUMN_NAME,DATA_TYPE,COLUMN_TYPE,IS_NULLABLE,EXTRA,CHARACTER_SET_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s ORDER BY ORDINAL_POSITION',(table,))


def _validate_shared(db):
 pool=_columns(db,'brain_storage_payload')
 if (tuple(r[0] for r in pool)!=('id','sha','body') or pool[0][1]!='bigint'
     or 'unsigned' not in pool[0][2] or 'auto_increment' not in pool[0][4]
     or pool[1][2]!='binary(32)' or pool[2][1] not in ('longblob','longtext')
     or (pool[2][1]=='longtext' and pool[2][5]!='utf8mb4') or any(r[3]!='NO' for r in pool)):
  raise RuntimeError('VALUES_FRESH_POOL_SCHEMA_MISMATCH')
 indexes=_rows(db,'SHOW INDEX FROM brain_storage_payload')
 unique={}
 for r in indexes:
  if r[1]==0:unique.setdefault(r[2],[]).append((r[4],r[7]))
 if unique.get('PRIMARY')!=[('id',None)] or [('sha',None)] not in unique.values():
  raise RuntimeError('VALUES_FRESH_POOL_INDEX_MISMATCH')
 registry=_columns(db,REGISTRY)
 expected=('varchar(64)','varchar(64)','varchar(32)','binary(32)','bigint','varchar(48)','binary(32)')
 if (tuple(r[0] for r in registry)!=REGISTRY_COLUMNS
     or any(re.sub(r'bigint\(\d+\)','bigint',r[2])!=typ for r,typ in zip(registry,expected))
     or any(r[3]!=('YES' if r[0]=='trigger_tag' else 'NO') for r in registry)):
  raise RuntimeError('VALUES_FRESH_REGISTRY_SCHEMA_MISMATCH')
 registry_indexes=_rows(db,'SHOW INDEX FROM '+ident(REGISTRY))
 primary=[r for r in registry_indexes if r[2]=='PRIMARY']
 if len(primary)!=1 or primary[0][1]!=0 or primary[0][4]!='logical_table' or primary[0][7] is not None:
  raise RuntimeError('VALUES_FRESH_REGISTRY_INDEX_MISMATCH')
 return pool[2][1]


def _validate_view(db,table):
 rows=_rows(db,f'SELECT l.ref_table,l.format_version,l.view_sha256,v.VIEW_DEFINITION FROM {ident(REGISTRY)} l JOIN information_schema.VIEWS v ON v.TABLE_SCHEMA=DATABASE() AND v.TABLE_NAME=l.logical_table WHERE l.logical_table=%s',(table,))
 if (len(rows)!=1 or rows[0][1]!=FORMAT or not rows[0][3]
     or hashlib.sha256(rows[0][3].encode()).digest()!=bytes(rows[0][2])):
  raise RuntimeError('VALUES_FRESH_EXISTING_VIEW_UNVERIFIED')
 ident(rows[0][0])
 if rows[0][0] in (table,REGISTRY,'brain_storage_payload') or _kind(db,rows[0][0])!='BASE TABLE':
  raise RuntimeError('VALUES_FRESH_EXISTING_REFERENCE_INVALID')
 return rows[0][0]


def bootstrap(db,table,logical_ddl):
 """Dedicated connection only; owns DDL+registration commit, never retries."""
 ident(table)
 if db.in_transaction():raise RuntimeError('VALUES_FRESH_DEDICATED_CONNECTION_REQUIRED')
 schema=_rows(db,'SELECT DATABASE()')[0][0];ident(schema)
 lock='values-fresh:'+hashlib.sha256(schema.encode()).hexdigest()[:48]
 acquired=False
 fresh=False
 try:
  kind=_kind(db,table)
  if kind=='BASE TABLE':return dict(created=False,layout='inline')
  if kind not in (None,'VIEW'):raise RuntimeError('VALUES_FRESH_TABLE_TYPE')
  fresh=kind is None
  acquired=_rows(db,'SELECT GET_LOCK(%s,5)',(lock,))[0][0]==1
  if not acquired:raise RuntimeError('VALUES_FRESH_CREATION_LEASE_BUSY')
  # The initial dictionary read may own an RR snapshot from before the winner
  # committed. Named leases survive rollback; refresh before checking again.
  db.rollback()
  kind=_kind(db,table)
  if kind=='BASE TABLE':return dict(created=False,layout='inline')
  if kind=='VIEW':return dict(created=False,layout=FORMAT,ref_table=_validate_view(db,table))
  refs='fvalues_'+hashlib.sha256((schema+'.'+table).encode()).hexdigest()[:16]+'_ref'
  if _kind(db,refs) is not None:raise RuntimeError('VALUES_FRESH_PARTIAL_LAYOUT_REQUIRES_OPERATOR')
  if _kind(db,'brain_storage_payload') is None:_execute(db,PayloadStore(None,schema).ddl()[0])
  if _kind(db,REGISTRY) is None:
   _execute(db,f'''CREATE TABLE {ident(REGISTRY)} (
    logical_table VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    ref_table VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    format_version VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    view_sha256 BINARY(32) NOT NULL,copy_cursor BIGINT NOT NULL DEFAULT 0,
    trigger_tag VARCHAR(48) CHARACTER SET ascii COLLATE ascii_bin NULL,
    source_ddl_sha256 BINARY(32) NOT NULL) ENGINE=InnoDB''')
  body_type=_validate_shared(db)
  if _rows(db,f'SELECT logical_table FROM {ident(REGISTRY)} WHERE logical_table=%s',(table,)):
   raise RuntimeError('VALUES_FRESH_PARTIAL_LAYOUT_REQUIRES_OPERATOR')
  # Reuse the canonical logical DDL; replace only the body with its exact ref.
  header='CREATE TABLE IF NOT EXISTS '+ident(table)
  if header not in logical_ddl or len(re.findall(r'result_json\s+MEDIUMTEXT\s+NOT NULL',logical_ddl))!=1:
   raise RuntimeError('VALUES_FRESH_LOGICAL_SCHEMA_CONTRACT')
  ddl=logical_ddl.replace(header,'CREATE TABLE '+ident(refs),1)
  ddl=re.sub(r'result_json\s+MEDIUMTEXT\s+NOT NULL','payload_id BIGINT UNSIGNED NOT NULL',ddl)
  ddl=ddl.replace(') ENGINE=',', FOREIGN KEY (payload_id) REFERENCES brain_storage_payload(id)) ENGINE=',1)
  _execute(db,ddl)
  collation=_rows(db,'SELECT COLLATION_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND COLUMN_NAME=\'params_json\'',(refs,))[0][0];ident(collation)
  if not collation.startswith('utf8mb4_'):raise RuntimeError('VALUES_FRESH_UTF8MB4_SCHEMA_REQUIRED')
  # Reuse the proven direct-text read path; shared binary pools retain decoding.
  body='p.body' if body_type=='longtext' else 'CONVERT(p.body USING utf8mb4)'
  expressions=[body+' COLLATE '+ident(collation)+' AS result_json' if c=='result_json' else 'r.'+ident(c) for c in COLUMNS]
  _execute(db,f'CREATE ALGORITHM=MERGE SQL SECURITY INVOKER VIEW {ident(table)} AS SELECT '+','.join(expressions)+f' FROM {ident(refs)} r STRAIGHT_JOIN brain_storage_payload p ON p.id=r.payload_id')
  definition=_rows(db,'SELECT VIEW_DEFINITION FROM information_schema.VIEWS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s',(table,))[0][0]
  _execute(db,f'INSERT INTO {ident(REGISTRY)} (logical_table,ref_table,format_version,view_sha256,source_ddl_sha256) VALUES (%s,%s,%s,%s,%s)',(table,refs,FORMAT,hashlib.sha256(definition.encode()).digest(),hashlib.sha256(logical_ddl.encode()).digest()))
  db.commit() # Publish the hash registration before releasing the schema lease.
  _validate_view(db,table)
  return dict(created=True,layout=FORMAT,ref_table=refs)
 except BaseException as error:
  db.rollback()
  if fresh and not isinstance(error,(KeyboardInterrupt,SystemExit)) and not (isinstance(error,RuntimeError) and str(error).startswith('VALUES_FRESH_')):
   raise RuntimeError('VALUES_FRESH_CREATION_INCOMPLETE_NO_REPLAY') from error
  raise
 finally:
  try:
   if acquired:
    if _rows(db,'SELECT RELEASE_LOCK(%s)',(lock,))[0][0]!=1:raise RuntimeError('VALUES_FRESH_CREATION_LEASE_LOST')
   db.rollback()
  except BaseException:
   db.invalidate();raise


async def ensure_fresh_cache(engine,table,logical_ddl):
 async with connection_scope(engine) as connection:
  return await run_sync_query(connection,lambda db:bootstrap(db,table,logical_ddl),timeout=120)
