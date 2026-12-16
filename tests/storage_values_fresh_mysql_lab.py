"""Targeted fresh-cache integration on isolated MySQL only, no production reads."""
import asyncio,hashlib,json,sys,concurrent.futures
from pathlib import Path
from datetime import datetime
ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'shared'));sys.path.append('/brain/Brain-Services/shared')
from sqlalchemy import create_engine,text
from sqlalchemy.ext.asyncio import create_async_engine
from cache_helper import ensure_cache_table
from storage_values_bootstrap import bootstrap
from storage_values_native import insert_rows
from cache_helper import _ddl_for_table
SCHEMA='storage_prod_lab_values_fresh_v1'
SOCKET='/home/brain-td08-lab/mysql.sock'
BASE='mysql+mysqlconnector://root@localhost/'
admin=create_engine(BASE,connect_args=dict(unix_socket=SOCKET))
with admin.connect() as c:
 assert tuple(c.exec_driver_sql('SELECT @@datadir,@@skip_networking,@@log_bin').fetchone())==('/home/brain-td08-lab/data-v2/',1,0)
 assert not c.exec_driver_sql('SELECT 1 FROM information_schema.SCHEMATA WHERE SCHEMA_NAME=%s',(SCHEMA,)).fetchone(),'FRESH_LAB_ALREADY_EXISTS_NO_RETRY'
 c.exec_driver_sql('CREATE DATABASE '+SCHEMA+' CHARACTER SET utf8mb4');c.commit()
engine=create_engine(BASE+SCHEMA,connect_args=dict(unix_socket=SOCKET))
async_engine=create_async_engine('mysql+aiomysql://root@localhost/'+SCHEMA,connect_args=dict(unix_socket=SOCKET))
# Use existing isolated real codec bytes, never export production rows.
with admin.connect() as c:
 bodies=[r[0] for r in c.exec_driver_sql('SELECT result_json FROM storage_architecture_20261215_v1.values8904_original ORDER BY id LIMIT 16')]
assert bodies and all(isinstance(s,str) for s in bodies)

async def checks():
 results=[]
 for name in ('ordinary_fresh_cache','complex_n2_fresh_cache','complex_n3_fresh_cache'):
  await ensure_cache_table(async_engine,name)
  await ensure_cache_table(async_engine,name)
  data=[dict(url='http://isolated',pair=1,day=0,dv=datetime(2026,1,1,0,i),ph=hashlib.md5(str(i).encode()).hexdigest(),pj='{"precision":"0.12345678901234567890123456789"}',rj=b) for i,b in enumerate(bodies)]
  async with async_engine.begin() as c:await insert_rows(c,name,data)
  async with async_engine.begin() as c:await insert_rows(c,name,data)
  async with async_engine.connect() as c:
   rows=(await c.execute(text('SELECT result_json,params_json FROM `'+name+'` ORDER BY id'))).fetchall()
   assert [r[0] for r in rows]==bodies and all(r[1]==data[i]['pj'] for i,r in enumerate(rows))
  async with async_engine.connect() as c:
   tx=await c.begin();await insert_rows(c,name,[dict(data[0],url='rollback')]);await tx.rollback()
  async with async_engine.connect() as c:assert (await c.execute(text('SELECT COUNT(*) FROM `'+name+'`'))).scalar()==len(bodies)
  results.append(dict(name=name,rows_exact=len(rows),codec_bytes_sha256=hashlib.sha256(''.join(bodies).encode()).hexdigest(),native_insert_duplicate_rollback=True))
 await async_engine.dispose()
 return results
results=asyncio.run(checks())
def concurrent_create(_):
 with engine.connect() as c:return bootstrap(c,'concurrent_fresh_cache',_ddl_for_table('concurrent_fresh_cache'))
with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:out=list(pool.map(concurrent_create,range(2)))
assert sorted(x['created'] for x in out)==[False,True]
with engine.connect() as c:
 c.exec_driver_sql('CREATE TABLE legacy_inline (id INT PRIMARY KEY,value TEXT)');c.exec_driver_sql("INSERT INTO legacy_inline VALUES(1,'unchanged')");c.commit()
assert concurrent_create is not None
with engine.connect() as c:assert bootstrap(c,'legacy_inline',_ddl_for_table('legacy_inline'))['layout']=='inline'
with engine.connect() as c:
 assert c.exec_driver_sql('SELECT value FROM legacy_inline').scalar()=='unchanged'
 c.exec_driver_sql('CREATE VIEW forged_view AS SELECT id FROM legacy_inline');c.commit()
try:
 with engine.connect() as c:bootstrap(c,'forged_view',_ddl_for_table('forged_view'))
except RuntimeError as e:assert str(e)=='VALUES_FRESH_EXISTING_VIEW_UNVERIFIED'
else:raise AssertionError('forged view accepted')
print(json.dumps(dict(state='PASS',schema=SCHEMA,scenarios=results,concurrent_creators='one-create-one-validated',existing_inline_preserved=True,forged_view_rejected=True,production_reads=False,production_changes=False,full_model_training_verified=False)))
