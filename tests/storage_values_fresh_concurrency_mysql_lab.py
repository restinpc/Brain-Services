"""Only previously failed fresh-factory concurrency and remaining failure guards."""
import concurrent.futures,hashlib,json,sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'shared'));sys.path.append('/brain/Brain-Services/shared')
from sqlalchemy import create_engine
from storage_values_bootstrap import bootstrap
from cache_helper import _ddl_for_table
SCHEMA='storage_prod_lab_values_fresh_v1'
engine=create_engine('mysql+mysqlconnector://root@localhost/'+SCHEMA,connect_args=dict(unix_socket='/home/brain-td08-lab/mysql.sock'))
with engine.connect() as c:
 assert tuple(c.exec_driver_sql('SELECT @@datadir,@@skip_networking,@@log_bin').fetchone())==('/home/brain-td08-lab/data-v2/',1,0)
 for t in ('ordinary_fresh_cache','complex_n2_fresh_cache','complex_n3_fresh_cache'):
  assert c.exec_driver_sql('SELECT COUNT(*) FROM `'+t+'`').scalar()==16
 assert not c.exec_driver_sql('SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s',(SCHEMA,'concurrent_fresh_cache_v2')).fetchone(),'FRESH_CASE_ALREADY_STARTED'
def create(_):
 with engine.connect() as c:return bootstrap(c,'concurrent_fresh_cache_v2',_ddl_for_table('concurrent_fresh_cache_v2'))
with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:out=list(pool.map(create,range(2)))
assert sorted(x['created'] for x in out)==[False,True]
class InjectViewFailure:
 def __init__(self,c):self.c=c
 def __getattr__(self,k):return getattr(self.c,k)
 def exec_driver_sql(self,sql,args=()):
  if sql.startswith('CREATE ALGORITHM'):raise OSError('isolated injected failure before view')
  return self.c.exec_driver_sql(sql,args)
with engine.connect() as c:
 try:bootstrap(InjectViewFailure(c),'failure_fresh_cache',_ddl_for_table('failure_fresh_cache'))
 except RuntimeError as e:assert str(e)=='VALUES_FRESH_CREATION_INCOMPLETE_NO_REPLAY'
 else:raise AssertionError('failure injection missing')
with engine.connect() as c:
 try:bootstrap(c,'failure_fresh_cache',_ddl_for_table('failure_fresh_cache'))
 except RuntimeError as e:assert str(e)=='VALUES_FRESH_PARTIAL_LAYOUT_REQUIRES_OPERATOR'
 else:raise AssertionError('partial layout reused')
with engine.connect() as c:
 c.exec_driver_sql('CREATE TABLE legacy_inline (id INT PRIMARY KEY,value TEXT)');c.exec_driver_sql("INSERT INTO legacy_inline VALUES(1,'unchanged')");c.commit()
with engine.connect() as c:assert bootstrap(c,'legacy_inline',_ddl_for_table('legacy_inline'))['layout']=='inline'
with engine.connect() as c:
 assert c.exec_driver_sql('SELECT value FROM legacy_inline').scalar()=='unchanged'
 c.exec_driver_sql('CREATE VIEW forged_view AS SELECT id FROM legacy_inline');c.commit()
with engine.connect() as c:
 try:bootstrap(c,'forged_view',_ddl_for_table('forged_view'))
 except RuntimeError as e:assert str(e)=='VALUES_FRESH_EXISTING_VIEW_UNVERIFIED'
 else:raise AssertionError('forged view accepted')
print(json.dumps(dict(state='PASS',concurrent_creators='one-create-one-validated',fresh_ordinary_n2_n3_prior_rows_exact=16,partial_ddl_fail_closed=True,no_partial_retry_or_cleanup=True,existing_inline_preserved=True,forged_view_rejected=True,production_changes=False)))
