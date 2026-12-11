"""Opt-in real-MySQL transaction/replay/rollback regression on the TD-08 lab.
Requires the separately verified td08_gdelt.full_dynamic fixture.
Never loads production configuration or credentials.
"""
import os
import unittest

@unittest.skipUnless(os.environ.get("BRAIN_TD08_LAB_TEST") == "1", "private TD-08 fixture required")
class GdeltCompactionMysqlTests(unittest.TestCase):
 def test_transaction_replay_and_exact_native_json_rollback(self):
  import json,sys,uuid
  from pathlib import Path
  import pymysql
  sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'parser'))
  import gdelt_payload_compaction as m
  db=pymysql.connect(unix_socket='/home/brain-td08-lab/mysql.sock',user='root',autocommit=True,charset='utf8mb4')
  c=db.cursor()
  def guard():
   c.execute('SELECT @@datadir,@@server_id,@@skip_networking,@@log_bin')
   assert c.fetchone()==('/home/brain-td08-lab/data-v2/',8808,1,0)
  guard()
  schema='td08_gdelt_migration_'+uuid.uuid4().hex[:12]
  c.execute('CREATE DATABASE `'+schema+'`');db.select_db(schema)
  c.execute('CREATE TABLE source LIKE td08_gdelt.full_dynamic')
  c.execute('INSERT INTO source SELECT * FROM td08_gdelt.full_dynamic')
  c.execute("SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA='td08_gdelt_migration_v2' AND TABLE_NAME='source' ORDER BY ORDINAL_POSITION")
  cols=[x[0] for x in c.fetchall()]
  def snapshot():
   c.execute('SELECT '+','.join('HEX(`'+x+'`)' for x in cols)+' FROM source ORDER BY id');return c.fetchall()
  original=snapshot()
  c.execute('SELECT MIN(id),MAX(id),COUNT(*) FROM source');low,high,count=c.fetchone()
  m.prepare(db,'archive',guard=guard)
  calls=0
  def interrupt_before_commit():
   nonlocal calls
   guard();calls+=1
   if calls==2:raise KeyboardInterrupt('simulated before commit')
  try:m.batch(db,'source','archive',after_id=0,through_id=high,limit=19,guard=interrupt_before_commit)
  except KeyboardInterrupt:pass
  else:raise AssertionError('missing failure')
  assert snapshot()==original
  c.execute('SELECT COUNT(*) FROM archive');assert c.fetchone()[0]==0
  cursor=0;receipts=[]
  while cursor<high:
   receipt=m.batch(db,'source','archive',after_id=cursor,through_id=high,limit=19,guard=guard)
   receipts.append(receipt);cursor=receipt['cursor']
  compact=snapshot();assert len(compact)==count
  raw=cols.index('raw_payload')
  assert all(a[:raw]+a[raw+1:]==b[:raw]+b[raw+1:] for a,b in zip(original,compact))
  assert compact!=original
  replay=m.batch(db,'source','archive',after_id=0,through_id=high,limit=512,guard=guard)
  assert snapshot()==compact and replay['affected_rows']==0
  # The same advisory lock used by Model100 and the writer blocks this migration.
  other=pymysql.connect(unix_socket='/home/brain-td08-lab/mysql.sock',user='root',autocommit=True)
  with other.cursor() as q:q.execute('SELECT GET_LOCK(%s,0)',(m.GDELT_SOURCE_LOCK,));assert q.fetchone()[0]==1
  try:m.batch(db,'source','archive',after_id=0,through_id=high,guard=guard)
  except RuntimeError as e:assert str(e)=='GDELT_SOURCE_SNAPSHOT_LOCK_BUSY'
  else:raise AssertionError('lock bypass')
  other.close()
  # A payload modified outside the owner lock must not be overwritten on rollback.
  c.execute('SELECT MIN(id) FROM archive');low=c.fetchone()[0];assert low is not None
  c.execute('UPDATE source SET raw_payload=JSON_OBJECT("conflict",1) WHERE id=%s',(low,))
  try:m.batch(db,'source','archive',after_id=0,through_id=high,limit=512,rollback=True,guard=guard)
  except RuntimeError as e:assert str(e)=='GDELT_ROLLBACK_CONFLICT'
  else:raise AssertionError('CAS bypass')
  # Restore the exact compact value from the archived original via native JSON.
  c.execute('UPDATE source s JOIN archive a ON a.id=s.id SET s.raw_payload=a.raw_payload WHERE s.id=%s',(low,))
  c.execute('UPDATE source s SET s.raw_payload=('+m.projection_sql()+') WHERE s.id=%s',(low,))
  cursor=0
  while cursor<high:
   receipt=m.batch(db,'source','archive',after_id=cursor,through_id=high,limit=17,rollback=True,guard=guard);cursor=receipt['cursor']
  assert snapshot()==original,'native JSON or any other column changed after rollback'
  m.batch(db,'source','archive',after_id=0,through_id=high,limit=512,rollback=True,guard=guard)
  assert snapshot()==original
  # Corrupt archives fail closed even when a previous rollback completed.
  c.execute('UPDATE archive SET raw_payload=JSON_OBJECT("tampered",1) WHERE id=%s',(low,))
  try:m.batch(db,'source','archive',after_id=0,through_id=high,limit=512,rollback=True,guard=guard)
  except RuntimeError as e:assert str(e)=='GDELT_ARCHIVE_INTEGRITY_FAILED'
  else:raise AssertionError('archive integrity bypass')
  assert snapshot()==original
  # Invalid historical rows keep their full raw source, including diagnostics.
  c.execute('CREATE TABLE legacy LIKE source');c.execute('INSERT INTO legacy SELECT * FROM source')
  c.execute('UPDATE legacy SET feature_parse_errors=JSON_ARRAY(JSON_OBJECT("column","test"))')
  m.prepare(db,'legacy_archive',guard=guard)
  r=m.batch(db,'legacy','legacy_archive',after_id=0,through_id=high,limit=512,guard=guard)
  assert r['affected_rows']==0
  c.execute('SELECT COUNT(*) FROM legacy_archive');assert c.fetchone()[0]==0
  proof={'state':'GDELT_TRANSACTION_RESUME_ROLLBACK_PASS','rows':count,'batches':receipts,'checks':['all non-RAW columns exact HEX','all columns exact HEX after rollback','failure before commit atomic','lost-response replay idempotent','source snapshot lock respected','rollback conflict fails closed','rollback replay idempotent','legacy parse-error payload preserved','corrupt archive fails closed'],'production_mutations':False}
  Path('/home/brain-td08-lab/gdelt-migration-proof-v3.json').write_text(json.dumps(proof,indent=2));print(json.dumps(proof))

if __name__ == "__main__":
 unittest.main()
