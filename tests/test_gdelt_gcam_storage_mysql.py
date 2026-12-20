"""Opt-in actual MySQL codec, native delta, writer replay and archive restore."""
import os
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
import uuid


@unittest.skipUnless(os.environ.get('BRAIN_GCAM_LAB')=='1', 'isolated GCAM lab required')
class GcamMysqlTests(unittest.TestCase):
    def test_native_copy_late_commit_delete_and_actual_writer(self):
        import mysql.connector
        import pymysql
        sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'parser'))
        import GDELT as gd
        import gdelt_tablespace_delta as delta
        from gdelt_gcam_storage import decode_gcam
        options=dict(unix_socket='/home/brain-td08-lab/mysql.sock',user='root',charset='utf8mb4')
        db=pymysql.connect(**options,autocommit=True)
        q=db.cursor();q.execute('SET SESSION sql_log_bin=0')
        def guard():
            q.execute('SELECT @@server_id,@@datadir,@@skip_networking,@@log_bin')
            self.assertEqual(q.fetchone(),(8808,'/home/brain-td08-lab/data-v2/',1,0))
        guard();schema='gcam_zlib_test_'+uuid.uuid4().hex[:12]
        q.execute('SELECT CAST(gcam AS CHAR CHARACTER SET utf8mb4),COMPRESS(CAST(gcam AS CHAR CHARACTER SET utf8mb4)) FROM gdelt_cold_20261220_v1.baseline ORDER BY id')
        native=q.fetchall();self.assertEqual(len(native),1056)
        for text,packed in native:self.assertEqual(decode_gcam(packed),text)
        q.execute('CREATE DATABASE '+schema)
        source=schema+'.source';target=schema+'.sasha_gdelt_news';journal=schema+'.journal'
        q.execute('CREATE TABLE '+source+' LIKE gdelt_cold_20261220_v1.baseline')
        q.execute('INSERT INTO '+source+' SELECT * FROM gdelt_cold_20261220_v1.baseline ORDER BY id LIMIT 96')
        q.execute('CREATE TABLE '+target+' LIKE '+source)
        q.execute("ALTER TABLE "+target+" MODIFY gcam LONGBLOB COMMENT 'brain:gcam:zlib-v1'")
        delta.prepare_journal(db,source,journal,guard=guard)
        q.execute('SELECT id FROM '+source+' ORDER BY id');ids=[r[0] for r in q.fetchall()]
        legacy=schema+'.legacy_copy'
        q.execute('CREATE TABLE '+legacy+' LIKE '+source)
        delta.sync_ids(db,source,legacy,ids,compact=False,guard=guard)
        q.execute('SELECT * FROM '+source+' ORDER BY id');original=q.fetchall()
        q.execute('SELECT * FROM '+legacy+' ORDER BY id');self.assertEqual(q.fetchall(),original)
        for start in range(0,len(ids),32):
            delta.sync_ids(db,source,target,ids[start:start+32],compact=False,gcam_zlib=True,guard=guard)
        # A low-ID transaction commits after the initial copy cursor passed it.
        late=pymysql.connect(**options,autocommit=False)
        with late.cursor() as c:
            c.execute("UPDATE "+source+" SET headline='late committed revision' WHERE id=%s",(ids[0],))
        q.execute('DELETE FROM '+source+' WHERE id=%s',(ids[1],))
        late.commit();late.close()
        q.execute('UPDATE '+source+' SET id=%s WHERE id=%s',(max(ids)+100,ids[2]))
        q.execute('SELECT id FROM '+journal+' ORDER BY id');changed=[r[0] for r in q.fetchall()]
        delta.sync_ids(db,source,target,changed,compact=False,gcam_zlib=True,guard=guard)
        q.execute('SHOW COLUMNS FROM '+source);columns=[r[0] for r in q.fetchall()]
        eq=' AND '.join('(CAST(s.`'+x+'` AS BINARY)<=>'+('UNCOMPRESS(t.gcam)' if x=='gcam' else 'CAST(t.`'+x+'` AS BINARY)')+')' for x in columns)
        q.execute('SELECT COUNT(*),SUM(NOT('+eq+')) FROM '+source+' s JOIN '+target+' t USING(id)')
        self.assertEqual(tuple(map(int,q.fetchone())),(95,0))
        writer=mysql.connector.connect(**options,database=schema,autocommit=False,time_zone='+00:00')
        sink=object.__new__(gd.NewsSink);sink.conn=writer;sink.out=None;sink.table='sasha_gdelt_news';sink.state='sasha_gdelt_news_state'
        sink.args=SimpleNamespace(recent_hours=1,batch_size=128)
        q.execute("ALTER TABLE "+target+" COMMENT='brain:gcam-migration:lab'")
        with self.assertRaisesRegex(RuntimeError,'GDELT_STORAGE_MIGRATION_IN_PROGRESS'):
            sink.ensure_table()
        writer.rollback()
        q.execute('SELECT COUNT(*) FROM '+target);self.assertEqual(q.fetchone(),(95,))
        q.execute("ALTER TABLE "+target+" COMMENT=''")
        sink.ensure_table();self.assertTrue(sink.gcam_compressed)
        row=gd.record('gdelt','article_metadata',{'GCAM':'c1.1:-0.0,c2.2:1.2345678901234567'},
            available_at=gd.timestamp('20261220120000'),gcam={'c1.1':-0.0,'c2.2':1.2345678901234567})
        sink.save_rows([row])
        q.execute('SELECT id,loaded_at,gcam FROM '+target+' WHERE record_key=%s',(row['record_key'],));before=q.fetchone()
        self.assertEqual(decode_gcam(before[2]),gd.json_text(row['gcam']))
        self.assertEqual(sink.append_recent_rows([row]),[])
        q.execute('SELECT id,loaded_at,gcam FROM '+target+' WHERE record_key=%s',(row['record_key'],));self.assertEqual(q.fetchone(),before)
        row['headline']='revision';sink.save_rows([row])
        q.execute('SELECT loaded_at,headline FROM '+target+' WHERE record_key=%s',(row['record_key'],));self.assertEqual(q.fetchone(),(before[1],'revision'))
        writer.close();db.close()
        print('GCAM_NATIVE_DELTA_WRITER_PASS schema='+schema)


if __name__=='__main__':unittest.main()
