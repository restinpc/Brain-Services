"""Opt-in actual sink test: compact storage with both physical column names."""
import os
import unittest


@unittest.skipUnless(os.environ.get('BRAIN_TD08_LAB_TEST')=='1','private MySQL fixture required')
class GdeltLegacyStorageTests(unittest.TestCase):
    def test_both_names_keep_required_values_and_reject_encoding_before_checkpoint(self):
        import importlib.util,json,uuid
        from pathlib import Path
        from types import SimpleNamespace
        import pymysql
        path=Path(__file__).resolve().parents[1]/'parser'/'GDELT.py'
        spec=importlib.util.spec_from_file_location('td08_compact_legacy_writer',path)
        writer=importlib.util.module_from_spec(spec);spec.loader.exec_module(writer)
        db=pymysql.connect(unix_socket='/home/brain-td08-lab/mysql.sock',user='root',autocommit=True,charset='utf8mb4')
        c=db.cursor();c.execute('SELECT @@server_id,@@datadir,@@skip_networking,@@log_bin')
        self.assertEqual(c.fetchone(),(8808,'/home/brain-td08-lab/data-v2/',1,0))
        schema='td08_gdelt_writer_'+uuid.uuid4().hex[:12];c.execute('CREATE DATABASE '+schema);db.select_db(schema)
        print('TD08_PRIVATE_WRITER_SCHEMA '+schema,flush=True)
        writer.GDELT_SOURCE_LOCK='td08:private:'+schema
        writer.GDELT_SOURCE_LOCK_TIMEOUT_SECONDS=0
        raw={'Confidence':'75','MentionDocTone':'-0.0','unused_blob':'private-unused-value'}
        rows=[writer.record('gdelt','mention',raw,event_id='e',available_at=writer.timestamp('20261204030000'),
              feature_parse_errors=[{'column':'unused_auxiliary','error':'invalid'}])]
        for column in ('feature_inputs','raw_payload'):
            sink=writer.NewsSink(SimpleNamespace(table_name='news_'+column,recent_hours=0,replay=False,batch_size=128))
            sink.conn=db;sink.ensure_table()
            c.execute('SHOW CREATE TABLE '+sink.table)
            self.assertIn("COMPRESSION='lz4'",c.fetchone()[1])
            if column=='raw_payload':
                c.execute('ALTER TABLE '+sink.table+' RENAME COLUMN feature_inputs TO raw_payload')
                # Existing tables are migrated explicitly by the operator;
                # normal parser startup must never force their compression.
                c.execute("ALTER TABLE "+sink.table+" COMPRESSION='none'")
                sink.ensure_table()
                c.execute('SHOW CREATE TABLE '+sink.table)
                self.assertIn("COMPRESSION='none'",c.fetchone()[1])
            self.assertEqual(sink.payload_column,column)
            sink.save_rows(rows);sink.save_rows(rows)
            c.execute('SELECT record_key,`'+column+'`,feature_parse_errors FROM '+sink.table)
            actual=c.fetchall();self.assertEqual(len(actual),1)
            self.assertEqual(actual[0][0],writer.digest(['gdelt','mention',raw]))
            self.assertEqual(json.loads(actual[0][1]),{'Confidence':'75','MentionDocTone':'-0.0'})
            self.assertEqual(json.loads(actual[0][2]),rows[0]['feature_parse_errors'])
            sink.args.recent_hours=1
            extra=writer.record('gdelt','mention',dict(raw,unused_blob='second identity'),
                available_at=writer.timestamp('20261204030000'),feature_parse_errors=rows[0]['feature_parse_errors'])
            sink.save_rows([extra]);sink.save_rows([extra])
            c.execute('SELECT COUNT(*) FROM '+sink.table);self.assertEqual(c.fetchone()[0],2)
            damaged=writer.record('gdelt','event',{'_encoding_errors':{'1':'private-original-bytes'}},
                available_at=writer.timestamp('20261204030000'))
            for recent in (0,1):
                sink.args.recent_hours=recent
                with self.assertRaises(RuntimeError if recent else ValueError) as raised:
                    sink.consume('TD08_INVALID_ENCODING',[damaged])
                diagnostic=raised.exception.__cause__ or raised.exception
                self.assertIn('GDELT_INPUT_ENCODING_INVALID',str(diagnostic))
                self.assertIn(damaged['record_key'],str(diagnostic))
                self.assertNotIn('private-original-bytes',str(diagnostic))
                c.execute('SELECT COUNT(*) FROM '+sink.table);self.assertEqual(c.fetchone()[0],2)
                c.execute('SELECT COUNT(*) FROM '+sink.state+' WHERE unit_key=%s',(writer.digest('TD08_INVALID_ENCODING'),))
                self.assertEqual(c.fetchone()[0],0)
        db.close()
        print('TD08_BOTH_PAYLOAD_NAMES_ACTUAL_WRITER_AND_ERROR_CHECKPOINT_PASS')
