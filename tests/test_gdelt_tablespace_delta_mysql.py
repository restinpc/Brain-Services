"""Opt-in real-MySQL delta, interruption and rollback regression; private8808."""
import os
import unittest


@unittest.skipUnless(os.environ.get("BRAIN_TD08_LAB_TEST")=="1","private MySQL fixture required")
class GdeltTablespaceDeltaTests(unittest.TestCase):
    def test_current_restore_overlay_and_full_raw_inverse(self):
        import hashlib,json,sys,uuid
        from pathlib import Path
        import pymysql
        sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"parser"))
        import gdelt_tablespace_delta as m
        db=pymysql.connect(unix_socket='/home/brain-td08-lab/mysql.sock',user='root',autocommit=True,charset='utf8mb4')
        c=db.cursor();c.execute('SET SESSION sql_log_bin=0');c.execute("SET time_zone='+03:00'")
        def guard():
            c.execute('SELECT @@server_id,@@datadir,@@skip_networking,@@log_bin')
            self.assertEqual(c.fetchone(),(8808,'/home/brain-td08-lab/data-v2/',1,0))
        guard();schema='td08_gdelt_inverse_'+uuid.uuid4().hex[:12]
        c.execute('CREATE DATABASE '+schema)
        base,current,inverse=[schema+'.'+n for n in ('baseline','current','inverse')]
        for name in (base,current,inverse):
            c.execute('CREATE TABLE '+name+' LIKE td08_gdelt_tts_fixture_v1.sasha_gdelt_news')
        for name in (base,current):
            c.execute('INSERT INTO '+name+' SELECT * FROM td08_gdelt_tts_fixture_v1.sasha_gdelt_news')
        fixture=json.loads(Path('/tmp/brain-td08-gdelt-tts-fixture-source-v1.json').read_text())
        def fp(name):
            c.execute('SELECT '+fixture['projection_sql']+' FROM '+name+' ORDER BY id')
            rows=c.fetchall()
            return len(rows),hashlib.sha256(b''.join(r[0].encode()+b'\n' for r in rows)).hexdigest()
        before=fp(base);self.assertEqual(before,(92,fixture['all33_sha256']))
        c.execute('SELECT id FROM '+base+' ORDER BY id');ids=[r[0] for r in c.fetchall()]
        revised,deleted,newid=ids[-1],ids[1],max(ids)+100
        c.execute('UPDATE '+current+" s SET headline='TD08_CURRENT_RESTORE',raw_payload=("+m.projection_sql()+') WHERE id=%s',(revised,))
        c.execute('DELETE FROM '+current+' WHERE id=%s',(deleted,))
        c.execute('SHOW COLUMNS FROM '+current);columns=[r[0] for r in c.fetchall()]
        values=[str(newid) if k=='id' else "SHA2('TD08_INVERSE_NEW_ROW',256)" if k=='record_key' else '`'+k+'`' for k in columns]
        c.execute('INSERT INTO '+current+' SELECT '+','.join(values)+' FROM '+current+' WHERE id=%s',(ids[2],))
        changed=[revised,deleted,newid]
        # Preserve the FULL old rows, not projected inputs, before materializing
        # the current point in the already restored full baseline.
        m.sync_ids(db,base,inverse,changed,compact=False,guard=guard)
        m.sync_ids(db,current,base,changed,compact=False,guard=guard)
        self.assertEqual(fp(base),fp(current));self.assertNotEqual(fp(base),before)
        # The same immutable base can then validate the next node's delta;
        # restoring the inverse must recover unused RAW and typed GCAM too.
        m.sync_ids(db,inverse,base,changed,compact=False,guard=guard)
        self.assertEqual(fp(base),before)
        print('TD08_CURRENT_RESTORE_AND_FULL_RAW_INVERSE_PASS '+schema,flush=True)
        db.close()

    def test_native_changes_replay_interruption_and_trigger_rebind(self):
        import hashlib,json,sys,uuid
        from pathlib import Path
        import pymysql
        sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"parser"))
        import gdelt_tablespace_delta as m
        db=pymysql.connect(unix_socket='/home/brain-td08-lab/mysql.sock',user='root',autocommit=True,charset='utf8mb4')
        c=db.cursor();c.execute('SET SESSION sql_log_bin=0')
        def guard():
            c.execute('SELECT @@server_id,@@datadir,@@skip_networking,@@log_bin')
            self.assertEqual(c.fetchone(),(8808,'/home/brain-td08-lab/data-v2/',1,0))
        guard()
        schema='td08_gdelt_delta_'+uuid.uuid4().hex[:12]
        print('TD08_PRIVATE_DELTA_SCHEMA '+schema,flush=True)
        c.execute('CREATE DATABASE `'+schema+'`')
        source=schema+'.source';target=schema+'.shadow';journal=schema+'.changes'
        for name in (source,target):
            c.execute('CREATE TABLE '+name+' LIKE td08_gdelt_tts_fixture_v1.sasha_gdelt_news')
        c.execute('INSERT INTO '+source+' SELECT * FROM td08_gdelt_tts_fixture_v1.sasha_gdelt_news')
        c.execute('SELECT id FROM '+source+' ORDER BY id');ids=[r[0] for r in c.fetchall()]
        self.assertEqual(len(ids),92)
        c.execute('ALTER TABLE '+target+' RENAME COLUMN raw_payload TO feature_inputs')
        m.sync_ids(db,source,target,ids,guard=guard)
        proof=m.prepare_journal(db,source,journal,guard=guard)
        self.assertEqual(m.prepare_journal(db,source,journal,guard=guard),proof)
        fixture=json.loads(Path('/tmp/brain-td08-gdelt-tts-fixture-source-v1.json').read_text())
        expression=fixture['projection_sql']
        def fp(name,compact):
            x=expression
            if name==target:x=x.replace('`raw_payload`','`feature_inputs`')
            elif compact:x=x.replace('`raw_payload`','('+m.projection_sql()+')')
            c.execute('SELECT '+x+' FROM '+name+' s ORDER BY id')
            rows=c.fetchall()
            return len(rows),hashlib.sha256(b''.join(r[0].encode()+b'\n' for r in rows)).hexdigest()
        self.assertEqual(fp(source,True),fp(target,False))
        before=fp(target,False)
        c.execute('UPDATE '+source+" SET headline='TD08_DELTA_REVISION' WHERE id=%s",(ids[0],))
        c.execute('DELETE FROM '+source+' WHERE id=%s',(ids[1],))
        c.execute('SHOW COLUMNS FROM '+source);columns=[r[0] for r in c.fetchall()]
        new_id=max(ids)+100
        values=[str(new_id) if k=='id' else "SHA2('TD08_NEW_DELTA_ROW',256)" if k=='record_key' else '`'+k+'`' for k in columns]
        c.execute('INSERT INTO '+source+' SELECT '+','.join(values)+' FROM '+source+' WHERE id=%s',(ids[2],))
        c.execute('SELECT id FROM '+journal+' ORDER BY id');changed=[r[0] for r in c.fetchall()]
        self.assertEqual(changed,sorted([ids[0],ids[1],new_id]))
        # A low-ID change committed after a newer high ID must not be skipped
        # by an AUTO_INCREMENT/last-ID cursor or appear before its transaction.
        other=pymysql.connect(unix_socket='/home/brain-td08-lab/mysql.sock',user='root',autocommit=True)
        oc=other.cursor();oc.execute('SET SESSION sql_log_bin=0');other.begin()
        oc.execute('UPDATE '+source+" SET headline='TD08_LATE_COMMIT' WHERE id=%s",(ids[3],))
        c.execute('SELECT COUNT(*) FROM '+journal+' WHERE id=%s',(ids[3],));self.assertEqual(c.fetchone()[0],0)
        other.rollback()
        c.execute('SELECT COUNT(*) FROM '+journal+' WHERE id=%s',(ids[3],));self.assertEqual(c.fetchone()[0],0)
        other.begin();oc.execute('UPDATE '+source+" SET headline='TD08_LATE_COMMIT' WHERE id=%s",(ids[3],));other.commit();other.close()
        c.execute('SELECT id FROM '+journal+' ORDER BY id');changed=[r[0] for r in c.fetchall()]
        self.assertIn(ids[3],changed)
        calls=0
        def interrupt():
            nonlocal calls
            guard();calls+=1
            if calls==2:raise KeyboardInterrupt('TD08_PRIVATE_BEFORE_COMMIT')
        with self.assertRaises(KeyboardInterrupt):m.sync_ids(db,source,target,changed,guard=interrupt)
        self.assertEqual(fp(target,False),before)
        m.sync_ids(db,source,target,changed,guard=guard)
        self.assertEqual(fp(source,True),fp(target,False))
        m.sync_ids(db,source,target,changed,guard=guard)
        self.assertEqual(fp(source,True),fp(target,False))
        # A primary-key move records both identities, not merely the new tail.
        c.execute('UPDATE '+source+' SET id=%s WHERE id=%s',(new_id+1,ids[2]))
        c.execute('SELECT id FROM '+journal+' ORDER BY id');changed=[r[0] for r in c.fetchall()]
        self.assertIn(ids[2],changed);self.assertIn(new_id+1,changed)
        m.sync_ids(db,source,target,changed,guard=guard)
        self.assertEqual(fp(source,True),fp(target,False))
        # Mirror current compact inputs back while retaining post-cutover rows.
        m.sync_ids(db,target,source,changed,compact=False,guard=guard)
        self.assertEqual(fp(source,True),fp(target,False))
        # Atomic swap retains legacy column names for already loaded readers.
        c.execute('ALTER TABLE '+target+' RENAME COLUMN feature_inputs TO raw_payload')
        c.execute('RENAME TABLE '+source+' TO '+schema+'.rollback, '+target+' TO '+source)
        m.remove_owned_triggers(db,source,journal,current_table=schema+'.rollback',guard=guard)
        m.prepare_journal(db,source,journal,guard=guard)
        c.execute('UPDATE '+source+" SET headline='TD08_POST_CUTOVER' WHERE id=%s",(new_id,))
        c.execute('SELECT COUNT(*) FROM '+journal+' WHERE id=%s',(new_id,));self.assertEqual(c.fetchone()[0],1)
        m.remove_owned_triggers(db,source,journal,guard=guard)
        # All state retained for diagnosis/replay; never drop a production DB.
        c.execute('SELECT COUNT(*) FROM '+journal);self.assertGreaterEqual(c.fetchone()[0],5)
        print('TD08_DELTA_NATIVE_REPLAY_ROLLBACK_PASS '+schema)
        db.close()
