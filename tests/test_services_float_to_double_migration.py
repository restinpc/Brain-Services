"""Offline unit/fault-injection tests; never contact an application database."""
import argparse
import contextlib
import copy
import importlib.util
import json
from pathlib import Path
import struct
import tempfile
import unittest

SPEC = importlib.util.spec_from_file_location('float_migration', Path(__file__).resolve().parents[1] / 'bin/brain_services_float_to_double.py')
m = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(m)

DDL = '''CREATE TABLE `brain_probe` (
  `id` int NOT NULL AUTO_INCREMENT,
  `value` float DEFAULT NULL COMMENT 'float must remain here',
  `fact` float NOT NULL DEFAULT '0',
  `code` varbinary(8) NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `code` (`code`)
) ENGINE=InnoDB AUTO_INCREMENT=41 DEFAULT CHARSET=utf8mb4'''
META = [dict(COLUMN_NAME=name, DATA_TYPE=kind, EXTRA=extra, GENERATION_EXPRESSION='')
        for name, kind, extra in [('id','int','auto_increment'), ('value','float',''), ('fact','float',''), ('code','varbinary','')]]

def sample():
    f = struct.unpack('>f', struct.pack('>f', 0.1))[0]
    return [('31', f, 0.0, '610062'), ('32', None, -1.401298464324817e-45, '63')]

class FakeStore:
    def __init__(self):
        self.current = DDL
        self.data = sample()
        self.sql = []
        self.alters = 0
        self.crash = False
        self.corrupt = False
        self.held = False
        self.warn = []
    def ddl(self, table): return self.current
    def fingerprint(self, table): return m.fingerprint_rows(iter(self.data), META)
    def execute(self, sql, args=()):
        self.sql.append(sql)
        if sql.startswith('ALTER TABLE'):
            self.alters += 1
            self.current = m.ddl_plan('brain_probe', DDL, META)['expected_ddl']
            if self.corrupt: self.data = self.data[:1]
            if self.crash: self.crash = False; raise ConnectionError('connection lost after server committed DDL')
    def relock(self, table): self.held = True
    def warnings(self): return self.warn
    @contextlib.contextmanager
    def locked_table(self, table):
        self.held = True
        try: yield
        finally: self.held = False
    @contextlib.contextmanager
    def migration_lock(self, key): yield
    def collect(self, prefix, tables):
        return ([m.ddl_plan('brain_probe', DDL, META)] if self.current == DDL else []), []
    def inventory(self, prefix, tables): return [{'TABLE_NAME':'brain_probe'}] if self.current == DDL else []

class MigrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name)/'journal.json'
        self.plan = m.ddl_plan('brain_probe',DDL,META)
        self.journal = {'tables':{}}
    def tearDown(self): self.tmp.cleanup()
    def test_multiple_columns_one_alter_and_attributes(self):
        sql=self.plan['sql']
        self.assertEqual(sql.count('ALTER TABLE'),1)
        self.assertEqual(sql.count('MODIFY COLUMN'),2)
        self.assertIn("double DEFAULT NULL COMMENT 'float must remain here'",sql)
        self.assertIn("double NOT NULL DEFAULT '0'",sql)
        self.assertIn('AUTO_INCREMENT=41',self.plan['expected_ddl'])
        self.assertIn('UNIQUE KEY `code` (`code`)',self.plan['expected_ddl'])
        self.assertNotIn('CREATE TABLE',sql)
    def test_legacy_widths_removed_not_attributes(self):
        self.assertEqual(m.widen_definition("FLOAT(12,4) unsigned DEFAULT '1.0000'"),"DOUBLE unsigned DEFAULT '1.0000'")
        self.assertEqual(m.widen_definition('float(24) NOT NULL'),'double NOT NULL')
    def test_all_double_has_no_work(self):
        meta=copy.deepcopy(META)
        for c in meta:
            if c['DATA_TYPE']=='float':c['DATA_TYPE']='double'
        self.assertIsNone(m.ddl_plan('brain_probe',self.plan['expected_ddl'],meta))
    def test_identifier_quoting(self):
        self.assertEqual(m.qid('a`b'),'`a``b`')
        for name in ['mysql.user','external_table','brain_;drop', 'brain_\x00bad']:
            with self.assertRaises(m.MigrationError):m.table_name(name)
    def test_generated_tables_blocked(self):
        meta=copy.deepcopy(META);meta[0]['GENERATION_EXPRESSION']='value+1'
        with self.assertRaisesRegex(m.MigrationError,'GENERATED_COLUMNS_REQUIRE_REVIEW'):m.ddl_plan('brain_probe',DDL,meta)
    def test_metadata_mismatch_blocked(self):
        with self.assertRaisesRegex(m.MigrationError,'DDL_METADATA_MISMATCH'):m.ddl_plan('brain_probe',DDL.replace('`value` float','`value` decimal(20,5)'),META)
        with self.assertRaisesRegex(m.MigrationError,'UNPARSED_FLOAT_COLUMNS'):m.ddl_plan('brain_probe',DDL.replace('`value`','`renamed`'),META)
    def test_multiset_fingerprint_order_independent(self):
        self.assertEqual(m.fingerprint_rows(iter(sample()),META),m.fingerprint_rows(iter(reversed(sample())),META))
    def test_fingerprint_detects_row_count_and_null(self):
        before=m.fingerprint_rows(iter(sample()),META)
        self.assertNotEqual(before,m.fingerprint_rows(iter(sample()*2),META))
        data=sample();data[1]=('32',0, data[1][2], '63')
        self.assertNotEqual(before,m.fingerprint_rows(iter(data),META))
    def test_fingerprint_does_not_round_to_float32(self):
        before=m.fingerprint_rows(iter(sample()),META)
        data=sample();data[0]=('31',0.1,0.,'610062')
        self.assertNotEqual(before,m.fingerprint_rows(iter(data),META))
    def test_nonfinite_rejected(self):
        for n in [float('nan'),float('inf'),float('-inf')]:
            with self.assertRaisesRegex(m.MigrationError,'NONFINITE'):m.row_digest((n,),[True])
    def test_normal_migration(self):
        db=FakeStore();m.migrate_one(db,self.plan,self.journal,self.path)
        self.assertEqual(db.alters,1)
        self.assertEqual(self.journal['tables']['brain_probe']['state'],'VERIFIED')
        self.assertFalse(db.held)
        self.assertEqual(self.path.stat().st_mode & 0o777,0o600)
    def test_crash_after_ddl_resumes_without_second_alter(self):
        db=FakeStore();db.crash=True
        with self.assertRaises(ConnectionError):m.migrate_one(db,self.plan,self.journal,self.path)
        self.assertEqual(self.journal['tables']['brain_probe']['state'],'PREPARED')
        recovered=json.loads(self.path.read_text())
        m.migrate_one(db,self.plan,recovered,self.path)
        self.assertEqual(db.alters,1)
        self.assertEqual(recovered['tables']['brain_probe']['state'],'VERIFIED')
    def test_post_alter_data_change_fails(self):
        db=FakeStore();db.corrupt=True
        with self.assertRaisesRegex(m.MigrationError,'POST_ALTER_DATA'):m.migrate_one(db,self.plan,self.journal,self.path)
        self.assertEqual(self.journal['tables']['brain_probe']['state'],'PREPARED')
    def test_pre_alter_schema_change_fails(self):
        db=FakeStore();db.current=DDL.replace('AUTO_INCREMENT=41','AUTO_INCREMENT=42')
        with self.assertRaisesRegex(m.MigrationError,'SCHEMA_CHANGED'):m.migrate_one(db,self.plan,self.journal,self.path)
        self.assertEqual(db.alters,0)
    def test_changed_preimage_fails(self):
        db=FakeStore()
        self.journal['tables']['brain_probe']={'state':'PREPARED','plan':self.plan,'before':db.fingerprint('brain_probe')}
        db.data=[]
        with self.assertRaisesRegex(m.MigrationError,'ROWS_CHANGED'):m.migrate_one(db,self.plan,self.journal,self.path)
        self.assertEqual(db.alters,0)
    def test_unknown_ddl_on_resume_fails(self):
        db=FakeStore();db.crash=True
        with self.assertRaises(ConnectionError):m.migrate_one(db,self.plan,self.journal,self.path)
        db.current+=' COMMENT=\'changed\''
        with self.assertRaisesRegex(m.MigrationError,'UNEXPECTED_SCHEMA'):m.migrate_one(db,self.plan,self.journal,self.path)
    def test_warnings_do_not_mark_success(self):
        db=FakeStore();db.warn=[{'Code':1264,'Message':'Out of range value'}]
        with self.assertRaisesRegex(m.MigrationError,'ALTER_WARNING'):m.migrate_one(db,self.plan,self.journal,self.path)
        self.assertEqual(self.journal['tables']['brain_probe']['state'],'PREPARED')
        with self.assertRaisesRegex(m.MigrationError,'ALTER_WARNING'):m.migrate_one(db,self.plan,json.loads(self.path.read_text()),self.path)
    def test_known_metadata_warning_accepted(self):
        m.check_warnings([{'Code':1681,'Message':'Integer display width is deprecated and will be removed in a future release.'}])
    def test_run_apply_resume_and_noop(self):
        args=argparse.Namespace(writers_stopped=True,expect_server_uuid='node-uuid',journal=str(self.path),prefix='brain_',table=[])
        identity={'server_uuid':'node-uuid','db_name':'brain','read_only':0,'super_read_only':0}
        db=FakeStore();r=m.run_apply(db,identity,args)
        self.assertEqual(r['status'],'COMPLETE');self.assertEqual(db.alters,1)
        r=m.run_apply(db,identity,args);self.assertEqual(db.alters,1)
        self.assertEqual(r['additional_backup_tables'],0)
        args.expect_server_uuid='wrong'
        with self.assertRaisesRegex(m.MigrationError,'SERVER_UUID'):m.run_apply(db,identity,args)
        args.expect_server_uuid='node-uuid';identity['read_only']=1
        with self.assertRaisesRegex(m.MigrationError,'READ_ONLY'):m.run_apply(db,identity,args)
    def test_apply_requires_gates_before_connect(self):
        with self.assertRaisesRegex(m.MigrationError,'APPLY_REQUIRES'):m.main(['--host','unused.invalid','--prefix','vlad_','--apply'])
    def test_symlink_journal_refused(self):
        target=Path(self.tmp.name)/'target';target.write_text('unchanged');self.path.symlink_to(target)
        with self.assertRaisesRegex(m.MigrationError,'SYMLINK'):m.write_journal(self.path,{})
        self.assertEqual(target.read_text(),'unchanged')

class ServiceScopeTests(unittest.TestCase):
    def test_exact_project_scope_requires_matching_explicit_table(self):
        for name in m.EXACT_PROJECT_TABLES:
            self.assertEqual(m.table_name(name), name)
            with self.assertRaisesRegex(m.MigrationError, 'INVALID_DATABASE_OR_PREFIX'):
                m.main(['--prefix',name])
            with self.assertRaisesRegex(m.MigrationError, 'EXPLICIT_CONNECTION_REQUIRED'):
                m.main(['--prefix',name,'--table',name])
        with self.assertRaisesRegex(m.MigrationError, 'OUT_OF_SCOPE_TABLE'):
            m.table_name('nw80606ff0321a78e2success__float_prev_20261129032201_32f722')

    def test_table_batch_is_bound_in_catalog_query(self):
        db=m.MysqlStore.__new__(m.MysqlStore)
        calls=[]
        db.rows=lambda sql,args=(): calls.append((sql,args)) or [{'TABLE_NAME':'brain_probe'}]
        self.assertEqual(db.inventory('brain_',['brain_probe','brain_probe']),[{'TABLE_NAME':'brain_probe'}])
        self.assertIn('AND t.TABLE_NAME IN (%s)',calls[0][0])
        self.assertEqual(calls[0][1],('brain_probe',))

    def test_service_prefixes_are_supported(self):
        for prefix in ('vlad_', 'sasha_', 'brain_'):
            name = prefix + 'probe'
            self.assertEqual(m.table_name(name), name)
            plan = m.ddl_plan(name, DDL.replace('brain_probe', name), META)
            self.assertIn('ALTER TABLE `' + name + '`', plan['sql'])
    def test_prefix_is_mandatory(self):
        with self.assertRaises(SystemExit):
            m.parser().parse_args(['--host','unused.invalid'])
    def test_foreign_prefix_refused_before_connect(self):
        for prefix in ('mysql_', 'sys_', 'external_', 'vlad', 'sasha'):
            with self.assertRaisesRegex(m.MigrationError, 'INVALID_DATABASE_OR_PREFIX'):
                m.main(['--host','unused.invalid','--prefix',prefix])

if __name__=='__main__': unittest.main(verbosity=2)
