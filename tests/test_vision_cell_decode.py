"""Actual CV SQL-row decoder: exact fast domain and unchanged scalar fallback."""
import ast
import json
import os
from contextlib import nullcontext
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

import numpy as np

from test_vision_history_cache_replay import FIXTURE, load_model, reference


ROOT = Path(__file__).resolve().parents[1]


def decoder(model):
    vc, model_fn = load_model(model)
    vc._fixture_model = model_fn
    source = ROOT / str(model) / 'vision_codes.py'
    tree = ast.parse(source.read_text(encoding='utf-8'))
    function = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_load_cells')
    exec(compile(ast.Module(body=[function], type_ignores=[]), str(source), 'exec'), vc.__dict__)
    vc._describe = lambda *args: [(name, 'legacy', None) for name in ['id', 'date', '1x1', '1x2', '2x1', '2x2']]
    scalar = vc._cell_int
    vc._cell_int = Mock(wraps=scalar)
    return vc, scalar


def read(vc, rows):
    connection = SimpleNamespace(execute=lambda sql: SimpleNamespace(fetchall=lambda: rows))
    return vc._load_cells(connection, 'brain_index0_eur_usd', 'brain_rates_eur_usd')


class PackedConnection:
    def __init__(self, rows, *, metadata=None, groups=(), duplicate_rows=()):
        self.rows, self.groups, self.duplicate_rows = rows, groups, duplicate_rows
        self.metadata = metadata or [('date', 'datetime', None, 'YES', 'MUL')]+[
            (name, 'varchar(4)', 'utf8mb3_general_ci', 'YES', '')
            for name in ('1x1', '1x2', '2x1', '2x2')]
        self.connection = SimpleNamespace(driver_connection=SimpleNamespace(use_unicode=True, encoding='utf8'))
        self.settings = ('REPEATABLE-READ', 0, 'utf8mb4', 1048576, 'InnoDB')
        self.queries = []

    def execute(self, statement, params=None):
        sql = str(statement)
        self.queries.append(sql)
        if sql.startswith('SHOW FULL COLUMNS'):
            result = self.metadata
        elif sql.startswith('SELECT @@transaction_isolation'):
            result = [self.settings]
        elif 'HAVING COUNT(*)>1' in sql:
            result = self.groups
        elif 'LIMIT 1025' in sql:
            result = self.duplicate_rows[params['duplicate_date']] if isinstance(self.duplicate_rows,dict) else self.duplicate_rows
        elif 'JSON_ARRAY(' in sql:
            result = [(row[0], json.dumps(list(row[1:]), ensure_ascii=True)) for row in self.rows]
        else:
            result = self.rows
        return SimpleNamespace(fetchall=lambda:result, fetchone=lambda:result[0])


def packed_decoder(model):
    vc, original = decoder(model)
    source = ROOT / str(model) / 'vision_codes.py'
    tree = ast.parse(source.read_text(encoding='utf-8'))
    function = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_describe')
    exec(compile(ast.Module(body=[function], type_ignores=[]), str(source), 'exec'), vc.__dict__)
    return vc, original


class VisionCellDecodeTests(unittest.TestCase):
    def test_actual_fetch_decode_and_build_markers_preserve_typed_arrays(self):
        for model in (96,98):
            vc, _ = decoder(model)
            dates = [datetime(2025,1,1)+timedelta(hours=i) for i in range(2)]
            rows = [(dt,'0001','0012','0123','1234') for dt in dates]
            conn = SimpleNamespace(execute=lambda sql:SimpleNamespace(fetchall=lambda:rows))
            vc.engine = lambda:SimpleNamespace(connect=lambda:nullcontext(conn))
            rates = dict(dates_ns=np.asarray([int(dt.timestamp()) for dt in dates]), t1=np.array([.1,.2]))
            original = vc._load_history('brain_index0_eur_usd','brain_rates_eur_usd',rates,2)
            wall, cpu = iter([2.0,5.0,11.0]), iter([.1,2.1,7.0])
            vc.time = SimpleNamespace(monotonic=lambda:next(wall),thread_time=lambda:next(cpu))
            timing = {}
            actual = vc._load_history('brain_index0_eur_usd','brain_rates_eur_usd',rates,2,timing)
            self.assertEqual(timing, {'fetch':(2.0,.1),'decode':(5.0,2.1),'align_build':(11.0,7.0)})
            for name in ('dates_ns','cells','valid'):
                before, after = getattr(original,name), getattr(actual,name)
                self.assertEqual(before.dtype,after.dtype)
                self.assertEqual(before.tobytes(),after.tobytes())
            for before, after in zip(original.levels,actual.levels):
                for name in ('codes','anchors','cumsum'):
                    self.assertEqual(getattr(before,name).tobytes(),getattr(after,name).tobytes())

    def test_actual_decode_failure_keeps_original_cause_and_partial_stage(self):
        for model in (96,98):
            vc, _ = decoder(model)
            conn = SimpleNamespace(execute=lambda sql:SimpleNamespace(fetchall=lambda:[(datetime(2025,1,1),'0001',float('inf'),'0001','0001')]))
            vc.engine = lambda:SimpleNamespace(connect=lambda:nullcontext(conn))
            vc.time = SimpleNamespace(monotonic=lambda:1.0,thread_time=lambda:.1)
            timing = {}
            with self.assertRaises(RuntimeError) as caught:
                vc._load_history('brain_index0_eur_usd','brain_rates_eur_usd',{},2,timing)
            self.assertIsInstance(caught.exception.__cause__,OverflowError)
            self.assertEqual(timing,{'fetch':(1.0,.1)})

    def test_every_four_ascii_digit_value_is_exact_and_skips_scalar_parser(self):
        for model in (96, 98):
            with self.subTest(model=model):
                vc, _ = decoder(model)
                date = datetime(2025, 1, 1)
                rows = [(date+i*timedelta(hours=1), *(f'{value:04d}' for value in range(i*4, i*4+4)))
                        for i in range(2500)]
                dates, cells, pairs = read(vc, rows)
                np.testing.assert_array_equal(cells, np.arange(10000, dtype=np.uint16).reshape(2500, 4))
                self.assertEqual(pairs, [(1, 1), (1, 2), (2, 1), (2, 2)])
                self.assertEqual(dates.dtype, np.dtype('int64'))
                self.assertEqual(cells.dtype, np.dtype('uint16'))
                vc._cell_int.assert_not_called()

    def test_mixed_and_noncanonical_cells_use_exact_original_scalar_semantics(self):
        values = [None, b'0101', bytearray(b'0011'), b'\xff123', -1, 65536, 2**60+1,
                  np.int64(65537), 1.75, float('nan'), '0', '12.7', '-1', '65536',
                  '9007199254740993', ' 001', '\t001', '1e03', '', 'bad', 'nAn',
                  '１２３４', '1_00', '000A']
        for model in (96, 98):
            for value in values:
                with self.subTest(model=model, value=repr(value)):
                    vc, original = decoder(model)
                    row = (datetime(2025, 1, 1), '0001', value, '1234', '9999')
                    _, cells, _ = read(vc, [row])
                    np.testing.assert_array_equal(cells[0], np.asarray([original(v) for v in row[1:]], dtype=np.uint16))
                    self.assertEqual(vc._cell_int.call_count, 4)

    def test_nonfinite_overflow_errors_remain_fail_closed(self):
        for model in (96, 98):
            for value in (float('inf'), float('-inf'), '1e9999', '-inf'):
                with self.subTest(model=model, value=repr(value)):
                    vc, original = decoder(model)
                    with self.assertRaises(OverflowError):
                        original(value)
                    with self.assertRaises(OverflowError):
                        read(vc, [(datetime(2025, 1, 1), '0001', value, '1234', '9999')])

    def test_invalid_dates_are_skipped_before_cell_conversion(self):
        for model in (96, 98):
            with self.subTest(model=model):
                vc, _ = decoder(model)
                rows = [(None, float('inf'), None, None, None),
                        ('not-a-date', float('inf'), None, None, None),
                        (datetime(2025, 1, 1), '0000', '0101', '0011', '9999')]
                dates, cells, _ = read(vc, rows)
                self.assertEqual(len(dates), 1)
                np.testing.assert_array_equal(cells, [[0, 101, 11, 9999]])
                vc._cell_int.assert_not_called()

    def test_decoded_sql_rows_feed_unchanged_causal_model_outputs(self):
        for model in (96, 98):
            for daily in (False, True):
                with self.subTest(model=model, daily=daily):
                    vc, _ = decoder(model)
                    delta = timedelta(days=1) if daily else timedelta(hours=1)
                    dates = [datetime(2025, 1, 1)+i*delta for i in range(len(FIXTURE['cells']))]
                    rows = [(date, *(f'{value:04d}' for value in cells))
                            for date, cells, valid in zip(dates, FIXTURE['cells'], FIXTURE['valid']) if valid]
                    connection = SimpleNamespace(execute=lambda sql: SimpleNamespace(fetchall=lambda: rows))
                    vc.engine = lambda: SimpleNamespace(connect=lambda: nullcontext(connection))
                    index = dict(np_rates=dict(dates_ns=np.asarray([int(d.timestamp()) for d in dates], dtype=np.int64),
                                               t1=np.asarray(FIXTURE['t1'], dtype=np.float64)),
                                 rates_table='brain_rates_eur_usd'+('_day' if daily else ''), is_daily=daily)
                    for target in dates:
                        for variant in (0, 1):
                            self.assertEqual(vc._fixture_model(None, None, target, type=0, var=variant, dataset_index=index),
                                             reference(index, target, variant))
                    vc._cell_int.assert_not_called()


class VisionPackedCellTests(unittest.TestCase):
    def test_packed_all_ascii_cells_and_old_sql_arrays_are_identical(self):
        rows = [(datetime(2025,1,1)+timedelta(hours=i), *(f'{value:04d}' for value in range(i*4,i*4+4))) for i in range(2500)]
        for model in (96,98):
            vc, _ = packed_decoder(model)
            connection = PackedConnection(rows)
            actual = vc._load_cells(connection,'fixture','rates')
            self.assertIn('JSON_ARRAY(',connection.queries[-1])
            vc._cell_int.assert_not_called()
            connection.settings = ('READ-COMMITTED',0,'utf8mb4',1048576,'InnoDB')
            legacy = vc._load_cells(connection,'fixture','rates')
            self.assertEqual(connection.queries[-1], 'SELECT `date`, `1x1`, `1x2`, `2x1`, `2x2` FROM `fixture` ORDER BY `date`')
            for before, after in zip(legacy[:2],actual[:2]):
                self.assertEqual(before.dtype,after.dtype)
                self.assertEqual(before.tobytes(),after.tobytes())
            self.assertEqual(actual[2],legacy[2])

    def test_packed_rows_feed_actual_causal_model_and_typed_levels(self):
        for model in (96,98):
            for daily in (False,True):
                vc,_=packed_decoder(model)
                delta=timedelta(days=1) if daily else timedelta(hours=1)
                dates=[datetime(2025,1,1)+i*delta for i in range(len(FIXTURE['cells']))]
                rows=[(date,*(f'{value:04d}' for value in cells)) for date,cells,valid in zip(dates,FIXTURE['cells'],FIXTURE['valid']) if valid]
                conn=PackedConnection(rows)
                vc.engine=lambda:SimpleNamespace(connect=lambda:nullcontext(conn))
                rates=dict(dates_ns=np.asarray([int(date.timestamp()) for date in dates],dtype=np.int64),t1=np.asarray(FIXTURE['t1'],dtype=np.float64))
                packed=vc._load_history('fixture','rates',rates,2)
                conn.settings=('READ-COMMITTED',0,'utf8mb4',1048576,'InnoDB')
                old=vc._load_history('fixture','rates',rates,2)
                for name in ('dates_ns','cells','valid'): self.assertEqual(getattr(old,name).tobytes(),getattr(packed,name).tobytes())
                for before,after in zip(old.levels,packed.levels):
                    for name in ('codes','anchors','cumsum'): self.assertEqual(getattr(before,name).tobytes(),getattr(after,name).tobytes())
                conn.settings=('REPEATABLE-READ',0,'utf8mb4',1048576,'InnoDB')
                index=dict(np_rates=rates,rates_table='brain_rates_eur_usd'+('_day' if daily else ''),is_daily=daily)
                for target in dates:
                    for variant in (0,1): self.assertEqual(vc._fixture_model(None,None,target,type=0,var=variant,dataset_index=index),reference(index,target,variant))

    def test_packed_persisted_nonfinite_keeps_same_exception_cause(self):
        for model in (96,98):
            vc,_=packed_decoder(model)
            conn=PackedConnection([(datetime(2025,1,1),'-inf','0000','0000','0000')])
            vc.engine=lambda:SimpleNamespace(connect=lambda:nullcontext(conn))
            with self.assertRaises(RuntimeError) as caught: vc._load_history('fixture','rates',{},2)
            self.assertIsInstance(caught.exception.__cause__,OverflowError)

    def test_schema_driver_session_and_budget_guards_use_literal_old_sql(self):
        for model in (96,98):
            for condition in ('numeric','binary','other_charset','fractional','no_date_index','join','unicode_off','encoding','isolation','autocommit','results_charset','packet','table_engine'):
                with self.subTest(model=model,condition=condition):
                    vc,_ = packed_decoder(model)
                    conn = PackedConnection([(datetime(2025,1,1),'0001','0012','0123','1234')])
                    if condition in ('numeric','binary','other_charset'):
                        column=list(conn.metadata[1])
                        if condition=='numeric': column[1]='int'
                        elif condition=='binary': column[1]='varbinary(4)';column[2]=None
                        else: column[2]='latin1_swedish_ci'
                        conn.metadata[1]=tuple(column)
                    elif condition=='fractional': conn.metadata[0]=('date','datetime(6)',None,'YES','MUL')
                    elif condition=='no_date_index': conn.metadata[0]=('date','datetime',None,'YES','')
                    elif condition=='join': conn.metadata[0]=('rate_id','int',None,'NO','UNI')
                    elif condition=='unicode_off': conn.connection.driver_connection.use_unicode=False
                    elif condition=='encoding': conn.connection.driver_connection.encoding='latin1'
                    else:
                        settings=list(conn.settings)
                        index,value={'isolation':(0,'READ-COMMITTED'),'autocommit':(1,1),'results_charset':(2,'latin1'),'packet':(3,100),'table_engine':(4,'MyISAM')}[condition]
                        settings[index]=value;conn.settings=tuple(settings)
                    vc._load_cells(conn,'fixture','rates')
                    self.assertNotIn('JSON_ARRAY(',conn.queries[-1])
                    self.assertEqual(sum('FROM `fixture` ORDER BY `date`' in q or 'INNER JOIN' in q for q in conn.queries),1)

    def test_duplicate_group_exact_values_null_and_types_guard(self):
        date=datetime(2025,1,1)
        for model in (96,98):
            for condition in ('equal','different','wrong_type','65_groups','too_many_rows','snapshot_count_mismatch'):
                with self.subTest(model=model,condition=condition):
                    vc,_=packed_decoder(model)
                    values=('0001',None,' 001','0000')
                    conn=PackedConnection([(date,*values),(date,*values)],groups=[(date,2)],duplicate_rows=[values,values])
                    if condition=='different': conn.duplicate_rows=[values,('0002',*values[1:])]
                    elif condition=='wrong_type': conn.duplicate_rows=[(b'0001',*values[1:])]*2
                    elif condition=='65_groups': conn.groups=[(date,2)]*65
                    elif condition=='too_many_rows': conn.groups=[(date,1025)]
                    elif condition=='snapshot_count_mismatch': conn.duplicate_rows=[values]
                    result=vc._load_cells(conn,'fixture','rates')
                    self.assertEqual('JSON_ARRAY(' in conn.queries[-1],condition=='equal')
                    self.assertEqual(result[1].tolist(),[[1,0,1,0]]*2)
                    if condition in ('65_groups','too_many_rows'):
                        self.assertFalse(any('LIMIT 1025' in q for q in conn.queries))

    def test_expanded_duplicate_budget_and_conflicting_last_group(self):
        start=datetime(2025,1,1)
        values=('0001',None,' 001','0000')
        for model in (96,98):
            for groups_count,rows_count,late_conflict,expected in [(3,6,False,True),(64,128,False,True),(64,128,True,False),(1,1024,False,True),(1,1025,False,False),(65,130,False,False)]:
                with self.subTest(model=model,groups=groups_count,rows=rows_count,conflict=late_conflict):
                    vc,_=packed_decoder(model)
                    groups=[(start+timedelta(hours=i),rows_count if groups_count==1 else 2) for i in range(groups_count)]
                    by_date={date:[values]*count for date,count in groups}
                    if late_conflict:
                        date=groups[-1][0]
                        by_date[date]=[values,('0002',*values[1:])]
                    conn=PackedConnection([(start,*values)],groups=groups,duplicate_rows=by_date)
                    vc._load_cells(conn,'fixture','rates')
                    self.assertEqual('JSON_ARRAY(' in conn.queries[-1],expected)
                    fetched=sum('LIMIT 1025' in query for query in conn.queries)
                    self.assertEqual(fetched,groups_count if rows_count<=1024 and groups_count<=64 else 0)

    def test_distinct_sql_dates_keep_order_even_when_to_ts_collapses(self):
        for model in (96,98):
            vc,_=packed_decoder(model)
            vc._to_ts=lambda value:123
            conn=PackedConnection([(datetime(2025,1,1),'0001','0000','0000','0000'),(datetime(2025,1,2),'0002','0000','0000','0000')])
            actual=vc._load_cells(conn,'fixture','rates')
            self.assertEqual(actual[0].tolist(),[123,123])
            self.assertEqual(actual[1][:,0].tolist(),[1,2])
            conn.settings=('READ-COMMITTED',0,'utf8mb4',1048576,'InnoDB')
            old=vc._load_cells(conn,'fixture','rates')
            for before,after in zip(old[:2],actual[:2]): self.assertEqual(before.tobytes(),after.tobytes())

    def test_unicode_null_and_noncanonical_strings_keep_original_parser(self):
        values=[None,'',' 001','001 ','NaN','inf','-inf','１２３４','a\x00b','a"b','a\\b','\t001']
        for model in (96,98):
            for value in values:
                with self.subTest(model=model,value=repr(value)):
                    vc,_=packed_decoder(model)
                    conn=PackedConnection([(datetime(2025,1,1),value,'0000','0000','0000')])
                    conn.settings=('READ-COMMITTED',0,'utf8mb4',1048576,'InnoDB')
                    try: old=vc._load_cells(conn,'fixture','rates')
                    except Exception as exc:
                        expected=type(exc)
                        conn.settings=('REPEATABLE-READ',0,'utf8mb4',1048576,'InnoDB')
                        with self.assertRaises(expected): vc._load_cells(conn,'fixture','rates')
                    else:
                        conn.settings=('REPEATABLE-READ',0,'utf8mb4',1048576,'InnoDB')
                        actual=vc._load_cells(conn,'fixture','rates')
                        for before,after in zip(old[:2],actual[:2]): self.assertEqual(before.tobytes(),after.tobytes())


@unittest.skipUnless(os.environ.get('BRAIN_CV_NATIVE_MYSQL')=='1','explicit private MySQL lab required')
class VisionPackedNativeMysqlTests(unittest.TestCase):
    def test_native_typed_transport_decoder_and_same_snapshot(self):
        import importlib.metadata
        import uuid,time,resource
        from sqlalchemy import create_engine, text, event
        from sqlalchemy.engine import URL
        self.assertEqual(importlib.metadata.version('PyMySQL'),'1.1.2')
        self.assertEqual(importlib.metadata.version('SQLAlchemy'),'2.0.46')
        schema=os.environ['BRAIN_CV_NATIVE_MYSQL_SCHEMA']
        self.assertEqual(schema,'brain_perf_run_b2_0225_nativehttp_pilot_local')
        engine=create_engine(URL.create('mysql+pymysql',username='root',host='localhost',database=schema),
                             connect_args=dict(unix_socket='/lab/mysql/mysql.sock',charset='utf8mb4'),pool_size=2,max_overflow=0)
        queries=[]
        event.listen(engine,'before_cursor_execute',lambda connection,cursor,statement,parameters,context,many:queries.append(statement))
        table='cv_pack_test_'+uuid.uuid4().hex[:16]
        names=[f'{a}x{b}' for a,b in sorted(((a,b) for a in range(1,13) for b in range(1,13)),key=lambda p:(max(p),*p))]
        projection=','.join('`'+name+'`' for name in names)
        base=datetime(2025,1,1)
        with engine.connect() as conn:
            identity=tuple(conn.execute(text('SELECT @@datadir,@@server_id,@@server_uuid,@@skip_networking,@@log_bin')).one())
            self.assertEqual(identity,('/lab/mysql/data-noaio/',900021211,'d30c9d5d-f4f8-11f1-8f5d-1463b562ccd8',1,0))
            conn.execute(text('CREATE TABLE `'+table+'` (`date` DATETIME, '+','.join('`'+n+'` VARCHAR(4) NULL' for n in names)+', KEY (`date`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin'))
            conn.commit()
            try:
                rows=[(base+timedelta(hours=i),*(f'{i*4+j:04d}' for j in range(4)),*(['0000']*140)) for i in range(2500)]
                sql='INSERT INTO `'+table+'` VALUES ('+','.join(['%s']*145)+')'
                conn.exec_driver_sql(sql,rows)
                conn.commit()
                with engine.connect() as observer:
                    self.assertEqual(observer.execute(text(f'SELECT COUNT(*) FROM `{table}`')).scalar_one(),2500)
                # Real native typed values BEFORE the decoder, not a json.dumps simulation.
                scalar=conn.execute(text(f'SELECT `date`,{projection} FROM `{table}` ORDER BY `date`')).fetchall()
                packed=conn.execute(text(f'SELECT `date`,JSON_ARRAY({projection}) FROM `{table}` ORDER BY `date`')).fetchall()
                for old,new in zip(scalar,packed):
                    self.assertIs(type(new[1]),str)
                    restored=json.loads(new[1])
                    self.assertEqual(tuple((type(v),v) for v in old[1:]),tuple((type(v),v) for v in restored))
                    self.assertEqual(old[0],new[0])
                self.assertEqual(len(scalar),len(packed))
                del scalar,packed
                measurements=[]
                for model in (96,98):
                    vc,_=packed_decoder(model)
                    wall,cpu=time.perf_counter(),time.thread_time()
                    actual=vc._load_cells(conn,table,'unused')
                    measurements.append(dict(model=model,route='packed',wall_s=time.perf_counter()-wall,thread_cpu_s=time.thread_time()-cpu))
                    self.assertIn('JSON_ARRAY(',queries[-1])
                    describe=vc._describe
                    def scalar_metadata(connection,name):
                        meta=list(describe(connection,name))
                        meta[1]=(meta[1][0],'text',*meta[1][2:])
                        return meta
                    vc._describe=scalar_metadata
                    wall,cpu=time.perf_counter(),time.thread_time()
                    old=vc._load_cells(conn,table,'unused')
                    measurements.append(dict(model=model,route='scalar',wall_s=time.perf_counter()-wall,thread_cpu_s=time.thread_time()-cpu))
                    self.assertNotIn('JSON_ARRAY(',queries[-1])
                    for before,after in zip(old[:2],actual[:2]): self.assertEqual(before.tobytes(),after.tobytes())
                    self.assertEqual(old[2],actual[2])
                    vc._describe=describe
                conn.rollback()
                # Identical equal-date rows are accepted using exact values.
                conn.exec_driver_sql(sql,rows[:4])
                conn.commit()
                self.assertEqual(conn.execute(text(f'SELECT COUNT(*) FROM `{table}` WHERE `date`=:date'),{'date':base}).scalar_one(),2)
                vc,_=packed_decoder(96)
                original=vc._load_cells(conn,table,'unused')
                self.assertIn('JSON_ARRAY(',queries[-1])
                self.assertEqual(len(original[0]),2504)
                # This same RR transaction already read the complete fixture.
                # A conflicting committed duplicate cannot invalidate its proof.
                with engine.connect() as writer:
                    writer.execute(text('INSERT INTO `'+table+'` (`date`,`1x1`) VALUES (:date,:cell)'),{'date':base+timedelta(hours=3),'cell':'9999'})
                    writer.commit()
                held=vc._load_cells(conn,table,'unused')
                self.assertIn('JSON_ARRAY(',queries[-1])
                for before,after in zip(original[:2],held[:2]): self.assertEqual(before.tobytes(),after.tobytes())
                conn.rollback()
                after_commit=vc._load_cells(conn,table,'unused')
                self.assertNotIn('JSON_ARRAY(',queries[-1])
                self.assertEqual(len(after_commit[0]),2505)
                conn.rollback()
                conn.execute(text('DELETE FROM `'+table+'` WHERE `date`=:date AND `1x1`=:cell'),{'date':base+timedelta(hours=3),'cell':'9999'})
                conn.commit()
                special=[None,'',' 001','001 ','NaN','inf','-inf','１２３４','a\x00b','a"b','a\\b','\t001','😀😀😀😀']
                conn.exec_driver_sql(sql,[(base-timedelta(hours=i+1),*([value]*144)) for i,value in enumerate(special)])
                conn.commit()
                scalar=conn.execute(text(f'SELECT {projection} FROM `{table}` WHERE `date`<:base ORDER BY `date`'),{'base':base}).fetchall()
                packed=conn.execute(text(f'SELECT JSON_ARRAY({projection}) FROM `{table}` WHERE `date`<:base ORDER BY `date`'),{'base':base}).fetchall()
                for old,new in zip(scalar,packed): self.assertEqual(tuple((type(v),v) for v in old),tuple((type(v),v) for v in json.loads(new[0])))
                conn.rollback()
                # Unsupported SQL metadata executes the literal old query.
                conn.execute(text('ALTER TABLE `'+table+'` MODIFY `1x1` TEXT'))
                conn.commit()
                with self.assertRaises(OverflowError): vc._load_cells(conn,table,'unused')
                self.assertNotIn('JSON_ARRAY(',queries[-1])
                print(json.dumps(dict(kind='cv-packed-native-paired',rows=2500,columns=144,measurements=measurements,process_peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss),separators=(',',':')))
            finally:
                conn.rollback()
                conn.execute(text('DROP TABLE `'+table+'`'))
                conn.commit()
        engine.dispose()


if __name__ == '__main__':
    unittest.main()
