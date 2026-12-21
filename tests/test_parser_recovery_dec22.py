"""Complete-day source recovery and immutable writer generation regression."""
import ast,copy,io,json,unittest
from contextlib import redirect_stdout
from datetime import date,timedelta
from unittest.mock import Mock,MagicMock,patch
from test_parser_schema_bootstrap import definitions

class BurnTests(unittest.TestCase):
    def test_day_bounds_require_full_contiguous_finalized_range(self):
        day=date(2026,12,20)
        for fault in (None,'count','height','tip','date','empty'):
            responses=[{'data':[{'id':100,'time':str(day)+' 00:00:11'}], 'context':{'total_rows':3,'state':110}},
                       {'data':[{'id':102,'time':str(day)+' 23:59:59'}], 'context':{'total_rows':3,'state':110}}]
            if fault=='count':responses[1]['context']['total_rows']=2
            if fault=='height':responses[1]['data'][0]['id']=104
            if fault=='tip':responses[1]['context']['state']=102
            if fault=='date':responses[0]['data'][0]['time']='2026-12-19 23:59:59'
            if fault=='empty':responses[0]['data']=[]
            ns=dict(date=date,get_json=Mock(side_effect=responses),BLOCKCHAIR_ETH_BLOCKS='fixture',execution_burn_from_blocks=Mock(return_value=1234567890123456789))
            definitions('onchain.py',{'execution_burn_for_day'},ns)
            if fault:
                with self.assertRaises(ValueError):ns['execution_burn_for_day'](Mock(),day)
                ns['execution_burn_from_blocks'].assert_not_called()
            else:
                self.assertEqual(ns['execution_burn_for_day']('http',day),1234567890123456789)
                ns['execution_burn_from_blocks'].assert_called_once_with('http',day,100,102)

    def test_missing_and_provisional_eita_days_recover_without_overriding_final(self):
        start=date(2026,12,18);end=date(2026,12,21)
        records=[dict(day='2026-12-18',status='final',complete=True,blob_fees='123',burned='1000000000000000123'),
                 dict(day='2026-12-19',status='provisional',complete=False)]
        ns=dict(date=date,timedelta=timedelta,ONE_DAY=timedelta(days=1),read_json=Mock(return_value=records),
                EITA_DAILY_FEES='fixture',ETH_LONDON=date(2021,8,5),ETH_DENCUN=date(2024,3,13),WEI_PER_ETH=10**18,
                execution_burn_for_day=Mock(return_value=2345678901234567890))
        definitions('onchain.py',{'fetch_ethereum_burn','missing_dates'},ns)
        with redirect_stdout(io.StringIO()):rows=list(ns['fetch_ethereum_burn']('http',start,end))
        self.assertEqual(rows,[(start,1.0),(start+timedelta(days=1),2345678901234567890/10**18),(start+timedelta(days=2),2345678901234567890/10**18)])
        self.assertEqual([c.args[1] for c in ns['execution_burn_for_day'].call_args_list],[start+timedelta(days=1),start+timedelta(days=2)])
        ns['execution_burn_for_day'].side_effect=ValueError('incomplete')
        with redirect_stdout(io.StringIO()),self.assertRaises(ValueError):list(ns['fetch_ethereum_burn']('http',start,end))

class RateTests(unittest.TestCase):
    def test_windows_contention_waits_and_real_io_failure_stays_visible(self):
        import errno,os,tempfile,sys
        from types import SimpleNamespace
        from shared import http_rate as rate
        with tempfile.TemporaryDirectory() as root:
            windows=SimpleNamespace(name='nt',path=os.path,open=os.open,fdopen=os.fdopen,O_CREAT=os.O_CREAT,O_RDWR=os.O_RDWR,O_NOFOLLOW=0)
            api=SimpleNamespace(LK_NBLCK=1,LK_UNLCK=2,locking=Mock(side_effect=[OSError(errno.EACCES,'busy')]*12+[None,None]))
            with patch.object(rate,'os',windows),patch.object(rate.tempfile,'gettempdir',return_value=root),patch.object(rate.time,'sleep') as sleep,patch.dict(sys.modules,{'msvcrt':api}):
                rate.wait_http_slot('fixture',12.2)
                self.assertEqual(sleep.call_count,12)
                api.locking.side_effect=OSError(errno.EIO,'IO')
                with self.assertRaises(OSError):rate.wait_http_slot('fixture',12.2)

class RegistrationTests(unittest.TestCase):
    def test_new_generation_preserves_parent_and_registration_is_idempotent(self):
        from shared.model100_rich_runtime import DATASET,contract
        from shared.model100_feature_store import parsed,SETS
        from shared.model100_h1_features import canonical,digest
        from pathlib import Path
        path=Path(__file__).resolve().parents[1]/'tools/model100_storage_activate.py'
        tree=ast.parse(path.read_text(encoding='utf-8'));fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='register')
        ns=dict(parsed=parsed,SETS=SETS);exec(compile(ast.Module(body=[fn],type_ignores=[]),str(path),'exec'),ns)
        schema=dict(feature_order=['unchanged'],rich_contract=contract())
        parents=[dict(dataset_version='model100-h1-v2full-native-20261216-storage-v2',mode=mode,
                 schema_hash=digest(schema),schema_json=canonical(schema),builder_version='original',
                 builder_code_sha256='a'*64,status_json=canonical(dict(enabled=True,bootstrap_end_utc='2026-12-16T00:00:00Z',lanes={'live':{'inserted':7}}))) for mode in ('RESEARCH','STRICT_ASOF')]
        original=copy.deepcopy(parents);db=MagicMock();cursor=db.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value=parents
        with patch('shared.model100_rich_runtime.code_hash',return_value='b'*64):result=ns['register'](db)
        self.assertEqual(result['new_modes'],2);self.assertEqual(parents,original)
        inserted=[]
        for call in cursor.execute.call_args_list:
            if not call.args[0].startswith('INSERT'):continue
            cols=call.args[0].split(' (')[1].split(')')[0].replace('`','').split(',')
            inserted.append(dict(zip(cols,call.args[1])))
        self.assertEqual(len(inserted),2)
        for rec in inserted:
            self.assertEqual(rec['dataset_version'],DATASET);self.assertEqual(rec['schema_json'],parents[0]['schema_json'])
            self.assertEqual(parsed(rec['status_json'])['history_source_version'],parents[0]['dataset_version'])
        cursor.reset_mock();cursor.fetchall.return_value=parents+inserted
        with patch('shared.model100_rich_runtime.code_hash',return_value='b'*64):self.assertEqual(ns['register'](db)['new_modes'],0)
        self.assertFalse(any(c.args[0].startswith(('UPDATE','DELETE','INSERT')) for c in cursor.execute.call_args_list))
        with patch('shared.model100_rich_runtime.code_hash',return_value='c'*64),self.assertRaisesRegex(RuntimeError,'IMMUTABLE_WRITER'):
            ns['register'](db)

if __name__=='__main__':unittest.main()
