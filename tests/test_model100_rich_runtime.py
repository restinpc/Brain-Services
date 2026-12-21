import gzip,hashlib,json,tempfile,unittest
from pathlib import Path
from unittest.mock import patch
from shared.model100_h1_features import FeatureBuilder,Config,canonical,digest
from shared.model100_rich_context import RichContextBuilder,contract
from shared.model100_rich_store import encode_context,insert_contexts
from shared import model100_rich_runtime as runtime


class RuntimeTests(unittest.TestCase):
    def fixture(self):
        data=dict(prices=[],macro=[],news=[],proxy=[],gdelt=[])
        config=Config(mode='RESEARCH')
        schema=FeatureBuilder(data,config).schema;schema['rich_contract']=contract()
        b=FeatureBuilder(data,config,schema=schema);at='2026-01-01T15:00:00+00:00'
        row=b.build_at(at);rich=RichContextBuilder(b).build_at(at)
        return at,schema,row,rich,encode_context(row,rich,schema,version=runtime.DATASET)

    def shard(self,p,schema,record):
        raw=(canonical(record)+'\n').encode();compressed=gzip.compress(raw,mtime=0)
        q=p/'s.gz';q.write_bytes(compressed)
        manifest=dict(schema_hash=digest(schema),shards=[dict(path=str(q),sha256=hashlib.sha256(raw).hexdigest(),file_sha256=hashlib.sha256(compressed).hexdigest(),first_cutoff=record['cutoff_utc'].isoformat(),last_cutoff=record['cutoff_utc'].isoformat())])
        (p/'RESEARCH-verified-manifest.json').write_text(canonical(manifest))
        return q

    def test_transport_retains_full_context_without_application_byte_ceiling(self):
        at,schema,row,rich,record=self.fixture()
        rich['groups']['news']['transport_test']='x'*524288
        rich['group_sha256']['news']=digest(rich['groups']['news'])
        encoded=encode_context(row,rich,schema,version=runtime.DATASET)
        self.assertEqual(json.loads(encoded['rich_context']),rich)
        self.assertEqual(encoded['rich_sha256'],digest(rich))
        rich['groups']['news']['transport_test']='x'*(4*1048576)
        rich['group_sha256']['news']=digest(rich['groups']['news'])
        encoded=encode_context(row,rich,schema,version=runtime.DATASET)
        self.assertEqual(json.loads(encoded['rich_context']),rich)
        self.assertIsNone(contract()['max_bytes'])

    def test_writer_uses_new_immutable_generation(self):
        self.assertEqual(runtime.DATASET, 'model100-h1-v2full-native-20261222-storage-v3')
        self.assertEqual(runtime.VERSION if hasattr(runtime, 'VERSION') else contract()['version'], 'model100-rich-v2full-2')

    def test_verified_shard_reconstructs(self):
        at,schema,row,rich,record=self.fixture()
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);self.shard(p,schema,record)
            with patch.object(runtime,'RUNTIME',p):self.assertEqual(list(runtime.prepared_rows('RESEARCH',schema,[at])),[(row,rich)])

    def test_corrupt_shard_rejected(self):
        at,schema,row,rich,record=self.fixture()
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);q=self.shard(p,schema,record);q.write_bytes(q.read_bytes()+b'bad')
            with patch.object(runtime,'RUNTIME',p),self.assertRaisesRegex(ValueError,'FILE_SHA'):list(runtime.prepared_rows('RESEARCH',schema,[at]))

    def test_schema_mismatch_rejected(self):
        at,schema,row,rich,record=self.fixture()
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);self.shard(p,schema,record);other={**schema,'tampered':1}
            with patch.object(runtime,'RUNTIME',p),self.assertRaisesRegex(ValueError,'SCHEMA'):list(runtime.prepared_rows('RESEARCH',other,[at]))

    def test_bad_group_never_committed(self):
        from unittest.mock import MagicMock
        at,schema,row,rich,record=self.fixture();rich['groups']['news']['total_24h']=100
        db=MagicMock()
        with patch('shared.storage_model100.table_layout', return_value=None),self.assertRaises(ValueError):insert_contexts(db,[(row,rich)],schema)
        db.commit.assert_not_called();db.rollback.assert_called_once()

    def test_recovery_starts_from_last_progress_not_current_day(self):
        from shared.model100_h1_features import clock
        self.assertEqual(runtime.live_lower_bound('2026-01-01','2026-03-01'),clock('2026-02-22'))
        self.assertEqual(runtime.live_lower_bound('2026-01-01',None),clock('2026-01-01T01:00:00Z'))

    def test_successful_history_does_not_hide_failed_live(self):
        from unittest.mock import MagicMock
        db=MagicMock();c=db.cursor.return_value
        c.fetchone.return_value=dict(status_json=canonical(dict(bootstrap_end_utc='2026-01-01',lanes=dict(live=dict(status='FAILED_RETRY_NEXT_NATIVE_TICK')))))
        runtime.write_status(db,'RESEARCH',True,dict(status='SUCCESS_UNCHANGED',inserted=0))
        args=c.execute.call_args.args[1];state=json.loads(args[1])
        self.assertEqual(args[0],'FAILED_RETRY_NEXT_NATIVE_TICK')
        self.assertEqual(state['lanes']['history']['status'],'SUCCESS_UNCHANGED')
        self.assertEqual(state['bootstrap_end_utc'],'2026-01-01')

    def no_pending_without_files(self,history):
        from unittest.mock import MagicMock
        state=dict(bootstrap_end_utc='2026-01-01',lanes={})
        reg=dict(dataset_version=runtime.DATASET,schema_json=canonical(dict(rich_contract=contract())),builder_code_sha256='code',status_json=canonical(state))
        cursors=[]
        for _ in range(2):
            main=MagicMock();main.fetchone.side_effect=[reg];main.fetchall.side_effect=[[reg],[]]
            status=MagicMock();status.fetchone.return_value=dict(status_json=canonical(state));cursors.extend([main,status])
        db=MagicMock();db.cursor.side_effect=cursors
        with patch.object(runtime,'code_hash',return_value='code'),patch.object(Path,'read_text',side_effect=AssertionError('FILE_DEPENDENCY')):
            result=runtime.update_v2(db,history=history)
        self.assertTrue(all(r['status']=='SUCCESS_UNCHANGED' for r in result.values()))

    def test_live_no_pending_needs_no_snapshot(self):self.no_pending_without_files(False)

    def test_history_no_pending_needs_no_manifest(self):self.no_pending_without_files(True)

    def test_root_disabled_v2_does_not_block_v1_or_require_files(self):
        from unittest.mock import MagicMock
        db=MagicMock();db.cursor.return_value.fetchone.return_value=dict(schema_json='{}',status_json='{"enabled":false}')
        with patch.object(runtime,'code_hash',side_effect=AssertionError('CODE_NOT_NEEDED')):
            result=runtime.update_v2(db)
        self.assertTrue(all(v.get('detail')=='V2_DISABLED_BY_ROOT' for v in result.values()))
        db.commit.assert_not_called()

    def test_single_context_closes_stream_before_return(self):
        import asyncio
        from shared import model100_rich_store as store
        closed=[]
        async def rows(*args,**kwargs):
            try:yield {'ok':True}
            finally:closed.append(True)
        with patch.object(store,'get_context_range',rows):
            value=asyncio.run(store.get_context(None,'2026-01-01','RESEARCH'))
        self.assertEqual(value,{'ok':True});self.assertEqual(closed,[True])

    def test_native_hour_survives_missing_yahoo(self):
        from unittest.mock import MagicMock, AsyncMock
        from datetime import datetime
        at,schema,row,rich,record=self.fixture()
        from shared.model100_native_prices import native_schema
        schema=native_schema(schema)
        state=dict(enabled=True,bootstrap_end_utc='2026-01-02T00:00:00Z',recovery_start_utc='2025-01-01',lanes={})
        reg=dict(dataset_version=runtime.DATASET,schema_json=canonical(schema),builder_code_sha256='code',status_json=canonical(state))
        main=MagicMock();main.fetchone.return_value=reg
        main.fetchall.side_effect=[[reg],[{'cutoff_utc':datetime(2026,1,1,15)}]]
        status=MagicMock();status.fetchone.return_value={'status_json':canonical(state)}
        disabled=MagicMock();disabled.fetchone.return_value={'schema_json':'{}','status_json':'{"enabled":false}'}
        db=MagicMock();db.cursor.side_effect=[main,status,disabled]
        built=[]
        def insert(db,rows,schema,version):
            for fixed,rich in rows:
                self.assertEqual(fixed['features']['price.missing'],1)
                self.assertIsNone(fixed['features']['price.close'])
                self.assertEqual(fixed['missing_masks']['price.close'],1)
                self.assertEqual(fixed['timestamp'],at)
                built.append(encode_context(fixed,rich,schema,version))
            return {'inserted':len(built),'unchanged':0}
        with tempfile.TemporaryDirectory() as d,patch.object(runtime,'RUNTIME',Path(d)),patch.object(runtime,'code_hash',return_value='code'),patch.object(runtime,'capture',new=AsyncMock(return_value=dict(prices=[],macro=[],news=[],proxy=[],gdelt=[]))),patch.object(runtime,'capture_extra',new=AsyncMock(return_value={})),patch.object(runtime,'insert_contexts',side_effect=insert),patch('shared.model100_native_prices.capture_native_prices',return_value=[]):
            result=runtime.update_v2(db,history=True)
        self.assertEqual(result['V2_RESEARCH']['inserted'],1)
        self.assertTrue(any('FROM brain_rates_eur_usd' in str(call) for call in main.execute.call_args_list))
        self.assertEqual(len(built),1)


class BoundedReplay(unittest.TestCase):
    def test_existing_four_day_research_capture_window(self):
        data={'capture_mode':'RESEARCH','news':[{'press':'cnn','source_id':i,'date_dt':d} for i,d in enumerate(['2024-01-01','2026-01-01','2026-01-03','2027-01-01'])]}
        extra={'news':[{'press':'cnn','source_id':i} for i in range(4)]}
        new,enriched=runtime.bounded_research_news(data,extra,'2026-01-04','2026-01-05')
        self.assertEqual([r['source_id'] for r in new['news']],[1,2])
        self.assertEqual([r['source_id'] for r in enriched['news']],[1,2])
        self.assertEqual(len(data['news']),4)
    def test_strict_receipt_clock_capture_is_not_filtered_by_publication(self):
        data={'capture_mode':'STRICT_ASOF','news':[]};extra={}
        a,b=runtime.bounded_research_news(data,extra,'2026-01-04','2026-01-05')
        self.assertIs(a,data);self.assertIs(b,extra)

if __name__=='__main__':unittest.main()
