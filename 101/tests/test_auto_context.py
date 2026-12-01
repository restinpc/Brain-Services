import copy
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT),str(ROOT.parent/'shared')]
from export_contract import digest
from model100_store import install_provider,read_context
from model100_core import ContractError
from test_model100 import fixture_names,row,T

class AutomaticContext(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.pinned={'feature_order':fixture_names(),'config':{'mode':'RESEARCH'},'rich_contract':{'max_bytes':524288,'availability':'ASOF'}}
        p=Path(self.tmp.name)/'schema.json';p.write_text(json.dumps(self.pinned))
        self.env=patch.dict(os.environ,{'MODEL100_SCHEMA_FILE':str(p)})
        self.env.start()
        self.actual=copy.deepcopy(self.pinned);self.actual['rich_contract']['max_bytes']=None
        self.raw=row();self.raw.update(dataset_version='model100-h1-v2full-20261201',verified_schema=self.actual,schema_hash=digest(self.actual))
        install_provider(lambda *args:self.raw)
    def tearDown(self):
        install_provider(None);self.env.stop();self.tmp.cleanup()
    def test_auto_retains_actual_storage_identity(self):
        c=read_context(T,mode='RESEARCH',version='AUTO_COMPATIBLE')
        self.assertEqual(c.dataset_version,self.raw['dataset_version'])
        self.assertEqual(c.schema_hash,digest(self.actual))
        self.assertEqual(list(c.values),self.raw['feature_values'])
    def test_explicit_version_still_fails_on_mismatch(self):
        with self.assertRaisesRegex(ContractError,'IDENTITY'):
            read_context(T,mode='RESEARCH',version='model100-h1-v2full-20261109b')
    def test_changed_feature_order_rejected(self):
        self.actual['feature_order'].reverse();self.raw['schema_hash']=digest(self.actual)
        with self.assertRaisesRegex(ContractError,'PINNED_SCHEMA'):
            read_context(T,mode='RESEARCH',version='AUTO_COMPATIBLE')
    def test_changed_availability_rejected(self):
        self.actual['rich_contract']['availability']='FUTURE';self.raw['schema_hash']=digest(self.actual)
        with self.assertRaisesRegex(ContractError,'PINNED_SCHEMA'):
            read_context(T,mode='RESEARCH',version='AUTO_COMPATIBLE')


class ImmutableSourceNamespace(unittest.TestCase):
    def test_append_changes_metrics_not_cache_namespace(self):
        import asyncio,model,brain_reader
        contract={'schema':'same','code':'same','source_uuid':'same'}
        count=[100]
        def snapshot():return copy.deepcopy(contract),{'source_rows':count[0]}
        async def run():
            with patch.object(brain_reader,'snapshot_contract',side_effect=snapshot):
                ns=model.dataset_snapshot_factory(None)
                await ns.refresh();before=ns.revision
                count[0]=101
                self.assertFalse(await ns.refresh())
                self.assertEqual(ns.revision,before)
                self.assertEqual(ns.metrics['source_rows'],101)
                contract['schema']='changed'
                self.assertTrue(await ns.refresh())
                self.assertNotEqual(ns.revision,before)
        asyncio.run(run())

    def test_concrete_generation_is_separate_from_semantic_contract(self):
        import brain_reader
        schema={'feature_order':fixture_names(),'config':{'mode':'RESEARCH'},'rich_contract':{'max_bytes':524288}}
        chain=[{'dataset_version':'old','schema':schema}]
        count=[100]
        def select(sql,*args):
            if 'source_uuid' in sql:return [{'source_uuid':'canonical-b1'}]
            return [{'source_rows':count[0],'first_cutoff':'2025-01-01','last_cutoff':'2026-01-01'}]
        env={'MODEL100_MODE':'RESEARCH','MODEL100_DATASET_VERSION':'AUTO_COMPATIBLE','MODEL100_CANONICAL_READER':'brain_reader:get_context','EURUSD_NATIVE_SUPPLEMENT_PROVIDER':'brain_reader:supplementary_snapshot'}
        with patch.dict(os.environ,env),patch.object(brain_reader,'generations',return_value=chain),patch.object(brain_reader,'_select',side_effect=select):
            before,metrics=brain_reader.snapshot_contract()
            chain[0]['dataset_version']='new';schema['rich_contract']['max_bytes']=None;count[0]=101
            after,metrics=brain_reader.snapshot_contract()
        self.assertEqual(before,after)
        self.assertEqual(metrics['source_rows'],101)
        self.assertEqual(metrics['source_generations'],['new'])


class HistoricalRevision(unittest.TestCase):
    def test_revision_invalidates_but_hourly_append_preserves_context_cache(self):
        import brain_reader,model100_store
        schema={'feature_order':fixture_names(),'config':{'mode':'RESEARCH'},'rich_contract':{'max_bytes':None}}
        chain=[{'dataset_version':'native','schema':schema,'state':{'historical_revision':'r1'}}]
        count=[100]
        def select(sql,*args):
            if 'source_uuid' in sql:return [{'source_uuid':'b1'}]
            return [{'source_rows':count[0],'first_cutoff':'2025-01-01','last_cutoff':'2026-01-01'}]
        env={'MODEL100_MODE':'RESEARCH','MODEL100_DATASET_VERSION':'AUTO_COMPATIBLE','MODEL100_CANONICAL_READER':'brain_reader:get_context','EURUSD_NATIVE_SUPPLEMENT_PROVIDER':'brain_reader:supplementary_snapshot'}
        with patch.dict(os.environ,env),patch.object(brain_reader,'generations',return_value=chain),patch.object(brain_reader,'_select',side_effect=select),patch.object(model100_store,'invalidate_context_cache') as clear:
            brain_reader._reader_revision=None
            before,_=brain_reader.snapshot_contract()
            count[0]+=1
            after,_=brain_reader.snapshot_contract()
            self.assertEqual(before,after);clear.assert_not_called()
            chain[0]['state']['historical_revision']='r2'
            changed,_=brain_reader.snapshot_contract()
            self.assertNotEqual(before,changed);clear.assert_called_once()


class NativeClockIntegration(unittest.TestCase):
 def test_all_120_slots_use_closed_native_cutoff_without_altering_slots(self):
  import model
  from datetime import datetime,timedelta,timezone
  at=datetime(2026,11,15,22,tzinfo=timezone.utc)
  sentinel=object()
  import brain_framework
  cfg={'input_time':{'sources':{'brain_rates_eur_usd':{'timeframe':'H1','timezone':'UTC','timestamp_semantics':'bar_open','context_semantics':'bar_close'}}}}
  with patch.object(brain_framework,'get_service_config',return_value=cfg),patch.object(model,'read_context',return_value=sentinel) as read,patch.object(model,'encode_profile',return_value={'same':1}) as encode:
   for tp in model.TYPES_RANGE:
    for var in model.VAR_RANGE:
     for param in model.PARAM_RANGE:
      self.assertEqual(model.model([],[],at,type=tp,var=var,param=param),{'same':1})
      self.assertEqual(read.call_args.args,(at+timedelta(hours=1),))
      self.assertEqual(encode.call_args.args,(sentinel,param))
   self.assertEqual(read.call_count,120)
