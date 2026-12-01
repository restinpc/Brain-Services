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
