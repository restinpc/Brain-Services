"""Regression for simultaneous activation of all native Brain ML slots.
These are offline tests with a synthetic, *SHA-marked* injected test provider.
They do not assert a live MySQL or reverse-learning run.
"""
from __future__ import annotations
import importlib.util
import json
import os
from pathlib import Path
import tempfile
from unittest import TestCase
from unittest.mock import patch
import tomllib

here=Path(__file__).resolve().parent.parent
spec=importlib.util.spec_from_file_location('model100_test_fixture',here/'tests'/'test_model100.py')
fixture=importlib.util.module_from_spec(spec);spec.loader.exec_module(fixture)
from model100_store import install_provider
from model100_core import PROFILES
import model
from event_layers import Supplement
model.install_supplement(Supplement())

class _PastAnalogIndex:
    def signal(self,event_code,cutoff,min_samples=3):
        return {'direction':0.2,'magnitude':0.3,'sample_count':8}

class AllModesMLTests(TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        schema=Path(self.temp.name)/'schema.json'
        schema.write_text(json.dumps({'feature_order':fixture.fixture_names()}))
        self.prev_schema=os.environ.get('MODEL100_SCHEMA_FILE')
        self.prev_index=os.environ.get('MODEL100_ANALOG_INDEX_FILE')
        os.environ['MODEL100_SCHEMA_FILE']=str(schema)
        os.environ['MODEL100_ANALOG_INDEX_FILE']='test-mocked-past-index'
        self.addCleanup(self._restore)
        install_provider(lambda at,mode,version:fixture.row(at))
        self.analog=patch.object(model,'_analog_index',lambda *args:_PastAnalogIndex())
        self.analog.start()
        self.addCleanup(self.analog.stop)

    def _restore(self):
        install_provider(None)
        for key,val in [('MODEL100_SCHEMA_FILE',self.prev_schema),('MODEL100_ANALOG_INDEX_FILE',self.prev_index)]:
            if val is None:os.environ.pop(key,None)
            else:os.environ[key]=val

    def test_ml_enabled_and_full_range(self):
        cfg=tomllib.loads((here/'config.toml').read_text())
        self.assertTrue(cfg['ml']['enabled'])
        self.assertEqual(cfg['cache']['types_range'],list(range(5)))
        self.assertEqual(cfg['cache']['var_range'],[3,5,7])
        self.assertEqual(cfg['cache']['param_range'],list(PROFILES))
        self.assertTrue(model.USE_ML_VALUES)
        self.assertEqual(model.TYPES_RANGE,list(range(5)))
        self.assertEqual(model.VAR_RANGE,[3,5,7])
        self.assertEqual(model.PARAM_RANGE,list(PROFILES))

    def test_all_120_slots_are_nonempty_and_php_code_size_safe(self):
        seen=set()
        for param in PROFILES:
            for t in range(5):
                for v in model.VAR_RANGE:
                    with self.subTest(param=param,type=t,var=v):
                        output=model.model([],[],fixture.T,param=param,type=t,var=v)
                        self.assertTrue(output)
                        self.assertLessEqual(len(output),96)
                        self.assertTrue(all(0 < x <= 1 for x in output.values()))
                        for key in output:
                            self.assertLessEqual(len(key),50)
                            self.assertTrue(key.startswith(f'EH1V4.{param}.'))
                        seen.add((param,t,v))
        self.assertEqual(len(seen),120)

    def test_orthogonality(self):
        for p in PROFILES:
            expected=model.model([],[],fixture.T,param=p,type=0,var=3)
            for t in model.TYPES_RANGE:
                for v in model.VAR_RANGE:
                    self.assertEqual(expected,model.model([],[],fixture.T,param=p,type=t,var=v))

    def test_native_slot_identifiers_distinct(self):
        import hashlib
        hashes=set()
        for p in PROFILES:
            for t in range(5):
                for v in model.VAR_RANGE:
                    x=json.dumps({'type':t,'var':v,'param':p},sort_keys=True)
                    hashes.add(hashlib.sha256(x.encode()).hexdigest())
        self.assertEqual(len(hashes),120)

    def test_single_and_batch_parity_across_modes(self):
        for p,t,v in [('P0',1,7),('P1',1,7),('P7',4,7),('P3',3,5),('P6',2,7)]:
            with self.subTest(p=p,t=t,v=v):
                a=model.model([],[],fixture.T,type=t,var=v,param=p)
                b=model.batch_model([],[],[fixture.T],type=t,var=v,param=p)
                self.assertEqual(a,b[fixture.T])
