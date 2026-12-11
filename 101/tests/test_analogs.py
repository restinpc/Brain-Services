import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest
from datetime import timedelta

spec=importlib.util.spec_from_file_location('test_model100',Path(__file__).parent/'test_model100.py')
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
from model100_store import install_provider
from model100_core import Context, ContractError, Encoder
from model100_analogs import Analog,AnalogIndex,build_from_contexts,save_index,load_index
import model
from event_layers import Supplement
model.install_supplement(Supplement())


def make_context(cutoff,price,event_id=None):
    r=m.row(cutoff,news=([{'event_id':event_id,'event_type':'t07|e03',
                          'available_at':cutoff.isoformat(),'quality_score':.8,
                          'novelty':.6,'independent_source_count':2}] if event_id else []))
    names=m.fixture_names()
    for name,value in [('price.close',price),('price.stale',0)]:
        idx=names.index(name);r['feature_values'][idx]=value;r['missing_masks'][idx]=0
    return Context(cutoff=cutoff,mode=r['mode'],dataset_version=r['dataset_version'],
                   schema_hash=r['schema_hash'],values=tuple(r['feature_values']),
                   masks=tuple(r['missing_masks']),feature_order=tuple(names),rich=r['rich_context'],verified=True)

class TestAnalogs(unittest.TestCase):
    def test_build_causal_and_outcome_after_t_only(self):
        # Three episodes, each event occurs at the start of a completed H1.
        t=m.T-timedelta(hours=12)
        rows=[]
        for i in range(10):
            rows.append(make_context(t+timedelta(hours=i),1.10+i*.0001, f'doc{i}' if i in (0,3,6) else None))
        idx=build_from_contexts(rows)
        self.assertEqual(len(idx.records['t07|e03']),3)
        self.assertEqual(idx.signal('t07|e03',t),None)
        self.assertEqual(idx.signal('t07|e03',t+timedelta(hours=4)),None)
        sig=idx.signal('t07|e03',t+timedelta(hours=9))
        self.assertEqual(sig['sample_count'],3)
        self.assertGreater(sig['direction'],0)

    def test_weekend_gap_not_an_outcome(self):
        t=m.T-timedelta(hours=5)
        rows=[make_context(t,1.10,'doc1'),make_context(t+timedelta(hours=3),1.12,None)]
        idx=build_from_contexts(rows)
        self.assertFalse(idx.records)

    def test_sha_artifact_roundtrip_and_tamper(self):
        t=m.T-timedelta(hours=5)
        rows=[make_context(t,1.10,'doc1'),make_context(t+timedelta(hours=1),1.11,None)]
        idx=build_from_contexts(rows)
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/'index.jsonl.gz'
            save_index(idx,path)
            restored=load_index(path,mode='RESEARCH',dataset_version='model100-h1-v2full-20261109b')
            self.assertEqual(restored.records,idx.records)
            manifest=Path(str(path)+'.manifest.json')
            metadata=json.loads(manifest.read_text())
            metadata['sha256_uncompressed_jsonl']='0'*64
            manifest.write_text(json.dumps(metadata))
            with self.assertRaisesRegex(ContractError,'SHA_MISMATCH'):
                load_index(path,mode='RESEARCH',dataset_version='model100-h1-v2full-20261109b')

    def test_type1_uses_past_outcomes_not_future(self):
        t=m.T-timedelta(hours=12)
        ctxs=[make_context(t+timedelta(hours=i),1.10+i*.0001,f'doc{i}' if i in (0,3,6) else None)
              for i in range(10)]
        idx=build_from_contexts(ctxs)
        future=make_context(t+timedelta(hours=9),1.11,'current')
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/'idx.gz';save_index(idx,path)
            os.environ['MODEL100_ANALOG_INDEX_FILE']=str(path)
            schema=Path(d)/'schema.json';schema.write_text(json.dumps({'feature_order':m.fixture_names()}))
            os.environ['MODEL100_SCHEMA_FILE']=str(schema)
            install_provider(lambda at,mode,version:{**m.row(future.cutoff),
                'rich_context':future.rich})
            try:
                output=model.model([],[],future.cutoff,param='P1',type=1,var=7)
                self.assertTrue(any('ANALOG.direction' in k for k in output))
            finally:
                install_provider(None)
                os.environ.pop('MODEL100_ANALOG_INDEX_FILE',None)

if __name__=='__main__':unittest.main()
