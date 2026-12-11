"""Synthetic V2-Full vectors; no production provider or training."""
from datetime import timedelta
import importlib.util
from pathlib import Path
import sys
from types import SimpleNamespace

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'shared'))
sys.path.insert(0,str(ROOT/'101'))
spec=importlib.util.spec_from_file_location('lineage_fixture',ROOT/'101/tests/test_model100.py')
fixture=importlib.util.module_from_spec(spec);spec.loader.exec_module(fixture)
from model100_core import Context,Encoder,PROFILES,_digest_bucket
from brain_explanations.provenance import collect

def context(news=None):
    raw=fixture.row(news=news)
    return Context(fixture.T,'RESEARCH',raw['dataset_version'],raw['schema_hash'],
                   tuple(raw['feature_values']),tuple(raw['missing_masks']),tuple(fixture.fixture_names()),raw['rich_context'])

def test_native_encoder_capture_preserves_every_output_bit():
    analog=SimpleNamespace(signal=lambda *a,**k:None)
    for profile in PROFILES:
        for kind in (0,1,2,3,4):
            for var in (0,7):
                plain=Encoder(context(),analog).encode(profile,kind,var)
                with collect() as batch:observed=Encoder(context(),analog).encode(profile,kind,var)
                assert {k:v.hex() for k,v in plain.items()}=={k:v.hex() for k,v in observed.items()}
                assert batch.complete

def test_collision_retains_all_actual_headline_contributors():
    buckets={}
    for i in range(33):
        ident='fixture-topic-'+str(i);bucket=_digest_bucket(ident,32)
        if bucket in buckets:pair=(buckets[bucket],ident);break
        buckets[bucket]=ident
    news=[{'event_id':str(i),'event_type':ident,'available_at':(fixture.T-timedelta(hours=1)).isoformat(),
           'title':'Synthetic source '+str(i)} for i,ident in enumerate(pair)]
    with collect() as batch:result=Encoder(context(news)).encode('P1',2,0)
    events=[e for e in batch.events if 'NEWS.event_bucket_' in e['code']]
    assert len(events)==1 and len(events[0]['records'])==2
    assert events[0]['code'] in result
    assert {r['cells']['title'] for r in events[0]['records']}=={'Synthetic source 0','Synthetic source 1'}
