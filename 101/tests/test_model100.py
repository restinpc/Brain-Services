from __future__ import annotations
from datetime import datetime,timedelta,timezone
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest

HERE=Path(__file__).resolve().parent.parent
sys.path.insert(0,str(HERE))
import model
from event_layers import Supplement
model.install_supplement(Supplement())
from model100_store import install_provider, read_context
from model100_core import Encoder,Context,ContractError,EXPERIMENTS,PROFILES

T=datetime(2026,11,9,17,tzinfo=timezone.utc)


def fixture_names():
    # Exactly the existing frozen 489-name schema groups (macro keys illustrative).
    names=['price.'+x for x in ('open','close','high','low','range_pct','body_pct','age_hours','gap_hours','stale','missing')]
    names+=['price.return_'+str(i)+'h' for i in (1,3,6,12,24)]
    names+=['price.volatility_'+str(i)+'h' for i in (6,24,72)]
    names+=['price.trend_'+str(i)+'h' for i in (6,24)]
    names+=['price.disabled']
    for i in range(45):
        names+=['macro.X%02d.%s'%(i,field) for field in ('value','age_hours','change_age_hours','stale','uncertain','missing')]
    names+=['macro.disabled','macro.missing']
    for press in ('cnn','nyt','wsj','twp','tgd'):
        for window in (1,6,24):
            for field in ('count','quality','novelty','confirmation','focus','uncertain','missing'):
                names.append(f'news.{press}.{field}_{window}h')
    names+=['news.topic_'+str(i)+'_24h' for i in range(40)]
    names+=['news.disabled','news.missing']
    names+=['proxy.'+field for field in ('return','volume_eur','delta_eur','trade_count','buy_share','age_hours','stale','uncertain','missing','disabled')]
    for kind in ('gkg','geo'):
        for window in (1,6,24):
            for field in ('count','tone','conflict_count','negative_count','missing'):
                names.append('gdelt.'+kind+'.'+field+'_'+str(window)+'h')
    names+=['gdelt.disabled','gdelt.missing']
    names+=['cftc.'+field for field in ('open_interest','net_dealer','net_asset_manager','net_leveraged_money','age_hours','missing','disabled')]
    assert len(names)==489, len(names)
    return names


def row(cutoff=T, *, news=None, mode='RESEARCH'):
    names=fixture_names()
    m={n:None for n in names}
    m.update({'price.open':1.1,'price.close':1.2,'price.stale':0,
              'price.return_1h':.002,'price.return_3h':.003,
              'price.volatility_6h':.004,'price.range_pct':.002,
              'news.cnn.count_6h':3,'news.cnn.count_3h':2,
              'gdelt.gkg.count_6h':8,'gdelt.gkg.tone_6h':-2.5,
              'macro.X00.value':2.6,'macro.X01.value':.08,
              'proxy.missing':1,'cftc.missing':1})
    news = news if news is not None else [
        {'event_id':'one','event_type':'t07|e03','available_at':(cutoff-timedelta(hours=1)).isoformat(),
         'quality_score':.85,'novelty':.9,'confirmation_count':3},
        {'event_id':'two','event_type':'t01|e02','available_at':(cutoff-timedelta(hours=5)).isoformat(),
         'quality_score':.2,'novelty':.1,'confirmation_count':0},
    ]
    return {'dataset_version':'model100-h1-v2full-20261109b','mode':mode,'cutoff_utc':cutoff,
            'schema_hash':'a'*64,'feature_values':[m[x] for x in names],
            'missing_masks':[1 if m[x] is None else 0 for x in names],
            'rich_context':{'news':{'events':news}},'verified':True}

class TestModel100(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp=tempfile.TemporaryDirectory()
        cls.path=Path(cls.tmp.name)/'schema.json'
        cls.path.write_text(json.dumps({'feature_order':fixture_names()}))
        os.environ['MODEL100_SCHEMA_FILE']=str(cls.path)
        os.environ['MODEL100_MODE']='RESEARCH'
        os.environ['MODEL100_DATASET_VERSION']='model100-h1-v2full-20261109b'

    @classmethod
    def tearDownClass(cls):
        install_provider(None)
        cls.tmp.cleanup()

    def setUp(self):
        self.raw=row()
        install_provider(lambda at,mode,version:self.raw)
        from unittest.mock import patch
        from types import SimpleNamespace
        self.analog_patch=patch.object(model,'_analog_index',lambda *a:SimpleNamespace(signal=lambda *a,**k:None))
        self.analog_patch.start();self.addCleanup(self.analog_patch.stop)
        self.env_patch=patch.dict(os.environ,{'MODEL100_ANALOG_INDEX_FILE':'test'})
        self.env_patch.start();self.addCleanup(self.env_patch.stop)

    def test_schema_489(self):
        self.assertEqual(len(fixture_names()),489)
        self.assertEqual(len(set(fixture_names())),489)

    def test_ml_enabled_like_model80(self):
        self.assertTrue(model.USE_ML_VALUES)

    def test_all_experiments_supported(self):
        for exp,slot in EXPERIMENTS.items():
            with self.subTest(exp=exp):
                p,t,v=slot
                result=model.model([],[],T,param=p,type=t,var=v)
                self.assertTrue(result)
                self.assertLessEqual(len(result),96)
                self.assertTrue(all(k.startswith(f'EH1V4.{p}.') for k in result))
                self.assertTrue(all(0<value<=1 for value in result.values()))

    def test_param_source_isolation(self):
        only_price=model.model([],[],T,param='P0',type=0,var=3)
        only_news=model.model([],[],T,param='P1',type=2,var=7)
        self.assertTrue(all('.PRICE.' in k for k in only_price))
        self.assertTrue(all('.NEWS.' in k or '.ANALOG.' in k or '.MULTI.' in k for k in only_news))
        self.assertFalse(set(only_price)&set(only_news))

    def test_var_does_not_change_event_selection(self):
        a=model.model([],[],T,param='P1',type=2,var=3)
        b=model.model([],[],T,param='P1',type=2,var=5)
        self.assertEqual(a,b)

    def test_repeated_event_not_double_counted(self):
        first=row()
        second=row(news=first['rich_context']['news']['events'] + [dict(first['rich_context']['news']['events'][0])])
        self.raw=first
        x=model.model([],[],T,param='P1',type=2,var=7)
        self.raw=second
        y=model.model([],[],T,param='P1',type=2,var=7)
        self.assertEqual(x,y)

    def test_future_news_fail_closed(self):
        a=row();a['rich_context']['news']['events'].append(
            {'event_id':'future','event_type':'t1|e1','available_at':(T+timedelta(hours=1)).isoformat()})
        self.raw=a
        with self.assertRaisesRegex(ContractError,'FUTURE_NEWS'):
            model.model([],[],T,param='P1',type=2,var=3)

    def test_future_timestamp_audit_only_not_feature(self):
        a=row();a['rich_context']['news']['events'][0]['nlp_updated_at']=(T+timedelta(days=1)).isoformat()
        self.raw=a
        self.assertTrue(model.model([],[],T,param='P1',type=2,var=7))

    def test_missing_price_fail_closed(self):
        a=row();names=fixture_names();ix=names.index('price.stale');a['feature_values'][ix]=1
        self.raw=a
        with self.assertRaisesRegex(ContractError,'PRICE_MISSING_OR_STALE'):
            model.model([],[],T,param='P0',type=0,var=3)

    def test_corrupt_mask_fail_closed(self):
        a=row();a['missing_masks'][0]=1;self.raw=a
        with self.assertRaisesRegex(ContractError,'MASK_VALUE_MISMATCH'):
            model.model([],[],T,param='P0',type=0,var=3)

    def test_unverified_sha_fail_closed(self):
        a=row();a['verified']=False;self.raw=a
        with self.assertRaisesRegex(ContractError,'SHA_VALIDATION_REQUIRED'):
            model.model([],[],T,param='P0',type=0,var=3)

    def test_wrong_cutoff_fail_closed(self):
        self.raw['cutoff_utc']=T-timedelta(hours=1)
        with self.assertRaisesRegex(ContractError,'IDENTITY_MISMATCH'):
            model.model([],[],T,param='P0',type=0,var=3)

    def test_missing_rich_event_contract_fail_closed(self):
        self.raw['rich_context']={'news':{}}
        with self.assertRaisesRegex(ContractError,'RICH_NEWS_EVENTS'):
            model.model([],[],T,param='P1',type=2,var=3)

    def test_single_batch_parity(self):
        slots=[('P0',0,3),('P1',2,7),('P4',3,7)]
        for p,t,v in slots:
            one=model.model([],[],T,type=t,var=v,param=p)
            batch=model.batch_model([],[],[T],type=t,var=v,param=p)
            self.assertEqual(one,batch[T])

    def test_deterministic_keys_independent_of_order(self):
        a=model.model([],[],T,type=2,var=7,param='P1')
        self.raw['rich_context']['news']['events'].reverse()
        b=model.model([],[],T,type=2,var=7,param='P1')
        self.assertEqual(a,b)

    def test_type1_must_not_fake_analogs(self):
        from unittest.mock import patch
        with patch.dict(os.environ,{'MODEL100_ANALOG_INDEX_FILE':''}):
            with self.assertRaisesRegex(ContractError,'TYPE1_CAUSAL_ANALOG'):
                model.model([],[],T,type=1,var=7,param='P1')

    def test_var_without_news_is_valid_native_ml_interval(self):
        out0 = model.model([],[],T,type=0,var=3,param='P0')
        out7 = model.model([],[],T,type=0,var=7,param='P0')
        self.assertTrue(out0 and out7)
        # Same input values; in Brain native ML var separately controls extrema interval.
        def strip(result): return {k.split('.PRICE.',1)[-1]:v for k,v in result.items()}
        self.assertEqual(strip(out0),strip(out7))

    def test_missing_official_reader_fail_closed(self):
        install_provider(None)
        os.environ.pop('MODEL100_CANONICAL_READER',None)
        with self.assertRaisesRegex(ContractError,'MISSING_CANONICAL_V2_READER'):
            model.model([],[],T,param='P0',type=0,var=3)

if __name__=='__main__':unittest.main()
