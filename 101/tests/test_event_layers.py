import unittest
from datetime import datetime,timedelta,timezone
from event_layers import EventBank, Supplement, revision_sha, before_hour, Regime
T=datetime(2026,12,1,12,tzinfo=timezone.utc)
def row(i,dt,end=None,receipt=None,rev=None):
    p={'event_title':'CPI','currency':'USD','instrument':'EURUSD','source_kind':'QUOTE','metrics':{'return_pips':i,'signed_volume_delta':None}}
    q={'closed':True,'usable':True}
    return dict(provider='MT5_QUOTE',event_key='brain_calendar:'+str(i),window_name='time_60s',event_time=dt,window_end=end or dt+timedelta(minutes=1),first_received_at_utc=receipt or dt+timedelta(minutes=2),payload_json=p,quality_json=q,revision_sha256=rev or revision_sha(p,q))
class TestLayers(unittest.TestCase):
    def test_receipt_not_backdated(self):
        b=EventBank([row(1,T-timedelta(days=1),receipt=T+timedelta(hours=1))]);self.assertEqual(list(b.recent(T,48)),[])
    def test_future_window_not_read(self):
        b=EventBank([row(1,T-timedelta(minutes=1),end=T+timedelta(minutes=1),receipt=T-timedelta(minutes=1))]);self.assertEqual(list(b.recent(T,48)),[])
    def test_invalid_revision_masks_previous(self):
        a=row(1,T-timedelta(hours=2));b=row(1,T-timedelta(hours=2),receipt=T-timedelta(hours=1),rev='a'*64)
        self.assertEqual(list(EventBank([a,b]).recent(T,48)),[])
    def test_before_hour_strict(self):
        self.assertEqual(before_hour(T),T-timedelta(hours=1));self.assertEqual(before_hour(T+timedelta(minutes=30)),T)
    def test_matched_needs_surprise_and_regime(self):
        rows=[row(i,T-timedelta(days=10-i)) for i in range(1,5)]
        b=EventBank(rows);e=b.latest(('MT5_QUOTE','brain_calendar:4','time_60s'),T)
        self.assertEqual(b.analogs(e,T,matched=True),[])
        self.assertEqual(b.analogs(e,T,lambda t:Regime('p1','normal'),lambda *a:'up',matched=True),[1.,2.,3.])
    def test_future_vintage_not_used(self):
        r={'certified_asof':True,'event_key':'e','event_time':T,'unit':'percent','forecast_unit':'percent','forecast_known_at':T-timedelta(hours=1),'actual_known_at':T+timedelta(minutes=1),'actual':2,'forecast':1}
        b=Supplement(calendar_vintages=[r]);self.assertIsNone(b.surprise_bucket('e',T,T));self.assertEqual(b.surprise_bucket('e',T,T+timedelta(minutes=1)),'up')
    def test_no_later_analogs(self):
        a=row(1,T-timedelta(days=2),receipt=T-timedelta(hours=1));e=row(2,T-timedelta(days=1))
        b=EventBank([a,e]);self.assertEqual(b.analogs(b.latest(('MT5_QUOTE','brain_calendar:2','time_60s'),T),T),[])

class TestV3(unittest.TestCase):
    def test_explicit_research_vintage_not_strict(self):
        a=row(1,T-timedelta(days=1),receipt=T+timedelta(days=1))
        self.assertEqual(len(list(EventBank([a],research_vintage=True).recent(T,48))),1)
        self.assertEqual(len(list(EventBank([a]).recent(T,48))),0)
        from types import SimpleNamespace
        from model100_core import ContractError
        with self.assertRaises(ContractError):Supplement(research_vintage=True).codes(SimpleNamespace(cutoff=T,mode='STRICT_ASOF'),3,0)
    def test_policy_four_layer_current_not_future(self):
        from types import SimpleNamespace
        p={'target_surprise':.07,'path_surprise':-.04,'rates_unit':'percentage_points','fit_end':'2026-10-01','fit_rows':40,'surprise_method':'GSS2005_SFFED_PRIOR_EVENTS_ONLY','fx_return_unit':'percent','observed_changes':{'EURUSD':.2}}
        q={'clock':'EXACT_SOURCE_LOCAL_TIME','pre_euro_fx':False,'early_ois_noisy':False}
        r=dict(provider='USMPD',event_key='2026-12-01',window_name='Statements',event_time=T,window_end=T+timedelta(minutes=20),first_received_at_utc=T+timedelta(minutes=21),payload_json=p,quality_json=q,revision_sha256=revision_sha(p,q))
        b=Supplement(surprise=[r],regime_lookup=lambda at:Regime('p1','normal'))
        self.assertFalse(list(b.surprise.recent(T,48)))
        e=list(b.surprise.recent(T+timedelta(hours=1),48))[0];out={}
        b.policy_codes(out,e,SimpleNamespace(mode='STRICT_ASOF'),3)
        self.assertTrue(any(k.startswith('J.state.') for k in out));self.assertFalse(any(k.startswith('J.hist.') for k in out))
    def test_policy_rejects_future_fit(self):
        from event_layers import EventRow
        p={'target_surprise':1.,'path_surprise':2.,'rates_unit':'basis_points','fit_end':'2026-12-02','fit_rows':30,'surprise_method':'GSS2005_EUR_OIS_PRIOR_EVENTS_ONLY'}
        q={'clock':'SCHEDULE_INFERRED_NOT_EVENT_VERIFIED'}
        r=EventRow(('EA_MPD','e','Press Release Window'),T,T,T,p,q,True,'hash')
        self.assertIsNone(Supplement.policy_factors(r,'RESEARCH'));self.assertIsNone(Supplement.policy_factors(r,'STRICT_ASOF'))

class TestV4(unittest.TestCase):
    def test_reaction_not_dropped_by_news_quality(self):
        from types import SimpleNamespace
        b=Supplement(reaction=[row(1,T-timedelta(hours=2))])
        ctx=SimpleNamespace(cutoff=T,mode='RESEARCH',feature=lambda k:None)
        for var in (0,1,2,3,6,7):
            self.assertTrue(any(k.startswith('O.') for k in b.codes(ctx,4,var)),var)
        self.assertFalse(any(k.startswith('O.') for k in b.codes(ctx,4,5)))
