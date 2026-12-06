"""Standalone news consumer: no model import, no classification, no price fitting."""
import copy
from datetime import datetime,timezone,timedelta
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from brain_explanations.news import committee,select,MODELS,url_key,sql_utc
from brain_explanations.editorial import packets,validate_draft
T=datetime(2026,1,1,tzinfo=timezone.utc)
def at(h=0):return (T+timedelta(hours=h)).isoformat()
def row(n=1,press='cnn',edge=3):
    return {'news_id':n,'press':press,'url':f'https://{press}.com/{n}','title':f'{chr(96+n)*5} {chr(96+n)*6} {chr(96+n)*7}',
            'text':f'Body {n}', 'published_at':at(-1),'available_at':at(),
            'scores':{m:{'usd':0,'eur':edge,'btc':edge,'eth':edge} for m in MODELS},'rating_ids':[n]}
def snapshot(rows):return {'observed_at':at(),'rows':rows}
class NewsTests(unittest.TestCase):
    def test_existing_real_nyt_scores_and_base_quote(self):
        # Read-only receipt: NYT 146435, exact stored values, NOT trade labels.
        values=((-2,3,-1,-1),(-1,-2,1,0),(-4,6,3,1))
        scores={m:dict(zip(('eur','usd','btc','eth'),v)) for m,v in zip(MODELS,values)}
        for pair,edges,median in [('eur',[-5,1,-10],-5),('btc',[-4,3,-3],-3),('eth',[-4,2,-5],-4)]:
            r=committee(scores,pair,'usd');self.assertEqual(edges,list(r['edges'].values()));self.assertEqual(median,r['median_edge'])
            self.assertEqual('majority',r['agreement_class']);self.assertEqual(2,r['agreement_count'])
    def test_rejects_missing_invalid_and_out_of_scale_scores(self):
        for value in (None,True,11,float('nan'),'2'):
            r=row();r['scores'][MODELS[1]]['eur']=value
            self.assertIsNone(committee(r['scores'],'eur','usd'))
        self.assertIsNone(committee({},'eur','usd'))
    def test_zero_is_not_unanimous_neutral_and_is_not_selected(self):
        r=row(edge=0);self.assertEqual('mixed',committee(r['scores'],'eur','usd')['agreement_class'])
        self.assertEqual([],select(snapshot([r]),'EUR/USD',at()))
    def test_directions_are_not_cherry_picked_and_source_diversity(self):
        rows=[row(1,edge=10),row(2,edge=9),row(3,'nyt',-8),row(4,'wsj',7)]
        result=select(snapshot(rows),'EUR/USD',at());self.assertEqual(['cnn','nyt','wsj'],[r['source']['cells']['publisher'] for r in result])
        self.assertEqual(['positive','negative','positive'],[r['assessment']['direction'] for r in result])
        self.assertTrue(all(r['direct_decision_link'] is False for r in result))
    def test_snapshot_after_cutoff_never_backdated(self):
        self.assertEqual([],select(snapshot([row()]),'EUR/USD',at(-.1)))
        for field in ('published_at','available_at'):
            r=row();r[field]=at(1);self.assertEqual([],select(snapshot([r]),'EUR/USD',at()))
        r=row();r['published_at']=at(-25);self.assertEqual([],select(snapshot([r]),'EUR/USD',at()))
    def test_event_dedupe_cross_sources_and_tracking_urls(self):
        a=row();b=row(2,'nyt');b['title']=a['title'];c=row(3,'wsj');c['url']=a['url']+'?utm_source=x'
        self.assertEqual(1,len(select(snapshot([a,b,c]),'EUR/USD',at())))
        self.assertEqual(url_key('https://www.wsj.com/a?mod=rss'),url_key('https://wsj.com/a'))
    def test_explicit_utc_columns(self):
        self.assertEqual(T,sql_utc(datetime(2026,1,1)));self.assertEqual(T,sql_utc(T))
    def test_unsupported_instrument_is_empty(self):
        self.assertEqual([],select(snapshot([row()]),'GBP/JPY',at()))
    def test_news_cannot_replace_model_basis(self):
        item=select(snapshot([row()]),'EUR/USD',at())[0]
        evidence={'signal':{'score':-1,'decision_at':at(),'instrument':'EUR/USD'},'trace_reconciled':True,
                  'components':[],'market_context':[item]}
        self.assertEqual([],packets(evidence))
if __name__=='__main__':unittest.main()
