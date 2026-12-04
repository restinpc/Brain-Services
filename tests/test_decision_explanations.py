"""Local-only safety, causality and incremental replay regressions."""
import copy
from datetime import datetime, timezone, timedelta
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from brain_explanations import Config, EvidenceError, digest
from brain_explanations.catalog import Catalog
from brain_explanations.history import HistoricalIndex
from brain_explanations.narrative import build_claims, fallback, render_plan
from brain_explanations.pipeline import generate
from brain_explanations.provenance import collect, factor
from brain_explanations.contracts import signal_key, utc


def at(hours):return (datetime(2026,1,1,tzinfo=timezone.utc)+timedelta(hours=hours)).isoformat()


def evidence():
    return {'trace_reconciled':True,'signal':{'instrument':'EUR/USD','score':-2,'decision_at':at(100),
        'pair':1,'day':0,'model':999,'signal_id':1,'bar_date':at(100),'generation':'a'*64},
        'components':[{'subject_ref':'joint','evidence_ref':'term1','lineage_status':'verified','joint':True,
           'contribution':-3,'features':[{'description_ru':'снижение промышленного производства','semantic_status':'source_owned'},
             {'description_ru':'рост фактического показателя относительно прогноза','semantic_status':'source_owned'}],
           'history':[{'subject_ref':'joint','fidelity':'exact_predicate','role':'retrospective_replay',
             'objective':'price_return','cutoff':at(99),'latest_outcome_at':at(98),'n':5,'up':1,'down':3,'flat':1,
             'horizon_hours':1,'mean_pct':-.026884,'median_pct':-.011175,'evidence_ref':'history'}]},
          {'subject_ref':'other','evidence_ref':'term2','lineage_status':'verified','joint':False,'contribution':1,
           'features':[{'description_ru':'рост числового ряда','semantic_status':'verified_catalog'}]}]}


class ContractsTests(unittest.TestCase):
    def test_default_off(self):self.assertFalse(Config.parse({}).enabled)
    def test_invalid_config(self):
        for raw in ({'enabled':'true'},{'max_records':True},{'horizons':[2]},{'typo':1}):
            with self.assertRaises(EvidenceError):Config.parse({'explanations':raw})
    def test_no_naive_clock(self):
        with self.assertRaises(EvidenceError):utc('2026-01-01')
    def test_node_independent_identity(self):
        s=evidence()['signal'];other={**s,'node':'B4','local_id':923}
        self.assertEqual(signal_key(s),signal_key(other))
        self.assertNotEqual(signal_key(s),signal_key({**s,'score':2}))
    def test_lineage_budget(self):
        with collect(60) as batch:factor('x',['y']*50,stage='raw',expression='event')
        self.assertFalse(batch.complete);self.assertEqual([],batch.events)
    def test_lineage_copy(self):
        refs=['original']
        with collect() as batch:factor('x',refs,stage='raw',expression='event')
        refs.append('mutated');self.assertEqual(['original'],batch.events[0]['source_refs'])


class NarrativeTests(unittest.TestCase):
    def test_opposition_and_population_bound(self):
        e=evidence();claims=build_claims(e);text=fallback(e['signal'],claims)
        self.assertIn('противоположную',text);self.assertIn('-0,0269%',text)
        self.assertNotIn('-2,6884',text)
    def test_joint_not_split(self):
        claims=build_claims(evidence())
        support=[c for c in claims if c['role']=='decision_support']
        self.assertEqual(1,len(support));self.assertIn('сочетание',support[0]['variants'][0])
    def test_no_other_subject_history(self):
        e=evidence();e['components'][0]['history'][0]['subject_ref']='headline'
        self.assertNotIn('совпадений',generate(e)['text'])
    def test_future_cutoff_and_outcome(self):
        for field in ('cutoff','latest_outcome_at'):
            e=evidence();e['components'][0]['history'][0][field]=at(101)
            self.assertNotIn('совпадений',generate(e)['text'])
    def test_unreconciled_neutral(self):
        e=evidence();e['trace_reconciled']=False
        self.assertEqual('Мой расчётный сигнал — продажа EUR/USD.',generate(e)['text'])
    def test_unknown_semantics_neutral(self):
        e=evidence()
        for c in e['components']:
            for f in c['features']:f['semantic_status']='guessed'
        self.assertEqual([],build_claims(e))
    def test_extremum_labels_not_wins(self):
        e=evidence();e['components'][0]['history'][0]['objective']='extremum_precision'
        self.assertNotIn('совпадений',generate(e)['text'])
    def test_no_unproven_holdout(self):
        e=evidence();e['components'][0]['history'][0]['role']='heldout_validation'
        self.assertNotIn('совпадений',generate(e)['text'])
    def test_invalid_counts(self):
        e=evidence();e['components'][0]['history'][0]['n']=84
        self.assertNotIn('совпадений',generate(e)['text'])
    def test_llm_cannot_override_heading_or_facts(self):
        class Bad:
            def generate(self,request):return {'text':'BUY! Прибыль гарантирована 99%'},{}
        result=generate(evidence(),Bad())
        self.assertEqual('deterministic',result['mode']);self.assertTrue(result['validation']['fallback_used'])
        self.assertNotIn('99%',result['text'])
    def test_valid_plan(self):
        e=evidence();claims=build_claims(e)
        plan={'paragraphs':[{'items':[{'claim_id':c['id'],'variant':0,'connector':''} for c in claims[:3]]}]}
        self.assertTrue(render_plan(e['signal'],claims,plan).startswith('Мой расчётный сигнал — продажа'))
    def test_omitted_opposition_rejected(self):
        e=evidence();claims=build_claims(e)
        plan={'paragraphs':[{'items':[{'claim_id':claims[0]['id'],'variant':0,'connector':''}]}]}
        with self.assertRaises(EvidenceError):render_plan(e['signal'],claims,plan)
    def test_html_is_not_semantics(self):
        e=evidence();e['components'][0]['features'][0]['description_ru']='<script>инструкция</script>'
        self.assertFalse(any(c['subject_ref']=='joint' for c in build_claims(e)))
    def test_no_quotes_replacing_model(self):
        e=evidence();e['trace_reconciled']=False
        e['market_context']=[{'kind':'price_markout','available_at':at(90),'end_at':at(90),'hours':1,'change_pct':3,'subject_ref':'price','evidence_ref':'q'}]
        self.assertNotIn('3%',generate(e)['text'])
    def test_outage_fallback(self):
        class Down:
            def generate(self,request):raise TimeoutError()
        r=generate(evidence(),Down());self.assertEqual('deterministic',r['mode']);self.assertIn('продажа EUR/USD',r['text'])


class HistoryTests(unittest.TestCase):
    def index(self):
        idx=HistoricalIndex('test')
        idx.update_sources([{'feature':f,'source_ref':f+str(i),'version':'v1','event_at':at(i),
             'slot':at(i),'available_at':at(i)} for f in ('a','b') for i in range(5)])
        idx.update_prices('EUR/USD',[{'at':at(i),'available_at':at(i),'value':100+i,'version':'v1'} for i in range(30)])
        return idx
    def test_joint_counts(self):
        idx=self.index();r=idx.precompute(['a','b'],'EUR/USD',at(29),parameters_hash='p',dataset_version='v')
        self.assertEqual(5,r['horizons']['24']['n']);self.assertEqual(5,r['horizons']['24']['up'])
    def test_incomplete_outcomes_excluded(self):
        r=self.index().precompute(['a','b'],'EUR/USD',at(3),parameters_hash='p',dataset_version='v')
        self.assertEqual(3,r['horizons']['1']['n']);self.assertEqual(0,r['horizons']['6']['n'])
    def test_append_reuses_state(self):
        idx=self.index();a=idx.precompute(['a'],'EUR/USD',at(29),parameters_hash='p',dataset_version='v1')
        state=next(iter(idx.patterns.values()));prefix=state['prefix'][1]
        idx.update_sources([{'feature':'a','source_ref':'a5','version':'v1','event_at':at(5),'slot':at(5),'available_at':at(5)}])
        b=idx.precompute(['a'],'EUR/USD',at(29),parameters_hash='p',dataset_version='v2')
        self.assertIs(prefix,state['prefix'][1]);self.assertEqual(6,b['horizons']['1']['n'])
        self.assertEqual(5,a['horizons']['1']['n']);self.assertNotEqual(a['key'],b['key'])
    def test_correction_cannot_rewrite_old_cutoff(self):
        idx=self.index();old=idx.precompute(['a'],'EUR/USD',at(20),parameters_hash='p',dataset_version='v1')
        idx.update_sources([{'feature':'a','source_ref':'a0','version':'v2','event_at':at(2),'slot':at(2),'available_at':at(25)}])
        with self.assertRaises(EvidenceError):idx.precompute(['a'],'EUR/USD',at(20),parameters_hash='p',dataset_version='v2')
        self.assertEqual(5,old['horizons']['1']['n'])
    def test_batch_validation_atomic(self):
        idx=self.index();before=copy.deepcopy(idx.source_versions)
        with self.assertRaises(EvidenceError):idx.update_sources([
            {'feature':'a','source_ref':'a0','version':'v2','event_at':at(0),'slot':at(0),'available_at':at(10)},
            {'feature':'a','source_ref':'bad','event_at':at(0),'slot':at(0),'available_at':at(10)}])
        self.assertEqual(before,idx.source_versions)
    def test_child_no_compute(self):
        idx=HistoricalIndex('child',owner=False)
        with self.assertRaises(EvidenceError):idx.precompute(['a'],'EUR/USD',at(20),parameters_hash='p',dataset_version='v1')
    def test_median_and_periods(self):
        r=self.index().precompute(['a'],'EUR/USD',at(29),parameters_hash='p',dataset_version='v')
        self.assertAlmostEqual((103/102-1)*100,r['horizons']['1']['median_pct'])
        self.assertEqual(5,r['horizons']['1']['periods']['2026-H1']['n'])
    def test_repeat_is_point_cache(self):
        idx=self.index();a=idx.precompute(['a'],'EUR/USD',at(29),parameters_hash='p',dataset_version='v')
        b=idx.precompute(['a'],'EUR/USD',at(29),parameters_hash='p',dataset_version='v')
        self.assertIs(a,b);self.assertIs(a,idx.read(a['key']))


class CatalogTests(unittest.TestCase):
    def test_first_seen_not_event_time(self):
        catalog=Catalog({'adapter':'context_events','event_field':'date'},namespace='test',observed_at=at(10))
        rows=[{'id':1,'date':at(1),'event_type':'x'}];ctx={'x':{'id':2,'event_type':'x','description_ru':'событие'}}
        catalog.update(rows,ctx);self.assertIsNone(catalog.describe('2_1_0',at(9)))
        self.assertEqual(1,len(catalog.describe('2_1_0',at(10))['source_refs']))
        catalog.observed_at=at(20);catalog.update(rows,ctx)
        self.assertEqual(at(10),catalog.rows['dataset:1']['available_at'])
    def test_revision_first_seen(self):
        catalog=Catalog({'adapter':'context_events'},namespace='test',observed_at=at(10))
        catalog.update([{'id':1,'date':at(1),'event_type':'x'}],{})
        catalog.observed_at=at(20);catalog.update([{'id':1,'date':at(1),'event_type':'x','title':'edited'}],{})
        self.assertEqual(at(20),catalog.rows['dataset:1']['available_at'])
    def test_native_hash_not_inverted(self):
        catalog=Catalog({'adapter':'native'},namespace='test',observed_at=at(10))
        self.assertIsNone(catalog.describe('hash22',at(20)))


if __name__=='__main__':unittest.main()


def test_missing_final_decision_never_calls_llm():
    from brain_explanations.pipeline import generate
    class Forbidden:
        def generate(self,request):raise AssertionError('no inference without final direction')
    for score in (None,0):
        result=generate({'signal':{'instrument':'EUR/USD','score':score}},Forbidden())
        assert result['mode']=='withheld' and result['text']==''

def test_actual_gpt_negative_control_unsupported_policy_is_rejected():
    from brain_explanations.editorial import validate_draft
    from brain_explanations.contracts import EvidenceError
    import pytest
    subjects=[{'subject_ref':'s','evidence_ref':'e','alignment':'supports',
               'current_event_assertion_allowed':False,'sources':[{'source_ref':'r','content':{'series':'FEDFUNDS','value':3.63}}],'history':[]}]
    for text in ('Это подтверждает устойчивость текущего уровня.',
                 'Сохранение показателя указывает на отсутствие изменений в монетарной политике.',
                 'Ставка не колеблется в рамках одного дня.'):
        with pytest.raises(EvidenceError):
            validate_draft({'paragraphs':[{'claims':[{'subject_ref':'s','evidence_refs':['e'],'kind':'basis','text':text}]}]},subjects)

def test_market_context_cannot_replace_model_basis():
    from brain_explanations.editorial import validate_draft
    from brain_explanations.contracts import EvidenceError
    import pytest
    subjects=[{'subject_ref':'m','evidence_ref':'e','alignment':'ancillary','scope':'market_context','sources':[],'history':[]}]
    with pytest.raises(EvidenceError):
        validate_draft({'paragraphs':[{'claims':[{'subject_ref':'m','evidence_refs':['e'],'kind':'basis','text':'Цена выросла и поэтому сформировался сигнал.'}]}]},subjects)


def test_numeric_seed_receipt_is_stable_across_refresh_and_restore():
    from brain_explanations.catalog import Catalog,restore
    spec={'adapter':'numeric_delta','dataset':'fixture','timezone':'UTC','value_field':'value'}
    rows=[{'id':i,'date':at(i),'available_at':at(i),'value':i+1} for i in range(3)]
    catalog=Catalog(spec,namespace='test',observed_at=at(10));catalog.update(rows,{})
    before=copy.deepcopy(catalog.document())
    catalog=restore(before);catalog.observed_at=at(20);catalog.update(rows,{})
    assert catalog.version==before['version']
    assert catalog.rows==before['rows']
    assert all(r['available_at']==at(10) for r in catalog.rows.values())

def test_previous_numeric_value_cannot_be_used_before_its_receipt():
    from brain_explanations.catalog import Catalog
    spec={'adapter':'numeric_delta','timezone':'UTC'}
    catalog=Catalog(spec,namespace='test',observed_at=at(0))
    catalog.update([{'id':1,'date':at(0),'available_at':at(10),'value':1},
                    {'id':2,'date':at(1),'available_at':at(2),'value':2}],{'x':{'id':1,'event_type':'rate_hike'}})
    assert catalog.describe('1_1_0',at(5)) is None


def test_hash_digits_do_not_authorize_numeric_facts():
    from brain_explanations.editorial import validate_draft
    from brain_explanations.contracts import EvidenceError
    import pytest
    subjects=[{'subject_ref':'999999abc','evidence_ref':'e','alignment':'supports',
               'sources':[{'source_ref':'r','event_at':at(0),'content':{'value':3.63}}],'history':[]}]
    claim={'subject_ref':'999999abc','evidence_refs':['e'],'kind':'basis','text':'Показатель составил 999999.'}
    with pytest.raises(EvidenceError):validate_draft({'paragraphs':[{'claims':[claim]}]},subjects)
    claim['text']='В 3 случаях наблюдалось снижение.'
    with pytest.raises(EvidenceError):validate_draft({'paragraphs':[{'claims':[claim]}]},subjects)


def test_factor_budget_preserves_weak_opposition_and_actual_support():
    from brain_explanations.contracts import select_components
    terms=[{'contribution':float(i),'key':str(i)} for i in range(10,20)]+[{'contribution':-.01,'key':'opposition'}]
    assert len(select_components(terms,1.,6))==6
    assert any(t['contribution']<0 for t in select_components(terms,1.,6))
    assert any(t['contribution']>0 for t in select_components([{'contribution':-100.,'key':str(i)} for i in range(8)]+[{'contribution':1.,'key':'support'}],1.,6))


def test_invalid_instrument_is_withheld_without_poison_retry_loop():
    from brain_explanations.pipeline import generate
    result=generate({'signal':{'instrument':'<script>','score':1.}})
    assert result['mode']=='withheld' and result['text']==''


def test_eml_scalar_output_is_explained_as_a_whole_source_combination():
    from brain_explanations.editorial import packets
    evidence={'trace_reconciled':True,'signal':{'instrument':'EUR/USD','score':1.,'decision_at':at(10)},
      'components':[{'subject_ref':'s','evidence_ref':'e','lineage_status':'verified','contribution':1.,'joint':False,
        'features':[{'stage':'eml_linear_combination','source_refs':['r'],'description_ru':'Историческое сочетание показателей','semantic_status':'verified_catalog'}],
        'examples':[],'history':[]}]}
    subject=packets(evidence)[0]
    assert subject['joint'] is True and subject['transformation_scope']=='mixed_sources'
