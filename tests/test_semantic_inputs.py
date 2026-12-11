import copy
from brain_explanations.contracts import informative_source
from brain_explanations.catalog import Catalog
from brain_explanations.editorial import packets,wire_subjects,decode_draft,validate_draft,compact

T='2026-12-06T12:00:00+00:00'

def test_empty_live_placeholder_is_removed_but_nonfinancial_events_remain():
 assert not informative_source({'title':'madHere’s the latest.','text':''})
 assert not informative_source({'title':"Here's the latest.",'text':'Live updates'})
 assert informative_source({'title':'Tiger escapes Indian zoo','text':''})
 assert informative_source({'title':"Here's the latest.",'text':'A strong earthquake damaged buildings in the coastal city.'})
 assert informative_source({'value':3.88,'delta':0})

def test_catalog_chooses_previous_meaningful_record_without_removing_population():
 c=Catalog({'adapter':'context_events','dataset':'news','event_field':'date'},namespace='test',observed_at=T)
 c.update([{'id':1,'date':'2026-12-01T10:00:00+00:00','event_type':'x','title':'Tiger escapes Indian zoo'},
           {'id':2,'date':'2026-12-02T10:00:00+00:00','event_type':'x','title':'Here’s the latest.','text':''}],{'x':{'id':5,'event_type':'x'}})
 f=c.describe('5_1_0',T,max_examples=1)
 assert f['examples'][0]['source_ref']=='news:1' and len(f['source_refs'])==2

def test_all_factors_retained_and_share_uses_full_calculation_l1():
 components=[]
 for i in range(15):
  components.append({'subject_ref':str(i),'evidence_ref':'e'+str(i),'contribution':float(30-i),'key':str(i),
   'lineage_status':'verified','features':[{'source_refs':['s'],'code':'x'}],
   'examples':[{'source_ref':'s','available_at':T,'event_at':T,'cells':{'title':'Here’s the latest.','text':''}}]})
 e={'trace_reconciled':True,'observed_l1':1000.,'signal':{'score':1.,'instrument':'EUR/USD','decision_at':T},'components':components}
 subjects=packets(e);wire,_=wire_subjects(compact(subjects))
 assert len(wire['subjects'])==15
 assert wire['subjects'][0]['absolute_contribution_share_pct']==3.
 assert all(not x['sources'] and not x['semantic_available'] for x in wire['subjects'])
 assert not wire['sources']

def test_shared_statistics_are_sent_once_with_subject_specific_citation():
 history={'horizon_hours':1,'n':2,'up':1,'down':1,'flat':0,'mean_pct':0.,'median_pct':0.,'role':'training_observations','entry_definition':'open_at_prepared_extremum_record_time'}
 subjects=[]
 for i in range(15):
  subjects.append({'subject_ref':'s'+str(i),'evidence_ref':'f'+str(i),'alignment':'supports','sources':[],
   'descriptions_ru':['Историческая ассоциация'],'history':[{**history,'subject_ref':'s'+str(i),'evidence_ref':'h'+str(i)}]})
 wire,refs=wire_subjects(subjects)
 assert len(wire['subjects'])==15 and len(wire['history'])==len(wire['statistics'])==1
 sid=wire['subjects'][7]['subject_ref'];hid=wire['subjects'][7]['history'][0]
 draft={'paragraphs':[{'claims':[{'subject_ref':sid,'kind':'basis','evidence_refs':[wire['subjects'][7]['evidence_ref']],'text':'Я учитываю историческую ассоциацию.'},
 {'subject_ref':sid,'kind':'statistics','evidence_refs':[hid],'text':'Через 1 час рост наблюдался в 1 случае, снижение — в 1 случае.'}]}]}
 decoded=decode_draft(draft,refs);claims=validate_draft(decoded,subjects)
 assert claims[1]['evidence_refs']==['h7']
 assert refs[wire['subjects'][0]['subject_ref']+'/'+hid]=='h0'
 assert refs[sid+'/'+hid]=='h7'
