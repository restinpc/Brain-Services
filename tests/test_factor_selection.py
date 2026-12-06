import random
from brain_explanations.contracts import Config,select_components
from brain_explanations.editorial import compact
from brain_explanations.contracts import EvidenceError
import pytest


def reference(rows,score):
    ranked=sorted(enumerate(rows),key=lambda p:(-abs(p[1]['contribution']),p[0]))
    ranked=[p for p in ranked if p[1]['contribution']!=0]
    main=ranked[:10];seen={i for i,_ in main}
    return [x['key'] for _,x in main]+[x['key'] for i,x in ranked if i not in seen and x['contribution']*score>0][:5]


@pytest.mark.parametrize('score',[1.,-1.,0.])
def test_streaming_policy_matches_reference_for_thousands_of_terms(score):
    rng=random.Random(2431)
    rows=[{'key':str(i),'contribution':float(rng.randrange(-1000,1001))} for i in range(5000)]
    out=select_components(rows,score)
    assert [x['key'] for x in out]==reference(rows,score)
    assert len({x['key'] for x in out})==len(out)
    assert [x['selection_group'] for x in out[:10]]==['absolute_top10']*10
    assert all(x['contribution']*score>0 for x in out[10:])


def test_all_first_ten_aligned_still_adds_five_more():
    rows=[{'key':str(i),'contribution':float(100-i)} for i in range(30)]
    out=select_components(rows,1.,6)
    assert len(out)==15 and [x['key'] for x in out]==[str(i) for i in range(15)]
    assert Config.parse({'explanations':{'max_factors':6}}).max_factors==15


def test_first_ten_opposed_adds_five_aligned_without_replacing_top_ten():
    rows=[{'key':str(i),'contribution':-100. if i<10 else 1.} for i in range(30)]
    out=select_components(rows,1.)
    assert len(out)==15 and all(x['contribution']<0 for x in out[:10])
    assert all(x['contribution']>0 for x in out[10:])


def test_compaction_fails_closed_instead_of_dropping_selected_subjects():
    subjects=[{'subject_ref':str(i),'evidence_ref':str(i),'alignment':'supports','sources':[],
        'history':[],'description':'x'*1000} for i in range(15)]
    with pytest.raises(EvidenceError):compact(subjects,max_bytes=2000)
    assert len(subjects)==15


def test_wire_banks_preserve_fifteen_subjects_and_decode_only_bound_facts():
    from brain_explanations.editorial import wire_subjects,decode_draft,validate_draft
    subjects=[{'subject_ref':'subject'+str(i),'evidence_ref':'evidence'+str(i),'alignment':'supports',
        'sources':[{'source_ref':'one-source','event_at':'2026-01-01T00:00:00+00:00',
                    'content':{'value':3.2},'description_ru':'Показатель составил 3,2'}],
        'descriptions_ru':['Изменение показателя'],'history':[]} for i in range(15)]
    wire,refs=wire_subjects(subjects)
    assert len(wire['subjects'])==15 and len(wire['sources'])==1 and len(wire['labels'])==1
    first=wire['subjects'][0]
    draft={'paragraphs':[{'claims':[{'subject_ref':first['subject_ref'],'kind':'basis',
        'evidence_refs':[first['evidence_ref']],'text':'В расчёте я учитываю изменение показателя.'}]}]}
    decoded=decode_draft(draft,refs);claims=validate_draft(decoded,subjects)
    assert claims[0]['subject_ref']=='subject0' and claims[0]['evidence_refs']==['evidence0']
    draft['paragraphs'][0]['claims'][0]['evidence_refs']=['unbound']
    with pytest.raises(EvidenceError):validate_draft(decode_draft(draft,refs),subjects)
