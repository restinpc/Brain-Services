import copy
import io
import json
import urllib.error
import pytest
from brain_explanations.analyst import prepare
from brain_explanations.contracts import EvidenceError
from brain_explanations.openrouter_transport import OpenRouter
from brain_explanations.transport import GenerationFailed,Ollama

T='2026-12-06T12:00:00+00:00'


def evidence():
    components=[]
    for i in range(15):
        h={'subject_ref':str(i),'role':'training_observations','n':4,'up':1,'down':3,'flat':0,
           'mean_pct':-.1,'median_pct':-.2,'horizon_hours':1,'cutoff':T,'latest_outcome_at':T}
        components.append({'kind':'input','key':str(i),'contribution':float(-30+i),
          'features':[{'code':'1_1_0','stage':'native_ml_universe','source_role':'illustrative_source_group_example',
            'examples':[{'source_ref':'s1','available_at':T,'event_at':T,
             'cells':{'title':'An earthquake strikes a coastal city','reviewed_translation_ru':'DO NOT SEND'}}]}],
          'history':[h]})
    return {'signal':{'score':-100.,'instrument':'EUR/USD','decision_at':T},
            'observed_l1':1000.,'trace_reconciled':True,'components':components,'market_context':[]}


def test_factors_balance_roles_statistics_and_no_manual_translations():
    e=evidence();before=copy.deepcopy(e);d=prepare(e)['input']
    assert len(d['factors'])==15
    assert len(d['feature_catalog'])==1 and len(d['sources'])==1
    assert d['sources']['S1']['role']=='illustrative_source_group_example'
    assert 'DO NOT SEND' not in json.dumps(d)
    assert d['calculation_balance']['supporting_absolute_sum']=='550 условных единиц расчёта'
    assert d['calculation_balance']['opposing_absolute_sum']=='450 условных единиц расчёта'
    assert d['factors'][0]['absolute_contribution_share_pct']=='3 %'
    assert len(d['historical_statistics'])==1
    assert d['historical_statistics']['H1']['n']=='4 наблюдений'
    assert len(d['historical_statistics']['H1']['applies_to_factor_ranks'])==15
    assert e==before


def test_future_sources_and_history_are_excluded():
    e=evidence();e['components'][0]['features'][0]['examples'][0]['available_at']='2027-01-01T00:00:00Z'
    e['components'][0]['history'][0]['latest_outcome_at']='2027-01-01T00:00:00Z'
    d=prepare(e)['input'];assert not d['factors'][0]['history_refs']
    f=d['feature_catalog'][d['factors'][0]['features'][0]];assert not f['source_refs']


def test_privacy_reasoning_cost_and_no_secret_in_receipt(monkeypatch):
    monkeypatch.setenv('OPENROUTER_API_KEY','unit-test-not-a-real-key')
    captured=[]
    class Endpoint:
        def open(self,request,timeout):
            captured.append(request)
            return io.BytesIO(json.dumps({'id':'gen-test','model':'configured/model','provider':'test',
              'choices':[{'finish_reason':'stop','message':{'content':'{"comment":"A grounded comment"}'}}],
              'usage':{'cost':0.001,'prompt_tokens':10,'completion_tokens':20}}).encode())
    monkeypatch.setattr('urllib.request.build_opener',lambda *a:Endpoint())
    answer,receipt=OpenRouter(model='configured/model').generate({'version':'unit','system':'s','input':{'facts':[]}})
    body=json.loads(captured[0].data)
    assert body['provider']['zdr'] is True and body['provider']['data_collection']=='deny'
    assert body['provider']['allow_fallbacks'] is False
    assert body['reasoning']['enabled'] is True
    assert body['max_tokens']==6000 and body['model']=='configured/model'
    assert receipt['metrics']['actual_cost_usd']==.001
    assert 'unit-test-not-a-real-key' not in json.dumps(receipt)
    assert answer['comment']=='A grounded comment' and len(captured)==1


def test_http_error_is_one_call_no_privacy_downgrade(monkeypatch):
    monkeypatch.setenv('OPENROUTER_API_KEY','unit-test-key')
    calls=[]
    class Endpoint:
        def open(self,request,timeout):
            calls.append(request)
            raise urllib.error.HTTPError(request.full_url,404,'No compliant provider',{},io.BytesIO(b'No ZDR endpoint'))
    monkeypatch.setattr('urllib.request.build_opener',lambda *a:Endpoint())
    with pytest.raises(GenerationFailed) as err:OpenRouter().generate({'version':'u','system':'s','input':{}})
    assert len(calls)==1 and err.value.receipt['http_status']==404
    assert json.loads(calls[0].data)['provider']['zdr'] is True


def test_cost_cap_prevents_http(monkeypatch):
    monkeypatch.setenv('OPENROUTER_API_KEY','unit-test-key')
    with pytest.raises(EvidenceError,match='cost ceiling'):
        OpenRouter(max_request_usd=.0001).generate({'version':'u','system':'s','input':{}})


def test_local_defaults_remain_unchanged():
    client=Ollama('http://localhost:11434')
    assert client.num_ctx==8192 and client.max_request_bytes==49152
    with pytest.raises(EvidenceError):Ollama('http://localhost:11434',num_ctx=999999)


def test_percent_units_are_not_rescaled_and_evidence_is_unchanged():
    e=evidence();e['components'][0]['history'][0]['mean_pct']=.007926
    e['market_context']=[{'kind':'price','change_pct':{'1':-.045245944,'6':-.1669295,'24':.08136094},'price_close':1.08248}]
    e['signal_statistics']={'Precision':.488415,'CW':.4020949}
    before=copy.deepcopy(e);d=prepare(e)['input']
    assert d['historical_statistics']['H1']['mean_pct']=='0,007926 %'
    assert d['market_context'][0]['change_pct']['24 часов']=='0,08136094 %'
    assert d['market_context'][0]['price_close']=='1,08248 USD за 1 EUR'
    assert d['signal_statistics']['Precision'].startswith('48,8415 %')
    assert e==before


def test_declared_rate_units_hidden_source_fields_and_news_points():
    e=evidence();row=e['components'][0]['features'][0]['examples'][0]
    row['description_ru']='Эффективная ставка, % годовых'
    row['cells']={'value':3.88,'previous_value':3.88,'delta':0.,'quality_score':.7,'title':'Rate unchanged'}
    row['hidden_fields']=['quality_score']
    for component in e['components']:
        component['features'][0]['examples']=[copy.deepcopy(row)]
    e['market_context']=[{'kind':'brain_llm_news','available_at':T,'published_at':T,
        'ratings':{'model':{'eur':-6,'usd':8}},'assessment':{'edges':{'model':-14},'mean_edge':-14}}]
    before=copy.deepcopy(e);d=prepare(e)['input']
    assert d['sources']['S1']['cells']['value']=='3,88 % годовых'
    assert d['sources']['S1']['cells']['delta']=='0,0 процентных пунктов'
    assert 'quality_score' not in d['sources']['S1']['cells']
    assert d['additional_news'][0]['ratings']['model']['eur']=='-6 баллов'
    assert d['additional_news'][0]['assessment']['edges']['model']=='-14 баллов'
    assert e==before


@pytest.mark.parametrize('proxy', ['', 'http://10.10.11.1:3128'])
def test_explicit_openrouter_proxy_preserves_request_and_privacy(monkeypatch,proxy):
    monkeypatch.setenv('OPENROUTER_API_KEY','unit-test-key')
    monkeypatch.setenv('OPENROUTER_HTTPS_PROXY',proxy)
    monkeypatch.setenv('HTTPS_PROXY','http://unrelated.invalid:9999')
    handlers=[];requests=[]
    class Endpoint:
        def open(self,request,timeout):
            requests.append(request)
            return io.BytesIO(json.dumps({'choices':[{'finish_reason':'stop','message':{'content':'{"comment":"A grounded comment"}'}}]}).encode())
    def opener(*args):
        handlers.extend(args);return Endpoint()
    monkeypatch.setattr('urllib.request.build_opener',opener)
    answer,receipt=OpenRouter().generate({'version':'unit','system':'s','input':{}})
    assert handlers[0].proxies==({'https':proxy} if proxy else {})
    body=json.loads(requests[0].data)
    assert body['provider']['zdr'] is True and body['provider']['data_collection']=='deny'
    assert len(requests)==1 and 'unrelated.invalid' not in json.dumps(receipt)
    assert proxy not in json.dumps(receipt) if proxy else True


def test_invalid_proxy_does_not_send_or_expose_credentials(monkeypatch):
    monkeypatch.setenv('OPENROUTER_API_KEY','unit-test-key')
    monkeypatch.setenv('OPENROUTER_HTTPS_PROXY','http://secret:password@example.invalid:3128')
    monkeypatch.setattr('urllib.request.build_opener',lambda *a:pytest.fail('must not send'))
    with pytest.raises(EvidenceError,match='invalid OpenRouter proxy origin'):
        OpenRouter().generate({'version':'unit','system':'s','input':{}})
