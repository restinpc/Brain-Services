"""Published-result identity and source preparation independent of model gates."""
import asyncio
from contextlib import asynccontextmanager
from datetime import datetime,timezone,timedelta
from unittest.mock import patch
from types import SimpleNamespace
import pytest
from brain_explanations.contracts import signal_key,Config,EvidenceError
from brain_explanations.published import source_basis
from brain_explanations.news import select,MODELS


def test_exactly_one_identity_per_published_result_not_per_configuration():
    a={'published_history_id':100}
    assert signal_key(a)==signal_key({**a,'model':58,'score':-123})
    assert signal_key(a)!=signal_key({'published_history_id':101})
    with pytest.raises(EvidenceError):signal_key({'published_history_id':True})


def test_published_delivery_is_explicit_and_backward_compatible():
    assert Config.parse({'explanations':{'delivery':'published'}}).delivery=='published'
    assert Config.parse({}).delivery=='runtime'
    with pytest.raises(EvidenceError):Config.parse({'explanations':{'delivery':'bad'}})


def test_semantics_only_read_selected_dataset_groups_without_a_live_catalog():
    t=datetime.now(timezone.utc)-timedelta(minutes=1)
    class Result:
        def __init__(self,rows):self.rows=rows
        def mappings(self):return self
        def all(self):return self.rows
        def scalars(self):return self
        def __iter__(self):return iter(self.rows)
    calls=[]
    class Conn:
        async def execute(self,query,params):
            sql=str(query);calls.append(sql)
            if 'information_schema' in sql:return Result(['id','date','event_type','updated_at'])
            if 'FROM `events_indexes`' in sql:return Result([{'id':12,'event_type':'rates','description_ru':'Изменения ставок'}])
            return Result([{'id':9,'date':t-timedelta(days=2),'event_type':'rates','updated_at':t-timedelta(days=1),'title':'Central bank lowers interest rate'}])
    class Engine:
        @asynccontextmanager
        async def connect(self):yield Conn()
    class Store:
        async def latest(self,kind):return None,None
    raw={'signal':{'model':99,'day':0,'score':1.,'instrument':'EUR/USD','decision_at':t.isoformat(),'bar_date':t.replace(tzinfo=None).isoformat(sep=' ',timespec='seconds')},
         'components':[{'kind':'input','key':'a','contribution':1.,'features':{'a':'12_1_0'},'lineage_status':'verified'}]}
    config={'explanations':{'source':{'adapter':'context_events','dataset':'events','timezone':'UTC','context_field':'event_type','event_field':'date'}}}
    result=asyncio.run(source_basis(raw,config,{'vlad':Engine()},Store()))
    f=result['components'][0]['features'][0]
    assert f['description_ru']=='Изменения ставок'
    assert f['examples'][0]['cells']['title']=='Central bank lowers interest rate'
    assert f['source_role']=='illustrative_dataset_link_not_proven_training_observation'
    assert not result['components'][0]['history']
    assert any('LIMIT 3' in s for s in calls)
    assert not any('GROUP BY' in s for s in calls)


def test_direct_cli_entrypoint_does_not_shadow_stdlib_queue():
    import os,subprocess,sys,tempfile
    from pathlib import Path
    script=Path(__file__).resolve().parents[1]/'shared/brain_explanations/published.py'
    with tempfile.TemporaryDirectory() as folder:
        command="import runpy;runpy.run_path("+repr(str(script))+",run_name='entrypoint_import_test')"
        result=subprocess.run([sys.executable,'-c',command],cwd=folder,capture_output=True,text=True)
    assert result.returncode==0,result.stderr
