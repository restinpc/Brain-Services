"""Isolated HTTP fixture: actual Model102, Framework endpoint/coordinator, MySQL cache.

No build_app/startup, production configuration, poller, training activation or trace
transport is run. Children execute only the unchanged Framework proxy endpoint.
"""
import argparse
import ast
import asyncio
import concurrent.futures
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys
import time
from types import SimpleNamespace

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'shared'),str(ROOT/'102')]
import requests
from fastapi import FastAPI,Query
from common import ok_response,err_response
from test_init_cache_client import actual,TREE


def load_model(directory):
    import numpy as np
    spec=importlib.util.spec_from_file_location('incident_actual_model102',ROOT/'102/model.py')
    model=importlib.util.module_from_spec(spec);spec.loader.exec_module(model)
    # Only the checkpoint location changes. All model/EML parameters stay exact.
    model.SETTINGS['state_cache_directory']=str(directory/'checkpoints')
    n=1080;start=datetime(2026,12,6)-timedelta(hours=n-1)
    dates=[start+timedelta(hours=i) for i in range(n)]
    rng=np.random.default_rng(42);opens=np.ones(n)*1.12;closes=opens*(1+rng.normal(0,.0001,n))
    dataset=[dict(id=i,event_id=i%9,currency_code='EUR',importance='high',forecast_value=1.,previous_value=1.,old_previous_value=1.,actual_value=1.+(i%3)*.03,event_time=dates[i],date=dates[i])for i in range(0,n,3)]
    features=model.FeatureIndex(dataset)
    codes=set().union(*(features.features(int(d.timestamp()),3600)for d in dates))
    index=dict(full_dataset=dataset,ctx_index={(code,):{} for code in codes},is_daily=False,rates_table='brain_rates_eur_usd',np_rates=dict(dates_ns=np.array([int(d.timestamp())for d in dates],np.int64),open=opens,close=closes))
    keys=[dict(pair=1,day=0,date=dates[i].isoformat(' '),type=0,var=v,param=p) for i,v,p in [(480,0,'0'),(528,0,'1'),(576,1,'2'),(1079,0,'0')]]
    return model,dataset,index,keys


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('role',choices=['reference','owner','proxy'])
    p.add_argument('--directory',type=Path,required=True)
    p.add_argument('--port',type=int,default=18965)
    p.add_argument('--bind',default='127.0.0.1')
    p.add_argument('--upstream')
    p.add_argument('--socket')
    p.add_argument('--datadir')
    p.add_argument('--table',default='incident_values102')
    a=p.parse_args();a.directory.mkdir(parents=True,exist_ok=True)
    os.environ['TZ']='UTC';time.tzset()
    if a.role=='reference':
        model,dataset,index,keys=load_model(a.directory)
        expected=[model.model([],dataset,datetime.fromisoformat(k['date']),type=k['type'],var=k['var'],param=k['param'],dataset_index=index) for k in keys]
        assert all(expected),'Every control output must be nonempty'
        fixture=dict(keys=keys,expected=expected,urls={f'B{i}':f'http://192.168.188.{20+i}:{a.port}'for i in range(1,5)})
        (a.directory/'fixture.json').write_text(json.dumps(fixture,sort_keys=True),encoding='utf-8')
        print(json.dumps(dict(status='PASS',reference_keys=len(keys),payload_sizes=[len(x)for x in expected])),flush=True)
        return

    metrics=dict(model_calls=0,eml_fits=0,cache_writes=0,errors=[])
    scope=actual(['_env_int','_retry_service_admission','_proxy_values_to_brain1'],asyncio=asyncio,_time=time,os=os,_requests=requests)
    coordinator_node=next(n for n in TREE.body if isinstance(n,ast.ClassDef)and n.name=='_RuntimeCoordinator')
    scope['_cf']=concurrent.futures
    exec(compile(ast.Module(body=[coordinator_node],type_ignores=[]),'actual-coordinator','exec'),scope)
    coordinator=scope['_RuntimeCoordinator'](102,model_limit=1)
    state=SimpleNamespace(TYPES_RANGE=[0],VAR_RANGE=[0,1],compute_worker=a.role=='owner',init_cache_client=a.role=='proxy',cache_upstream_url=a.upstream,NODE_NAME='isolated-'+a.role,runtime_coordinator=coordinator,dynamic_cache_stale=False,service_url='http://localhost:8965')
    scope.update(s=state,Query=Query,ok_response=ok_response,err_response=err_response,
                 _parse_date=datetime.fromisoformat,_cache_cutoff_dt=lambda:datetime.now()-timedelta(days=14),
                 _build_narrative=lambda *args:'isolated Model102 fixture',
                 send_error_trace=lambda exc,**kwargs:metrics['errors'].append(str(exc)))
    selected=actual(['_run_model_offloop','_run_live_singleflight'],**scope)
    scope.update(selected)
    engine=None
    if a.role=='owner':
        if not a.socket or not a.datadir or not a.socket.startswith('/tmp/')or not a.datadir.startswith('/tmp/'):
            raise RuntimeError('Explicit isolated socket/datadir required')
        import cache_helper as ch
        import re
        if not re.fullmatch(r'incident_values102(?:_[a-z0-9]+)?',a.table):raise ValueError('Isolated fixture table required')
        from sqlalchemy import event,text
        from sqlalchemy.ext.asyncio import create_async_engine
        from sqlalchemy.engine import URL
        engine=create_async_engine(URL.create('mysql+aiomysql',username='root',database='v71_local',query={'unix_socket':a.socket}))
        model,dataset,index,keys=load_model(a.directory)
        original_train=model.train
        def count_train(*args,**kwargs):metrics['eml_fits']+=1;return original_train(*args,**kwargs)
        model.train=count_train
        @event.listens_for(engine.sync_engine,'after_cursor_execute')
        def count_write(conn,cursor,statement,parameters,context,executemany):
            if statement.lstrip().startswith('INSERT'):metrics['cache_writes']+=1
        async def call_model(pair,day,date,calc_type,calc_var,param):
            if pair!=1 or day!=0:raise ValueError('fixture supports EURUSD H1 only')
            def compute():
                metrics['model_calls']+=1
                return model.model([],dataset,datetime.fromisoformat(date),type=calc_type,var=calc_var,param=param,dataset_index=index)
            return await scope['_run_model_offloop'](compute)
        async def cached_snapshot(pair,day,date,calc_type,calc_var,param):
            return await ch.cached_values(engine,state.service_url,pair,day,date,
                dict(type=calc_type,var=calc_var,param=param,__dataset_snapshot='incident-fixture-source-v1'),
                lambda:call_model(pair,day,date,calc_type,calc_var,param),table_name=a.table)
        scope.update(_call_model=call_model,_cached_snapshot_values=cached_snapshot)
        async def startup():
            async with engine.connect() as conn:
                r=(await conn.execute(text('SELECT @@datadir d,@@socket s,@@port p,@@skip_networking n,@@version v'))).mappings().one()
                assert r['d']==a.datadir and r['s']==a.socket and r['p']==0 and r['n']==1 and r['v'].startswith('8.4.')
            await ch.ensure_cache_table(engine,a.table)
            async with engine.connect() as conn:assert(await conn.execute(text('SELECT COUNT(*) FROM '+a.table))).scalar()==0,'Cold fixture must start empty'
    else:
        async def startup():
            if not a.upstream:raise ValueError('Proxy requires explicit fixture owner URL')
    endpoint=actual(['ep_values'],**scope)['ep_values']
    @asynccontextmanager
    async def lifespan(app):
        await startup()
        try:yield
        finally:
            coordinator.shutdown()
            if engine is not None:await engine.dispose()
    app=FastAPI(lifespan=lifespan)
    app.add_api_route('/values',endpoint,methods=['GET'])
    @app.get('/fixture_status')
    async def status():
        import resource
        return dict(role=a.role,metrics=metrics,runtime=coordinator.snapshot(),peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,source_sha256=hashlib.sha256((ROOT/'shared/brain_framework.py').read_bytes()).hexdigest())
    import uvicorn
    uvicorn.run(app,host=a.bind,port=a.port,log_level='warning')

if __name__=='__main__':main()
