"""Temporary synthetic-data actor; never import a model or production config.

Exercises actual candidate coordinator, HTTP proxy, request budget and cache
control flow. Cache I/O is explicitly in-memory, not a MySQL performance proof.
Only the upstream actor binds a supplied private address; its unguessable path
comes from a mode-0600 fixture file. Children bind loopback. Auto-exits in 15min.
"""
import argparse
import ast
import asyncio
import concurrent.futures
from contextlib import asynccontextmanager
import json
import os
from pathlib import Path
import sys
import threading
import time
from types import SimpleNamespace

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'shared'))
import cache_helper
import request_runtime
from fastapi import FastAPI,Request
from fastapi.responses import JSONResponse
import uvicorn


def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--role',choices=['owner','child'],required=True)
    ap.add_argument('--host',default='127.0.0.1')
    ap.add_argument('--port',type=int,required=True)
    ap.add_argument('--token-file',required=True)
    ap.add_argument('--upstream',default='')
    args=ap.parse_args()
    path=Path(args.token_file)
    if path.stat().st_mode & 0o077:raise RuntimeError('PRIVATE_FIXTURE_FILE_REQUIRED')
    token=path.read_text().strip()
    if len(token)<40:raise RuntimeError('PRIVATE_FIXTURE_ID_REQUIRED')
    if args.role=='child' and args.host!='127.0.0.1':raise RuntimeError('CHILD_LOOPBACK_REQUIRED')
    if args.role=='owner' and args.host not in ['127.0.0.1','192.168.188.21']:raise RuntimeError('ISOLATED_PRIVATE_BIND_REQUIRED')
    os.environ.update(CACHE_UPSTREAM_CONCURRENCY='2',MODEL_COMPUTE_QUEUE='2',VALUES_REQUEST_TIMEOUT='2')
    tree=ast.parse((ROOT/'shared/brain_framework.py').read_text(encoding='utf-8-sig'))
    names={'_RuntimeCoordinator','_env_int','_proxy_values_to_brain1'}
    ns=dict(asyncio=asyncio,_cf=concurrent.futures,os=os,_time=time,_State=object)
    exec(compile(ast.Module(body=[n for n in tree.body if getattr(n,'name',None)in names],type_ignores=[]),'actual candidate framework','exec'),ns)
    coordinator=ns['_RuntimeCoordinator'](980080,model_limit=2)
    state=SimpleNamespace(cache_upstream_url=args.upstream+'/'+token,runtime_coordinator=coordinator,CACHE_UPSTREAM_TIMEOUT=2)
    cache={};metrics=dict(reads=0,hits=0,misses=0,writes=0,computations=0,compute_seconds=0.,errors=0,peaks={},max_loop_lag_seconds=0.)
    mode={'value':'normal'}
    async def get(engine,url,pair,day,date,ph,**kw):
        metrics['reads']+=1
        key=(pair,day,date,ph)
        value=cache.get(key)
        metrics['hits' if value is not None else 'misses']+=1
        return value
    async def put(engine,url,pair,day,date,params,ph,result,**kw):
        metrics['writes']+=1;cache.setdefault((pair,day,date,ph),result)
    cache_helper._cache_get=get;cache_helper._cache_set=put
    def compute():
        started=time.monotonic();metrics['computations']+=1
        try:
            while time.monotonic()-started<.06:request_runtime.check_deadline()
            return {'synthetic_fp64':1.1583e39}
        finally:metrics['compute_seconds']+=time.monotonic()-started
    def record(error):metrics['errors']+=1
    server=None
    @asynccontextmanager
    async def lifespan(app):
        async def sample():
            last=time.monotonic()
            while True:
                await asyncio.sleep(.01)
                now=time.monotonic();metrics['max_loop_lag_seconds']=max(metrics['max_loop_lag_seconds'],now-last-.01);last=now
                snapshot=coordinator.snapshot()
                snapshot.update(cache_keys=cache_helper.singleflight_status()['keys'],threads=len(threading.enumerate()))
                for key in ['model_active','model_waiting','proxy_active','proxy_waiting','cache_keys','threads']:
                    metrics['peaks'][key]=max(metrics['peaks'].get(key,0),snapshot[key])
        async def expire():
            await asyncio.sleep(900);server.should_exit=True
        timer=asyncio.create_task(expire())
        sampler=asyncio.create_task(sample())
        try:yield
        finally:
            timer.cancel();sampler.cancel();await asyncio.gather(timer,sampler,return_exceptions=True);coordinator.shutdown()
    app=FastAPI(lifespan=lifespan,docs_url=None,redoc_url=None,openapi_url=None)
    prefix='/'+token if args.role=='owner' else ''
    @app.get(prefix+'/values')
    @request_runtime.request_budget(record)
    async def values(request:Request,pair:int=1,day:int=0,date:str='2026-01-01 00:00:00',type:int=0,var:int=0,param:str=''):
        if args.role=='owner' and mode['value']=='unavailable':return JSONResponse({'status':'error','error':'SYNTHETIC_UNAVAILABLE'},503)
        if args.role=='owner' and mode['value']=='stall':await asyncio.sleep(10)
        async def calc():return await coordinator.run_model(compute)
        async def proxy():return await ns['_proxy_values_to_brain1'](state,pair=pair,day=day,date=date,calc_type=type,calc_var=var,param=param)
        try:
            return await cache_helper.cached_values(engine_vlad=state,service_url='synthetic',pair=pair,day=day,date=date,
                extra_params={'type':type,'var':var,'param':param},compute_fn=calc,compute_on_miss=args.role=='owner',miss_fn=proxy)
        except Exception as error:
            # Match ep_values' JSON error boundary, retaining the actual code.
            record(error)
            from common import err_response
            return err_response(str(error)or type(error).__name__)
    @app.get('/'+token+'/metrics')
    async def status():
        return dict(role=args.role,pid=os.getpid(),coordinator=coordinator.snapshot(),cache=metrics,
                    cache_flights=cache_helper.singleflight_status(),threads=[t.name for t in threading.enumerate()],
                    tasks=len(asyncio.all_tasks()),cache_io='synthetic memory only',production_writes=0)
    @app.post('/'+token+'/control/{value}')
    async def control(value:str):
        if value not in ['normal','stall','unavailable']:return JSONResponse({},400)
        mode['value']=value;return {'mode':value}
    server=uvicorn.Server(uvicorn.Config(app,host=args.host,port=args.port,access_log=False,log_level='critical'))
    server.run()

if __name__=='__main__':main()
