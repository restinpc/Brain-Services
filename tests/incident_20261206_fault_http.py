"""Synthetic faults over real HTTP; cache COMMIT runs on isolated MySQL only."""
import argparse,asyncio,json,os,sys,time
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'shared'))
import requests
from fastapi import FastAPI
from sqlalchemy import event,text
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import create_async_engine
import cache_helper as ch
from common import ok_response,err_response
from test_init_cache_client import actual

def main():
 p=argparse.ArgumentParser();p.add_argument('--socket',required=True);p.add_argument('--datadir',required=True);p.add_argument('--port',type=int,default=19065);a=p.parse_args()
 assert a.socket.startswith('/tmp/')and a.datadir.startswith('/tmp/')
 engine=create_async_engine(URL.create('mysql+aiomysql',username='root',database='v71_local',query={'unix_socket':a.socket}))
 stats=dict(read=0,connect=0,busy=0,commits=0);armed=False
 @event.listens_for(engine.sync_engine,'commit')
 def fail_commit(conn):
  if armed:stats['commits']+=1;raise RuntimeError('injected COMMIT failure')
 @asynccontextmanager
 async def lifespan(app):
  nonlocal armed
  async with engine.connect()as c:
   x=(await c.execute(text('SELECT @@datadir d,@@socket s,@@port p,@@skip_networking n,@@version v'))).mappings().one()
   assert x['d']==a.datadir and x['s']==a.socket and x['p']==0 and x['n']==1 and x['v'].startswith('8.4.')
  await ch.ensure_cache_table(engine,'incident_fault_cache102');armed=True
  try:yield
  finally:armed=False;await engine.dispose()
 app=FastAPI(lifespan=lifespan)
 class Coordinator:
  async def run_proxy(self,fn):return await asyncio.to_thread(fn)
 def endpoint(kind):
  def get(*args,**kwargs):
   stats[kind]+=1
   if kind=='read':raise requests.exceptions.ReadTimeout('synthetic read fault')
   if kind=='connect':raise requests.exceptions.ConnectTimeout('synthetic connect fault')
   return SimpleNamespace(raise_for_status=lambda:None,json=lambda:dict(status='error',error='SERVICE_BUSY model=102'))
  scope=actual(['_retry_service_admission','_proxy_values_to_brain1'],asyncio=asyncio,_time=time,
   os=SimpleNamespace(getenv=lambda key,default=None:'1'if key=='CACHE_UPSTREAM_TIMEOUT'else default),
   _requests=SimpleNamespace(get=get,exceptions=requests.exceptions))
  async def values():
   try:
    result=await scope['_proxy_values_to_brain1'](SimpleNamespace(cache_upstream_url='http://isolated-owner',runtime_coordinator=Coordinator()),pair=1,day=0,date='2026-01-01 00:00:00',calc_type=0,calc_var=0,param='0')
    return ok_response(result)
   except RuntimeError as e:return err_response(str(e))
  return values
 for kind in ('read','connect','busy'):app.add_api_route('/'+kind+'/values',endpoint(kind),methods=['GET'])
 @app.get('/commit/values')
 async def commit():
  try:return await ch.cached_values(engine,'fixture',1,0,'2026-01-01 00:00:00',{},lambda:{'a':.5},table_name='incident_fault_cache102')
  except RuntimeError as e:return err_response(str(e))
 @app.get('/fixture_status')
 async def status():
  async with engine.connect()as c:rows=(await c.execute(text('SELECT COUNT(*) FROM incident_fault_cache102'))).scalar()
  return dict(stats=stats,rows=rows)
 import uvicorn
 uvicorn.run(app,host='127.0.0.1',port=a.port,log_level='warning')

if __name__=='__main__':main()
