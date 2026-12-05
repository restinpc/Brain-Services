"""Opt-in Init contract; uses the service's existing values/cache implementation.

No model training, clearing, service restarts or source dataset mutation.
Uses the existing values-cache; Init creates no shared manifest tables.
The root AdminShell worker authorizes a run through a private local request file.
"""
import asyncio,datetime,decimal,hashlib,json,os,pathlib,re,fcntl,time
from fastapi import HTTPException,Request

ROOT=pathlib.Path('/var/lib/brain-service-init')
INIT_CONTRACT=2
def compute_read_timeout(config):
 """Finite per-service read budget; other HTTP and existing service defaults stay intact."""
 value=config.get('init',{}).get('compute_read_timeout_seconds',300)
 if type(value) not in (int,float) or not 1<=value<=3600:
  raise ValueError('INIT_CONFIG: compute_read_timeout_seconds must be between 1 and 3600')
 return float(value)

def canonical(value):
 def encode(v):
  if isinstance(v,(datetime.datetime,datetime.date,datetime.time)):return v.isoformat()
  if isinstance(v,decimal.Decimal):return str(v)
  if isinstance(v,bytes):return {'hex':v.hex()}
  if isinstance(v,set):return sorted(v)
  if hasattr(v,'item'):return v.item()
  raise TypeError(type(v).__name__)
 return json.dumps(value,default=encode,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False)
def digest(value):return hashlib.sha256(canonical(value).encode()).hexdigest()

def cache_end(cfg, live_cutoff, fresh_lag_days):
 """Freeze this Init's eligible calendar range; subsequent new days are separate work."""
 end=min(datetime.datetime.fromisoformat(cfg['date_to']),live_cutoff)
 if cfg.get('requested_at'):
  requested=datetime.datetime.fromisoformat(cfg['requested_at'])
  day=(requested-datetime.timedelta(days=fresh_lag_days)).date()
  end=min(end,datetime.datetime.combine(day,datetime.time.max))
 return end

async def read_canonical_cache(task,central,local=None):
 """Read B1's exact cache locator. The legacy local argument never writes."""
 from cache_helper import _cache_get,cache_hash
 loc=task['_init_locator'];params=loc['params'];table=loc['table'];url=loc['service_url']
 if not re.fullmatch('[A-Za-z0-9_]{1,64}',table) or cache_hash(params)!=loc['params_hash']:
  raise RuntimeError('INIT_CACHE_LOCATOR_INVALID')
 date=datetime.datetime.fromisoformat(task['date'])
 args=(url,task['pair'],task['day'],date,loc['params_hash'])
 return await _cache_get(central,*args,table)

def unique_cache_plan(p):
 """Keep the frozen manifest, but execute identical cache requests only once."""
 indices={};tasks=[];locators=[]
 for index,task in enumerate(p['tasks']):
  key=canonical(task)
  if key in indices:
   if 'cache_locators' in p and p['cache_locators'][index]!=locators[indices[key]]:
    raise RuntimeError('INIT_DUPLICATE_CACHE_LOCATOR_CONFLICT')
   continue
  indices[key]=len(tasks);tasks.append(task)
  if 'cache_locators' in p:locators.append(p['cache_locators'][index])
 out=dict(p,tasks=tasks)
 if 'cache_locators' in p:out['cache_locators']=locators
 return out


def atomic(path,value):
 tmp=path.with_name(path.name+'.'+str(os.getpid())+'.tmp')
 try:
  fd=os.open(tmp,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
  with os.fdopen(fd,'w') as f:f.write(canonical(value));f.flush();os.fsync(f.fileno())
  os.replace(tmp,path)
  fd=os.open(path.parent,os.O_RDONLY);os.fsync(fd);os.close(fd)
 finally:
  if tmp.exists():tmp.unlink()
def authorize(service_id,run,request):
 if not re.fullmatch('[a-f0-9]{32}',run):raise HTTPException(400,'Invalid Init run')
 p=ROOT/str(service_id)/run/'request.json'
 try:
  for d in [ROOT,ROOT/str(service_id),p.parent]:
   st=d.lstat()
   if d.is_symlink() or st.st_uid!=0 or st.st_mode&0o077:raise ValueError('Unsafe Init directory')
  st=p.lstat()
  if p.is_symlink() or st.st_uid!=0 or st.st_mode&0o077:raise ValueError('Unsafe Init authorization')
  cfg=json.loads(p.read_text())
  import hmac
  if not hmac.compare_digest(str(cfg['token']),request.headers.get('x-brain-init-token','')):raise ValueError('Init token rejected')
  if cfg['actor']!=999 or cfg['model']!=service_id or cfg['run']!=run:raise ValueError('Init identity rejected')
  return p.parent,cfg
 except (OSError,ValueError,KeyError):raise HTTPException(403,'Root-authorized user999 Init required')

def resume_empty_checkpoint(path,state,expected,*,isolated_namespace=False,owned_lock=False):
 """An explicitly resumed failed run may retry changed inputs before verification.

 Preserve the previous checkpoint and published cache rows as immutable receipts.
 A new input identity reuses only rows in the current values-cache namespace.
 Failed verification may restart only under the exclusive lock and an isolated
 namespace. An orphaned running attempt can resume only under that same lock;
 completed work and changed plans retain their protection.
 """
 if not state or all(state.get(k)==expected[k] for k in ('identity','plan_hash')):return state
 # A held exclusive cache lock proves the previous verifier cannot still run.
 # Recheck completed reads against the new isolated namespace; never clear data.
 reverify=owned_lock and isolated_namespace and type(state.get('done')) is int and state['done']>=0
 orphaned=reverify and state.get('state') in ('running','waiting')
 if (state.get('state') not in ('error','interrupted') and not orphaned) or (state.get('done')!=0 and not reverify) or state.get('plan_hash')!=expected['plan_hash'] or (state.get('publication_done',0)!=0 and not isolated_namespace):
  raise RuntimeError('INIT_CHECKPOINT_IDENTITY_CONFLICT')
 receipt=path.with_name(path.name+'.failed-'+digest(state)+'.json')
 if receipt.exists():
  if digest(json.loads(receipt.read_text()))!=digest(state):raise RuntimeError('INIT_CHECKPOINT_RECEIPT_CONFLICT')
 else:atomic(receipt,state)
 return {}

def install(app,service_id,plan,compute,cache_read,peers=None,prepare_cache=None):
 """plan(cfg) -> {identity,tasks}; tasks contain exact existing /values kwargs.

 identity must prove loaded dataset completeness and include all semantic inputs.
 B1 owns the complete plan, computation, persistence and integrity verification.
 """
 app.state.init_contract=INIT_CONTRACT
 tasks=set()
 async def run_plan(cfg,*,check_only=False):
  if cfg['node_index']!=0:raise RuntimeError('INIT_B1_ONLY')
  return await plan(dict(cfg,_init_check_only=True) if check_only else cfg)
 async def read_task(p,index):
  task=p['tasks'][index]
  if 'cache_locators' in p:task=dict(task,_init_locator=p['cache_locators'][index])
  return await cache_read(task)
 @app.get('/brain_init/manifest')
 async def manifest(run:str,request:Request):
  directory,cfg=authorize(service_id,run,request)
  p=await run_plan(cfg)
  identity=await asyncio.to_thread(digest,p['identity']);task_hash=await asyncio.to_thread(digest,p['tasks'])
  return {'status':'ok','contract':INIT_CONTRACT,'service_id':service_id,'identity':identity,'plan_hash':task_hash,'total':len(p['tasks']),'dataset':p['summary']}

 @app.get('/brain_init/dependency')
 async def dependency(run:str,parent:int,request:Request):
  directory,cfg=authorize(parent,run,request)
  if service_id not in cfg.get('children',[]):raise HTTPException(403,'Not an authorized Init dependency')
  p=await run_plan(cfg)
  return {'status':'ok','service_id':service_id,'identity':(await asyncio.to_thread(digest,p['identity'])),'dataset':p['summary']}

 async def fill(directory,cfg,expected,lock,p):
  path=directory/'cache.json';state=json.loads(path.read_text()) if path.exists() else {}
  try:
   selected=p['tasks']
   state=resume_empty_checkpoint(path,state,expected,isolated_namespace=bool(p.get('cache_namespace')),owned_lock=True)
   if prepare_cache is not None:
    # The filler owns keys, prefetch, transactions and progress. This file only
    # persists its actual status for the existing Init transport/checkpoint.
    state=dict(identity=expected['identity'],plan_hash=expected['plan_hash'])
    async def report(current):
     state.update(current,cache_role='writer-brain1',updated_at=time.time())
     atomic(path,state)
    await prepare_cache(cfg,p,report)
    if state.get('state')!='done' or state.get('errors',0) or state.get('done',0)+state.get('skipped',0)!=state.get('total'):
     raise RuntimeError('INIT_CACHE_FILL_INCOMPLETE: '+str(state.get('error',state.get('state'))))
   else:
    done=int(state.get('done',0)) if state.get('total')==len(selected) else 0
    assert 0<=done<=len(selected)
    state.update(state='running',identity=expected['identity'],plan_hash=expected['plan_hash'],total=len(selected),done=done,error=None,updated_at=time.time())
    atomic(path,state)
   if prepare_cache is None and cfg['node_index']==0:
    # Composite services use their existing values/cache implementation, on B1 only.
    execution=unique_cache_plan(p)
    for index,task in enumerate(execution['tasks']):
     stored=await read_task(execution,index)
     if stored is not None:
      digest(stored)
      state.update(cache_role='writer-brain1',done=index+1,total=len(execution['tasks']),updated_at=time.time());atomic(path,state)
      continue
     response=await compute(task)
     if not isinstance(response,dict) or response.get('status')!='ok':raise RuntimeError('INIT_VALUES_FAILED: '+str(response.get('error','invalid response'))[:200])
     stored=await read_task(execution,index)
     if stored is None or digest(stored)!=digest(response.get('payLoad')):raise RuntimeError('INIT_CACHE_READBACK_MISMATCH')
     state.update(cache_role='writer-brain1',done=index+1,total=len(execution['tasks']),updated_at=time.time());atomic(path,state)
    # Each composite result was read back above, including reused rows.
    done=len(selected)
   # Recheck source freshness; Framework identity includes history/scope/config,
   # so it need not build the historical task list a second time.
   after=await run_plan(cfg,check_only=True)
   if (await asyncio.to_thread(digest,after['identity']))!=expected['identity'] or (after['tasks'] is not None and (await asyncio.to_thread(digest,after['tasks']))!=expected['plan_hash']):raise RuntimeError('INIT_INPUTS_CHANGED_DURING_CACHE')
   state.update(state='done',updated_at=time.time());atomic(path,state)
  except asyncio.CancelledError:
   state.update(state='interrupted',error='Service process interrupted',updated_at=time.time());atomic(path,state);raise
  except Exception as exc:
   import logging
   logging.getLogger(__name__).exception('Init cache failed')
   state.update(state='error',error=type(exc).__name__+': '+str(exc)[:350],error_type=type(exc).__name__,updated_at=time.time());atomic(path,state)
  finally:fcntl.flock(lock,fcntl.LOCK_UN);lock.close()

 async def lifecycle(directory,cfg,lock):
  path=directory/'init.json'
  state={}
  def report(stage,**fields):
   state.update(stage=stage,updated_at=time.time(),error=None,**fields);atomic(path,state)
  try:
   if cfg['node_index']!=0:raise RuntimeError('INIT_B1_ONLY')
   report('DATASETS')
   deadline=time.monotonic()+3600
   while True:
    try:
     p=await run_plan(cfg)
     expected={'identity':(await asyncio.to_thread(digest,p['identity'])),'plan_hash':(await asyncio.to_thread(digest,p['tasks'])),'total':len(p['tasks'])}
     report('DATASET_READY',**expected,dataset=p['summary'],worker_host=p.get('worker_host'))
     break
    except HTTPException as e:
     if e.status_code!=503 or time.monotonic()>deadline:raise
     # No cache work has started. Let normal data synchronization converge,
     # then rebuild the manifest; cache-stage identity checks stay strict.
     report('DATASETS',detail=str(e.detail));await asyncio.sleep(10)
   report('CACHE',**expected)
   cache_lock=open(directory/'cache.lock','a')
   fcntl.flock(cache_lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
   await fill(directory,cfg,expected,cache_lock,p)
   saved=json.loads((directory/'cache.json').read_text())
   if saved.get('state')!='done' or saved.get('done',0)+saved.get('skipped',0)!=saved.get('total'):raise RuntimeError(saved.get('error') or 'INIT_CACHE_INCOMPLETE')
   report('CACHE_VERIFIED',**expected,cache=saved)
   report('READY',**expected,cache=saved)
  except asyncio.CancelledError:
   state.update(stage='ERROR',error='Service process interrupted',updated_at=time.time());atomic(path,state);raise
  except Exception as exc:
   import logging
   logging.getLogger(__name__).exception('Init failed at stage %s',state.get('stage'))
   state.update(stage='ERROR',error=type(exc).__name__+': '+str(getattr(exc,'detail',exc))[:350],error_type=type(exc).__name__,updated_at=time.time());atomic(path,state)
  finally:fcntl.flock(lock,fcntl.LOCK_UN);lock.close()

 @app.post('/brain_init/start')
 async def start(run:str,request:Request):
  directory,cfg=authorize(service_id,run,request)
  if cfg['node_index']!=0:raise HTTPException(403,'Init runs exclusively on Brain 1')
  lock=open(directory/'init.lock','a')
  try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  except BlockingIOError:lock.close();return {'status':'ok','state':'already_running'}
  path=directory/'init.json'
  if path.exists():
   old=json.loads(path.read_text())
   if old.get('stage')=='READY':lock.close();return {'status':'ok','state':'READY'}
  atomic(path,{'stage':'STARTING','updated_at':time.time()})
  t=asyncio.create_task(lifecycle(directory,cfg,lock));tasks.add(t);t.add_done_callback(tasks.discard)
  return {'status':'ok','state':'started'}

 @app.get('/brain_init/status')
 async def status(run:str,request:Request):
  directory,cfg=authorize(service_id,run,request);p=directory/'init.json';cp=directory/'cache.json'
  state=json.loads(p.read_text()) if p.exists() else {'stage':'STARTING'}
  if cp.exists():state['cache']=json.loads(cp.read_text())
  return {'status':'ok','init':state}



def install_framework(app,s,model_module,values,refresh_rates,rates_table,values_params,cutoff,gate,engine_for,start_fill=None):
 from sqlalchemy import text
 from cache_helper import _cache_get,cache_hash
 async def plan(cfg):
  if not s.last_reload:raise HTTPException(503,'Initial dataset preparation not completed')
  if s.WEIGHTS_TABLE and not s.weight_codes:raise HTTPException(503,'Model weight dictionary is not ready')
  if (s.CTX_TABLE or s.CTX_QUERY) and not s.ctx_index:raise HTTPException(503,'Model context dictionary is not ready')
  if s.cache_writer is None:raise HTTPException(503,'Canonical cache role is not ready')
  if s.dynamic_cache_stale:raise HTTPException(503,'Historical cache is stale; existing dataset repair required')
  if s.dynamic_status.get('last_error') or s.dynamic_status.get('aux_last_error'):raise HTTPException(503,'Dataset synchronization is degraded')
  start=datetime.datetime.fromisoformat(cfg['date_from']);end=cache_end(cfg,cutoff(),s.CACHE_FRESH_LAG_DAYS)
  if start>end:raise HTTPException(503,'No eligible historical cache interval')
  pairs=list(getattr(model_module,'INIT_PAIRS',cfg['pairs']))
  days=list(getattr(model_module,'INIT_DAYS',cfg['days']))
  if not pairs or not days or set(pairs)-set(cfg['pairs']) or set(days)-set(cfg['days']):raise HTTPException(503,'Init scope is outside the authorized pairs/timeframes')
  for pair in pairs:
   for day in days:await refresh_rates(rates_table(pair,day),s)
  async with gate.read():
   expected=None
   query=s.DATASET_QUERY or ('SELECT * FROM `'+s.DATASET_TABLE+'`' if s.DATASET_TABLE else None)
   if query:
    async with engine_for(s.DATASET_ENGINE,s).connect() as conn:expected=(await conn.execute(text('SELECT COUNT(*) FROM ('+query.rstrip().rstrip(';')+') AS brain_init_source'))).scalar_one()
    if expected!=len(s.dataset):raise HTTPException(503,'Dataset completeness mismatch: loaded='+str(len(s.dataset))+' source='+str(expected))
   if query and not expected:raise HTTPException(503,'Dataset is empty')
   extra={}
   hook=getattr(model_module,'MODEL_INIT_READINESS',None)
   if hook:
    import inspect
    readiness_state=s
    if getattr(s,'DATASET_SNAPSHOT_IDENTITY','strict')=='causal_prefix':
     from copy import copy
     from types import MappingProxyType
     # Coverage belongs to the same complete historical prefix as the Init
     # identity. Keep prehistory, the full-source completeness check above,
     # and all auxiliary inputs; never mutate the live service state.
     readiness_state=copy(s)
     readiness_state.dataset=tuple(MappingProxyType(row) for row in s.dataset
                                  if row[s.DATASET_DATE_FIELD]<=end)
    if 'init_config' in inspect.signature(hook).parameters:
     extra=await asyncio.to_thread(hook,readiness_state,init_config={'date_from':str(start),'date_to':str(end)})
    else:extra=await asyncio.to_thread(hook,readiness_state)
    if hasattr(extra,'__await__'):extra=await extra
    if extra.get('ready') is not True:raise HTTPException(503,'Model-specific dataset is not ready: '+str(extra.get('reason','readiness check failed'))[:250])
   elif not query:raise HTTPException(503,'Custom dataset requires MODEL_INIT_READINESS contract')
   slots=[{'type':tp,'var':v,'param':p} for tp in s.TYPES_RANGE for v in s.VAR_RANGE for p in s.PARAM_RANGE]
   todo=[];histories={}
   for pair in pairs:
    for day in days:
     rows=[r for r in s.global_rates.get(rates_table(pair,day),[]) if start<=r['date']<=end]
     if not rows:raise HTTPException(503,'No rates for requested pair/timeframe')
     histories[str(pair)+'/'+str(day)]=rows
     for n,r in enumerate([] if cfg.get('_init_check_only') else rows):
      for slot in slots:todo.append(dict(slot,pair=pair,day=day,date=r['date'].strftime('%Y-%m-%d %H:%M:%S')))
      if n%128==0:await asyncio.sleep(0)
   if not todo and not cfg.get('_init_check_only'):raise HTTPException(503,'No cache tasks')
   causal_prefix=getattr(s,'DATASET_SNAPSHOT_IDENTITY','strict')=='causal_prefix'
   revision=(s.snapshot_revision_for_asof(end) if causal_prefix else s.snapshot_cache_revision)
   dataset_identity=(s.dynamic_poller.cache_token(asof=end) if causal_prefix else digest(s.dataset))
   identity={'service':s.SERVICE_ID,'config':cfg['config_sha'],'dataset':dataset_identity,'weights':s.weight_codes,'contexts':digest(sorted((str(k),v) for k,v in s.ctx_index.items())),'urls':s.url_map,'history':digest(histories),'slots':slots,'extra':extra,'revision':revision,'model_code':hashlib.sha256(pathlib.Path(model_module.__file__).read_bytes()).hexdigest(),'framework_code':hashlib.sha256(pathlib.Path(engine_for.__code__.co_filename).read_bytes()).hexdigest()}
   import socket
   with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as route:
    route.connect((s.engine_super.url.host,int(s.engine_super.url.port or 3306)));worker_host=route.getsockname()[0]
   return {'worker_host':worker_host,'identity':identity,'tasks':None if cfg.get('_init_check_only') else todo,'cache_namespace':revision if not s.CACHE_LEGACY_COMPATIBLE else None,'summary':{'loaded_rows':len(s.dataset),'source_rows':expected,'custom_dataset':extra,'weights':len(s.weight_codes),'date_from':str(start),'date_to':str(end),'tasks':len(todo)}}
 async def compute(task):
  from cache_helper import _rj_encode,_rj_decode
  response=await values(**task)
  if response.get('status')=='ok':response={**response,'payLoad':_rj_decode(_rj_encode(response['payLoad']))}
  return response
 async def cache_read(task):
  if '_init_locator' in task:return await read_canonical_cache(task,s.engine_cache)
  date=datetime.datetime.fromisoformat(task['date'])
  slots={k:task[k] for k in ['type','var','param']}
  params=(values_params(slots,asof=date) if getattr(s,'DATASET_SNAPSHOT_IDENTITY','strict')=='causal_prefix'
          else values_params(slots))
  return await _cache_get(s.engine_cache,s.service_url,task['pair'],task['day'],datetime.datetime.fromisoformat(task['date']),cache_hash(params),s.cache_table)
 async def prepare_cache(cfg,p,report):
  tasks=p['tasks']
  scope=lambda key:list(dict.fromkeys(t[key] for t in tasks))
  response=await start_fill(','.join(map(str,scope('pair'))),','.join(map(str,scope('day'))),
   min(t['date'] for t in tasks),max(t['date'] for t in tasks),s.FILL_BATCH_MODEL_SIZE,
   planned_tasks=tasks,init_mode=True)
  if response.get('status')!='ok':raise RuntimeError('INIT_CACHE_FILL_REJECTED: '+str(response.get('error')))
  owned_fill=s.fill_task
  try:
   while not owned_fill.done():
    await report(s.fill_status);await asyncio.sleep(5)
   await owned_fill
  finally:
   if not owned_fill.done():owned_fill.cancel()
   await asyncio.gather(owned_fill,return_exceptions=True)
   await report(s.fill_status)
 install(app,s.SERVICE_ID,plan,compute,cache_read,prepare_cache=prepare_cache if start_fill is not None else None)


def install_complex(app,namespace):
 from sqlalchemy import text
 from cache_helper import _cache_get,cache_hash
 sid=namespace['SERVICE_ID'];engine=namespace['engine_super']
 from common import build_cache_engine
 local=namespace.get('engine_cache') or build_cache_engine()
 if 'engine_cache' not in namespace:app.add_event_handler('shutdown',local.dispose)
 async def plan(cfg):
  state=app.state
  if not hasattr(state,'child_backends'):raise HTTPException(503,'Composite startup is incomplete')
  proofs={};todo=[];history={};dictionaries={}
  async with engine.connect() as conn:
   row=(await conn.execute(text('SELECT complex_json FROM brain_models WHERE id=:id'),{'id':sid})).fetchone()
   if not row or not row[0]:raise HTTPException(503,'Canonical composite parameters are unavailable')
   combinations=json.loads(row[0])
  # Python dependencies must expose their actual loaded-data contract. No
  # restart/rebuild of a child, and no guess that HTTP200 implies dataset readiness.
  import httpx
  token=json.loads((ROOT/str(sid)/cfg['run']/'request.json').read_text())['token']
  async with httpx.AsyncClient(timeout=30,trust_env=False) as client:
   for child in namespace['CHILD_MODEL_IDS']:
    if state.child_backends.get(child)=='monolith':
     proofs[str(child)]={'backend':'canonical-php','source':'B1 canonical signal/input identities'}
    else:
     url=state.child_urls[child].rstrip('/')
     resp=await client.get(url+'/brain_init/dependency',params={'run':cfg['run'],'parent':sid},headers={'X-Brain-Init-Token':token})
     if resp.status_code!=200:raise HTTPException(503,'Child '+str(child)+' readiness contract unavailable: HTTP '+str(resp.status_code))
     data=resp.json()
     if data.get('status')!='ok' or data.get('service_id')!=child:raise HTTPException(503,'Child readiness identity mismatch')
     proofs[str(child)]=data
  start=datetime.datetime.fromisoformat(cfg['date_from']);end=datetime.datetime.fromisoformat(cfg['date_to'])
  for pair in cfg['pairs']:
   for day in cfg['days']:
    weights=await namespace['get_weights'](pair=pair,day=day)
    if weights.get('status')!='ok' or not weights.get('payLoad'):raise HTTPException(503,'Composite child weight dictionaries are not ready')
    dictionaries[str(pair)+'/'+str(day)]=weights['payLoad']
    groups=combinations.get(str(pair),{}).get('day' if day else 'hour',{})
    params=[p for tier in sorted(groups) for p in groups[tier]]
    if not params:raise HTTPException(503,'No canonical composite combinations for requested scope')
    table='brain_rates_'+{1:'eur_usd',3:'btc_usd',4:'eth_usd'}[pair]+('_day' if day else '')
    async with engine.connect() as conn:
     rows=[dict(x) for x in (await conn.execute(text('SELECT * FROM `'+table+'` WHERE date>=:start AND date<=:end ORDER BY date,id'),{'start':start,'end':end})).mappings().all()]
    if not rows:raise HTTPException(503,'No canonical rates for composite scope')
    history[str(pair)+'/'+str(day)]=rows
    for r in rows:
     for param in params:todo.append({'pair':pair,'day':day,'date':r['date'].strftime('%Y-%m-%d %H:%M:%S'),'params':canonical(param)})
  locators=[]
  for task in todo:
   params=json.loads(task['params'])
   if 'monolith' in app.state.child_backends.values():params={**params,'__canonical_php_cache_v1':True}
   locators.append({'params':params,'params_hash':cache_hash(params),'service_url':app.state.service_url,'table':'vlad_values_cache'})
  return {'identity':{'service':sid,'config':cfg['config_sha'],'children':proofs,'parameters':combinations,'weights':dictionaries,'rates':digest(history)},'tasks':todo,'cache_locators':locators,'summary':{'children':proofs,'tasks':len(todo),'date_from':str(start),'date_to':str(end)}}
 async def compute(task):
  from cache_helper import _rj_encode,_rj_decode
  response=await namespace['get_values'](**task)
  if response.get('status')=='ok':response={**response,'payLoad':_rj_decode(_rj_encode(response['payLoad']))}
  return response
 async def cache_read(task):
  if '_init_locator' in task:
   return await read_canonical_cache(task,local)
  params=json.loads(task['params'])
  if 'monolith' in app.state.child_backends.values():params={**params,'__canonical_php_cache_v1':True}
  return await _cache_get(local,app.state.service_url,task['pair'],task['day'],datetime.datetime.fromisoformat(task['date']),cache_hash(params))
 install(app,sid,plan,compute,cache_read)
