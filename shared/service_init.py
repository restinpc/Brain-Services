"""Opt-in Init contract; uses the service's existing values/cache implementation.

No training, clearing, DDL, service restarts or dataset mutation in this module.
The root AdminShell worker authorizes a run through a private local request file.
"""
import asyncio,datetime,decimal,hashlib,json,os,pathlib,re,fcntl,time
from fastapi import HTTPException,Request

ROOT=pathlib.Path('/var/lib/brain-service-init')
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

def retain_publication_progress(path,state):
 """The publisher writes counters independently; do not overwrite them with stale state."""
 if not path.exists():return
 current=json.loads(path.read_text())
 if any(current.get(k)!=state.get(k) for k in ('identity','plan_hash')):return
 for key in ('publication_done','publication_total'):
  if key in current:state[key]=current[key]

def resume_empty_checkpoint(path,state,expected,*,isolated_namespace=False):
 """An explicitly resumed failed run may retry changed inputs before verification.

 Preserve the previous checkpoint and published cache rows as immutable receipts.
 A new input identity reuses only rows in the current values-cache namespace.
 Verified work and changed task plans retain their original protection.
 """
 if not state or all(state.get(k)==expected[k] for k in ('identity','plan_hash')):return state
 if state.get('state')!='error' or state.get('done')!=0 or state.get('plan_hash')!=expected['plan_hash'] or (state.get('publication_done',0)!=0 and not isolated_namespace):
  raise RuntimeError('INIT_CHECKPOINT_IDENTITY_CONFLICT')
 receipt=path.with_name(path.name+'.failed-'+digest(state)+'.json')
 if receipt.exists():
  if digest(json.loads(receipt.read_text()))!=digest(state):raise RuntimeError('INIT_CHECKPOINT_RECEIPT_CONFLICT')
 else:atomic(receipt,state)
 return {}

def install(app,service_id,plan,compute,cache_read,peers,prepare_cache=None):
 """plan(cfg) -> {identity,tasks}; tasks contain exact existing /values kwargs.

 identity must prove loaded dataset completeness and include all semantic inputs.
 Each task is assigned to one registered node. cache_read verifies durable output.
 """
 tasks=set()
 @app.get('/brain_init/manifest')
 async def manifest(run:str,request:Request):
  directory,cfg=authorize(service_id,run,request)
  p=await plan(cfg)
  identity=await asyncio.to_thread(digest,p['identity']);task_hash=await asyncio.to_thread(digest,p['tasks'])
  return {'status':'ok','contract':1,'service_id':service_id,'identity':identity,'plan_hash':task_hash,'total':len(p['tasks']),'dataset':p['summary']}

 @app.get('/brain_init/dependency')
 async def dependency(run:str,parent:int,request:Request):
  directory,cfg=authorize(parent,run,request)
  if service_id not in cfg.get('children',[]):raise HTTPException(403,'Not an authorized Init dependency')
  p=await plan(cfg)
  return {'status':'ok','service_id':service_id,'identity':(await asyncio.to_thread(digest,p['identity'])),'dataset':p['summary']}

 async def fill(directory,cfg,expected,lock):
  path=directory/'cache.json';state=json.loads(path.read_text()) if path.exists() else {}
  try:
   p=await plan(cfg)
   if (await asyncio.to_thread(digest,p['identity']))!=expected['identity'] or (await asyncio.to_thread(digest,p['tasks']))!=expected['plan_hash']:raise RuntimeError('INIT_INPUTS_CHANGED')
   selected=[t for index,t in enumerate(p['tasks']) if index%4==cfg['node_index']]
   state=resume_empty_checkpoint(path,state,expected,isolated_namespace=bool(p.get('cache_namespace')))
   done=int(state.get('done',0));assert 0<=done<=len(selected)
   state.update(state='running',identity=expected['identity'],plan_hash=expected['plan_hash'],total=len(selected),done=done,error=None,updated_at=time.time())
   atomic(path,state)
   if prepare_cache is not None:
    await prepare_cache(cfg,p,selected)
    retain_publication_progress(path,state)
   for task in selected[done:]:
    # Existing /values performs its normal singleflight, admission and cache lookup.
    response=await compute(task)
    if not isinstance(response,dict) or response.get('status')!='ok':raise RuntimeError('INIT_VALUES_FAILED: '+str(response.get('error','invalid response'))[:200])
    stored=await cache_read(task)
    if stored is None or digest(stored)!=digest(response.get('payLoad')):raise RuntimeError('INIT_CACHE_READBACK_MISMATCH')
    state.update(done=state['done']+1,updated_at=time.time());atomic(path,state)
   # No READY against a dataset/config changed while cache was being computed.
   after=await plan(cfg)
   if (await asyncio.to_thread(digest,after['identity']))!=expected['identity'] or (await asyncio.to_thread(digest,after['tasks']))!=expected['plan_hash']:raise RuntimeError('INIT_INPUTS_CHANGED_DURING_CACHE')
   state.update(state='done',updated_at=time.time());atomic(path,state)
  except asyncio.CancelledError:
   retain_publication_progress(path,state)
   state.update(state='interrupted',error='Service process interrupted',updated_at=time.time());atomic(path,state);raise
  except Exception as exc:
   import logging
   logging.getLogger(__name__).exception('Init cache failed')
   retain_publication_progress(path,state)
   state.update(state='error',error=type(exc).__name__+': '+str(exc)[:350],error_type=type(exc).__name__,updated_at=time.time());atomic(path,state)
  finally:fcntl.flock(lock,fcntl.LOCK_UN);lock.close()

 async def lifecycle(directory,cfg,lock):
  path=directory/'init.json'
  state={}
  def report(stage,**fields):
   state.update(stage=stage,updated_at=time.time(),error=None,**fields);atomic(path,state)
  async def barrier(stage,expected,cache=False):
   deadline=time.monotonic()+3600
   while True:
    remote=await peers(cfg);complete=0
    if len(remote)!=4:raise RuntimeError('INIT_EXPECTED_FOUR_NODES')
    for node in remote:
     if node.get('stage')=='ERROR':raise RuntimeError('Peer Init failed: '+str(node.get('node'))+' '+str(node.get('error'))[:200])
     if node.get('identity') and node.get('stage') in ['DATASET_READY','CACHE','CACHE_VERIFIED','READY']:
      if any(node.get(k)!=expected[k] for k in ['identity','plan_hash','total']):raise RuntimeError('INIT_NODE_DATA_OR_PLAN_MISMATCH: '+str(node.get('node')))
      if not cache or node.get('stage') in ['CACHE_VERIFIED','READY']:complete+=1
    if complete==4:return
    if time.monotonic()>deadline:raise RuntimeError('INIT_PEER_WAIT_TIMEOUT: '+stage)
    await asyncio.sleep(5)
  try:
   report('DATASETS')
   deadline=time.monotonic()+3600
   while True:
    try:p=await plan(cfg);break
    except HTTPException as e:
     if e.status_code!=503 or time.monotonic()>deadline:raise
     report('DATASETS',detail=str(e.detail));await asyncio.sleep(10)
   expected={'identity':(await asyncio.to_thread(digest,p['identity'])),'plan_hash':(await asyncio.to_thread(digest,p['tasks'])),'total':len(p['tasks'])}
   report('DATASET_READY',**expected,dataset=p['summary'],worker_host=p.get('worker_host'))
   await barrier('DATASET_READY',expected)
   report('CACHE',**expected)
   cache_lock=open(directory/'cache.lock','a')
   fcntl.flock(cache_lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
   await fill(directory,cfg,expected,cache_lock)
   saved=json.loads((directory/'cache.json').read_text())
   if saved.get('state')!='done' or saved.get('done')!=saved.get('total'):raise RuntimeError(saved.get('error') or 'INIT_CACHE_INCOMPLETE')
   report('CACHE_VERIFIED',**expected,cache=saved)
   await barrier('CACHE_VERIFIED',expected,True)
   final=await plan(cfg)
   if (await asyncio.to_thread(digest,final['identity']))!=expected['identity'] or (await asyncio.to_thread(digest,final['tasks']))!=expected['plan_hash']:raise RuntimeError('INIT_INPUTS_CHANGED_BEFORE_READY')
   report('READY',**expected,cache=saved)
  except asyncio.CancelledError:
   retain_publication_progress(path,state)
   state.update(stage='ERROR',error='Service process interrupted',updated_at=time.time());atomic(path,state);raise
  except Exception as exc:
   import logging
   logging.getLogger(__name__).exception('Init failed at stage %s',state.get('stage'))
   state.update(stage='ERROR',error=type(exc).__name__+': '+str(getattr(exc,'detail',exc))[:350],error_type=type(exc).__name__,updated_at=time.time());atomic(path,state)
  finally:fcntl.flock(lock,fcntl.LOCK_UN);lock.close()

 @app.post('/brain_init/start')
 async def start(run:str,request:Request):
  directory,cfg=authorize(service_id,run,request)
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

async def peer_reports(engine,cfg):
 from sqlalchemy import text
 ids=cfg['jobs'];assert len(ids)==4 and all(isinstance(i,int) and i>0 for i in ids)
 async with engine.connect() as conn:rows=(await conn.execute(text('SELECT id,node_id,status,output FROM brain_shell WHERE user_id=999 AND id IN ('+','.join(map(str,ids))+')'))).mappings().all()
 reports=[]
 for ident in ids:
  row=next((r for r in rows if r['id']==ident),None);state={'node':ident,'stage':'QUEUED'}
  if not row:raise RuntimeError('Init transport job missing')
  raw=row['output'] or '';envelope=json.loads(raw[len('BRAIN_SHELL_V1:'):]) if raw.startswith('BRAIN_SHELL_V1:') else {}
  for line in envelope.get('stdout','').splitlines():
   if line.startswith('BRAIN_INIT:'):state.update(json.loads(line[len('BRAIN_INIT:'):]))
  if row['status']>=2 and (state['stage'] not in ['READY','ERROR'] or envelope.get('state')!='SUCCESS' or envelope.get('exit_code')!=0):state.update(stage='ERROR',error='Init transport worker failed or ended before READY')
  reports.append(state)
 return reports

def install_framework(app,s,model_module,values,refresh_rates,rates_table,values_params,cutoff,gate,engine_for):
 from sqlalchemy import text
 from cache_helper import _cache_get,cache_hash
 async def plan(cfg):
  if not s.last_reload:raise HTTPException(503,'Initial dataset preparation not completed')
  if s.WEIGHTS_TABLE and not s.weight_codes:raise HTTPException(503,'Model weight dictionary is not ready')
  if (s.CTX_TABLE or s.CTX_QUERY) and not s.ctx_index:raise HTTPException(503,'Model context dictionary is not ready')
  if not s.compute_worker:raise HTTPException(503,'Init requires existing local compute-worker role')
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
    if 'init_config' in inspect.signature(hook).parameters:
     extra=await asyncio.to_thread(hook,s,init_config={'date_from':str(start),'date_to':str(end)})
    else:extra=await asyncio.to_thread(hook,s)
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
     for n,r in enumerate(rows):
      for slot in slots:todo.append(dict(slot,pair=pair,day=day,date=r['date'].strftime('%Y-%m-%d %H:%M:%S')))
      if n%128==0:await asyncio.sleep(0)
   if not todo:raise HTTPException(503,'No cache tasks')
   identity={'service':s.SERVICE_ID,'config':cfg['config_sha'],'dataset':digest(s.dataset),'weights':s.weight_codes,'contexts':digest(sorted((str(k),v) for k,v in s.ctx_index.items())),'urls':s.url_map,'history':digest(histories),'slots':slots,'extra':extra,'revision':s.snapshot_cache_revision,'model_code':hashlib.sha256(pathlib.Path(model_module.__file__).read_bytes()).hexdigest(),'framework_code':hashlib.sha256(pathlib.Path(engine_for.__code__.co_filename).read_bytes()).hexdigest()}
   import socket
   with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as route:
    route.connect((s.engine_super.url.host,int(s.engine_super.url.port or 3306)));worker_host=route.getsockname()[0]
   return {'worker_host':worker_host,'identity':identity,'tasks':todo,'cache_namespace':s.snapshot_cache_revision if not s.CACHE_LEGACY_COMPATIBLE else None,'summary':{'loaded_rows':len(s.dataset),'source_rows':expected,'custom_dataset':extra,'weights':len(s.weight_codes),'date_from':str(start),'date_to':str(end),'tasks':len(todo)}}
 async def compute(task):
  from cache_helper import _rj_encode,_rj_decode
  response=await values(**task)
  if response.get('status')=='ok':response={**response,'payLoad':_rj_decode(_rj_encode(response['payLoad']))}
  return response
 async def cache_read(task):
  params=values_params({k:task[k] for k in ['type','var','param']})
  return await _cache_get(s.engine_cache,s.service_url,task['pair'],task['day'],datetime.datetime.fromisoformat(task['date']),cache_hash(params),s.cache_table)
 async def prepare_cache(cfg,p,selected):
  # Children deliberately have SELECT-only SUPER access. Keep publication on
  # the existing B1 writer and reuse /values on registered compute nodes.
  if s.cache_writer:
   from cache_helper import _cache_set
   import httpx,ipaddress,urllib.parse
   reports=await peer_reports(s.engine_super,cfg)
   addresses={cfg['nodes'][i]:str(ipaddress.ip_address(r['worker_host'])) for i,r in enumerate(reports)}
   port=urllib.parse.urlsplit(s.service_url).port
   slot_params={}
   for slot_index,task in enumerate(p['tasks']):
    if slot_index%512==0:await asyncio.sleep(0)
    key=tuple(task[k] for k in ('type','var','param'))
    if key not in slot_params:
     params=values_params(dict(zip(('type','var','param'),key)))
     slot_params[key]=(params,cache_hash(params))
   async with s.engine_cache.connect() as conn:
    existing=(await conn.execute(text('SELECT pair,day_flag,params_hash,date_val FROM `'+s.cache_table+'` WHERE service_url=:url AND date_val>=:start AND date_val<=:end'),{'url':s.service_url,'start':datetime.datetime.fromisoformat(cfg['date_from']),'end':datetime.datetime.fromisoformat(cfg['date_to'])})).fetchall()
   present=set(existing);queues=[[] for _ in cfg['nodes']]
   for index,task in enumerate(p['tasks']):
    params,ph=slot_params[tuple(task[k] for k in ('type','var','param'))]
    key=(task['pair'],task['day'],ph,datetime.datetime.fromisoformat(task['date']))
    if key not in present:queues[index%4].append(task)
    if index%512==0:await asyncio.sleep(0)
   progress={'publication_total':len(p['tasks']),'publication_done':len(p['tasks'])-sum(map(len,queues))}
   path=ROOT/str(s.SERVICE_ID)/cfg['run']/'cache.json';last_report=0.
   def report_publication(force=False):
    nonlocal last_report
    if not force and time.monotonic()-last_report<5:return
    state=json.loads(path.read_text()) if path.exists() else {}
    state.update(progress,updated_at=time.time());atomic(path,state);last_report=time.monotonic()
   report_publication(True)
   from cache_helper import _rj_encode,_rj_decode
   timeout=httpx.Timeout(300,read=compute_read_timeout(getattr(model_module,'CFG',{})))
   async with httpx.AsyncClient(timeout=timeout,trust_env=False) as client:
    async def publish_node(node_index):
     host=addresses[cfg['nodes'][node_index]]
     if ':' in host:host='['+host+']'
     for task in queues[node_index]:
      args={k:task[k] for k in ['pair','day','type','var','param']}
      response=await client.get('http://'+host+':'+str(port)+'/values',params={**args,'date':task['date']})
      response.raise_for_status();payload=response.json()
      if payload.get('status')!='ok' or not isinstance(payload.get('payLoad'),dict):raise RuntimeError('INIT_COMPUTE_VALUES_FAILED: '+str(payload.get('error','invalid payload'))[:200])
      params,ph=slot_params[tuple(task[k] for k in ('type','var','param'))]
      await _cache_set(s.engine_cache,s.service_url,task['pair'],task['day'],datetime.datetime.fromisoformat(task['date']),params,ph,payload['payLoad'],table_name=s.cache_table)
      stored=await cache_read(task)
      if stored is None or digest(stored)!=digest(_rj_decode(_rj_encode(payload['payLoad']))):raise RuntimeError('INIT_CANONICAL_CACHE_PUBLICATION_FAILED')
      progress['publication_done']+=1;report_publication()
    workers=[asyncio.create_task(publish_node(i)) for i in range(len(queues))]
    try:await asyncio.gather(*workers)
    except BaseException:
     for worker in workers:worker.cancel()
     await asyncio.gather(*workers,return_exceptions=True)
     raise
   report_publication(True)
  else:
   deadline=time.monotonic()+3600
   path=ROOT/str(s.SERVICE_ID)/cfg['run']/'cache.json'
   for index,task in enumerate(selected):
    while await cache_read(task) is None:
     if time.monotonic()>deadline:raise RuntimeError('INIT_CANONICAL_CACHE_WAIT_TIMEOUT')
     remote=await peer_reports(s.engine_super,cfg)
     if any(n.get('stage')=='ERROR' for n in remote):raise RuntimeError('Init cache publisher failed')
     await asyncio.sleep(5)
    deadline=time.monotonic()+3600
    if index%64==0 or index+1==len(selected):
     state=json.loads(path.read_text()) if path.exists() else {}
     state.update(publication_done=index+1,publication_total=len(selected),updated_at=time.time());atomic(path,state)
 install(app,s.SERVICE_ID,plan,compute,cache_read,lambda cfg:peer_reports(s.engine_super,cfg),prepare_cache)

def install_complex(app,namespace):
 from sqlalchemy import text
 from cache_helper import _cache_get,cache_hash
 sid=namespace['SERVICE_ID'];engine=namespace['engine_super'];local=namespace['engine_vlad']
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
  return {'identity':{'service':sid,'config':cfg['config_sha'],'children':proofs,'parameters':combinations,'weights':dictionaries,'rates':digest(history)},'tasks':todo,'summary':{'children':proofs,'tasks':len(todo),'date_from':str(start),'date_to':str(end)}}
 async def compute(task):
  from cache_helper import _rj_encode,_rj_decode
  response=await namespace['get_values'](**task)
  if response.get('status')=='ok':response={**response,'payLoad':_rj_decode(_rj_encode(response['payLoad']))}
  return response
 async def cache_read(task):
  params=json.loads(task['params'])
  if 'monolith' in app.state.child_backends.values():params={**params,'__canonical_php_cache_v1':True}
  return await _cache_get(local,app.state.service_url,task['pair'],task['day'],datetime.datetime.fromisoformat(task['date']),cache_hash(params))
 install(app,sid,plan,compute,cache_read,lambda cfg:peer_reports(engine,cfg))
