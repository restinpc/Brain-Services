"""Opt-in Init contract; uses the service's existing values/cache implementation.

No model training, clearing, service restarts or source dataset mutation.
Only the existing values-cache and canonical Init metadata need table creation.
The root AdminShell worker authorizes a run through a private local request file.
"""
import asyncio,datetime,decimal,hashlib,json,os,pathlib,re,fcntl,time,zlib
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

async def canonical_plan(engine,service_id,cfg,prepared=None,cached=None):
 """B1 publishes one immutable, paged run manifest through the existing SUPER DB.

 Children only SELECT this metadata; it contains task/cache keys, not source
 datasets or credentials. The current header is committed after all pages.
 Previous attempts remain immutable when an explicitly resumed run gets new jobs.
 """
 from sqlalchemy import text
 writer=cfg['node_index']==0
 if prepared is not None and not writer:raise PermissionError('INIT_PLAN_B1_ONLY')
 scope={'service_id':service_id,'run':cfg['run']}
 table='brain_service_init_manifest'
 if prepared is not None:
  async with engine.begin() as conn:
   budget=(await conn.execute(text('SELECT @@session.lock_wait_timeout'))).scalar_one()
   try:
    await conn.execute(text('SET SESSION lock_wait_timeout=1'))
    await conn.execute(text('CREATE TABLE IF NOT EXISTS '+table+' ('
     'service_id INT NOT NULL,run CHAR(32) CHARACTER SET ascii NOT NULL,'
     'manifest CHAR(64) CHARACTER SET ascii NOT NULL,part INT NOT NULL,'
     'sha256 CHAR(64) CHARACTER SET ascii NOT NULL,payload MEDIUMBLOB NOT NULL,'
     'PRIMARY KEY(service_id,run,manifest,part)) ENGINE=InnoDB'))
   finally:await conn.execute(text('SET SESSION lock_wait_timeout='+str(int(budget))))
 async def read(conn,manifest,part,current=False):
  row=(await conn.execute(text('SELECT sha256,payload FROM '+table+
   ' WHERE service_id=:service_id AND run=:run AND manifest=:manifest AND part=:part'+(' FOR UPDATE' if current else '')),
   dict(scope,manifest=manifest,part=part))).fetchone()
  if row is None:return None
  decoder=zlib.decompressobj();raw=decoder.decompress(bytes(row[1]),1024*1024+1)
  if not decoder.eof or decoder.unused_data:raise RuntimeError('INIT_MANIFEST_ENCODING_INVALID')
  if len(raw)>1024*1024 or hashlib.sha256(raw).hexdigest()!=row[0]:raise RuntimeError('INIT_MANIFEST_CHECKSUM_INVALID')
  return json.loads(raw)
 try:
  async with engine.connect() as conn:header=await read(conn,'0'*64,-1)
 except Exception as exc:
  if prepared is None and getattr(getattr(exc,'orig',None),'args',())[0:1]==(1146,):
   raise HTTPException(503,'Waiting for B1 canonical Init plan') from exc
  raise
 binding={'service_id':service_id,'run':cfg['run'],'config_sha':cfg['config_sha'],'jobs':cfg['jobs']}
 previous_header=header
 if header is not None and any(header.get(k)!=v for k,v in binding.items()):
  if prepared is None:raise HTTPException(503,'Waiting for B1 canonical Init plan')
  header=None
 if prepared is not None:
  if len(prepared.get('cache_locators',[]))!=len(prepared['tasks']):raise RuntimeError('INIT_CACHE_LOCATORS_INCOMPLETE')
  identity=digest(prepared['identity']);plan_hash=digest(prepared['tasks'])
  if header is not None:
   if header['identity_sha256']!=identity or header['plan_hash']!=plan_hash or header['locators_sha256']!=digest(prepared['cache_locators']):raise RuntimeError('INIT_CANONICAL_PLAN_CHANGED')
   prepared['_manifest_id']=header['manifest']
   return prepared
  pages=[]
  for index in range(0,len(prepared['tasks']),256):
   raw=canonical({'tasks':prepared['tasks'][index:index+256],
    'cache_locators':prepared['cache_locators'][index:index+256]}).encode()
   if len(raw)>1024*1024:raise RuntimeError('INIT_MANIFEST_PAGE_TOO_LARGE')
   pages.append((hashlib.sha256(raw).hexdigest(),zlib.compress(raw)))
  # Identity dictionaries (weights and canonical URL maps) can exceed one bounded
  # metadata row too. Reuse the same immutable pages, preserving their exact JSON.
  identity_text=canonical(prepared['identity']);identity_pages=[]
  for index in range(0,len(identity_text),65536):
   raw=canonical({'identity_fragment':identity_text[index:index+65536]}).encode()
   if len(raw)>1024*1024:raise RuntimeError('INIT_MANIFEST_PAGE_TOO_LARGE')
   identity_pages.append((hashlib.sha256(raw).hexdigest(),zlib.compress(raw)))
  header=dict(binding,version=3,identity_sha256=identity,
   plan_hash=plan_hash,total=len(prepared['tasks']),summary=prepared['summary'],
   locators_sha256=digest(prepared['cache_locators']),
   cache_namespace=prepared.get('cache_namespace'),worker_host=prepared.get('worker_host'),
   page_hashes=[p[0] for p in pages],identity_page_hashes=[p[0] for p in identity_pages])
  manifest=digest(header);header['manifest']=manifest
  raw_header=canonical(header).encode()
  if len(raw_header)>1024*1024:raise RuntimeError('INIT_MANIFEST_HEADER_TOO_LARGE')
  async with engine.begin() as conn:
   for part,(checksum,payload) in list(enumerate(pages))+[(-2-i,p) for i,p in enumerate(identity_pages)]:
    await conn.execute(text('INSERT IGNORE INTO '+table+' VALUES '
     '(:service_id,:run,:manifest,:part,:sha256,:payload)'),
     dict(scope,manifest=manifest,part=part,sha256=checksum,payload=payload))
    page=await read(conn,manifest,part)
    if page is None or digest(page)!=checksum:raise RuntimeError('INIT_MANIFEST_PAGE_WRITE_MISMATCH')
   params=dict(scope,manifest='0'*64,sha256=hashlib.sha256(raw_header).hexdigest(),payload=zlib.compress(raw_header))
   if previous_header is None:
    await conn.execute(text('INSERT IGNORE INTO '+table+' VALUES '
     '(:service_id,:run,:manifest,-1,:sha256,:payload)'),params)
   else:
    params['previous']=digest(previous_header)
    await conn.execute(text('UPDATE '+table+' SET sha256=:sha256,payload=:payload '
     'WHERE service_id=:service_id AND run=:run AND manifest=:manifest AND part=-1 AND sha256=:previous'),params)
   # Claim/readback also protects independent HTTP workers, not just coroutines.
   published=await read(conn,'0'*64,-1,current=True)
   if published is None or digest(published)!=params['sha256']:raise RuntimeError('INIT_CANONICAL_PLAN_CHANGED')
  prepared['_manifest_id']=manifest
  return prepared
 if header is None:raise HTTPException(503,'Waiting for B1 canonical Init plan')
 if header.get('version') not in (2,3):raise RuntimeError('INIT_MANIFEST_VERSION_INVALID')
 manifest=header['manifest'];proof=dict(header);proof.pop('manifest')
 if digest(proof)!=manifest:raise RuntimeError('INIT_MANIFEST_IDENTITY_INVALID')
 if cached is not None and cached.get('_manifest_id')==manifest:return cached
 tasks=[];locators=[];identity_fragments=[]
 async with engine.connect() as conn:
  if header['version']==3:
   for index,checksum in enumerate(header['identity_page_hashes']):
    page=await read(conn,manifest,-2-index)
    if page is None or digest(page)!=checksum:raise RuntimeError('INIT_MANIFEST_IDENTITY_PAGE_MISSING_OR_CHANGED')
    fragment=page.get('identity_fragment')
    if set(page)!= {'identity_fragment'} or not isinstance(fragment,str) or len(fragment)>65536:raise RuntimeError('INIT_MANIFEST_IDENTITY_FRAGMENT_INVALID')
    identity_fragments.append(fragment)
  for part,checksum in enumerate(header['page_hashes']):
   page=await read(conn,manifest,part)
   if page is None or digest(page)!=checksum:raise RuntimeError('INIT_MANIFEST_PAGE_MISSING_OR_CHANGED')
   if len(page['tasks'])!=len(page['cache_locators']):raise RuntimeError('INIT_CACHE_LOCATORS_INCOMPLETE')
   tasks.extend(page['tasks']);locators.extend(page['cache_locators'])
 identity_value=json.loads(''.join(identity_fragments)) if header['version']==3 else header['identity']
 if len(tasks)!=header['total'] or digest(tasks)!=header['plan_hash'] or digest(locators)!=header['locators_sha256'] or digest(identity_value)!=header['identity_sha256']:
  raise RuntimeError('INIT_MANIFEST_PLAN_INVALID')
 return {'identity':identity_value,'tasks':tasks,'cache_locators':locators,'_manifest_id':manifest,
  'summary':header['summary'],'cache_namespace':header['cache_namespace'],'worker_host':header['worker_host']}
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

async def verified_cache_indices(engine,p):
 """Bounded B1 readback of exact plan keys; no child storage or model calls."""
 from collections import defaultdict
 from sqlalchemy import text
 from cache_helper import _rj_decode,cache_hash
 found=set()
 for start in range(0,len(p['tasks']),256):
  groups=defaultdict(list)
  for index in range(start,min(start+256,len(p['tasks']))):
   task=p['tasks'][index];loc=p['cache_locators'][index]
   if not re.fullmatch('[A-Za-z0-9_]{1,64}',loc['table']) or cache_hash(loc['params'])!=loc['params_hash']:
    raise RuntimeError('INIT_CACHE_LOCATOR_INVALID')
   groups[(loc['table'],loc['service_url'],task['pair'],task['day'])].append((index,task,loc))
  for (table,url,pair,day),items in groups.items():
   params=dict(url=url,pair=pair,day=day);marks=[];wanted={}
   for n,(index,task,loc) in enumerate(items):
    date=datetime.datetime.fromisoformat(task['date']);checksum=loc['params_hash']
    params['d'+str(n)]=date;params['h'+str(n)]=checksum
    marks.append('(:d'+str(n)+',:h'+str(n)+')');wanted[(date,checksum)]=index
   async with engine.connect() as conn:
    rows=(await conn.execute(text('SELECT date_val,params_hash,result_json FROM `'+table+'` WHERE service_url=:url AND pair=:pair AND day_flag=:day AND (date_val,params_hash) IN ('+','.join(marks)+')'),params)).all()
   for date,checksum,raw in rows:
    value=_rj_decode(raw)
    if not isinstance(value,dict):raise RuntimeError('INIT_CACHE_PAYLOAD_INVALID')
    digest(value)
    found.add(wanted[(date,checksum)])
 return found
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
 if current.get('cache_role')=='reader-child':
  state.pop('publication_done',None);state.pop('publication_total',None)
 for key in ('publication_done','publication_total','cache_role','eml_prewarm','verified_done'):
  if key in current:state[key]=current[key]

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

def install(app,service_id,plan,compute,cache_read,peers=None,prepare_cache=None,*,plan_engine=None):
 """plan(cfg) -> {identity,tasks}; tasks contain exact existing /values kwargs.

 identity must prove loaded dataset completeness and include all semantic inputs.
 B1 owns the complete plan, computation, persistence and integrity verification.
 """
 app.state.init_contract=INIT_CONTRACT
 tasks=set()
 frozen={}
 async def run_plan(cfg):
  if cfg['node_index']!=0:raise RuntimeError('INIT_B1_ONLY')
  if plan_engine is None:
   return await plan(cfg)
  key=(cfg['run'],tuple(cfg['jobs']))
  prepared=await plan(cfg) if cfg['node_index']==0 else None
  p=await canonical_plan(plan_engine,service_id,cfg,prepared,cached=frozen.get(key))
  frozen[key]=p
  return p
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

 async def fill(directory,cfg,expected,lock):
  path=directory/'cache.json';state=json.loads(path.read_text()) if path.exists() else {}
  try:
   p=await run_plan(cfg)
   if (await asyncio.to_thread(digest,p['identity']))!=expected['identity'] or (await asyncio.to_thread(digest,p['tasks']))!=expected['plan_hash']:raise RuntimeError('INIT_INPUTS_CHANGED')
   selected=p['tasks']
   state=resume_empty_checkpoint(path,state,expected,isolated_namespace=bool(p.get('cache_namespace')),owned_lock=True)
   reuse_completed_writer=False
   if prepare_cache is not None and cfg['node_index']==0 and state.get('state')=='done':
    task_total=len(p['tasks']);selected_total=state.get('total')
    reuse_completed_writer=(
     state.get('error') is None and state.get('identity')==expected['identity'] and state.get('plan_hash')==expected['plan_hash'] and
     type(state.get('done')) is int and type(state.get('total')) is int and
     state['done']==state['total']==selected_total and 0<=selected_total<=task_total and state.get('cache_role')=='writer-brain1' and
     type(state.get('publication_done')) is int and type(state.get('publication_total')) is int and
     state['publication_done']==state['publication_total']==task_total
    )
    if not reuse_completed_writer:raise RuntimeError('INIT_COMPLETED_WRITER_CHECKPOINT_INVALID')
   # Old counters covered a distributed subset, not a prefix of the full plan.
   # Keep all durable rows/checkpoints; integrity verification restarts on B1.
   done=int(state.get('done',0)) if state.get('total')==len(selected) else 0
   if reuse_completed_writer:
    done=0;state.pop('verified_done',None)
   assert 0<=done<=len(selected)
   state.update(state='running',identity=expected['identity'],plan_hash=expected['plan_hash'],total=len(selected),done=done,error=None,updated_at=time.time())
   atomic(path,state)
   if prepare_cache is not None and not reuse_completed_writer:
    await prepare_cache(cfg,p,selected)
    retain_publication_progress(path,state)
   if reuse_completed_writer and plan_engine is not None and 'cache_locators' in p:
    if len(await verified_cache_indices(plan_engine,p))!=len(selected):raise RuntimeError('INIT_CACHE_READBACK_MISSING')
    state['verified_done']=len(selected)
   if state.get('verified_done')==len(selected):done=len(selected)
   if prepare_cache is None and cfg['node_index']==0:
    # Composite services use their existing values/cache implementation, on B1 only.
    for index,task in enumerate(p['tasks']):
     stored=await read_task(p,index)
     if stored is not None:
      digest(stored)
      state.update(cache_role='writer-brain1',publication_done=index+1,publication_total=len(p['tasks']),updated_at=time.time());atomic(path,state)
      continue
     response=await compute(task)
     if not isinstance(response,dict) or response.get('status')!='ok':raise RuntimeError('INIT_VALUES_FAILED: '+str(response.get('error','invalid response'))[:200])
     stored=await read_task(p,index)
     if stored is None or digest(stored)!=digest(response.get('payLoad')):raise RuntimeError('INIT_CACHE_READBACK_MISMATCH')
     state.update(cache_role='writer-brain1',publication_done=index+1,publication_total=len(p['tasks']),updated_at=time.time());atomic(path,state)
    # Each composite result was read back above, including reused rows.
    done=len(selected);state['done']=done;state['verified_done']=done
   for index in range(done,len(selected)):
    # B1 verifies every persisted result; no child or peer barrier participates.
    stored=await read_task(p,index)
    if not isinstance(stored,dict):raise RuntimeError('INIT_CACHE_READBACK_MISSING')
    digest(stored)  # Reject invalid/nonfinite payloads on every verifier.
    state.update(state='running',done=state['done']+1,wait_reason=None,updated_at=time.time());atomic(path,state)
   # No READY against a dataset/config changed while cache was being computed.
   after=await run_plan(cfg)
   if (await asyncio.to_thread(digest,after['identity']))!=expected['identity'] or (await asyncio.to_thread(digest,after['tasks']))!=expected['plan_hash']:raise RuntimeError('INIT_INPUTS_CHANGED_DURING_CACHE')
   state.update(state='done',done=len(selected),total=len(selected),updated_at=time.time());atomic(path,state)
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
  try:
   if cfg['node_index']!=0:raise RuntimeError('INIT_B1_ONLY')
   report('DATASETS')
   deadline=time.monotonic()+3600
   while True:
    try:
     p=await run_plan(cfg)
     expected={'identity':(await asyncio.to_thread(digest,p['identity'])),'plan_hash':(await asyncio.to_thread(digest,p['tasks'])),'total':len(p['tasks'])}
     report('DATASET_READY',**expected,dataset=p['summary'],worker_host=p.get('worker_host'))
     # B1 may publish independently of unavailable children. Readers use this
     # exact manifest rather than building competing local dataset identities.
     break
    except HTTPException as e:
     if e.status_code!=503 or time.monotonic()>deadline:raise
     # No cache work has started. Let normal data synchronization converge,
     # then rebuild the manifest; cache-stage identity checks stay strict.
     report('DATASETS',detail=str(e.detail));await asyncio.sleep(10)
   report('CACHE',**expected)
   cache_lock=open(directory/'cache.lock','a')
   fcntl.flock(cache_lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
   await fill(directory,cfg,expected,cache_lock)
   saved=json.loads((directory/'cache.json').read_text())
   if saved.get('state')!='done' or saved.get('done')!=saved.get('total'):raise RuntimeError(saved.get('error') or 'INIT_CACHE_INCOMPLETE')
   report('CACHE_VERIFIED',**expected,cache=saved)
   final=await run_plan(cfg)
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



def parse_transport_report(raw,job_id):
 envelope=json.loads(raw[len('BRAIN_SHELL_V1:'):]) if raw.startswith('BRAIN_SHELL_V1:') else {}
 if not isinstance(envelope,dict):raise RuntimeError('INIT_TRANSPORT_ENVELOPE_INVALID')
 state={'node':job_id,'stage':'QUEUED'}
 stdout=envelope.get('stdout','')
 if not isinstance(stdout,str):raise RuntimeError('INIT_TRANSPORT_ENVELOPE_INVALID')
 lines=stdout.splitlines()
 for index,line in enumerate(lines):
  if not line.startswith('BRAIN_INIT:'):continue
  payload=line[len('BRAIN_INIT:'):]
  try:reported=json.loads(payload)
  except json.JSONDecodeError as exc:
   # A bounded tail may end inside one progress record. Ignore only the
   # final EOF-incomplete record when the transport explicitly says it truncated;
   # malformed complete records and the outer envelope still fail closed.
   incomplete_eof=exc.pos==len(payload) or exc.msg.startswith('Unterminated string')
   if envelope.get('truncated') is True and index==len(lines)-1 and not stdout.endswith(('\n','\r')) and payload.lstrip().startswith('{') and incomplete_eof:continue
   raise RuntimeError('INIT_TRANSPORT_STATUS_INVALID')
  if not isinstance(reported,dict):raise RuntimeError('INIT_TRANSPORT_STATUS_INVALID')
  state.update(reported)
 return envelope,state

def install_framework(app,s,model_module,values,refresh_rates,rates_table,values_params,cutoff,gate,engine_for,fill_worker=None):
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
     for n,r in enumerate(rows):
      for slot in slots:todo.append(dict(slot,pair=pair,day=day,date=r['date'].strftime('%Y-%m-%d %H:%M:%S')))
      if n%128==0:await asyncio.sleep(0)
   if not todo:raise HTTPException(503,'No cache tasks')
   causal_prefix=getattr(s,'DATASET_SNAPSHOT_IDENTITY','strict')=='causal_prefix'
   revision=(s.snapshot_revision_for_asof(end) if causal_prefix else s.snapshot_cache_revision)
   dataset_identity=(s.dynamic_poller.cache_token(asof=end) if causal_prefix else digest(s.dataset))
   identity={'service':s.SERVICE_ID,'config':cfg['config_sha'],'dataset':dataset_identity,'weights':s.weight_codes,'contexts':digest(sorted((str(k),v) for k,v in s.ctx_index.items())),'urls':s.url_map,'history':digest(histories),'slots':slots,'extra':extra,'revision':revision,'model_code':hashlib.sha256(pathlib.Path(model_module.__file__).read_bytes()).hexdigest(),'framework_code':hashlib.sha256(pathlib.Path(engine_for.__code__.co_filename).read_bytes()).hexdigest()}
   import socket
   with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as route:
    route.connect((s.engine_super.url.host,int(s.engine_super.url.port or 3306)));worker_host=route.getsockname()[0]
   locators=[]
   for task in todo:
    slots={k:task[k] for k in ('type','var','param')}
    params=(values_params(slots,asof=datetime.datetime.fromisoformat(task['date'])) if causal_prefix else values_params(slots))
    locators.append({'params':params,'params_hash':cache_hash(params),'service_url':s.service_url,'table':s.cache_table})
   return {'worker_host':worker_host,'identity':identity,'tasks':todo,'cache_locators':locators,'cache_namespace':revision if not s.CACHE_LEGACY_COMPATIBLE else None,'summary':{'loaded_rows':len(s.dataset),'source_rows':expected,'custom_dataset':extra,'weights':len(s.weight_codes),'date_from':str(start),'date_to':str(end),'tasks':len(todo)}}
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
 async def prepare_cache(cfg,p,selected):
  path=ROOT/str(s.SERVICE_ID)/cfg['run']/'cache.json'
  if s.cache_writer:
   # Reuse the normal B1-only, batched, resumable cache filler. No child /values.
   if s.fill_task and not s.fill_task.done():raise RuntimeError('INIT_CACHE_FILL_BUSY')
   tasks=p['tasks']
   scope=lambda key:list(dict.fromkeys(t[key] for t in tasks))
   published=0
   publishing_group=False
   task_indices={canonical(t):i for i,t in enumerate(tasks)}
   s.fill_status=dict(state='running',done=0,skipped=0,total=len(tasks),errors=0)
   async def fill_owned():
    nonlocal published,publishing_group
    pending=tasks
    if 'cache_locators' in p:
     existing=await verified_cache_indices(s.engine_cache,p)
     published=len(existing)
     pending=[task for index,task in enumerate(tasks) if index not in existing]
     s.fill_status=dict(state='running',done=published,skipped=0,total=len(tasks),errors=0)
     if not pending:
      s.fill_status.update(state='done',verified_done=len(tasks))
      return
    # Publish exact ready groups with the existing filler. Checkpoint identities
    # and model mathematics stay unchanged; no second whole-plan publication.
    if getattr(model_module,'USE_EML_VALUES',False):
     from brain_eml.init_batch import prewarm
     async def publish(ready):
      nonlocal published,publishing_group
      progress=(s.fill_status or {}).get('eml_prewarm')
      publishing_group=True
      try:
       await fill_worker(list(dict.fromkeys(t['pair'] for t in ready)),list(dict.fromkeys(t['day'] for t in ready)),
        min(t['date'] for t in ready),max(t['date'] for t in ready),
        list(dict.fromkeys(t['type'] for t in ready)),list(dict.fromkeys(t['param'] for t in ready)),
        s.FILL_BATCH_MODEL_SIZE,planned_tasks=ready,init_mode=True)
      finally:publishing_group=False
      status=s.fill_status or {}
      if status.get('state')!='done' or status.get('errors',0) or status.get('done',0)+status.get('skipped',0)!=len(ready):
       raise RuntimeError('INIT_CACHE_FILL_FAILED: '+str(status.get('error',status.get('state'))))
      if 'cache_locators' in p:
       partial=dict(tasks=ready,cache_locators=[p['cache_locators'][task_indices[canonical(t)]] for t in ready])
       if len(await verified_cache_indices(s.engine_cache,partial))!=len(ready):raise RuntimeError('INIT_CACHE_READBACK_MISSING')
      published+=len(ready)
      s.fill_status=dict(state='running',done=published,skipped=0,total=len(tasks),errors=0,eml_prewarm=progress)
     if await prewarm(model_module,s,pending,rates_table,gate,publish):
      s.fill_status.update(state='done',verified_done=len(tasks) if 'cache_locators' in p else None)
      return
    await fill_worker(scope('pair'),scope('day'),
     min(t['date'] for t in tasks),max(t['date'] for t in tasks),
     scope('type'),scope('param'),s.FILL_BATCH_MODEL_SIZE,init_mode=True)
    if 'cache_locators' in p:
     if len(await verified_cache_indices(s.engine_cache,p))!=len(tasks):raise RuntimeError('INIT_CACHE_READBACK_MISSING')
     s.fill_status['verified_done']=len(tasks)
   owned_fill=s.fill_task=asyncio.create_task(fill_owned())
   def report():
    current=s.fill_status or {}
    state=json.loads(path.read_text()) if path.exists() else {}
    count=int(current.get('done',0))+int(current.get('skipped',0))
    if publishing_group:count+=published
    count=max(published,count) if getattr(model_module,'USE_EML_VALUES',False) else count
    state.update(cache_role='writer-brain1',publication_done=count,verified_done=current.get('verified_done'),
     publication_total=len(tasks),eml_prewarm=current.get('eml_prewarm') or state.get('eml_prewarm'),updated_at=time.time());atomic(path,state)
   try:
    while not owned_fill.done():
     report();await asyncio.sleep(5)
    await owned_fill
    report()
    status=s.fill_status or {}
    if status.get('state')!='done' or status.get('errors',0) or status.get('total')!=len(tasks):raise RuntimeError('INIT_CACHE_FILL_FAILED: '+str(status.get('error',status.get('state'))))
   except BaseException:
    # Only the fill task owned by this Init; never another model or training job.
    if not owned_fill.done():owned_fill.cancel()
    await asyncio.gather(owned_fill,return_exceptions=True)
    raise
  else:
   raise RuntimeError('INIT_B1_CACHE_WRITER_REQUIRED')
 install(app,s.SERVICE_ID,plan,compute,cache_read,prepare_cache=prepare_cache if fill_worker is not None else None,plan_engine=s.engine_cache)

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
 install(app,sid,plan,compute,cache_read,plan_engine=local)
