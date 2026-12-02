import unittest,tempfile,pathlib,sys,json,time,asyncio
from unittest import mock
from fastapi import FastAPI,HTTPException
from fastapi.testclient import TestClient
sys.path.insert(0,str(pathlib.Path(__file__).resolve().parents[1]/'shared'))
import service_init as impl

class ComputeReadTimeoutTests(unittest.TestCase):
 def test_existing_default_and_opt_in(self):
  self.assertEqual(impl.compute_read_timeout({}),300.)
  self.assertEqual(impl.compute_read_timeout({'init':{'compute_read_timeout_seconds':900}}),900.)
 def test_invalid_budget_rejected(self):
  for value in (True,0,-1,3601,'900',float('inf'),float('nan')):
   with self.subTest(value=value),self.assertRaises(ValueError):
    impl.compute_read_timeout({'init':{'compute_read_timeout_seconds':value}})

class InitTests(unittest.TestCase):
 def setUp(self):
  self.tmp=tempfile.TemporaryDirectory();impl.ROOT=pathlib.Path(self.tmp.name);self.run='a'*32;self.sid=9101
  self.dir=impl.ROOT/str(self.sid)/self.run;self.dir.mkdir(parents=True,mode=0o700)
  self.dir.parent.chmod(0o700);impl.ROOT.chmod(0o700)
  self.cfg={'actor':999,'model':self.sid,'run':self.run,'token':'token','node_index':0,'jobs':[1,2,3,4]}
  self.req=self.dir/'request.json';self.req.write_text(json.dumps(self.cfg));self.req.chmod(0o600)
  self.calls=[];self.cache={};self.inject_failure=None;self.bad_peers=False;self.bad_readback=False;self.identity='fixed';self.incomplete=False;self.peer_handler=None
  async def plan(cfg):
   if self.incomplete:raise HTTPException(503,'Dataset source has 16 rows but only 8 loaded')
   return {'identity':self.identity,'tasks':[{'i':i} for i in range(16)],'summary':{'loaded':16,'source':16}}
  async def compute(task):
   if task['i']==self.inject_failure:raise RuntimeError('Injected transient failure')
   self.calls.append(task['i']);self.cache[task['i']]={'x':task['i']};await asyncio.sleep(.01)
   return {'status':'ok','payLoad':self.cache[task['i']]}
  async def read(task):return None if self.bad_readback else self.cache.get(task['i'])
  async def peers(cfg):
   p=self.dir/'init.json';state=json.loads(p.read_text()) if p.exists() else {}
   rows=[dict(state,node=i,transport_job_id=job) for i,job in enumerate(cfg['jobs'])]
   if self.peer_handler:return await self.peer_handler(cfg,state,rows)
   if self.bad_peers:rows[3]['identity']='different'
   return rows
  app=FastAPI();impl.install(app,self.sid,plan,compute,read,peers);self.client=TestClient(app);self.client.__enter__()
  self.headers={'x-brain-init-token':'token'};self.url='/brain_init/start?run='+self.run
 def tearDown(self):self.client.__exit__(None,None,None);self.tmp.cleanup()
 def state(self):return self.client.get('/brain_init/status?run='+self.run,headers=self.headers).json()['init']
 def wait(self,stage):
  for _ in range(200):
   s=self.state()
   if s['stage']==stage:return s
   time.sleep(.01)
  self.fail(str(s))
 def start(self):return self.client.post(self.url,headers=self.headers)
 def run_writer_checkpoint(self,checkpoint,run,expected_stage):
  self.run=run;self.cfg.update(node_index=0,run=run)
  self.dir=impl.ROOT/str(self.sid)/run;self.dir.mkdir(mode=0o700)
  self.req=self.dir/'request.json';self.req.write_text(json.dumps(self.cfg));self.req.chmod(0o600)
  impl.atomic(self.dir/'cache.json',checkpoint)
  self.url='/brain_init/start?run='+run
  calls=[]
  async def prepare(cfg,p,selected):
   calls.append(len(selected));path=self.dir/'cache.json';state=json.loads(path.read_text())
   state.update(cache_role='writer-brain1',publication_done=len(p['tasks']),publication_total=len(p['tasks']));impl.atomic(path,state)
  async def plan(cfg):return {'identity':self.identity,'tasks':[{'i':i} for i in range(16)],'summary':{}}
  async def compute(task):return {'status':'ok','payLoad':{'x':task['i']}}
  async def cache_read(task):return {'x':task['i']}
  async def peers(cfg):
   path=self.dir/'init.json';status=json.loads(path.read_text()) if path.exists() else {}
   return [dict(status,node=i,transport_job_id=job) for i,job in enumerate(cfg['jobs'])]
  app=FastAPI();impl.install(app,self.sid,plan,compute,cache_read,peers,prepare)
  old_client=self.client
  with TestClient(app) as client:
   self.client=client
   try:self.start();state=self.wait(expected_stage)
   finally:self.client=old_client
  return state,calls
 def writer_checkpoint(self,**changes):
  tasks=[{'i':i} for i in range(16)];selected_total=4;task_total=16
  state={'state':'done','identity':impl.digest(self.identity),'plan_hash':impl.digest(tasks),'done':selected_total,'total':selected_total,'cache_role':'writer-brain1','publication_done':task_total,'publication_total':task_total}
  state.update(changes);return state
 def test_complete_writer_checkpoint_skips_cache_preparation(self):
  state,calls=self.run_writer_checkpoint(self.writer_checkpoint(),'b'*32,'READY')
  self.assertEqual(state['cache']['done'],4);self.assertEqual(calls,[])
 def test_completed_writer_checkpoint_rejects_bad_scope_and_progress(self):
  invalid=(self.writer_checkpoint(publication_done=15),self.writer_checkpoint(done='4'),self.writer_checkpoint(plan_hash='different'),self.writer_checkpoint(error='stale error'))
  for index,checkpoint in enumerate(invalid):
   with self.subTest(index=index):
    state,calls=self.run_writer_checkpoint(checkpoint,'c'*31+format(index,'x'),'ERROR')
    self.assertFalse(calls)
    self.assertTrue(any(token in state['error'] for token in ('INIT_COMPLETED_WRITER_CHECKPOINT_INVALID','INIT_CHECKPOINT_IDENTITY_CONFLICT')))
 def test_noncompleted_writer_checkpoints_use_standard_prepare_path(self):
  for index,checkpoint_state in enumerate(('error','interrupted','running')):
   with self.subTest(state=checkpoint_state):
    state,calls=self.run_writer_checkpoint(self.writer_checkpoint(state=checkpoint_state,done=0,publication_done=0),'d'*31+format(index,'x'),'READY')
    self.assertEqual(calls,[4]);self.assertEqual(state['cache']['done'],4)
 def test_child_only_reads_canonical_cache(self):
  self.cfg['node_index']=2;self.req.write_text(json.dumps(self.cfg))
  self.cache.update({i:{'x':i} for i in range(16)})
  self.start();s=self.wait('READY');self.assertEqual(s['cache']['done'],4);self.assertEqual(self.calls,[])
 def test_canonical_writer_uses_transport_job_not_node_id_or_list_order(self):
  reports=[{'transport_job_id':4,'node':15},{'transport_job_id':1,'node':12},{'transport_job_id':3,'node':14},{'transport_job_id':2,'node':13}]
  self.assertEqual(impl.canonical_writer_report(reports,self.cfg)['node'],12)
 def test_canonical_writer_mapping_fails_closed(self):
  with self.assertRaisesRegex(RuntimeError,'INIT_CANONICAL_WRITER_MAPPING_INVALID'):
   impl.canonical_writer_report([{'transport_job_id':1}]*4,self.cfg)
 def test_transport_parser_ignores_only_final_truncated_record(self):
  valid={'stage':'CACHE','identity':'i'}
  raw='BRAIN_SHELL_V1:'+json.dumps({'truncated':True,'stdout':'BRAIN_INIT:'+json.dumps(valid)+'\nBRAIN_INIT:{"stage":"CACHE","cache":{'})
  envelope,state=impl.parse_transport_report(raw,1)
  self.assertTrue(envelope['truncated']);self.assertEqual(state['identity'],'i')
  with self.assertRaises(json.JSONDecodeError):impl.parse_transport_report('BRAIN_SHELL_V1:{bad',1)
  malformed='BRAIN_SHELL_V1:'+json.dumps({'truncated':False,'stdout':'BRAIN_INIT:{bad'})
  with self.assertRaisesRegex(RuntimeError,'INIT_TRANSPORT_STATUS_INVALID'):impl.parse_transport_report(malformed,1)
  nonfinal='BRAIN_SHELL_V1:'+json.dumps({'truncated':True,'stdout':'BRAIN_INIT:{bad\nBRAIN_INIT:'+json.dumps(valid)})
  with self.assertRaisesRegex(RuntimeError,'INIT_TRANSPORT_STATUS_INVALID'):impl.parse_transport_report(nonfinal,1)
  complete_bad='BRAIN_SHELL_V1:'+json.dumps({'truncated':True,'stdout':'BRAIN_INIT:{bad\n'})
  with self.assertRaisesRegex(RuntimeError,'INIT_TRANSPORT_STATUS_INVALID'):impl.parse_transport_report(complete_bad,1)
  non_object='BRAIN_SHELL_V1:'+json.dumps({'truncated':True,'stdout':'BRAIN_INIT:null'})
  with self.assertRaisesRegex(RuntimeError,'INIT_TRANSPORT_STATUS_INVALID'):impl.parse_transport_report(non_object,1)
 def test_cache_barrier_waits_for_child_error_then_recovers(self):
  self.cfg['node_index']=2;self.req.write_text(json.dumps(self.cfg))
  self.cache.update({i:{'x':i} for i in range(16)})
  identity=impl.digest('fixed');plan_hash=impl.digest([{'i':i} for i in range(16)]);polls={'cache':0}
  async def peer_handler(cfg,state,rows):
   if state.get('stage')=='DATASET_READY':return [dict(r,stage='DATASET_READY',identity=identity,plan_hash=plan_hash,total=16) for r in rows]
   if state.get('stage')=='CACHE_VERIFIED':
    polls['cache']+=1
    if polls['cache']==1:
     return [dict(r,stage='ERROR',error='prior child wait timed out') if r['transport_job_id']==cfg['jobs'][1] else dict(r,stage='CACHE_VERIFIED',identity=identity,plan_hash=plan_hash,total=16) for r in rows]
    return [dict(r,stage='CACHE_VERIFIED',identity=identity,plan_hash=plan_hash,total=16) for r in rows]
   return [dict(r,stage='CACHE',identity=identity,plan_hash=plan_hash,total=16) for r in rows]
  self.peer_handler=peer_handler
  real_sleep=asyncio.sleep
  async def fast_sleep(_seconds):await real_sleep(.001)
  with mock.patch.object(impl.asyncio,'sleep',fast_sleep):
   self.start();s=self.wait('READY')
  self.assertGreaterEqual(polls['cache'],2);self.assertEqual(s['cache']['done'],4);self.assertEqual(self.calls,[])
 def test_child_wait_ignores_sibling_error_while_canonical_writer_advances(self):
  self.cfg['node_index']=2;self.req.write_text(json.dumps(self.cfg))
  identity=impl.digest('fixed');plan_hash=impl.digest([{'i':i} for i in range(16)])
  polls={'n':0}
  async def peer_handler(cfg,state,rows):
   polls['n']+=1
   if polls['n']==1:
    return [dict(r,stage='DATASET_READY',identity=identity,plan_hash=plan_hash,total=16) for r in rows]
   if polls['n']>=4:
    return [dict(r,stage='CACHE_VERIFIED',identity=identity,plan_hash=plan_hash,total=16) for r in rows]
   out=[]
   for r in rows:
    if r['transport_job_id']==cfg['jobs'][0]:out.append(dict(r,stage='CACHE',identity=identity,plan_hash=plan_hash,total=16,cache={'publication_done':245026+polls['n'],'eml_prewarm':{'checkpoints_done':7}}))
    elif r['transport_job_id']==cfg['jobs'][2]:out.append(dict(r,stage='ERROR',error='prior child wait timed out'))
    else:out.append(dict(r,stage='CACHE',identity=identity,plan_hash=plan_hash,total=16))
   if polls['n']>=3:self.cache.update({i:{'x':i} for i in (2,6,10,14)})
   return out
  self.peer_handler=peer_handler
  real_sleep=asyncio.sleep
  async def fast_sleep(_seconds):await real_sleep(.001)
  with mock.patch.object(impl.asyncio,'sleep',fast_sleep):
   self.start();s=self.wait('READY')
  self.assertGreaterEqual(polls['n'],3);self.assertEqual(s['cache']['done'],4);self.assertEqual(self.calls,[])
 def test_child_wait_fails_when_canonical_writer_errors(self):
  self.cfg['node_index']=2;self.req.write_text(json.dumps(self.cfg))
  identity=impl.digest('fixed');plan_hash=impl.digest([{'i':i} for i in range(16)])
  async def peer_handler(cfg,state,rows):
   if state.get('stage')=='DATASET_READY':return [dict(r,stage='DATASET_READY',identity=identity,plan_hash=plan_hash,total=16) for r in rows]
   return [dict(r,stage='ERROR',error='writer failed') if r['transport_job_id']==cfg['jobs'][0] else dict(r,stage='CACHE') for r in rows]
  self.peer_handler=peer_handler
  real_sleep=asyncio.sleep
  async def fast_sleep(_seconds):await real_sleep(.001)
  with mock.patch.object(impl.asyncio,'sleep',fast_sleep):
   self.start();s=self.wait('ERROR')
  self.assertIn('Init cache publisher failed',s['error'])
 def test_partial_canonical_cache_is_reused_by_owner(self):
  self.cache.update({i:{'x':i} for i in range(8)})
  self.start();self.wait('READY');self.assertEqual(self.calls,list(range(8,16)))
 def test_unauthorized(self):self.assertEqual(self.client.post(self.url).status_code,403)
 def test_wrong_actor(self):
  self.cfg['actor']=1;self.req.write_text(json.dumps(self.cfg));self.assertEqual(self.start().status_code,403)
 def test_unsafe_permissions(self):self.req.chmod(0o644);self.assertEqual(self.start().status_code,403)
 def test_symlink(self):
  target=self.dir/'other.json';self.req.rename(target);self.req.symlink_to(target);self.assertEqual(self.start().status_code,403)
 def test_invalid_run(self):self.assertEqual(self.client.get('/brain_init/status?run=../a',headers=self.headers).status_code,400)
 def test_full_cycle_and_partition(self):
  self.start();s=self.wait('READY');self.assertEqual(s['cache']['done'],4);self.assertEqual(self.calls,list(range(16)))
 def test_duplicate_and_ready_noop(self):
  self.start();self.start();self.wait('READY');self.start();self.assertEqual(self.calls,list(range(16)))
 def test_resume_only_unfinished(self):
  self.inject_failure=4;self.start();s=self.wait('ERROR');self.assertEqual(s['cache']['done'],0)
  self.inject_failure=None;self.start();self.wait('READY');self.assertEqual(self.calls,list(range(16)))
 def test_data_mismatch_blocks_cache(self):
  self.bad_peers=True;self.start()
  for _ in range(200):
   if 'converging' in str(self.state().get('detail')):break
   time.sleep(.01)
  self.assertIn('converging',str(self.state().get('detail')));self.assertEqual(self.calls,[])
  self.bad_peers=False
  # The existing 10s readiness interval is intentional, without a new Init job.
  for _ in range(1500):
   if self.state()['stage']=='READY':break
   time.sleep(.01)
  self.assertEqual(self.state()['stage'],'READY');self.assertEqual(self.calls,list(range(16)))
 def test_readback_required(self):
  self.bad_readback=True;self.start();s=self.wait('ERROR');self.assertIn('READBACK',s['error']);self.assertEqual(s['cache']['done'],0)
 def test_completeness_failure(self):
  self.incomplete=True;r=self.client.get('/brain_init/manifest?run='+self.run,headers=self.headers);self.assertEqual(r.status_code,503);self.assertEqual(self.calls,[])
 def test_no_model_training_or_reset_calls(self):
  source=pathlib.Path(impl.__file__).read_text();self.assertNotIn('UPDATE brain_models',source);self.assertNotIn('TRUNCATE',source);self.assertNotIn('DELETE FROM',source)

if __name__=='__main__':unittest.main(verbosity=2)

class EmptyCheckpointTests(unittest.TestCase):
 def test_failed_zero_result_retry_archives_original(self):
  with tempfile.TemporaryDirectory() as d:
   p=pathlib.Path(d)/'cache.json';state={'state':'error','done':0,'identity':'old','plan_hash':'p','error':'resource guard'};impl.atomic(p,state)
   self.assertEqual(impl.resume_empty_checkpoint(p,state,{'identity':'new','plan_hash':'p'}),{})
   receipts=list(pathlib.Path(d).glob('cache.json.failed-*.json'));self.assertEqual(len(receipts),1)
   self.assertEqual(json.loads(receipts[0].read_text()),state)
   self.assertEqual(json.loads(p.read_text()),state)
 def test_completed_or_running_or_unknown_work_stays_protected(self):
  with tempfile.TemporaryDirectory() as d:
   p=pathlib.Path(d)/'cache.json'
   for partial in ({'state':'error','done':1},{'state':'running','done':0},{'state':'error','done':0,'publication_done':1},{'state':'error'}):
    with self.assertRaisesRegex(RuntimeError,'INIT_CHECKPOINT_IDENTITY_CONFLICT'):
     impl.resume_empty_checkpoint(p,dict(partial,identity='old',plan_hash='p'),{'identity':'new','plan_hash':'p'})
   self.assertEqual(list(pathlib.Path(d).iterdir()),[])
 def test_unchanged_checkpoint_is_reused(self):
  state={'state':'error','done':10,'identity':'same','plan_hash':'p'}
  self.assertIs(impl.resume_empty_checkpoint(pathlib.Path('/unused'),state,{'identity':'same','plan_hash':'p'}),state)

class PublicationProgressTests(unittest.TestCase):
 def test_publisher_counts_survive_a_stale_local_error_state(self):
  with tempfile.TemporaryDirectory() as d:
   p=pathlib.Path(d)/'cache.json';state={'identity':'i','plan_hash':'p','done':0}
   impl.atomic(p,dict(state,publication_done=17,publication_total=100))
   impl.retain_publication_progress(p,state)
   self.assertEqual(state['publication_done'],17);self.assertEqual(state['publication_total'],100)
   self.assertEqual(impl.resume_empty_checkpoint(p,dict(state,state='error'),{'identity':'new','plan_hash':'p'},isolated_namespace=True),{})
   receipt=list(pathlib.Path(d).glob('cache.json.failed-*.json'))
   self.assertEqual(len(receipt),1)
   self.assertEqual(json.loads(receipt[0].read_text())['publication_done'],17)
   self.assertEqual(json.loads(p.read_text())['publication_done'],17)
 def test_other_identity_counters_are_not_adopted(self):
  with tempfile.TemporaryDirectory() as d:
   p=pathlib.Path(d)/'cache.json';state={'identity':'i','plan_hash':'p','done':0}
   impl.atomic(p,{'identity':'other','plan_hash':'p','publication_done':99})
   impl.retain_publication_progress(p,state);self.assertNotIn('publication_done',state)

class ChangedTaskPlanProtectionTests(unittest.TestCase):
 def test_partial_publication_cannot_change_task_plan(self):
  state={'state':'error','done':0,'publication_done':17,'identity':'old','plan_hash':'old-plan'}
  with self.assertRaisesRegex(RuntimeError,'INIT_CHECKPOINT_IDENTITY_CONFLICT'):
   impl.resume_empty_checkpoint(pathlib.Path('/unused'),state,{'identity':'new','plan_hash':'new-plan'})

class InterruptedCheckpointTests(unittest.TestCase):
 def test_unverified_interrupted_namespace_is_archived(self):
  with tempfile.TemporaryDirectory() as d:
   p=pathlib.Path(d)/'cache.json';state=dict(state='interrupted',done=0,publication_done=123,identity='old',plan_hash='p');impl.atomic(p,state)
   self.assertEqual(impl.resume_empty_checkpoint(p,state,dict(identity='new',plan_hash='p'),isolated_namespace=True),{})
   self.assertEqual(json.loads(p.read_text()),state)
   self.assertEqual(len(list(pathlib.Path(d).glob('cache.json.failed-*.json'))),1)
 def test_verified_interrupted_work_stays_protected(self):
  state=dict(state='interrupted',done=1,publication_done=123,identity='old',plan_hash='p')
  with self.assertRaisesRegex(RuntimeError,'INIT_CHECKPOINT_IDENTITY_CONFLICT'):
   impl.resume_empty_checkpoint(pathlib.Path('/unused'),state,dict(identity='new',plan_hash='p'),isolated_namespace=True)


class FailedVerificationRecheckTests(unittest.TestCase):
 def test_partial_failed_reads_are_archived_not_reused_under_new_identity(self):
  with tempfile.TemporaryDirectory() as d:
   p=pathlib.Path(d)/'cache.json';state=dict(state='error',done=152,total=71220,identity='old',plan_hash='p',cache_role='reader-child');impl.atomic(p,state)
   self.assertEqual(impl.resume_empty_checkpoint(p,state,dict(identity='new',plan_hash='p'),isolated_namespace=True,owned_lock=True),{})
   self.assertEqual(json.loads(p.read_text()),state)
   self.assertEqual(json.loads(next(pathlib.Path(d).glob('cache.json.failed-*.json')).read_text()),state)
 def test_lock_namespace_failure_and_same_plan_are_all_required(self):
  base=dict(state='error',done=150,identity='old',plan_hash='p')
  for state,options,plan in [(base,dict(isolated_namespace=True),'p'),(base,dict(owned_lock=True),'p'),(dict(base,state='running'),dict(isolated_namespace=True,owned_lock=True),'p'),(dict(base,state='done'),dict(isolated_namespace=True,owned_lock=True),'p'),(base,dict(isolated_namespace=True,owned_lock=True),'other')]:
   with self.assertRaisesRegex(RuntimeError,'INIT_CHECKPOINT_IDENTITY_CONFLICT'):
    impl.resume_empty_checkpoint(pathlib.Path('/unused'),state,dict(identity='new',plan_hash=plan),**options)
