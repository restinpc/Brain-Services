import asyncio,threading,unittest,sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from brain_eml import init_batch as impl
from brain_eml.b1_pool import B1Pool

class Gate:
 def read(self):return self
 async def __aenter__(self):return self
 async def __aexit__(self,*args):pass

class Prewarm(unittest.IsolatedAsyncioTestCase):
 async def test_disabled_has_no_work_or_source_changes(self):
  s=SimpleNamespace(fill_status={'old':1})
  with patch.object(impl,'runtime_settings',return_value={}),patch.object(impl,'capture') as cap:
   await impl.prewarm(object(),s,[],None,Gate());cap.assert_not_called()
  self.assertEqual(s.fill_status,{'old':1})
 async def test_pins_source_checks_every_group_and_counts_all_tasks(self):
  s=SimpleNamespace(fill_status={});tasks=[1,2,3]
  def groups(model,snapshot,progress):progress['workers']=2;yield [1];yield [2,3]
  with patch.object(impl,'runtime_settings',return_value={'init_optimized':True}),patch.object(impl,'capture',return_value='snapshot'),patch.object(impl,'batches',side_effect=groups),patch.object(impl,'still_current',return_value=True) as check:
   await impl.prewarm(object(),s,tasks,None,Gate())
  self.assertEqual(s.fill_status['eml_prewarm'],{'state':'done','done':3,'total':3,'max_workers':32,'workers':2,'checkpoints_done':0,'jobs':0})
  self.assertEqual(check.call_count,3)
 async def test_changed_source_fails_before_publication(self):
  s=SimpleNamespace(fill_status={})
  with patch.object(impl,'runtime_settings',return_value={'init_optimized':True}),patch.object(impl,'capture',return_value=object()),patch.object(impl,'batches',side_effect=lambda *a:(row for row in [[1]])),patch.object(impl,'still_current',return_value=False):
   with self.assertRaisesRegex(RuntimeError,'SNAPSHOT_CHANGED'):await impl.prewarm(object(),s,[1],None,Gate())
  self.assertEqual(s.fill_status['eml_prewarm']['done'],0)
 async def test_cancel_drains_native_fit_before_generator_close(self):
  entered=threading.Event();release=threading.Event();closed=threading.Event();s=SimpleNamespace(fill_status={})
  def groups(*args):
   try:entered.set();release.wait(5);yield [1]
   finally:closed.set()
  with patch.object(impl,'runtime_settings',return_value={'init_optimized':True}),patch.object(impl,'capture',return_value=object()),patch.object(impl,'batches',side_effect=groups),patch.object(impl,'still_current',return_value=True):
   task=asyncio.create_task(impl.prewarm(object(),s,[1],None,Gate()))
   await asyncio.to_thread(entered.wait,5);task.cancel();await asyncio.sleep(.01)
   self.assertFalse(task.done());release.set()
   with self.assertRaises(asyncio.CancelledError):await task
  self.assertTrue(closed.is_set())

class Pool(unittest.TestCase):
 def test_prefix_kernel_is_only_generated_capture_extension(self):
  import importlib.util
  root=Path(__file__).resolve().parents[1]
  spec=importlib.util.spec_from_file_location('prefix_generator',root/'tests/fixtures/eml_prefix_generator.py');module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
  generated=module.generate((root/'shared/brain_eml/engine.py').read_text(encoding='utf-8').encode())
  self.assertEqual(generated.strip(),(root/'shared/brain_eml/prefix_solver.py').read_text(encoding='utf-8').strip())
 def test_dynamic_memory_pressure_retains_jobs_and_reserve(self):
  pool=B1Pool(cache_writer=True,max_workers=1,per_fit_mib=10,memory_budget_mib=10,reserve_mib=10,cpu_limit=1,available=100)
  pool.settings.pop('available')
  with patch('brain_eml.b1_pool.available_mib',side_effect=[100,5]):
   it=pool.run([1,2],lambda x:x);self.assertEqual(next(it),(1,1))
   with self.assertRaisesRegex(MemoryError,'preserve host reserve'):next(it)

class ChildWait(unittest.IsolatedAsyncioTestCase):
 async def probe(self,progress):
  import ast,json,tempfile,types
  import service_init as init
  with tempfile.TemporaryDirectory() as tmp:
   directory=Path(tmp);clock=[0.];reads=[0];calls=[0];tasks=[{'i':i} for i in range(4)]
   plan_data=dict(identity='fixed',tasks=tasks,cache_namespace='isolated')
   async def plan(cfg):return plan_data
   async def cache_read(task):
    reads[0]+=1
    return {'x':7} if reads[0]>=4 else None
   async def peers(cfg):
    calls[0]+=1
    return [dict(stage='CACHE',updated_at=clock[0],cache={'eml_prewarm':{'checkpoints_done':calls[0] if progress else 0}}) for _ in range(4)]
   async def sleep(seconds):clock[0]+=2000
   outer=next(n for n in ast.parse(Path(init.__file__).read_text()).body if isinstance(n,ast.FunctionDef) and n.name=='install')
   body=next(n for n in outer.body if isinstance(n,ast.AsyncFunctionDef) and n.name=='fill')
   env=dict(init.__dict__,plan=plan,prepare_cache=None,cache_read=cache_read,peers=peers,time=types.SimpleNamespace(time=lambda:clock[0],monotonic=lambda:clock[0]),asyncio=types.SimpleNamespace(to_thread=asyncio.to_thread,sleep=sleep,CancelledError=asyncio.CancelledError),fcntl=types.SimpleNamespace(flock=lambda *a:None,LOCK_UN=8))
   exec(compile(ast.Module(body=[body],type_ignores=[]),'actual-init-fill','exec'),env)
   expected=dict(identity=init.digest('fixed'),plan_hash=init.digest(tasks))
   await env['fill'](directory,dict(node_index=1),expected,types.SimpleNamespace(close=lambda:None))
   return json.loads((directory/'cache.json').read_text())
 async def test_real_checkpoint_progress_extends_reader_wait(self):
  result=await self.probe(True);self.assertEqual(result['state'],'done');self.assertEqual(result['done'],1)
 async def test_heartbeat_alone_does_not_extend_reader_wait(self):
  result=await self.probe(False);self.assertEqual(result['state'],'error');self.assertIn('WAIT_TIMEOUT',result['error'])

if __name__=='__main__':unittest.main()
