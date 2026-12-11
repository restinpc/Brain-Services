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
 async def test_publisher_pins_only_closed_history_and_rejects_revisions(self):
  import numpy as np
  from datetime import datetime
  from unittest.mock import AsyncMock
  base=int(datetime(2025,1,1).timestamp())
  task=dict(pair=1,day=0,date=datetime.fromtimestamp(base+7200).isoformat())
  old=(base+np.array([0,3600,7200]),np.ones(3),np.ones(3))
  snapshot=SimpleNamespace(rates={(1,0):old})
  for revised in (False,True):
   live=tuple(a.copy() for a in old);live[2][0 if revised else 2]=2.
   s=SimpleNamespace(fill_status={},np_rates={'h':live})
   model=SimpleNamespace(_rate_arrays=lambda d:d['np_rates']);publish=AsyncMock()
   with patch.object(impl,'runtime_settings',return_value={'init_optimized':True}),patch.object(impl,'capture',return_value=snapshot),patch.object(impl,'batches',side_effect=lambda *a:(x for x in [[task]])),patch.object(impl,'still_current',return_value=True):
    if revised:
     with self.assertRaisesRegex(RuntimeError,'RATES_CHANGED'):await impl.prewarm(model,s,[task],lambda *a:'h',Gate(),publish)
     publish.assert_not_awaited()
    else:
     await impl.prewarm(model,s,[task],lambda *a:'h',Gate(),publish)
     publish.assert_awaited_once_with([task])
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
 def test_ready_checkpoint_is_available_before_long_fit_finishes(self):
  from queue import Queue
  events=Queue();release=threading.Event()
  pool=B1Pool(cache_writer=True,max_workers=1,per_fit_mib=1,memory_budget_mib=2,reserve_mib=0,cpu_limit=1,available=10)
  def work(job):
   events.put(['ready-checkpoint']);release.wait(5);return 'finished'
  stream=pool.run([1],work,events=events)
  try:
   self.assertEqual(next(stream),(None,['ready-checkpoint']))
   self.assertFalse(release.is_set());release.set()
   self.assertIn((1,'finished'),list(stream))
  finally:release.set();stream.close()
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


if __name__=='__main__':unittest.main()
