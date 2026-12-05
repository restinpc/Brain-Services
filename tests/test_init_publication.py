import ast,asyncio,datetime,json,tempfile,time,unittest
from pathlib import Path
from types import SimpleNamespace
from shared import service_init as impl

class Publication(unittest.IsolatedAsyncioTestCase):
 async def asyncSetUp(self):
  self.tmp=tempfile.TemporaryDirectory();self.root=Path(self.tmp.name)
  self.cfg=dict(nodes=[1,2,3,4],run='a'*32)
  self.path=self.root/'9101'/self.cfg['run']/'cache.json';self.path.parent.mkdir(parents=True)
  self.path.write_text(json.dumps(dict(state='running',done=0,total=4)))
  self.tasks=[dict(pair=1,day=0,type=0,var=3,param='P0',date='2026-01-01 %02d:00:00'%i) for i in range(16)]
  self.cache={};self.calls=[];self.fail=False
  self.model=SimpleNamespace()
  self.state=SimpleNamespace(cache_writer=True,fill_task=None,fill_status={},SERVICE_ID=9101,FILL_BATCH_MODEL_SIZE=128)
  async def filler(*args,**kwargs):
   self.calls.append(args)
   self.state.fill_status=dict(state='running',done=0,skipped=0,total=16)
   for task in self.tasks:
    if task['date'] not in self.cache:self.cache[task['date']]={'x':1.234567};self.state.fill_status['done']+=1
    else:self.state.fill_status['skipped']+=1
    if self.fail:raise RuntimeError('source failure')
   self.state.fill_status['state']='done'
  tree=ast.parse(Path(impl.__file__).read_text())
  outer=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='install_framework')
  node=next(n for n in outer.body if isinstance(n,ast.AsyncFunctionDef) and n.name=='prepare_cache')
  env=dict(s=self.state,ROOT=self.root,asyncio=asyncio,json=json,time=time,atomic=lambda p,v:p.write_text(impl.canonical(v)),canonical=impl.canonical,unique_cache_plan=impl.unique_cache_plan,fill_worker=filler,model_module=self.model,rates_table=None,gate=None)
  exec(compile(ast.Module(body=[node],type_ignores=[]),'<publication>','exec'),env);self.prepare=env['prepare_cache']
 async def asyncTearDown(self):self.tmp.cleanup()
 async def run_prepare(self):await self.prepare(self.cfg,{'tasks':self.tasks},self.tasks[::4])
 async def test_only_one_existing_b1_fill_worker(self):
  await self.run_prepare();self.assertEqual(len(self.calls),1);self.assertEqual(len(self.cache),16)
  self.assertEqual(self.calls[0],([1],[0],'2026-01-01 00:00:00','2026-01-01 15:00:00',[0],['P0'],128))
  s=json.loads(self.path.read_text());self.assertEqual(s['publication_done'],16);self.assertEqual(s['cache_role'],'writer-brain1');self.assertEqual(s['done'],0)
 async def test_existing_cache_is_preserved(self):
  self.cache[self.tasks[0]['date']]={'existing':7};await self.run_prepare();self.assertEqual(self.cache[self.tasks[0]['date']],{'existing':7})
  self.assertEqual(json.loads(self.path.read_text())['publication_done'],16)
 async def test_child_does_not_invoke_compute_or_fill(self):
  self.state.cache_writer=False
  with self.assertRaisesRegex(RuntimeError,'INIT_B1_CACHE_WRITER_REQUIRED'):await self.run_prepare()
  self.assertEqual(self.calls,[]);self.assertEqual(self.cache,{})
 async def test_other_fill_is_not_cancelled_or_duplicated(self):
  existing=asyncio.create_task(asyncio.sleep(60));self.state.fill_task=existing
  try:
   with self.assertRaisesRegex(RuntimeError,'INIT_CACHE_FILL_BUSY'):await self.run_prepare()
   self.assertEqual(self.calls,[]);self.assertFalse(existing.done())
  finally:existing.cancel();await asyncio.gather(existing,return_exceptions=True)
 async def test_fill_error_is_visible_and_partial_data_retained(self):
  self.fail=True
  with self.assertRaisesRegex(RuntimeError,'source failure'):await self.run_prepare()
  self.assertEqual(len(self.cache),1)
 async def test_legacy_adapter_signature_remains_compatible(self):
  tree=ast.parse(Path(impl.__file__).read_text());fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='install_framework')
  self.assertEqual(fn.args.args[-1].arg,'fill_worker');self.assertIsNone(fn.args.defaults[-1].value)
 async def test_eml_prewarm_precedes_existing_filler_on_b1_only(self):
  import sys,types
  from unittest.mock import patch,AsyncMock
  self.model.USE_EML_VALUES=True
  async def warm(*args):
   self.assertEqual(self.calls,[]);self.assertIs(args[0],self.model)
   await args[-1](self.tasks)
   return True
  prewarm=AsyncMock(side_effect=warm)
  with patch.dict(sys.modules,{'brain_eml.init_batch':types.SimpleNamespace(prewarm=prewarm)}):
   await self.run_prepare();prewarm.assert_awaited_once();self.assertEqual(len(self.calls),1)
   self.state.cache_writer=False
   with self.assertRaisesRegex(RuntimeError,'INIT_B1_CACHE_WRITER_REQUIRED'):await self.run_prepare()
   self.assertEqual(prewarm.await_count,1)
 async def test_no_remote_values_fanout(self):
  tree=ast.parse(Path(impl.__file__).read_text());outer=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='install_framework')
  prepare=next(n for n in outer.body if isinstance(n,ast.AsyncFunctionDef) and n.name=='prepare_cache')
  self.assertNotIn('AsyncClient',ast.unparse(prepare));self.assertNotIn('publish_node',ast.unparse(prepare))

if __name__=='__main__':unittest.main()

class CompositeCanonicalCache(unittest.IsolatedAsyncioTestCase):
 async def test_init_reads_b1_cache_and_disposes_only_its_own_pool(self):
  import sys,types
  from unittest.mock import AsyncMock,patch
  sys.path.insert(0,str(Path(impl.__file__).parent))
  import cache_helper
  for provided in [False,True]:
   central=SimpleNamespace(dispose=AsyncMock());local=object();hooks=[];captured={}
   app=SimpleNamespace(state=SimpleNamespace(service_url='http://localhost:19101',child_backends={}),add_event_handler=lambda *a:hooks.append(a))
   ns=dict(SERVICE_ID=9101,engine_super=object(),engine_vlad=local,get_values=AsyncMock())
   if provided:ns['engine_cache']=central
   def install(*args,**kwargs):captured['read']=args[4]
   with patch.dict(sys.modules,{'common':types.SimpleNamespace(build_cache_engine=lambda:central)}),patch.object(impl,'install',side_effect=install),patch.object(cache_helper,'_cache_get',new=AsyncMock(return_value={'x':7})) as read:
    impl.install_complex(app,ns)
    self.assertEqual(await captured['read'](dict(pair=1,day=0,date='2026-01-01 00:00:00',params='{}')),{'x':7})
    self.assertIs(read.call_args.args[0],central);ns['get_values'].assert_not_called()
   self.assertEqual(len(hooks),0 if provided else 1)
