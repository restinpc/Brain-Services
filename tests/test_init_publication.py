import ast,asyncio,datetime,json,tempfile,time,unittest
from pathlib import Path
from types import SimpleNamespace
from shared import service_init as impl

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
