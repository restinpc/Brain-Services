"""Execute actual observability functions without DB, network or model startup."""
import ast
import asyncio
from contextlib import asynccontextmanager
import hashlib
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]


def helper_scope(path=None):
 tree=ast.parse((ROOT/'shared/cache_helper.py').read_text(encoding='utf8'))
 selected=[]
 for n in tree.body:
  if isinstance(n,ast.Try) and any(isinstance(c,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='_CACHE_HELPER_SHA256' for t in c.targets) for c in n.body):selected.append(n)
  elif isinstance(n,ast.FunctionDef) and n.name=='cache_storage_status':selected.append(n)
 scope=dict(__file__=str(path or ROOT/'shared/cache_helper.py'),Path=Path,hashlib=hashlib,_DEFAULT_CACHE_TABLE='vlad_values_cache',VALUES_STORAGE_FORMAT='values-exact-v1',VALUES_STORAGE_WRITER_SHA256='f'*64)
 exec(compile(ast.Module(body=selected,type_ignores=[]),'<actual helper status>','exec'),scope)
 return scope


class Gate:
 @asynccontextmanager
 async def read(self):yield
 def snapshot(self):return dict(readers=0,writer=False)


class DB:
 def __init__(self):self.queries=[]
 def connect(self):return self
 async def __aenter__(self):return self
 async def __aexit__(self,*args):pass
 async def execute(self,query,*args):self.queries.append(str(query));return self
 def fetchone(self):return [7]


class CacheWriterObservability(unittest.TestCase):
 def test_loaded_helper_hash_not_current_disk_hash(self):
  with tempfile.TemporaryDirectory() as d:
   p=Path(d)/'cache_helper.py';p.write_bytes(b'original artifact');scope=helper_scope(p)
   p.write_bytes(b'new disk artifact')
   with patch.object(Path,'read_bytes',side_effect=AssertionError('health must not hash current disk')):
    status=scope['cache_storage_status']()
   self.assertEqual(status['helper_sha256'],hashlib.sha256(b'original artifact').hexdigest())
   self.assertEqual(status['writer_sha256'],'f'*64)
   self.assertEqual(status['formats'],['inline','values-exact-v1'])
 def test_unknown_artifact_fail_closed_identity(self):
  scope=helper_scope(Path('nonexistent-observability-fixture.py'))
  self.assertEqual(scope['cache_storage_status']()['helper_sha256'],'unavailable')
 def test_status_is_defensive_copy(self):
  scope=helper_scope();a=scope['cache_storage_status']();a['formats'].append('wrong')
  self.assertEqual(scope['cache_storage_status']()['formats'],['inline','values-exact-v1'])
 def test_actual_native_import_bound_at_module_import(self):
  tree=ast.parse((ROOT/'shared/cache_helper.py').read_text(encoding='utf8'))
  imports={n.name:n.asname for x in tree.body if isinstance(x,ast.ImportFrom) and x.module=='storage_values_native' for n in x.names}
  self.assertEqual(imports,dict(insert_rows='insert_values_rows',FORMAT='VALUES_STORAGE_FORMAT',WRITER_SHA256='VALUES_STORAGE_WRITER_SHA256'))
 def test_metadata_reports_existing_runtime_and_writer_without_compute(self):
  for model in ('33','34'):
   with self.subTest(model=model):
    tree=ast.parse((ROOT/model/'server.py').read_text(encoding='utf8'))
    functions=[n for n in tree.body if isinstance(n,ast.AsyncFunctionDef) and n.name in ('get_metadata','_get_metadata_unlocked')]
    for fn in functions:fn.decorator_list=[]
    db=DB();scope=dict(engine_vlad=db,engine_brain=db,engine_super=db,text=lambda x:x,SERVICE_ID=int(model),MODE='test',NODE_NAME='fixture',GLOBAL_CAL_CTX_INDEX={},GLOBAL_CAL_CTX_HIST={},GLOBAL_WEIGHT_CODES=[],GLOBAL_CTX_INDEX={},GLOBAL_MKT_BY_INSTR={},LAST_RELOAD_TIME=None,os=SimpleNamespace(getpid=lambda:123),_CAPACITY_TASK=None,service_capacity_ready=lambda x:True,_STATE_GATE=Gate(),_RUNTIME=SimpleNamespace(snapshot=lambda:dict(model_active=1,model_waiting=2)),singleflight_status=lambda:dict(active=3),cache_storage_status=helper_scope()['cache_storage_status'])
    exec(compile(ast.Module(body=functions,type_ignores=[]),'<actual custom metadata>','exec'),scope)
    body=asyncio.run(scope['get_metadata']());m=body['metadata']
    self.assertEqual(body['status'],'ok');self.assertEqual(m['runtime']['model_active'],1);self.assertEqual(m['runtime']['model_waiting'],2)
    self.assertEqual(m['cache_singleflight'],dict(active=3));self.assertEqual(m['cache_storage']['writer_sha256'],'f'*64)
    self.assertEqual(m['pid'],123);self.assertTrue(m['capacity_ready'])
    self.assertTrue(all(q.lstrip().upper().startswith('SELECT ') for q in db.queries))

if __name__=='__main__':unittest.main()
