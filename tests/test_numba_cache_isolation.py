"""Compile a tiny unchanged reverse-learning kernel with isolated Numba caches."""
import json,os,subprocess,sys,tempfile,unittest
from pathlib import Path

class NumbaIsolation(unittest.TestCase):
 def test_dynamic_test_module_cannot_contaminate_production_cache(self):
  source=Path(__file__).resolve().parents[1]/'shared/reverse_learning.py'
  tree=source.parent/'__pycache__'
  before={p.name:p.stat().st_mtime_ns for p in tree.glob('*.nb*')}
  code="""import importlib.util,sys,numpy as np,numba,json
name,path=sys.argv[1:]
spec=importlib.util.spec_from_file_location(name,path);module=importlib.util.module_from_spec(spec);sys.modules[name]=module;spec.loader.exec_module(module)
value=module._precision_one_jit(np.array([1.]),np.array([0],dtype=np.int64),0,1,1)
print(json.dumps({'value':value,'cache':numba.config.CACHE_DIR}))
"""
  with tempfile.TemporaryDirectory(prefix='brain-numba-isolation-') as tmp:
   for lane,name in [('test','v74_reverse_candidate'),('production','reverse_learning')]:
    cache=Path(tmp)/lane;cache.mkdir()
    r=subprocess.run([sys.executable,'-c',code,name,str(source)],env={**os.environ,'NUMBA_CACHE_DIR':str(cache)},capture_output=True,text=True,timeout=60)
    self.assertEqual(r.returncode,0,r.stderr[-1000:])
    result=json.loads(r.stdout.splitlines()[-1]);self.assertEqual(result['value'],1.)
    self.assertEqual(result['cache'],str(cache))
    compiled=list(cache.rglob('*.nbc'));self.assertTrue(compiled)
    alias=any(b'v74_reverse_candidate' in p.read_bytes() for p in compiled)
    self.assertEqual(alias,lane=='test')
   self.assertEqual(before,{p.name:p.stat().st_mtime_ns for p in tree.glob('*.nb*')})
