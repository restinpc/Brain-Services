"""Text-identical narrative with zero historical scans for unmatched codes."""
import os,time,statistics,unittest
from pathlib import Path
from types import SimpleNamespace
from test_narrative_eventloop_20261214 import load,Counted
ROOT=Path(__file__).resolve().parents[1]
class VirtualIndex:
 def __init__(self,n):self.n=n;self.visits=0
 def items(self):
  for i in range(self.n):
   self.visits+=1;yield (i,'first'),{'event_type':str(i),'occurrence_count':i}
class UnmatchedNarrative(unittest.TestCase):
 def compare(self,payload,contexts):
  before=Path(os.environ['BRAIN_NARRATIVE_CURRENT_BASELINE']).read_text(encoding='utf-8-sig');after=(ROOT/'shared/brain_framework.py').read_text(encoding='utf-8-sig');results=[];visits=[]
  for source in [before,after]:
   index=Counted(contexts);state=SimpleNamespace(ctx_index=index,SHIFT_WINDOW=12,LABEL_FN=None,_label_cache={})
   results.append(load(source,state)(payload,'2026-09-02 23:00:00',0,0));visits.append(index.visits)
  self.assertEqual(results[0],results[1]);return visits
 def test_unmatched_only_never_touches_history(self):
  visits=self.compare({'feature-code':1e57,'zero':0.,'negative':-2.5},{(1,'first'):{'event_type':'ignored','occurrence_count':99}})
  self.assertEqual(visits,[1,0])
 def test_mixed_and_duplicate_first_context_unchanged(self):
  visits=self.compare({'5_0_0':.25,'feature-code':-3,'5_1_-2':0.},{(5,'first'):{'event_type':'first','occurrence_count':7},(5,'second'):{'event_type':'second','occurrence_count':999}})
  self.assertEqual(visits,[2,2])
 def test_no_context_reuse_across_generations(self):
  for label in ['generation A','generation B']:
   self.compare({'5_0_0':.25},{(5,'first'):{'event_type':label,'occurrence_count':3}})
 def test_narrative_block_can_expire_pending_cleanup_but_fastpath_does_not(self):
  import asyncio,ast
  tree=ast.parse((ROOT/'shared/db_runtime.py').read_text(encoding='utf-8-sig'));fn=next(n for n in tree.body if isinstance(n,ast.AsyncFunctionDef)and n.name=='_finish_cleanup');ns={'asyncio':asyncio};exec(compile(ast.Module(body=[fn],type_ignores=[]),'actual cleanup','exec'),ns)
  class Driver:
   __module__='aiomysql.fixture'
   def __init__(self):self.closes=0
   def close(self):self.closes+=1
  async def scenario(source):
   driver=Driver()
   async def cleanup():
    await asyncio.sleep(.001)
    if driver.closes:raise ConnectionError('socket closed before pending cleanup observed')
   index=VirtualIndex(1000000);state=SimpleNamespace(ctx_index=index,SHIFT_WINDOW=12,LABEL_FN=None,_label_cache={});narrate=load(source,state)
   task=asyncio.create_task(ns['_finish_cleanup'](cleanup(),driver,timeout=.02));await asyncio.sleep(0)
   output=narrate({'unmatched':1.},'2026-09-02 23:00:00',0,0)
   try:await task;error=None
   except RuntimeError as e:error=str(e)
   return driver.closes,error,output
  old=Path(os.environ['BRAIN_NARRATIVE_CURRENT_BASELINE']).read_text(encoding='utf-8-sig');new=(ROOT/'shared/brain_framework.py').read_text(encoding='utf-8-sig')
  before=asyncio.run(scenario(old));after=asyncio.run(scenario(new));self.assertEqual(before[0],1);self.assertIn('DB_CLEANUP_TIMEOUT',before[1]);self.assertEqual(after[:2],(0,None));self.assertEqual(before[2],after[2])
 def test_prebuilt_context_benchmark_exact_text(self):
  payload={'feature-%d'%i:i/7 for i in range(46)};sources=[Path(os.environ['BRAIN_NARRATIVE_CURRENT_BASELINE']).read_text(encoding='utf-8-sig'),(ROOT/'shared/brain_framework.py').read_text(encoding='utf-8-sig')];timings=[];outputs=[]
  contexts={(i,'first'):{'event_type':str(i),'occurrence_count':i}for i in range(282100)}
  for n,source in enumerate(sources):
   times=[]
   for _ in range(5):
    state=SimpleNamespace(ctx_index=contexts,SHIFT_WINDOW=12,LABEL_FN=None,_label_cache={});fn=load(source,state);start=time.perf_counter();result=fn(payload,'2026-09-02 23:00:00',0,0);times.append(time.perf_counter()-start)
    outputs.append(result)
   timings.append({'median':statistics.median(times),'p95':max(times)})
  self.assertTrue(all(x==outputs[0]for x in outputs));print({'prebuilt_282100_context_narrative_seconds_before_after':timings,'exact_text_equal':True})
if __name__=='__main__':unittest.main(verbosity=2)
