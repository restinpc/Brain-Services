"""Exact response-text parity against a genuine pre-change Framework blob."""
import ast
from datetime import datetime,timedelta
import os
from pathlib import Path
from types import SimpleNamespace
import time
import unittest
import request_runtime

ROOT=Path(__file__).resolve().parents[1]


class Counted(dict):
    visits=0
    def items(self):
        for item in super().items():
            self.visits+=1
            yield item


def load(source,state):
    tree=ast.parse(source)
    fn=next(n for n in ast.walk(tree)if isinstance(n,ast.FunctionDef)and n.name=='_build_narrative')
    # Keep all text/label/date helpers identical; only the real function differs.
    names={'_parse_date','_pluralize_n','_shift_label','_build_label_from_row'}
    helpers=[n for n in tree.body if getattr(n,'name',None)in names]
    ns=dict(s=state,datetime=datetime,timedelta=timedelta)
    exec(compile(ast.Module(body=helpers+[fn],type_ignores=[]),'actual narrative','exec'),ns)
    return ns['_build_narrative']


class NarrativeParity(unittest.TestCase):
    def compare(self,payload,day=0,kind=0,label_fn=None,cached_labels=None):
        baseline=os.environ.get('BRAIN_NARRATIVE_BASELINE','')
        if not Path(baseline).is_file():self.skipTest('exact pre-change Framework source required')
        before=Path(baseline).read_text(encoding='utf-8-sig')
        after=(ROOT/'shared/brain_framework.py').read_text(encoding='utf-8-sig')
        results=[];visits=[];seconds=[];label_calls=[]
        for source in [before,after]:
            contexts=Counted({(i,'first'):dict(event_type='event '+str(i),occurrence_count=i)for i in range(1,601)})
            contexts[(5,'second')]=dict(event_type='must not win',occurrence_count=-1)
            calls=[]
            def label(key):calls.append(key);return label_fn(key)
            state=SimpleNamespace(ctx_index=contexts,SHIFT_WINDOW=12,LABEL_FN=label if label_fn else None,_label_cache=cached_labels or {})
            fn=load(source,state);start=time.perf_counter()
            results.append(fn(payload,'2026-09-02 23:00:00',day,kind));seconds.append(time.perf_counter()-start)
            visits.append(contexts.visits);label_calls.append(calls)
        self.assertEqual(results[0],results[1]);self.assertEqual(label_calls[0],label_calls[1])
        return visits,seconds

    def test_large_narrative_preserves_every_character_and_first_duplicate(self):
        payload={f'{i}_{mode}_{shift}':(-1 if mode else 1)*i/7 for i in range(1,601)for mode in [0,1]for shift in [0,1,6]}
        visits,seconds=self.compare(payload)
        self.assertGreater(visits[0],visits[1]*100)
        print(dict(original_visits=visits[0],candidate_visits=visits[1],original_seconds=seconds[0],candidate_seconds=seconds[1],exact_text_equal=True))

    def test_day_modes_unmatched_codes_and_existing_label_hooks(self):
        for day in [0,1]:
            for kind in [0,1,2,3,4]:
                with self.subTest(day=day,kind=kind):
                    self.compare({'5_0_0':1.1583e39,'5_1_-2':-.125,'600_1_6':0.,'unmatched':17},day,kind,lambda key:'hook'if key==(5,)else'',{600:'cached'})

    def test_empty_and_unmatched_only_responses(self):
        self.compare({});self.compare({'unknown-code':1})

    def test_expired_budget_stops_narrative_before_rendering(self):
        fn=load((ROOT/'shared/brain_framework.py').read_text(encoding='utf-8-sig'),None)
        token=request_runtime._DEADLINE.set(time.monotonic()-1)
        try:
            with self.assertRaisesRegex(RuntimeError,'SERVICE_REQUEST_DEADLINE'):
                fn({'5_0_0':1},'2026-09-02 23:00:00',0,0)
        finally:request_runtime._DEADLINE.reset(token)
