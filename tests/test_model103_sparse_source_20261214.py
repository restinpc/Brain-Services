"""Actual standard-model feature selection explains sparse VIX source output."""
import ast
import bisect
from datetime import datetime,timedelta
from pathlib import Path
import unittest


def actual():
    names={'_timeframe_seconds','_timeframe_delta','_signed_shift',
           '_is_zero_interval_event','_ctx_is_rare','_select_current_events','_standard_contribution'}
    tree=ast.parse((Path(__file__).resolve().parents[1]/'shared/brain_framework.py').read_text(encoding='utf-8-sig'))
    nodes=[n for n in tree.body if getattr(n,'name',None)in names]
    assert {n.name for n in nodes}==names
    ns=dict(bisect=bisect,datetime=datetime,timedelta=timedelta)
    code=ast.Module(body=[ast.ImportFrom(module='__future__',names=[ast.alias(name='annotations')],level=0),*nodes],type_ignores=[])
    exec(compile(ast.fix_missing_locations(code),'actual source selection','exec'),ns)
    return ns


class SparseVixSource(unittest.TestCase):
    def test_one_causally_available_daily_event_produces_at_most_one_code_for_selected_types(self):
        ns=actual();target=datetime(2026,6,2)
        # Strictly historical, current, and future source availability, no data writes.
        events={'vix_up':[(target-timedelta(days=2,hours=5),1.,{}),
                          (target-timedelta(hours=16),1.,{}),
                          (target+timedelta(hours=8),1.,{})]}
        selected=ns['_select_current_events'](events,target,is_daily=True,shift_window=30,
                   reverse={'vix_up':(7,{'id':7,'event_type':'vix_up'})},rare_occurrence_max=0,rare_event_fn=None)
        self.assertEqual(len(selected),1)
        self.assertEqual(selected[0][5],0)
        for kind in (1,2):
            with self.subTest(kind=kind):
                out=ns['_standard_contribution'](calc_type=kind,ctx_id=7,shift=0,mode0_value=12.5,mode1_value=.75)
                self.assertEqual(len(out),1)
        self.assertEqual(len(ns['_standard_contribution'](calc_type=0,ctx_id=7,shift=0,mode0_value=12.5,mode1_value=.75)),2)

    def test_genuine_second_context_can_supply_a_second_distinct_code(self):
        ns=actual();target=datetime(2026,6,2)
        events={key:[(target-timedelta(hours=16),1.,{})]for key in ('vix_up','vix_down')}
        reverse={key:(i,{'id':i,'event_type':key})for i,key in enumerate(events,1)}
        selected=ns['_select_current_events'](events,target,is_daily=True,shift_window=30,
                   reverse=reverse,rare_occurrence_max=0,rare_event_fn=None)
        self.assertEqual(len(selected),2)
        out={}
        for _,_,_,ctx,_,shift in selected:
            out.update(ns['_standard_contribution'](calc_type=2,ctx_id=ctx,shift=shift,mode0_value=12.5,mode1_value=.75))
        self.assertEqual(len(out),2)
