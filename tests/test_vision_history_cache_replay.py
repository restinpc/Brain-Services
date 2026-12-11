"""Saved synthetic features, causal cutoffs, and snapshot ownership for 96/98."""
import ast
from contextlib import nullcontext
from datetime import datetime, timedelta
import importlib.util
import json
from pathlib import Path
import sys
import unittest

import numpy as np


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = json.loads((ROOT / 'tests/fixtures/vision_history_cache_replay.json').read_text())


def load_model(model_id):
    path = ROOT / str(model_id) / 'vision_codes.py'
    name = '_vision_cache_replay_%s' % model_id
    spec = importlib.util.spec_from_file_location(name, path)
    vc = importlib.util.module_from_spec(spec)
    sys.modules[name] = vc
    spec.loader.exec_module(vc)
    vc.engine = lambda: type('Engine', (), {'connect': lambda self: nullcontext(object())})()
    vc._list_index_tables = lambda: {f'brain_index{a}_eur_usd{suffix}' for a in range(7) for suffix in ('', '_day')}
    vc._fingerprint = lambda conn, table: (len(FIXTURE['cells']), 16)
    valid = np.asarray(FIXTURE['valid'], dtype=bool)
    vc._load_cells = lambda *args: (
        vc._test_dates[valid].copy(), np.asarray(FIXTURE['cells'], dtype=np.uint16)[valid],
        [tuple(pair) for pair in FIXTURE['columns']])
    functions = [node for node in ast.parse((ROOT / str(model_id) / 'model.py').read_text(encoding='utf-8')).body
                 if isinstance(node, ast.FunctionDef)]
    scope = dict(vc=vc, datetime=datetime, _MAX_DEPTH=None,
                 get_service_config=lambda: {'model': {'max_pattern_depth': 2}})
    module = ast.Module(body=[ast.ImportFrom(module='__future__', names=[ast.alias(name='annotations')], level=0), *functions], type_ignores=[])
    exec(compile(ast.fix_missing_locations(module), str(ROOT / str(model_id) / 'model.py'), 'exec'), scope)
    return vc, scope['model']


def reference(index, target, variant):
    # Independent direct prefix scan: only prior matching anchors contribute
    # their next candle's stored T1, and never the current/unclosed candle.
    cells, t1, valid = FIXTURE['cells'], index['np_rates']['t1'], FIXTURE['valid']
    unit = 86400 if index['is_daily'] else 3600
    anchor = int(np.searchsorted(index['np_rates']['dates_ns'], int(target.timestamp())-unit, side='right'))-1
    if anchor < 0 or not valid[anchor]:
        return {}
    result = {}
    for columns in ([0], [0, 1, 2, 3]):
        pattern = tuple(cells[anchor][c] for c in columns)
        value = sum(float(t1[k+1]) for k in range(anchor)
                    if valid[k] and tuple(cells[k][c] for c in columns) == pattern)
        key = ''.join(f'{v:04d}' for v in pattern)
        result[key] = round(value * (len(columns) if variant else 1), 6)
    return result


class VisionCacheReplayTests(unittest.TestCase):
    def test_features_match_direct_causal_reference_across_dates_types_variants(self):
        for model_id in (96, 98):
            vc, model = load_model(model_id)
            for daily in (False, True):
                delta = timedelta(days=1) if daily else timedelta(hours=1)
                dates = [datetime(2025, 1, 1)+i*delta for i in range(len(FIXTURE['cells']))]
                vc._test_dates = np.asarray([int(d.timestamp()) for d in dates], dtype=np.int64)
                rates = dict(dates_ns=vc._test_dates.copy(), t1=np.asarray(FIXTURE['t1'], dtype=np.float64))
                index = dict(np_rates=rates, rates_table='brain_rates_eur_usd'+('_day' if daily else ''), is_daily=daily)
                originals = (rates['dates_ns'].copy(), rates['t1'].copy())
                for algorithm in range(7):
                    for target in dates:
                        for variant in (0, 1):
                            actual = model(None, None, target, type=algorithm, var=variant, dataset_index=index)
                            self.assertEqual(actual, reference(index, target, variant), (model_id, daily, algorithm, target, variant))
                np.testing.assert_array_equal(rates['dates_ns'], originals[0])
                np.testing.assert_array_equal(rates['t1'], originals[1])
                # A replacement with changed past T1 must rebuild. A pinned
                # old snapshot still returns its own pre-publication values.
                revised = dict(rates, t1=rates['t1'].copy())
                revised['t1'][2] += 0.125
                new_index = dict(index, np_rates=revised)
                self.assertEqual(model(None, None, dates[-1], type=0, dataset_index=new_index), reference(new_index, dates[-1], 0))
                self.assertEqual(model(None, None, dates[-1], type=0, dataset_index=index), reference(index, dates[-1], 0))
                # The current unclosed and future candles cannot influence target.
                future = dict(rates, t1=rates['t1'].copy())
                future['t1'][8:] = 987654321.0
                future_index = dict(index, np_rates=future)
                self.assertEqual(model(None, None, dates[8], type=0, dataset_index=future_index), reference(index, dates[8], 0))
                # A completed invalidation never returns the prior cached object.
                old = vc.history_for(rates, algorithm=0, rates_table=index['rates_table'], max_depth=2)
                vc.invalidate()
                new = vc.history_for(rates, algorithm=0, rates_table=index['rates_table'], max_depth=2)
                self.assertIsNot(old, new)


if __name__ == '__main__':
    unittest.main()
