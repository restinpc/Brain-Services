"""Actual CV SQL-row decoder: exact fast domain and unchanged scalar fallback."""
import ast
from contextlib import nullcontext
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

import numpy as np

from test_vision_history_cache_replay import FIXTURE, load_model, reference


ROOT = Path(__file__).resolve().parents[1]


def decoder(model):
    vc, model_fn = load_model(model)
    vc._fixture_model = model_fn
    source = ROOT / str(model) / 'vision_codes.py'
    tree = ast.parse(source.read_text(encoding='utf-8'))
    function = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_load_cells')
    exec(compile(ast.Module(body=[function], type_ignores=[]), str(source), 'exec'), vc.__dict__)
    vc._describe = lambda *args: ['id', 'date', '1x1', '1x2', '2x1', '2x2']
    scalar = vc._cell_int
    vc._cell_int = Mock(wraps=scalar)
    return vc, scalar


def read(vc, rows):
    connection = SimpleNamespace(execute=lambda sql: SimpleNamespace(fetchall=lambda: rows))
    return vc._load_cells(connection, 'brain_index0_eur_usd', 'brain_rates_eur_usd')


class VisionCellDecodeTests(unittest.TestCase):
    def test_actual_fetch_decode_and_build_markers_preserve_typed_arrays(self):
        for model in (96,98):
            vc, _ = decoder(model)
            dates = [datetime(2025,1,1)+timedelta(hours=i) for i in range(2)]
            rows = [(dt,'0001','0012','0123','1234') for dt in dates]
            conn = SimpleNamespace(execute=lambda sql:SimpleNamespace(fetchall=lambda:rows))
            vc.engine = lambda:SimpleNamespace(connect=lambda:nullcontext(conn))
            rates = dict(dates_ns=np.asarray([int(dt.timestamp()) for dt in dates]), t1=np.array([.1,.2]))
            original = vc._load_history('brain_index0_eur_usd','brain_rates_eur_usd',rates,2)
            wall, cpu = iter([2.0,5.0,11.0]), iter([.1,2.1,7.0])
            vc.time = SimpleNamespace(monotonic=lambda:next(wall),thread_time=lambda:next(cpu))
            timing = {}
            actual = vc._load_history('brain_index0_eur_usd','brain_rates_eur_usd',rates,2,timing)
            self.assertEqual(timing, {'fetch':(2.0,.1),'decode':(5.0,2.1),'align_build':(11.0,7.0)})
            for name in ('dates_ns','cells','valid'):
                before, after = getattr(original,name), getattr(actual,name)
                self.assertEqual(before.dtype,after.dtype)
                self.assertEqual(before.tobytes(),after.tobytes())
            for before, after in zip(original.levels,actual.levels):
                for name in ('codes','anchors','cumsum'):
                    self.assertEqual(getattr(before,name).tobytes(),getattr(after,name).tobytes())

    def test_actual_decode_failure_keeps_original_cause_and_partial_stage(self):
        for model in (96,98):
            vc, _ = decoder(model)
            conn = SimpleNamespace(execute=lambda sql:SimpleNamespace(fetchall=lambda:[(datetime(2025,1,1),'0001',float('inf'),'0001','0001')]))
            vc.engine = lambda:SimpleNamespace(connect=lambda:nullcontext(conn))
            vc.time = SimpleNamespace(monotonic=lambda:1.0,thread_time=lambda:.1)
            timing = {}
            with self.assertRaises(RuntimeError) as caught:
                vc._load_history('brain_index0_eur_usd','brain_rates_eur_usd',{},2,timing)
            self.assertIsInstance(caught.exception.__cause__,OverflowError)
            self.assertEqual(timing,{'fetch':(1.0,.1)})

    def test_every_four_ascii_digit_value_is_exact_and_skips_scalar_parser(self):
        for model in (96, 98):
            with self.subTest(model=model):
                vc, _ = decoder(model)
                date = datetime(2025, 1, 1)
                rows = [(date+i*timedelta(hours=1), *(f'{value:04d}' for value in range(i*4, i*4+4)))
                        for i in range(2500)]
                dates, cells, pairs = read(vc, rows)
                np.testing.assert_array_equal(cells, np.arange(10000, dtype=np.uint16).reshape(2500, 4))
                self.assertEqual(pairs, [(1, 1), (1, 2), (2, 1), (2, 2)])
                self.assertEqual(dates.dtype, np.dtype('int64'))
                self.assertEqual(cells.dtype, np.dtype('uint16'))
                vc._cell_int.assert_not_called()

    def test_mixed_and_noncanonical_cells_use_exact_original_scalar_semantics(self):
        values = [None, b'0101', bytearray(b'0011'), b'\xff123', -1, 65536, 2**60+1,
                  np.int64(65537), 1.75, float('nan'), '0', '12.7', '-1', '65536',
                  '9007199254740993', ' 001', '\t001', '1e03', '', 'bad', 'nAn',
                  '１２３４', '1_00', '000A']
        for model in (96, 98):
            for value in values:
                with self.subTest(model=model, value=repr(value)):
                    vc, original = decoder(model)
                    row = (datetime(2025, 1, 1), '0001', value, '1234', '9999')
                    _, cells, _ = read(vc, [row])
                    np.testing.assert_array_equal(cells[0], np.asarray([original(v) for v in row[1:]], dtype=np.uint16))
                    self.assertEqual(vc._cell_int.call_count, 4)

    def test_nonfinite_overflow_errors_remain_fail_closed(self):
        for model in (96, 98):
            for value in (float('inf'), float('-inf'), '1e9999', '-inf'):
                with self.subTest(model=model, value=repr(value)):
                    vc, original = decoder(model)
                    with self.assertRaises(OverflowError):
                        original(value)
                    with self.assertRaises(OverflowError):
                        read(vc, [(datetime(2025, 1, 1), '0001', value, '1234', '9999')])

    def test_invalid_dates_are_skipped_before_cell_conversion(self):
        for model in (96, 98):
            with self.subTest(model=model):
                vc, _ = decoder(model)
                rows = [(None, float('inf'), None, None, None),
                        ('not-a-date', float('inf'), None, None, None),
                        (datetime(2025, 1, 1), '0000', '0101', '0011', '9999')]
                dates, cells, _ = read(vc, rows)
                self.assertEqual(len(dates), 1)
                np.testing.assert_array_equal(cells, [[0, 101, 11, 9999]])
                vc._cell_int.assert_not_called()

    def test_decoded_sql_rows_feed_unchanged_causal_model_outputs(self):
        for model in (96, 98):
            for daily in (False, True):
                with self.subTest(model=model, daily=daily):
                    vc, _ = decoder(model)
                    delta = timedelta(days=1) if daily else timedelta(hours=1)
                    dates = [datetime(2025, 1, 1)+i*delta for i in range(len(FIXTURE['cells']))]
                    rows = [(date, *(f'{value:04d}' for value in cells))
                            for date, cells, valid in zip(dates, FIXTURE['cells'], FIXTURE['valid']) if valid]
                    connection = SimpleNamespace(execute=lambda sql: SimpleNamespace(fetchall=lambda: rows))
                    vc.engine = lambda: SimpleNamespace(connect=lambda: nullcontext(connection))
                    index = dict(np_rates=dict(dates_ns=np.asarray([int(d.timestamp()) for d in dates], dtype=np.int64),
                                               t1=np.asarray(FIXTURE['t1'], dtype=np.float64)),
                                 rates_table='brain_rates_eur_usd'+('_day' if daily else ''), is_daily=daily)
                    for target in dates:
                        for variant in (0, 1):
                            self.assertEqual(vc._fixture_model(None, None, target, type=0, var=variant, dataset_index=index),
                                             reference(index, target, variant))
                    vc._cell_int.assert_not_called()


if __name__ == '__main__':
    unittest.main()
