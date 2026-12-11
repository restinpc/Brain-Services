"""Exercise the actual CV history cache, without SQL or service startup."""
import ast
import concurrent.futures
from contextlib import contextmanager, nullcontext
from datetime import datetime
import hashlib
import json
from pathlib import Path
import sys
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch


def scope_for(model):
    path = Path(__file__).resolve().parents[1] / str(model) / 'vision_codes.py'
    tree = ast.parse(path.read_text(encoding='utf-8'))
    functions = [node for node in tree.body if isinstance(node, ast.FunctionDef)
                 and node.name in ('_cold_mark', '_cold_history_timing', 'history_for', 'invalidate')]
    scope = dict(time=time, threading=threading, datetime=datetime, contextmanager=contextmanager,
                 MAX_PATTERN_DEPTH=12, _CACHE={}, _CACHE_LOCK=threading.Lock(),
                 _INVALIDATE_SEQ=0, _TABLES=None, _TABLES_LOCK=threading.Lock(),
                 _HISTORY_CHECK_SECONDS=60, _CACHE_LIMIT=8,
                 index_table_name=lambda algorithm, rates_table: 'brain_index%d_eur_usd' % algorithm,
                 rates_suffix=lambda table: 'eur_usd',
                 _CachedHistory=lambda *args: SimpleNamespace(**dict(zip(
                     ('dates', 't1', 'fingerprint', 'checked_at', 'history'), args))),
                 engine=lambda: SimpleNamespace(connect=lambda: nullcontext(object())),
                 _fingerprint=Mock(return_value=(3, 10)),
                 _load_history=Mock(return_value=object()))
    module = ast.Module(body=[ast.ImportFrom(module='__future__', names=[ast.alias(name='annotations')], level=0), *functions], type_ignores=[])
    exec(compile(ast.fix_missing_locations(module), str(path), 'exec'), scope)
    return scope


class VisionCacheAdmissionTests(unittest.TestCase):
    def seeded(self, model, age=0):
        scope = scope_for(model)
        rates = dict(dates_ns=[1, 2, 3], t1=[0.1, 0.2, 0.3])
        history = object()
        scope['_CACHE'][('brain_index0_eur_usd', 0, 12)] = SimpleNamespace(
            dates=rates['dates_ns'], t1=rates['t1'], history=history,
            fingerprint=(3, 10), checked_at=time.monotonic()-age)
        return scope, rates, history

    def test_ready_history_does_not_queue_behind_unrelated_cold_build(self):
        for model in (96, 98):
            with self.subTest(model=model):
                scope, rates, history = self.seeded(model)
                # This lock is intentionally held throughout the ready request.
                # The event/future deadline only detects the old dependency;
                # the index computation itself is mocked, so no CPU benchmark.
                lock = scope['_CACHE_LOCK']
                with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                    lock.acquire()
                    try:
                        future = pool.submit(scope['history_for'], rates, algorithm=0)
                        self.assertIs(future.result(timeout=1), history)
                    finally:
                        lock.release()
                scope['_fingerprint'].assert_not_called()
                scope['_load_history'].assert_not_called()

    def test_replaced_arrays_and_expired_source_checks_keep_existing_guards(self):
        for model in (96, 98):
            for change in ('dates', 't1', 'expired', 'source-revision'):
                with self.subTest(model=model, change=change):
                    scope, rates, history = self.seeded(model, age=61 if change in ('expired', 'source-revision') else 0)
                    if change == 'dates':
                        rates['dates_ns'] = list(rates['dates_ns'])
                    elif change == 't1':
                        rates['t1'] = [0.1, 0.2, 0.4]
                    elif change == 'source-revision':
                        scope['_fingerprint'].return_value = (4, 11)
                    result = scope['history_for'](rates, algorithm=0)
                    scope['_fingerprint'].assert_called_once()
                    if change == 'expired':
                        self.assertIs(result, history)
                        scope['_load_history'].assert_not_called()
                    else:
                        self.assertIs(result, scope['_load_history'].return_value)
                        scope['_load_history'].assert_called_once()

    def test_missing_empty_or_failed_source_never_returns_stale_index(self):
        for model in (96, 98):
            for outcome in ('empty', 'failure', 'invalidated'):
                with self.subTest(model=model, outcome=outcome):
                    scope, rates, _ = self.seeded(model, age=61)
                    if outcome == 'empty':
                        scope['_fingerprint'].return_value = (0, 0)
                        with self.assertRaisesRegex(ValueError, 'is empty'):
                            scope['history_for'](rates, algorithm=0)
                    elif outcome == 'failure':
                        scope['_fingerprint'].side_effect = RuntimeError('source failure')
                        with self.assertRaisesRegex(RuntimeError, 'could not inspect'):
                            scope['history_for'](rates, algorithm=0)
                    else:
                        scope['_CACHE'].clear()
                        self.assertIs(scope['history_for'](rates, algorithm=0), scope['_load_history'].return_value)
                    if outcome != 'invalidated':
                        scope['_load_history'].assert_not_called()

    def test_completed_clear_or_replacement_precedes_the_next_lookup(self):
        for model in (96, 98):
            for operation in ('clear', 'replace'):
                with self.subTest(model=model, operation=operation):
                    scope, rates, old = self.seeded(model)
                    new = object()
                    with scope['_CACHE_LOCK']:
                        if operation == 'clear':
                            scope['_CACHE'].clear()
                            scope['_load_history'].return_value = new
                        else:
                            key = ('brain_index0_eur_usd', 0, 12)
                            prior = scope['_CACHE'][key]
                            scope['_CACHE'][key] = SimpleNamespace(**{**vars(prior), 'history': new})
                    self.assertIs(scope['history_for'](rates, algorithm=0), new)
                    self.assertIsNot(new, old)

    def test_reader_pins_entry_before_concurrent_clear_or_replacement(self):
        for model in (96, 98):
            for operation in ('clear', 'replace'):
                with self.subTest(model=model, operation=operation):
                    scope, rates, old = self.seeded(model)
                    captured, resume = threading.Event(), threading.Event()
                    original = (list(rates['dates_ns']), list(rates['t1']))
                    def clock():
                        captured.set()
                        if not resume.wait(timeout=2):
                            raise AssertionError('test did not release pinned reader')
                        return time.monotonic()
                    scope['time'] = SimpleNamespace(monotonic=clock)
                    new = object()
                    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                        future = pool.submit(scope['history_for'], rates, algorithm=0)
                        try:
                            self.assertTrue(captured.wait(timeout=1))
                            with scope['_CACHE_LOCK']:
                                if operation == 'clear':
                                    scope['_CACHE'].clear()
                                    scope['_load_history'].return_value = new
                                else:
                                    key = ('brain_index0_eur_usd', 0, 12)
                                    prior = scope['_CACHE'][key]
                                    scope['_CACHE'][key] = SimpleNamespace(**{**vars(prior), 'history': new})
                        finally:
                            resume.set()
                        # The entry was read before invalidation. It stays valid
                        # for this reader; the next lookup must see the new one.
                        self.assertIs(future.result(timeout=1), old)
                    self.assertIs(scope['history_for'](rates, algorithm=0), new)
                    self.assertEqual((rates['dates_ns'], rates['t1']), original)


class VisionColdTimingTests(unittest.TestCase):
    def rates(self):
        return dict(dates_ns=[1, 2, 3], t1=[0.1, 0.2, 0.3])

    def test_slow_phase_intervals_and_generation_are_local_and_safe(self):
        for model in (96, 98):
            scope = scope_for(model)
            clock = [0.0, 0.0]
            def advance(wall, cpu):
                clock[0] += wall
                clock[1] += cpu
            class DelayedLock:
                def __enter__(self):
                    advance(2, 0.01)
                    return self
                def __exit__(self, *exc):
                    pass
            # Keep a real lock for the sink assertion, and advance before its acquisition.
            actual_lock = scope['_CACHE_LOCK']
            @contextmanager
            def delayed_lock():
                with DelayedLock(), actual_lock:
                    yield
            scope['time'] = SimpleNamespace(monotonic=lambda: clock[0], thread_time=lambda: clock[1])
            scope['_INVALIDATE_SEQ'] = 7
            scope['_CACHE_LOCK'] = delayed_lock()
            scope['_fingerprint'].side_effect = lambda *args: (advance(3, .1) or (3, 10))
            result = object()
            def load(*args):
                timing = args[-1]
                for phase, wall, cpu in [('fetch', 5, .2), ('decode', 7, 6), ('align_build', 11, 10)]:
                    advance(wall, cpu)
                    scope['_cold_mark'](timing, phase)
                return result
            scope['_load_history'].side_effect = load
            records = []
            def log(message, node, force=False):
                self.assertEqual(node, 'cv-history')
                self.assertTrue(force)
                self.assertTrue(actual_lock.acquire(blocking=False))
                actual_lock.release()
                self.assertLessEqual(len(('[cv-history] '+message+'\n').encode()), 2048)
                records.append(json.loads(message))
            with patch.dict(sys.modules, {'common':SimpleNamespace(log=log)}):
                self.assertIs(scope['history_for'](self.rates(), algorithm=0), result)
            self.assertEqual(len(records), 1)
            record = records[0]
            for name, wall, cpu in [('lock_wait',2000,10), ('fingerprint',3000,100),
                                    ('fetch',5000,200), ('decode',7000,6000),
                                    ('align_build',11000,10000), ('locked',26000,16300)]:
                self.assertEqual(record[name], dict(wall_ms=wall, thread_cpu_ms=cpu))
            self.assertEqual(record['invalidate_seq'], 7)
            self.assertEqual(record['total_wall_ms'], 28000)
            self.assertEqual(record['last_completed_stage'], 'align_build')
            self.assertEqual(record['outcome'], 'ok')
            self.assertEqual(len(record['key_sha256']), 64)
            self.assertGreater(record['pid'], 0)
            self.assertGreater(record['tid'], 0)
            self.assertTrue(record['utc'].endswith('+00:00'))
            self.assertNotIn('brain_index', json.dumps(record))

    def test_warm_ready_branch_has_no_diagnostic_calls(self):
        for model in (96,98):
            scope, rates, history = VisionCacheAdmissionTests().seeded(model)
            scope['_cold_mark'] = Mock(side_effect=AssertionError('warm marker'))
            scope['_cold_history_timing'] = Mock(side_effect=AssertionError('warm scope'))
            self.assertIs(scope['history_for'](rates, algorithm=0), history)
            scope['_cold_mark'].assert_not_called()
            scope['_cold_history_timing'].assert_not_called()

    def test_original_exception_and_cause_survive_sink_failure(self):
        for model in (96,98):
            for failure in ('fingerprint', 'load'):
                scope = scope_for(model)
                original = ValueError('PRIVATE_SQL_AND_WEIGHTS_MUST_NOT_BE_LOGGED')
                scope['_'+('fingerprint' if failure == 'fingerprint' else 'load_history')].side_effect = original
                records = []
                def log(message, *args, **kwargs):
                    self.assertTrue(scope['_CACHE_LOCK'].acquire(blocking=False))
                    scope['_CACHE_LOCK'].release()
                    records.append(json.loads(message))
                    raise OSError('sink failure')
                with patch.dict(sys.modules, {'common':SimpleNamespace(log=log)}):
                    with self.assertRaises((ValueError,RuntimeError)) as caught:
                        scope['history_for'](self.rates(), algorithm=0)
                self.assertIs(caught.exception.__cause__ if failure == 'fingerprint' else caught.exception, original)
                self.assertEqual(len(records), 1)
                record = records[0]
                self.assertEqual(record['last_completed_stage'], 'lock' if failure == 'fingerprint' else 'fingerprint')
                self.assertIsNone(record['fetch'])
                self.assertIsNone(record['decode'])
                self.assertIsNone(record['align_build'])
                self.assertNotIn('PRIVATE', json.dumps(record))

    def test_short_cold_path_and_failed_clock_do_not_change_results(self):
        for model in (96,98):
            for broken_clock in (False,True):
                scope = scope_for(model)
                cpu = Mock(side_effect=OSError('clock unavailable')) if broken_clock else lambda: 0.0
                scope['time'] = SimpleNamespace(monotonic=lambda: 100.0, thread_time=cpu)
                sink = Mock()
                with patch.dict(sys.modules, {'common':SimpleNamespace(log=sink)}):
                    self.assertIs(scope['history_for'](self.rates(), algorithm=0), scope['_load_history'].return_value)
                sink.assert_not_called()

    def test_invalidate_sequence_is_only_a_process_clear_counter(self):
        for model in (96,98):
            scope = scope_for(model)
            scope['history_for'](self.rates(), algorithm=0)
            self.assertEqual(scope['_INVALIDATE_SEQ'], 0)
            scope['invalidate']()
            self.assertEqual(scope['_INVALIDATE_SEQ'], 1)
            self.assertFalse(scope['_CACHE'])
            scope['history_for'](self.rates(), algorithm=1)
            self.assertEqual(scope['_INVALIDATE_SEQ'], 1)
            scope['invalidate']()
            self.assertEqual(scope['_INVALIDATE_SEQ'], 2)

    def test_concurrent_exceptions_keep_distinct_key_records(self):
        for model in (96,98):
            scope = scope_for(model)
            scope['_load_history'].side_effect = ValueError('private')
            records = []
            with patch.dict(sys.modules, {'common':SimpleNamespace(log=lambda message,*args,**kw:records.append(json.loads(message)))}):
                with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                    futures = [pool.submit(scope['history_for'], self.rates(), algorithm=a) for a in (0,1)]
                    for future in futures:
                        with self.assertRaises(ValueError):
                            future.result(timeout=2)
            expected = {hashlib.sha256(repr(('brain_index%d_eur_usd'%a,a,12)).encode()).hexdigest() for a in (0,1)}
            self.assertEqual({r['key_sha256'] for r in records}, expected)
            self.assertEqual(len(records), 2)


if __name__ == '__main__':
    unittest.main()
