"""Exercise the actual CV history cache, without SQL or service startup."""
import ast
import concurrent.futures
from contextlib import nullcontext
from pathlib import Path
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock


def scope_for(model):
    path = Path(__file__).resolve().parents[1] / str(model) / 'vision_codes.py'
    tree = ast.parse(path.read_text(encoding='utf-8'))
    function = next(node for node in tree.body
                    if isinstance(node, ast.FunctionDef) and node.name == 'history_for')
    scope = dict(time=time, MAX_PATTERN_DEPTH=12, _CACHE={}, _CACHE_LOCK=threading.Lock(),
                 _HISTORY_CHECK_SECONDS=60, _CACHE_LIMIT=8,
                 index_table_name=lambda algorithm, rates_table: 'brain_index%d_eur_usd' % algorithm,
                 rates_suffix=lambda table: 'eur_usd',
                 _CachedHistory=lambda *args: SimpleNamespace(**dict(zip(
                     ('dates', 't1', 'fingerprint', 'checked_at', 'history'), args))),
                 engine=lambda: SimpleNamespace(connect=lambda: nullcontext(object())),
                 _fingerprint=Mock(return_value=(3, 10)),
                 _load_history=Mock(return_value=object()))
    module = ast.Module(body=[ast.ImportFrom(module='__future__', names=[ast.alias(name='annotations')], level=0), function], type_ignores=[])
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


if __name__ == '__main__':
    unittest.main()
