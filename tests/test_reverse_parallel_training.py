"""Real Numba/FP64 regression for seeded reverse training; no transport or database.

BRAIN_TEST_REVERSE_BASELINE optionally supplies the pre-change module; otherwise
the exact baseline commit is read from local Git without fetching.
BRAIN_TEST_COMMON_FILE may point to the prerequisite common.py during integration.
"""
import asyncio
import ast
import base64
import concurrent.futures
from datetime import datetime, timedelta
import importlib.util
import json
import os
from pathlib import Path
import pickle
import random
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest.mock import patch
import zlib

_CACHE = tempfile.TemporaryDirectory(prefix="brain-reverse-parallel-")
os.environ["NUMBA_CACHE_DIR"] = _CACHE.name
os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")
os.environ.setdefault("OMP_NUM_THREADS", "1")

SOURCE = Path(os.environ.get("BRAIN_TEST_REVERSE_FILE",
                            Path(__file__).resolve().parents[1] / "shared/reverse_learning.py"))
# Execute the actual shared CPU policy, without importing unrelated alert transport.
common_path = Path(os.environ.get("BRAIN_TEST_COMMON_FILE", SOURCE.parent / "common.py"))
policy = next(n for n in ast.parse(common_path.read_text(encoding="utf-8")).body
              if isinstance(n, ast.FunctionDef) and n.name == "auto_model_compute_limit")
common = types.ModuleType("common")
common.os = os
exec(compile(ast.fix_missing_locations(ast.Module(body=[policy], type_ignores=[])),
             str(common_path), "exec"), common.__dict__)

def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module

baseline = os.environ.get("BRAIN_TEST_REVERSE_BASELINE")
if not baseline:
    try:
        result = subprocess.run(
            ["git", "-c", "safe.directory=" + str(SOURCE.parent.parent),
             "-C", str(SOURCE.parent.parent), "show",
             "7c42263d7a1cf8391b22fc92a5c44e47b1535426:shared/reverse_learning.py"],
            env={**os.environ, "GIT_NO_LAZY_FETCH": "1"},
            capture_output=True, timeout=10, check=True)
    except (OSError, subprocess.SubprocessError) as exc:
        raise unittest.SkipTest("Exact offline reverse-learning baseline unavailable; "
                                "set BRAIN_TEST_REVERSE_BASELINE") from exc
    baseline = Path(_CACHE.name) / "reverse_learning_baseline.py"
    baseline.write_bytes(result.stdout)
old = load("reverse_parallel_baseline", baseline)
_previous_common = sys.modules.get("common")
sys.modules["common"] = common
try:
    new = load("reverse_parallel_candidate", SOURCE)
finally:
    if _previous_common is None:
        sys.modules.pop("common", None)
    else:
        sys.modules["common"] = _previous_common
assert old._NUMBA_ENABLED and new._NUMBA_ENABLED, "Actual Numba is required"

def records(module, variant=0):
    return [module.ExtremumRecord(datetime(2025, 1, 1) + timedelta(days=i),
            -1 if i % 2 else 1,
            ["shared", f"code{(i + variant) % 4}", f"tail{i // 3}"],
            1.0 + (i % 5) * 0.125) for i in range(12)]

def args(metric="mean", tail=0, seed=718):
    return dict(max_iter=6, step=0.1, target_precision=0.99,
                active_tail=tail, metric=metric, rng_seed=seed)

def bits(value):
    return pickle.dumps(value, protocol=5)

async def wait_thread_event(event):
    assert await asyncio.to_thread(event.wait, 10), "worker did not enter"

class ParallelTrainingTests(unittest.TestCase):
    @classmethod
    def tearDownClass(cls):
        old._RL_TRAIN_EXECUTOR.shutdown(wait=True)
        new._RL_TRAIN_EXECUTOR.shutdown(wait=True)
        _CACHE.cleanup()

    def test_existing_cpu_policy_and_native_options(self):
        self.assertEqual(new._RL_TRAIN_WORKERS, common.auto_model_compute_limit())
        self.assertEqual(new._RL_TRAIN_EXECUTOR._max_workers, new._RL_TRAIN_WORKERS)
        with patch.dict(os.environ, {"MODEL_COMPUTE_AUTO_CPU_DIVISOR": "4",
                                     "MODEL_COMPUTE_AUTO_MAX": "32"}):
            with patch.object(os, "sched_getaffinity", create=True,
                              return_value=set(range(16))):
                self.assertEqual(common.auto_model_compute_limit(), 4)
            with patch.object(os, "sched_getaffinity", create=True,
                              return_value=set(range(256))):
                self.assertEqual(common.auto_model_compute_limit(), 32)
            with patch.object(os, "sched_getaffinity", create=True, side_effect=OSError), \
                 patch.object(os, "cpu_count", return_value=2):
                self.assertEqual(common.auto_model_compute_limit(), 1)
        for name in ("_precision_one_jit", "_total_precision_jit", "_mark_bad_jit",
                     "_directed_update_jit", "_noise_update_prefix_jit"):
            options = getattr(new, name).targetoptions
            self.assertTrue(options["nogil"])
            self.assertTrue(options["nopython"])
            self.assertFalse(options.get("parallel", False))
            self.assertFalse(options.get("fastmath", False))

    def test_real_numba_sequential_and_threaded_fp64_match_baseline(self):
        cases = [(metric, tail, seed) for metric in ("mean", "min", "weighted")
                 for tail in (0, 4) for seed in (718, 424242)]
        before = random.getstate()
        expected = [old._train_records_numba_exact(records(old, i % 2),
                    **args(*case)) for i, case in enumerate(cases)]
        sequential = [new._train_records_numba_exact(records(new, i % 2),
                      **args(*case)) for i, case in enumerate(cases)]
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            jobs = [pool.submit(new._train_records_numba_exact, records(new, i % 2),
                                **args(*case)) for i, case in enumerate(cases)]
            threaded = [f.result(timeout=30) for f in jobs]
        self.assertEqual([bits(x) for x in sequential], [bits(x) for x in expected])
        self.assertEqual([bits(x) for x in threaded], [bits(x) for x in expected])
        self.assertTrue(any(x[2] > 0 for x in expected), "fixture must rebalance")
        self.assertEqual(before, random.getstate(), "seeded jobs changed global RNG")
        for dispatcher in (new._total_precision_jit, new._directed_update_jit):
            self.assertTrue(dispatcher.nopython_signatures)

    def test_distinct_keys_overlap_with_private_arrays_and_real_native_results(self):
        if new._RL_TRAIN_WORKERS < 2:
            self.skipTest("shared CPU policy resolved a single CPU worker")
        original = new._rebalance_prefix_fast
        barrier = threading.Barrier(2)
        local = threading.local()
        arrays = []
        guard = threading.Lock()
        def checked(*a, **kw):
            if not getattr(local, "entered", False):
                local.entered = True
                with guard:
                    arrays.append(a[0])
                barrier.wait(timeout=10)
            return original(*a, **kw)
        async def run():
            new._train_at_date_cache.clear()
            async def train(i):
                return await new.train_prebuilt_records(
                    records=records(new, i), cache_key=("parallel", i),
                    **{k: v for k, v in args().items() if k != "rng_seed"})
            with patch.object(new, "_rebalance_prefix_fast", checked):
                result = await asyncio.gather(train(0), train(1))
            for i, value in enumerate(result):
                expected = old._train_records_numba_exact(records(old, i),
                    **args(seed=old._stable_seed(("parallel", i))))
                self.assertEqual(bits(value[:4]), bits(expected))
            self.assertEqual(len(arrays), 2)
            import numpy as np
            self.assertFalse(np.shares_memory(*arrays))
            self.assertEqual(len(new._train_at_date_cache), 2)
        asyncio.run(run())

    def test_same_key_once_and_cancelled_owner_retains_lock_until_thread_done(self):
        original = new._train_records_numba_exact
        async def run(cancel):
            new._train_at_date_cache.clear()
            new._seq_codes_cache.clear()
            store = new.ReverseStore(object(), port=8942)
            seq = [(r.date, r.sign) for r in records(new)]
            entered, release = threading.Event(), threading.Event()
            active = 0
            peak = 0
            calls = 0
            guard = threading.Lock()
            def controlled(*a, **kw):
                nonlocal active, peak, calls
                with guard:
                    active += 1
                    peak = max(peak, active)
                    calls += 1
                    first = calls == 1
                try:
                    if first:
                        entered.set()
                        assert release.wait(10)
                    else:
                        self.assertFalse(new._train_at_date_cache,
                                         "cancelled owner published a training result")
                    return original(*a, **kw)
                finally:
                    with guard:
                        active -= 1
            async def provider(date):
                return records(new)[(date - seq[0][0]).days].codes
            async def invoke(day):
                return await store.maybe_retrain(pair=1, day_flag=1,
                    control_date=datetime(2025, 2, day), params_hash="fixture",
                    np_simple_rates={}, active_codes_at=provider, max_iter=6,
                    skip_db_writes=True, model_tag="same")
            with patch.object(new, "collect_extremums_back", return_value=seq), \
                 patch.object(new, "_train_records_numba_exact", controlled):
                owner = asyncio.create_task(invoke(1))
                await wait_thread_event(entered)
                waiter = asyncio.create_task(invoke(2))
                try:
                    await asyncio.sleep(0)
                    if cancel:
                        owner.cancel()
                        await asyncio.sleep(0)
                        owner.cancel()
                        await asyncio.sleep(0)
                        self.assertFalse(owner.done())
                    self.assertEqual(calls, 1)
                finally:
                    release.set()
                if cancel:
                    with self.assertRaises(asyncio.CancelledError):
                        await owner
                    result = await waiter
                else:
                    first, result = await asyncio.gather(owner, waiter)
                    self.assertEqual(bits(first), bits(result))
                self.assertEqual(calls, 2 if cancel else 1)
                self.assertEqual(peak, 1)
                self.assertEqual(len(new._train_at_date_cache), 1)
                return result
        asyncio.run(run(False))
        asyncio.run(run(True))

    def test_all_five_cold_training_modes_match_original_sequence(self):
        import numpy as np
        dates = [datetime(2025, 1, 1) + timedelta(days=i) for i in range(20)]
        close = np.array([100. + (-1)**i * (i + 1) for i in range(20)], dtype=np.float64)
        rates = dict(dates_ns=np.array([int(d.timestamp()) for d in dates], dtype=np.int64),
                     close=close, max=close + 1., min=close - 1.)
        async def run(module, mode):
            module._seq_codes_cache.clear()
            module._train_at_date_cache.clear()
            store = module.ReverseStore(object(), port=8942)
            calls = []
            async def provider(date):
                calls.append(date)
                await asyncio.sleep(0)
                return ["shared", "even" if date.day % 2 == 0 else "odd"]
            result = []
            for day in (1, 2):
                result.append(await store.maybe_retrain(pair=1, day_flag=1,
                    control_date=dates[-1] + timedelta(days=day), params_hash="fixture",
                    np_simple_rates=rates, active_codes_at=provider, train_mode=mode,
                    max_iter=5, extremum_limit=6, extremum_interval=3,
                    skip_db_writes=True, model_tag="same"))
            return result, len(calls)
        for mode in range(5):
            self.assertEqual(bits(asyncio.run(run(old, mode))),
                             bits(asyncio.run(run(new, mode))), mode)

    def test_unseeded_legacy_stream_and_serialization_preserved(self):
        state = random.getstate()
        try:
            random.seed(917)
            expected = old._train_records_numba_exact(records(old), **args(seed=None))
            expected_state = random.getstate()
            random.seed(917)
            actual = new._train_records_numba_exact(records(new), **args(seed=None))
            self.assertEqual(bits(actual), bits(expected))
            self.assertEqual(random.getstate(), expected_state)
            original = new._train_records_numba_exact
            active = 0
            peak = 0
            lock = threading.Lock()
            def checked(*a, **kw):
                nonlocal active, peak
                with lock:
                    active += 1
                    peak = max(peak, active)
                try:
                    time.sleep(.01)  # expose an unprotected second legacy worker
                    return original(*a, **kw)
                finally:
                    with lock:
                        active -= 1
            async def run():
                with patch.object(new, "_train_records_numba_exact", checked):
                    await asyncio.gather(*(new._run_train_records(
                        records=records(new), **args(seed=None)) for _ in range(3)))
            asyncio.run(run())
            self.assertEqual(peak, 1)
        finally:
            random.setstate(state)

    def test_plain_and_compressed_persisted_fp64_universe_load_unchanged(self):
        universe = {"persisted": 1.2345678901234567, "negative": -2.0000000000000004}
        raw = json.dumps(universe)
        encoded = "z:" + base64.b64encode(zlib.compress(raw.encode())).decode()
        class Connection:
            async def __aenter__(self):
                return self
            async def __aexit__(self, *exc):
                return False
            async def execute(self, *a, **kw):
                return self
            def mappings(self):
                return self
            def first(self):
                return {"universe_json": self.value, "precision_val": 0.9876543210123456}
            def connect(self):
                return self
        async def run(module, value):
            store = module.ReverseStore(object(), port=8942)
            store._read_engine = Connection()
            store._read_engine.value = value
            result = await store.load_universe(pair=1, day_flag=1,
                control_date=datetime(2025, 1, 1), params_hash="persisted")
            self.assertEqual(result[0], universe)
            return result
        for value in (raw, encoded):
            self.assertEqual(bits(asyncio.run(run(old, value))),
                             bits(asyncio.run(run(new, value))))

if __name__ == "__main__":
    unittest.main()

