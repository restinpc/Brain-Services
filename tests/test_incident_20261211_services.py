"""Offline regressions for the December 11 services patch (no network/database)."""
from __future__ import annotations

import ast
import asyncio
import concurrent.futures as cf
from contextlib import asynccontextmanager
from datetime import datetime
import os
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

ROOT = Path(os.getenv("BRAIN_TEST_SERVICES_ROOT", Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(ROOT / "shared"))
import cache_helper as ch
import common
import db_runtime as db
import reverse_learning as rl
from sqlalchemy.exc import InternalError, OperationalError, TimeoutError as PoolTimeout
from sqlalchemy.dialects.mysql import dialect as mysql_dialect, DOUBLE
import test_reverse_cached_durability as durability


def packet_error():
    return InternalError(None, None, Exception("Packet sequence number wrong - got 1 expected 2"))


class Result:
    rowcount = 1
    def __init__(self, row=None):
        self.row = row
    def fetchone(self):
        return self.row
    def mappings(self):
        return self
    def first(self):
        return self.row
    def close(self):
        pass


class FakeEngine:
    """SQL/commit/authentication fault injection at actual context boundaries."""
    def __init__(self, *, capacity=10, row=None, entries_errors=(), query_error=None, commit_error=None):
        self.sync_engine = SimpleNamespace(pool=SimpleNamespace(size=lambda: capacity))
        self.entries_errors = list(entries_errors)
        self.query_error, self.commit_error, self.row = query_error, commit_error, row
        self.entries = self.exits = self.active = self.peak = 0
        self.queries = []
        self.invalidate = AsyncMock()
        self.dispose = AsyncMock()

    @asynccontextmanager
    async def connect(self):
        self.entries += 1
        if self.entries_errors:
            exc = self.entries_errors.pop(0)
            if exc is not None:
                raise exc
        self.active += 1
        self.peak = max(self.peak, self.active)
        try:
            yield self
        finally:
            self.active -= 1
            self.exits += 1

    @asynccontextmanager
    async def begin(self):
        async with self.connect():
            yield self
            if self.commit_error is not None:
                raise self.commit_error

    async def execute(self, query, params=None):
        self.queries.append((str(query), params))
        await asyncio.sleep(.001)
        if self.query_error is not None:
            raise self.query_error
        return Result(self.row)


class ConnectionScopeTests(unittest.IsolatedAsyncioTestCase):
    async def test_handshake_failure_retries_before_sql(self):
        engine = FakeEngine(entries_errors=[packet_error(), None])
        async with db.connection_scope(engine, transaction=True) as conn:
            await conn.execute("one write")
        self.assertEqual(engine.entries, 2)
        self.assertEqual(len(engine.queries), 1)
        engine.dispose.assert_not_awaited()

    async def test_query_failure_is_not_replayed(self):
        failure = packet_error()
        engine = FakeEngine(query_error=failure)
        with self.assertRaises(InternalError) as caught:
            async with db.connection_scope(engine, transaction=True) as conn:
                await conn.execute("non-idempotent write")
        self.assertIs(caught.exception, failure)
        self.assertEqual(engine.entries, 1)
        engine.invalidate.assert_awaited_once()
        self.assertEqual(engine.active, 0)

    async def test_commit_failure_is_not_replayed(self):
        failure = packet_error()
        engine = FakeEngine(commit_error=failure)
        with self.assertRaises(InternalError):
            async with db.connection_scope(engine, transaction=True) as conn:
                await conn.execute("one write")
        self.assertEqual(engine.entries, 1)
        self.assertEqual(len(engine.queries), 1)

    async def test_auth_failure_is_not_retried(self):
        engine = FakeEngine(entries_errors=[OperationalError(None, None, Exception(1045, "access denied"))])
        with self.assertRaises(OperationalError):
            async with db.connection_scope(engine):
                self.fail("must not acquire")
        self.assertEqual(engine.entries, 1)

    async def test_pool_exhaustion_is_not_retried(self):
        engine = FakeEngine(entries_errors=[PoolTimeout("pool exhausted")])
        with self.assertRaises(PoolTimeout):
            async with db.connection_scope(engine):
                self.fail("must not acquire")
        self.assertEqual(engine.entries, 1)

    async def test_retry_exhausted_does_not_dispose_pool(self):
        engine = FakeEngine(entries_errors=[packet_error() for _ in range(3)])
        with self.assertRaises(InternalError):
            async with db.connection_scope(engine):
                self.fail("must not acquire")
        self.assertEqual(engine.entries, 3)
        engine.dispose.assert_not_awaited()

    async def test_acquire_deadline_covers_context_entry(self):
        done = asyncio.Event()
        class HangingEngine:
            @asynccontextmanager
            async def connect(self):
                try:
                    await asyncio.Event().wait()
                    yield
                finally:
                    done.set()
        with patch.dict(os.environ, {"MYSQL_ACQUIRE_TIMEOUT": ".01"}):
            with self.assertRaisesRegex(RuntimeError, "DB_CONNECT_ACQUIRE_TIMEOUT"):
                async with db.connection_scope(HangingEngine()):
                    self.fail("must not acquire")
        self.assertTrue(done.is_set())

    async def test_body_cancellation_closes_connection(self):
        engine = FakeEngine()
        with self.assertRaises(asyncio.CancelledError):
            async with db.connection_scope(engine):
                raise asyncio.CancelledError()
        self.assertEqual(engine.active, 0)
        self.assertEqual(engine.exits, 1)


class PoolBuilderTests(unittest.TestCase):
    def test_tcp_credentials_are_not_url_parsed(self):
        with patch.dict(os.environ, {"DB_USER": "user@name", "DB_PASSWORD": "p@ss:/?#% word", "DB_HOST": "localhost", "DB_PORT": "3307", "DB_NAME": "brain", "DB_SOCKET": ""}):
            url = common._database_url("DB")
        self.assertEqual(url.username, "user@name")
        self.assertEqual(url.password, "p@ss:/?#% word")
        self.assertEqual((url.host, url.port, url.database), ("localhost", 3307, "brain"))

    def test_socket_keeps_password_and_database(self):
        with patch.dict(os.environ, {"SUPER_SOCKET": "/tmp/private.sock", "SUPER_USER": "user", "SUPER_PASSWORD": "@x:/?", "SUPER_NAME": "brain"}):
            url = common._database_url("SUPER")
        self.assertEqual(url.query["unix_socket"], "/tmp/private.sock")
        self.assertEqual(url.password, "@x:/?")

    def test_builders_use_public_liveness_and_bounded_connect_options(self):
        with patch("sqlalchemy.ext.asyncio.create_async_engine", return_value=object()) as create, patch.object(db, "install_disconnect_handler") as hook, patch.dict(os.environ, {"MYSQL_CONNECT_TIMEOUT": "7", "MYSQL_POOL_TIMEOUT": "11"}):
            engines = common.build_engines()
        self.assertEqual(len(engines), 3)
        self.assertEqual(hook.call_count, 3)
        for call in create.call_args_list:
            self.assertTrue(call.kwargs["pool_pre_ping"])
            self.assertEqual(call.kwargs["pool_recycle"], 900)
            self.assertEqual(call.kwargs["pool_timeout"], 11)
            self.assertEqual(call.kwargs["connect_args"]["connect_timeout"], 7)

    def test_disconnect_hook_only_invalidates_affected_connection(self):
        registrations = []
        def listens_for(target, event):
            self.assertEqual(event, "handle_error")
            def decorate(fn):
                registrations.append(fn)
                return fn
            return decorate
        with patch("sqlalchemy.event.listens_for", side_effect=listens_for):
            db.install_disconnect_handler(SimpleNamespace(sync_engine=object()))
        ctx = SimpleNamespace(original_exception=Exception("Packet sequence number wrong - got 1 expected 2"), is_disconnect=False, invalidate_pool_on_disconnect=True)
        registrations[0](ctx)
        self.assertTrue(ctx.is_disconnect)
        self.assertFalse(ctx.invalidate_pool_on_disconnect)
        ordinary = SimpleNamespace(original_exception=Exception("duplicate key"), is_disconnect=False, invalidate_pool_on_disconnect=True)
        registrations[0](ordinary)
        self.assertFalse(ordinary.is_disconnect)

    def test_invalid_timeouts_fail_fast(self):
        for raw in ("0", "-1", "nan", "inf", "invalid"):
            with self.subTest(raw=raw), patch.dict(os.environ, {"MYSQL_ACQUIRE_TIMEOUT": raw}):
                with self.assertRaises(ValueError):
                    db.positive_seconds("MYSQL_ACQUIRE_TIMEOUT", 15)

    def test_only_transport_errors_are_retryable(self):
        for code in (2002, 2003, 2006, 2013, 2055):
            with self.subTest(code=code):
                self.assertTrue(db.is_connection_error(OperationalError(None, None, Exception(code, "transport"))))
        for code in (1045, 1062, 1146, 1205, 1213):
            with self.subTest(code=code):
                self.assertFalse(db.is_connection_error(OperationalError(None, None, Exception(code, "not transport"))))
        self.assertFalse(db.is_connection_error(RuntimeError("Packet sequence number wrong")))


class CacheCapacityTests(unittest.IsolatedAsyncioTestCase):
    async def test_hot_cache_reads_do_not_exceed_pool_base_capacity(self):
        engine = FakeEngine(capacity=3)
        result = await asyncio.gather(*(ch._cache_get(engine, "fixture", 1, 0, datetime(2026, 1, 1), str(i)) for i in range(40)))
        self.assertEqual(result, [None] * 40)
        self.assertLessEqual(engine.peak, 3)
        self.assertEqual(engine.active, 0)

    async def test_distinct_engines_have_separate_gates(self):
        a, b = FakeEngine(capacity=1), FakeEngine(capacity=2)
        sa, sb = await ch.get_db_sem(a), await ch.get_db_sem(b)
        self.assertIsNot(sa, sb)
        await sa.acquire()
        await sb.acquire()
        self.assertTrue(sa.locked())
        self.assertFalse(sb.locked())
        sa.release(); sb.release()

    async def test_cache_commit_error_remains_an_error(self):
        engine = FakeEngine(commit_error=RuntimeError("commit lost"))
        with patch('storage_values_native.layout', AsyncMock(return_value=None)), self.assertRaisesRegex(RuntimeError, "commit lost"):
            await ch._cache_set(engine, "fixture", 1, 0, datetime(2026, 1, 1), {}, "h", {"x": 1})

    async def test_identical_key_different_databases_do_not_share_compute(self):
        from contextlib import ExitStack
        a, b = FakeEngine(), FakeEngine()
        async def compute(n):
            await asyncio.sleep(.01)
            return {"x": n}
        with patch.object(ch, "_cache_get", AsyncMock(return_value=None)), patch.object(ch, "_cache_set", AsyncMock()):
            results = await asyncio.gather(*(
                ch.cached_values(engine, "fixture", 1, 0, "2026-01-01 00:00:00", {}, lambda n=n: compute(n))
                for engine, n in ((a, 1), (b, 2))
            ))
        self.assertEqual([x["payLoad"] for x in results], [{"x": 1}, {"x": 2}])

    async def test_orphan_singleflight_failure_is_retrieved(self):
        loop = asyncio.get_running_loop()
        errors, entered, release = [], asyncio.Event(), asyncio.Event()
        async def broken():
            entered.set()
            await release.wait()
            raise RuntimeError("leader failed after client left")
        old = loop.get_exception_handler()
        loop.set_exception_handler(lambda loop, context: errors.append(context))
        try:
            waiter = asyncio.create_task(ch._run_singleflight(("orphan-fixture",), broken))
            await entered.wait()
            waiter.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await waiter
            release.set()
            await asyncio.sleep(.01)
            self.assertNotIn(("orphan-fixture",), ch._MISS_FLIGHTS)
            self.assertEqual(errors, [])
        finally:
            loop.set_exception_handler(old)


class ReverseDatabaseTests(unittest.IsolatedAsyncioTestCase):
    async def test_table_bootstrap_once_even_when_concurrent(self):
        engine = FakeEngine()
        store = rl.ReverseStore(engine, port=8942)
        await asyncio.gather(*(store.ensure_tables() for _ in range(20)))
        self.assertEqual(len(engine.queries), 2)
        self.assertEqual(engine.entries, 1)
        await store.ensure_tables()
        self.assertEqual(engine.entries, 1)

    async def test_failed_table_bootstrap_not_memoized(self):
        engine = FakeEngine(query_error=RuntimeError("DDL denied"))
        store = rl.ReverseStore(engine, port=8942)
        with self.assertRaisesRegex(RuntimeError, "DDL denied"):
            await store.ensure_tables()
        engine.query_error = None
        await store.ensure_tables()
        self.assertEqual(len(engine.queries), 3)
        self.assertEqual(engine.entries, 2)

    async def test_read_uses_existing_engine_not_private_creator_clone(self):
        engine = FakeEngine()
        store = rl.ReverseStore(engine, port=8942)
        self.assertIs(store._read_engine, engine)

    async def test_database_failure_is_not_a_missing_universe(self):
        engine = FakeEngine(query_error=RuntimeError("database is unavailable"))
        store = rl.ReverseStore(engine, port=8942)
        with self.assertRaisesRegex(RuntimeError, "database is unavailable"):
            await store.load_universe(pair=1, day_flag=0, control_date=datetime(2026, 1, 1), params_hash="h")
        self.assertEqual(store._universe_cache, {})

    async def test_missing_row_remains_a_legitimate_miss(self):
        store = rl.ReverseStore(FakeEngine(), port=8942)
        self.assertIsNone(await store.load_universe(pair=1, day_flag=0, control_date=datetime(2026, 1, 1), params_hash="h"))

    async def test_corrupted_weights_are_not_a_miss(self):
        store = rl.ReverseStore(FakeEngine(row={"universe_json": "broken", "precision_val": .9}), port=8942)
        with self.assertRaisesRegex(RuntimeError, "REVERSE_UNIVERSE_INVALID"):
            await store.load_universe(pair=1, day_flag=0, control_date=datetime(2026, 1, 1), params_hash="h")

    async def test_reservation_retries_only_pre_statement_handshake(self):
        engine = FakeEngine(entries_errors=[packet_error(), None])
        store = rl.ReverseStore(engine, port=8942)
        store.ensure_tables = AsyncMock()
        result = await store.reserve_slot(pair=1, day_flag=0, control_date=datetime(2026, 1, 1), params_hash="h", triggered_by="fixture", history_window=50, active_tail=0, precision_metric="mean", init_mode="mode0", step_size=.1, target_precision=.95)
        self.assertTrue(result)
        self.assertEqual(engine.entries, 2)
        self.assertEqual(len(engine.queries), 1)
        engine.dispose.assert_not_awaited()

    async def test_reservation_commit_failure_does_not_retry_insert(self):
        engine = FakeEngine(commit_error=packet_error())
        store = rl.ReverseStore(engine, port=8942)
        store.ensure_tables = AsyncMock()
        with self.assertRaises(InternalError):
            await store.reserve_slot(pair=1, day_flag=0, control_date=datetime(2026, 1, 1), params_hash="h", triggered_by="fixture", history_window=50, active_tail=0, precision_metric="mean", init_mode="mode0", step_size=.1, target_precision=.95)
        self.assertEqual(len(engine.queries), 1)


class DurabilityFailureTests(unittest.IsolatedAsyncioTestCase):
    setup_probe = durability.DurabilityTests.setup_probe

    async def test_failed_save_does_not_publish_durable_ram_entry(self):
        for method in ("train_and_save", "maybe_retrain"):
            obj, trainer, args = self.setup_probe()
            obj.save_universe.side_effect = RuntimeError("disk full")
            with self.assertRaisesRegex(RuntimeError, "disk full"):
                await getattr(obj, method)(**args)
            self.assertEqual(obj._universe_cache, {})

    async def test_existing_training_cache_hit_still_persists_live_job(self):
        obj, trainer, args = self.setup_probe()
        ns = obj.maybe_retrain.__globals__
        dt = args["control_date"]
        key = (((int(dt.timestamp()), 1),), (("x",),), 0, 20, .1, .95, 0, "mean")
        ns["_train_at_date_cache"][key] = ({"x": 1.23456789012345}, .97, 2, 50)
        result = await obj.maybe_retrain(**args)
        self.assertEqual(result[0], {"x": 1.23456789012345})
        obj.reserve_slot.assert_awaited_once()
        obj.save_universe.assert_awaited_once()
        self.assertEqual(obj.finish_slot.await_args.kwargs["state"], "done")

    async def test_fill_cache_failure_never_finishes_a_database_job(self):
        for method in ("train_and_save", "maybe_retrain"):
            obj, trainer, args = self.setup_probe()
            trainer.side_effect = RuntimeError("training failed")
            with self.assertRaisesRegex(RuntimeError, "training failed"):
                await getattr(obj, method)(**args, skip_db_writes=True)
            obj.reserve_slot.assert_not_awaited()
            obj.save_universe.assert_not_awaited()
            obj.finish_slot.assert_not_awaited()

    async def test_fill_cache_does_not_seed_durable_universe_cache(self):
        for method in ("train_and_save", "maybe_retrain"):
            obj, trainer, args = self.setup_probe()
            await getattr(obj, method)(**args, skip_db_writes=True)
            self.assertEqual(obj._universe_cache, {})

    async def test_cleanup_error_does_not_mask_original_save_error(self):
        for method in ("train_and_save", "maybe_retrain"):
            obj, trainer, args = self.setup_probe()
            obj.save_universe.side_effect = RuntimeError("original disk failure")
            obj.finish_slot.side_effect = RuntimeError("secondary cleanup failure")
            with self.assertRaisesRegex(RuntimeError, "original disk failure"):
                await getattr(obj, method)(**args)

    async def test_cancelled_live_training_releases_owned_job_as_failed(self):
        for method in ("train_and_save", "maybe_retrain"):
            obj, trainer, args = self.setup_probe()
            trainer.side_effect = asyncio.CancelledError()
            with self.assertRaises(asyncio.CancelledError):
                await getattr(obj, method)(**args)
            obj.finish_slot.assert_awaited_once()
            self.assertEqual(obj.finish_slot.await_args.kwargs["state"], "failed")
            obj.save_universe.assert_not_awaited()

    async def test_read_failure_cannot_trigger_training(self):
        obj, trainer, args = self.setup_probe()
        obj.load_universe.side_effect = RuntimeError("read failure")
        with self.assertRaisesRegex(RuntimeError, "read failure"):
            await obj.maybe_retrain(**args)
        trainer.assert_not_awaited()
        obj.reserve_slot.assert_not_awaited()


class ProxyQueueTests(unittest.IsolatedAsyncioTestCase):
    async def test_queued_proxy_expires_without_executing_request(self):
        tree = ast.parse((ROOT / "shared/brain_framework.py").read_text())
        nodes = [n for n in tree.body if getattr(n, "name", None) in ("_env_int", "_RuntimeCoordinator")]
        ns = {"asyncio": asyncio, "os": os, "_cf": cf}
        exec(compile(ast.Module(body=nodes, type_ignores=[]), "actual_proxy", "exec"), ns)
        with patch.dict(os.environ, {"CACHE_UPSTREAM_TIMEOUT": "1", "CACHE_UPSTREAM_CONCURRENCY": "1"}):
            rc = ns["_RuntimeCoordinator"](80, model_limit=1)
            await rc.proxy_sem.acquire()
            callback = Mock()
            try:
                with self.assertRaisesRegex(RuntimeError, "CACHE_UPSTREAM_ADMISSION_TIMEOUT"):
                    await asyncio.wait_for(rc.run_proxy(callback), timeout=2)
                callback.assert_not_called()
                self.assertEqual(rc.proxy_waiting, 0)
                self.assertEqual(rc.proxy_active, 0)
            finally:
                rc.proxy_sem.release()
                rc.shutdown()


class NumericSchemaTests(unittest.TestCase):
    def test_parser_retains_its_original_float_storage(self):
        source = (ROOT / "parser/BEA.py").read_text()
        self.assertIn('"value_clean": Float()', source)
        self.assertNotIn('"value_clean": DOUBLE()', source)
        self.assertIn("from sqlalchemy import create_engine, text, String, Float, Date, Text, DateTime", source)

    def test_non_weight_sql_builders_keep_original_float_columns(self):
        import re
        paths = ["23/cal_cyclical_events.py", "51/context_idx.py", "52/context_idx.py", "54/context_idx.py", "55/context_idx.py", "59/context_idx.py", "60/context_idx.py", "parser/data_gov.py", "parser/OpenMeteo_climate.py", "parser/USGS_earthquakes.py", "parser/GDELT_events.py"]
        for path in paths:
            with self.subTest(path=path):
                source = (ROOT / path).read_text()
                self.assertRegex(source, r"(?i)\bfloat\b")

    def test_weight_codec_preserves_large_finite_fp64_values(self):
        import math
        values = {"incident": 1.1583e39, "negative": -1e70}
        decoded = ch._rj_decode(ch._rj_encode(values))
        self.assertEqual(decoded, values)
        self.assertTrue(all(math.isfinite(v) for v in decoded.values()))


if __name__ == "__main__":
    unittest.main()
