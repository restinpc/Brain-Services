"""Bound DB connection acquisition; never replay an admitted transaction.

The connection/authentication phase may be retried because no application SQL has
run yet. A query or COMMIT failure is always returned to the caller. MySQL packet
sequence failures invalidate the affected connection, not every service pool.
"""
from __future__ import annotations

import asyncio
import logging
from contextlib import AsyncExitStack, asynccontextmanager
import math
import os
import random
import sys
import time
import json
import socket
import threading
import weakref
from functools import lru_cache

from sqlalchemy.exc import DBAPIError
from request_runtime import remaining

_POOL_LOOPS = weakref.WeakKeyDictionary()
_POOL_LOOPS_LOCK = threading.Lock()


@lru_cache(maxsize=8192)
def _mysql_datetime(value):
    # DATETIME/TIMESTAMP wire values and their decoded objects are immutable.
    # Keep the driver's exact parser, including invalid/zero-date behaviour.
    from pymysql.converters import convert_datetime
    return convert_datetime(value)


def mysql_conversions():
    """Public aiomysql/PyMySQL conv option; numeric/JSON decoders unchanged."""
    from pymysql.converters import conversions, convert_datetime
    result = dict(conversions)
    if os.getenv('MYSQL_DATETIME_CACHE', '1') != '0':
        for field, converter in result.items():
            if converter is convert_datetime:
                result[field] = _mysql_datetime
    return result


def _scope_error(engine, code, phase):
    error = RuntimeError(code)
    # Exception notes are included in tracebacks without changing the stable
    # error code/group. Never stringify a URL containing credentials.
    url = getattr(engine, 'url', None)
    pool = getattr(getattr(engine, 'sync_engine', None), 'pool', None)
    context = dict(phase=phase, host=getattr(url,'host',None),
                   port=getattr(url,'port',None), database=getattr(url,'database',None),
                   hostname=socket.gethostname(), pid=os.getpid(),
                   event_loop=id(asyncio.get_running_loop()))
    for key, method in [('pool_size','size'),('checked_out','checkedout')]:
        value = getattr(pool, method, None)
        if callable(value):
            try: context[key] = value()
            except Exception: pass
    note = 'DB_SCOPE_CONTEXT '+json.dumps(context,sort_keys=True)
    error.add_note(note)
    # Callers that log str(error) omit exception notes; retain the safe phase
    # locally without changing the stable error code or exposing SQL/credentials.
    logging.getLogger(__name__).warning('%s %s', code, note)
    return error


def _acquisition_phase(error):
    """Best known phase from the cancelled driver's traceback, never its locals.

    AsyncEngine checkout includes pre-ping, TCP, greeting, authentication and
    dialect initialization. Missing/changed driver frames remain explicitly
    unknown; an acquire timeout is not evidence that the pool was exhausted.
    """
    phase = 'checkout_or_handshake'
    seen = set()
    while error is not None and id(error) not in seen and len(seen) < 16:
        seen.add(id(error))
        trace = error.__traceback__
        while trace is not None:
            module = trace.tb_frame.f_globals.get('__name__', '')
            name = trace.tb_frame.f_code.co_name
            if module.startswith('sqlalchemy.'):
                if name == '_do_get': phase = 'pool_checkout'
                elif name in ('do_ping', '_do_ping_w_event'): phase = 'pre_ping'
                elif name == 'on_connect': phase = 'session_init'
            elif module.startswith('aiomysql.'):
                if name == '_get_server_information': phase = 'server_greeting'
                elif name == '_request_authentication': phase = 'authentication'
                elif name == 'ping': phase = 'pre_ping'
            elif module.startswith('asyncio.') and name in ('open_connection', 'create_connection', '_connect_sock'):
                phase = 'tcp_connect'
            trace = trace.tb_next
        error = error.__cause__ if error.__cause__ is not None else error.__context__
    return phase


def _assert_pool_loop(engine):
    from sqlalchemy.pool import NullPool
    pool = getattr(getattr(engine, 'sync_engine', None), 'pool', None)
    if isinstance(pool, NullPool):
        return
    # dispose() replaces the public pool, so a disposed engine may be adopted
    # by its new loop. Existing live pooled connections cannot cross loops.
    key = pool if pool is not None else engine
    loop = asyncio.get_running_loop()
    with _POOL_LOOPS_LOCK:
        try:
            owner = _POOL_LOOPS.get(key)
            if owner is None: _POOL_LOOPS[key] = loop
            elif owner is not loop:
                raise _scope_error(engine,'DB_ENGINE_EVENT_LOOP_MISMATCH','ownership')
        except TypeError:
            # Test doubles may not support weak references; real SA pools do.
            pass


async def _finish_cleanup(awaitable, driver=None, timeout=5.0, *, connection=None):
    """Repeated cancellation cannot abandon a checked-out connection cleanup."""
    task = asyncio.create_task(awaitable)
    cancelled = None
    expired = False
    timer = None
    if driver is not None and type(driver).__module__.startswith('aiomysql.'):
        def expire():
            nonlocal expired
            # Cleanup may have completed while its observer was delayed by the
            # event loop. The driver can already belong to a new pool borrower.
            if task.done():
                return
            # AsyncConnection.__aexit__ shields an inner close task. That task
            # can return the driver to the pool before this outer cleanup task
            # receives its completion notification. Never close a new borrower's
            # socket just because the old owner's observer is still pending.
            if connection is not None and (connection.closed or connection.invalidated):
                return
            expired = True
            # Public aiomysql close() terminates this socket synchronously;
            # it never sends another SQL command into a pending packet stream.
            driver.close()
        timer = asyncio.get_running_loop().call_later(timeout, expire)
    try:
        while True:
            try:
                result = await asyncio.shield(task)
                break
            except asyncio.CancelledError as error:
                if task.done():
                    raise
                cancelled = error
    except BaseException as error:
        if expired:
            raise RuntimeError('DB_CLEANUP_TIMEOUT: transaction outcome must be read back; do not replay writes') from error
        raise
    finally:
        if timer is not None: timer.cancel()
    if expired:
        raise RuntimeError('DB_CLEANUP_TIMEOUT: transaction outcome must be read back; do not replay writes')
    if cancelled is not None:
        raise cancelled
    return result


def positive_seconds(name: str, default: float) -> float:
    value = float(os.getenv(name, str(default)))
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive finite number")
    return value


def is_connection_error(exc: BaseException) -> bool:
    """Classify transport errors only; not auth, schema, locks or pool exhaustion."""
    if not isinstance(exc, DBAPIError):
        return False
    original = exc.orig
    args = getattr(original, "args", ())
    return bool(
        exc.connection_invalidated
        or (args and args[0] in (2002, 2003, 2006, 2013, 2055))
        or "packet sequence number wrong" in str(original).lower()
    )


def install_disconnect_handler(engine) -> None:
    """Use SQLAlchemy's public hook, without changing private pool fields."""
    from sqlalchemy import event

    @event.listens_for(engine.sync_engine, "handle_error")
    def packet_disconnect(context):
        if "packet sequence number wrong" in str(context.original_exception).lower():
            context.is_disconnect = True
            # A failed socket is not evidence that every other socket is broken.
            context.invalidate_pool_on_disconnect = False


@asynccontextmanager
async def connection_scope(engine, *, transaction: bool = False, attempts: int = 3,
                           transaction_timeout: float | None = None):
    """Acquire with bounded retries, then yield exactly once.

    This wraps both connect() and begin() context managers so failure during
    initial authentication is covered too. Pool timeouts are not retried. There
    is deliberately no retry around the body or around __aexit__ / COMMIT.
    """
    if not 1 <= attempts <= 3:
        raise ValueError("connection attempts must be between 1 and 3")
    if transaction_timeout is not None and (not math.isfinite(transaction_timeout) or transaction_timeout <= 0):
        raise ValueError('transaction_timeout must be positive and finite, or None')
    _assert_pool_loop(engine)
    cleanup_timeout = min(5.0, positive_seconds('MYSQL_CLEANUP_TIMEOUT', 5.0))
    deadline = time.monotonic() + remaining(positive_seconds("MYSQL_ACQUIRE_TIMEOUT", 15.0))
    stack = AsyncExitStack()
    driver = None
    conn = None
    try:
        for attempt in range(attempts):
            try:
                if time.monotonic() >= deadline:
                    raise _scope_error(engine,'DB_CONNECT_ACQUIRE_TIMEOUT','checkout_or_handshake')
                manager = engine.begin() if transaction else engine.connect()
                conn = await asyncio.wait_for(
                    stack.enter_async_context(manager), timeout=max(.001, deadline-time.monotonic())
                )
                break
            except asyncio.TimeoutError as exc:
                raise _scope_error(engine,'DB_CONNECT_ACQUIRE_TIMEOUT',_acquisition_phase(exc)) from exc
            except Exception as exc:
                if attempt == attempts - 1 or not is_connection_error(exc):
                    raise
                if time.monotonic() >= deadline:
                    raise _scope_error(engine,'DB_CONNECT_ACQUIRE_TIMEOUT','checkout_or_handshake') from exc
                await asyncio.sleep(min(deadline-time.monotonic(), random.uniform(.08,.12) * 2 ** attempt))
        if hasattr(conn,'get_raw_connection'):
            driver = (await conn.get_raw_connection()).driver_connection
        body_budget = asyncio.timeout(transaction_timeout)
        try:
            # Acquiring, executing SQL and finishing COMMIT are distinct phases.
            # A long background load/rebuild must not inherit a 30s body limit.
            # HTTP cancellation still propagates; cleanup owns its own budget.
            async with body_budget:
                yield conn
        except BaseException as exc:
            if is_connection_error(exc) or isinstance(exc, (asyncio.CancelledError, TimeoutError)):
                try:
                    await _finish_cleanup(conn.invalidate(), driver, cleanup_timeout, connection=conn)
                except Exception:
                    # Preserve the original query error, not a cleanup error.
                    pass
            if isinstance(exc, TimeoutError) and body_budget.expired():
                raise _scope_error(engine,'DB_TRANSACTION_TIMEOUT','transaction_body') from exc
            raise
    finally:
        try:
            await _finish_cleanup(stack.__aexit__(*sys.exc_info()), driver, cleanup_timeout, connection=conn)
        except BaseException:
            # A failed rollback/COMMIT can leave AsyncConnection logically open
            # even after the watchdog terminated its driver socket. Invalidate
            # that owner's handle and close it so its checkout cannot leak.
            # Never issue another transaction command or replay its SQL.
            if conn is not None and not getattr(conn, 'closed', True):
                try:
                    await _finish_cleanup(conn.invalidate(), driver, cleanup_timeout, connection=conn)
                    await _finish_cleanup(conn.close(), driver, cleanup_timeout, connection=conn)
                except Exception:
                    logging.getLogger(__name__).exception('DB_CLEANUP_RELEASE_FAILED')
            raise


async def execute_query(conn, statement, parameters=None, *, timeout=None):
    """One buffered SQL operation, never a retry or a whole-block deadline.

    Streaming/rebuild callers use their explicit operation policy instead of
    putting an arbitrary HTTP limit around cursor consumption. Result decoding
    for execute() is included by the driver; COMMIT/rollback use owned cleanup.
    """
    return await _query_operation(conn, lambda: conn.execute(statement, parameters), timeout)


async def run_sync_query(conn, operation, *, timeout=None):
    """Bridge a bounded DB operation with the same cancellation/invalidation policy."""
    return await _query_operation(conn, lambda: conn.run_sync(operation), timeout)


async def _query_operation(conn, operation, timeout):
    limit = positive_seconds('MYSQL_QUERY_TIMEOUT', 30.0) if timeout is None else timeout
    budget = asyncio.timeout(remaining(limit))
    # Capture the owned driver before cancellation. SQLAlchemy may already mark
    # the transaction invalid on timeout; asking for a raw connection afterwards
    # would try to revalidate it and hide the original deadline error.
    driver = (await conn.get_raw_connection()).driver_connection if hasattr(conn,'get_raw_connection') else None
    try:
        async with budget:
            return await operation()
    except TimeoutError as error:
        if not budget.expired():
            raise
        await _finish_cleanup(conn.invalidate(), driver, connection=conn)
        raise _scope_error(getattr(conn,'engine',conn),'DB_QUERY_TIMEOUT','query') from error
