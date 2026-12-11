"""Bound DB connection acquisition; never replay an admitted transaction.

The connection/authentication phase may be retried because no application SQL has
run yet. A query or COMMIT failure is always returned to the caller. MySQL packet
sequence failures invalidate the affected connection, not every service pool.
"""
from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack, asynccontextmanager
import math
import os

from sqlalchemy.exc import DBAPIError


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
async def connection_scope(engine, *, transaction: bool = False, attempts: int = 3):
    """Acquire with bounded retries, then yield exactly once.

    This wraps both connect() and begin() context managers so failure during
    initial authentication is covered too. Pool timeouts are not retried. There
    is deliberately no retry around the body or around __aexit__ / COMMIT.
    """
    if not 1 <= attempts <= 3:
        raise ValueError("connection attempts must be between 1 and 3")
    timeout = positive_seconds("MYSQL_ACQUIRE_TIMEOUT", 15.0)
    async with AsyncExitStack() as stack:
        for attempt in range(attempts):
            try:
                manager = engine.begin() if transaction else engine.connect()
                conn = await asyncio.wait_for(
                    stack.enter_async_context(manager), timeout=timeout
                )
                break
            except asyncio.TimeoutError as exc:
                raise RuntimeError("DB_CONNECT_ACQUIRE_TIMEOUT") from exc
            except Exception as exc:
                if attempt == attempts - 1 or not is_connection_error(exc):
                    raise
                await asyncio.sleep(0.10 * (2 ** attempt))
        try:
            yield conn
        except BaseException as exc:
            if is_connection_error(exc):
                try:
                    await conn.invalidate()
                except Exception:
                    # Preserve the original query error, not a cleanup error.
                    pass
            raise
