"""
cache_helper.py — кеш /values для всех brain-* микросервисов.

Логика на каждый запрос /values:
  1. SELECT из общего SUPER_* кеша → если запись есть, вернуть сразу.
  2. На compute-worker при MISS вычислить model() и записать результат в общий cache.
  3. На proxy-only ноде при MISS вызвать miss_fn (HTTP-запрос на upstream worker).
  4. Результат compute-worker сохраняется в общий SUPER_* cache через INSERT IGNORE.
"""

import asyncio
import base64 as _b64
import hashlib
import json
import logging
import weakref
import random
import time
from collections import OrderedDict
import zlib as _zlib
from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy import text
from sqlalchemy.exc import InternalError, OperationalError
from db_runtime import connection_scope, is_connection_error

log = logging.getLogger(__name__)

#  Семафор 
_DB_SEM: asyncio.Semaphore | None = None
_DB_SEM_LOCK: asyncio.Lock | None = None
_ENGINE_DB_SEMS = weakref.WeakKeyDictionary()

# Per-process single-flight for identical /values cache misses.
# Only coordinates execution; it does not transform/re-serialize the leader result.
_MISS_FLIGHTS: dict[tuple, asyncio.Task] = {}
_MISS_FLIGHTS_GUARD: asyncio.Lock | None = None
# Empty is a negative cache entry, never perpetual proof of no inputs.
_EMPTY_CHECKED = OrderedDict()
_EMPTY_RECHECK_SECONDS = 60.0
_EMPTY_CHECKED_MAX = 4096


def _get_miss_flights_guard() -> asyncio.Lock:
    global _MISS_FLIGHTS_GUARD
    if _MISS_FLIGHTS_GUARD is None:
        _MISS_FLIGHTS_GUARD = asyncio.Lock()
    return _MISS_FLIGHTS_GUARD


async def _run_singleflight(key: tuple, factory):
    """Run one coroutine per exact cache key and give all waiters the same response.

    The returned top-level response is shallow-copied per waiter because brain_framework appends
    a ``details`` field to the response after cached_values() returns.
    """
    async with _get_miss_flights_guard():
        task = _MISS_FLIGHTS.get(key)
        if task is None:
            task = asyncio.create_task(factory())
            _MISS_FLIGHTS[key] = task

            def _cleanup(done_task, *, _key=key):
                if _MISS_FLIGHTS.get(_key) is done_task:
                    _MISS_FLIGHTS.pop(_key, None)
                if not done_task.cancelled():
                    done_task.exception()

            task.add_done_callback(_cleanup)

    response = await asyncio.shield(task)
    return dict(response)

# Имя таблицы кеша по умолчанию (используется старым кодом без table_name)
_DEFAULT_CACHE_TABLE = "vlad_values_cache"

# ── Кодек result_json (zlib+base64, совместим с brain_framework OPT-6) ────────
# brain_framework.py пишет result_json как "z:<base64(zlib(json))>".
# cache_helper должен уметь читать ОБА формата: старый (plain JSON) и новый (z:...).
_RJ_PREFIX      = "z:"
_RJ_EMPTY_PLAIN = "{}"
_RJ_EMPTY_NEW   = "z:eJyrrgUAAXUA+Q=="   # zlib({}) level=6
_RJ_FLOAT_DIGITS = 4


def _rj_encode(result: dict, *, strict: bool = False) -> str:
    """Сериализует dict → сжатая строка с префиксом 'z:' (формат OPT-6)."""
    if not result:
        return _RJ_EMPTY_NEW
    raw = json.dumps(
        {k: round(v, _RJ_FLOAT_DIGITS) for k, v in result.items()},
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=not strict,
    ).encode()
    encoded = _RJ_PREFIX + _b64.b64encode(_zlib.compress(raw, 6)).decode()
    if strict and len(encoded) > 16777215:
        raise ValueError('Init cache payload exceeds MEDIUMTEXT capacity')
    return encoded


def _rj_decode(s: str) -> dict | None:
    """Десериализует result_json → dict.
    Обрабатывает оба формата: plain JSON (старый) и z:... (новый, OPT-6).
    Возвращает None при любой ошибке — cache_get трактует как MISS.
    """
    if not s or s == _RJ_EMPTY_PLAIN:
        return {}
    if s.startswith(_RJ_PREFIX):
        try:
            return json.loads(_zlib.decompress(_b64.b64decode(s[2:])))
        except Exception as e:
            log.warning(f"_rj_decode zlib error: {e!r} (first 40 chars: {s[:40]!r})")
            return None
    try:
        return json.loads(s)
    except Exception as e:
        log.warning(f"_rj_decode json error: {e!r} (first 40 chars: {s[:40]!r})")
        return None
# ─────────────────────────────────────────────────────────────────────────────


def _get_sem_lock() -> asyncio.Lock:
    global _DB_SEM_LOCK
    if _DB_SEM_LOCK is None:
        _DB_SEM_LOCK = asyncio.Lock()
    return _DB_SEM_LOCK


async def get_db_sem(engine=None) -> asyncio.Semaphore:
    """Bound hot cache operations to the persistent capacity of THIS pool.

    Overflow remains available for framework batch/maintenance operations.
    Gates are recreated when a test or embedding app starts a new event loop.
    """
    if engine is not None:
        loop = asyncio.get_running_loop()
        entry = _ENGINE_DB_SEMS.get(engine)
        if entry is not None and entry[0]() is loop:
            return entry[1]
        pool = getattr(getattr(engine, "sync_engine", None), "pool", None)
        size = pool.size() if callable(getattr(pool, "size", None)) else 10
        limit = max(1, min(30, int(size)))
        sem = asyncio.Semaphore(limit)
        _ENGINE_DB_SEMS[engine] = (weakref.ref(loop), sem)
        return sem
    # Compatibility for older callers without an engine argument.
    global _DB_SEM
    if _DB_SEM is None:
        _DB_SEM = asyncio.Semaphore(30)
    return _DB_SEM


#  DDL 

def _ddl_for_table(table: str) -> str:
    """Генерирует DDL для таблицы кеша с произвольным именем."""
    return f"""
CREATE TABLE IF NOT EXISTS `{table}` (
    id          BIGINT       NOT NULL AUTO_INCREMENT,
    service_url VARCHAR(255) NOT NULL,
    pair        TINYINT      NOT NULL,
    day_flag    TINYINT      NOT NULL,
    date_val    DATETIME     NOT NULL,
    params_hash CHAR(32)     NOT NULL,
    params_json TEXT         NOT NULL,
    result_json MEDIUMTEXT   NOT NULL,
    created_at  DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uq_cache (service_url(100), pair, day_flag, date_val, params_hash),
    INDEX idx_lookup   (service_url(100), pair, day_flag, params_hash)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
"""

# Оставляем _DDL для обратной совместимости (если кто-то импортирует напрямую)
_DDL = _ddl_for_table(_DEFAULT_CACHE_TABLE)

_DATE_FORMATS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%dT%H:%M:%S.%f",
    "%Y-%d-%m %H:%M:%S",
    "%Y-%d-%m %H:%M:%S.%f",
    "%Y-%m-%d",
)

_LOCK_WAIT_TIMEOUT = 1205
_DEADLOCK          = 1213


def _parse_dt(s: str) -> datetime | None:
    stripped = s.strip()
    for fmt in _DATE_FORMATS:
        try:
            return datetime.strptime(stripped, fmt)
        except ValueError:
            continue
    log.error(f"_parse_dt: не удалось распарсить дату: repr={s!r} (stripped={stripped!r})")
    return None


def cache_hash(params: dict) -> str:
    """MD5 от канонического JSON параметров."""
    return hashlib.md5(
        json.dumps(params, sort_keys=True, ensure_ascii=False).encode()
    ).hexdigest()


async def ensure_cache_table(
    engine_vlad: AsyncEngine,
    table_name: str = _DEFAULT_CACHE_TABLE,
) -> None:
    """
    Создаёт таблицу кеша если не существует.

    table_name — имя таблицы для данного сервиса.
    По умолчанию "vlad_values_cache" (обратная совместимость).
    brain_framework передаёт s.cache_table = "vlad_values_cache_svc{PORT}".
    """
    async with connection_scope(engine_vlad) as conn:
        result = await conn.execute(text("""
            SELECT COUNT(*) FROM information_schema.tables
            WHERE table_schema = DATABASE() AND table_name = :tbl
        """), {"tbl": table_name})
        exists = result.scalar() > 0

    if not exists:
        async with connection_scope(engine_vlad, transaction=True) as conn:
            await conn.execute(text(_ddl_for_table(table_name)))
        log.info(f" {table_name} создана")
    else:
        log.debug(f"{table_name} уже существует")


async def load_service_url(engine_super: AsyncEngine, service_id: int) -> str:
    async with connection_scope(engine_super) as conn:
        row = (await conn.execute(
            text("SELECT url FROM brain_service WHERE id = :sid"),
            {"sid": service_id},
        )).fetchone()
    if not row or not row[0]:
        raise RuntimeError(f"URL для SERVICE_ID={service_id} не найден в brain_service")
    url = row[0].rstrip("/")
    log.info(f"  SERVICE_URL (id={service_id}): {url}")
    return url


async def _cache_get(
    engine_vlad: AsyncEngine,
    service_url: str,
    pair: int,
    day: int,
    date_val: datetime,
    p_hash: str,
    table_name: str = _DEFAULT_CACHE_TABLE,
) -> dict | None:
    """
    SELECT из кеша.

    При InternalError ("Packet sequence number wrong" и аналогичных):
      — conn.invalidate() удаляет повреждённое соединение из пула навсегда,
        вместо того чтобы вернуть его туда (что приводило к лавине ошибок).
      — Один retry открывает свежее соединение из пула / создаёт новое.
    """
    params = {"url": service_url, "pair": pair, "day": day, "dv": date_val, "ph": p_hash}
    query  = text(f"""
        SELECT result_json FROM `{table_name}`
        WHERE service_url = :url AND pair = :pair
          AND day_flag = :day AND date_val = :dv AND params_hash = :ph
        LIMIT 1
    """)

    async def _attempt() -> dict | None:
        async with connection_scope(engine_vlad) as conn:
            row = (await conn.execute(query, params)).fetchone()
            if not row or not row[0]:
                return None
            # Both legacy JSON and zlib+base64 remain supported.
            return _rj_decode(row[0])

    sem = await get_db_sem(engine_vlad)
    async with sem:
        try:
            return await _attempt()
        except InternalError as e:
            if not is_connection_error(e):
                raise
            log.warning(f"cache_get InternalError attempt 1, retry: {e}")
            try:
                return await _attempt()
            except Exception as e2:
                log.warning(f"cache_get outer error: {e2}")
                raise
        except Exception as e:
            log.warning(f"cache_get outer error: {e}")
            raise


async def _cache_set(
    engine_vlad: AsyncEngine,
    service_url: str,
    pair: int,
    day: int,
    date_val: datetime,
    params: dict,
    p_hash: str,
    result: dict,
    table_name: str = _DEFAULT_CACHE_TABLE,
) -> None:
    """
    INSERT IGNORE в кеш.

    При InternalError — инвалидируем соединение + retry.
    При OperationalError 1205/1213 (Lock wait timeout / Deadlock) —
      короткий jitter-sleep + retry.
    """
    insert_sql = text(f"""
        INSERT IGNORE INTO `{table_name}`
            (service_url, pair, day_flag, date_val,
             params_hash, params_json, result_json)
        VALUES (:url, :pair, :day, :dv, :ph, :pj, :rj)
    """)
    if result:
        # Repair only a recognized empty derived cache value atomically.
        # A racing non-empty result is never replaced.
        insert_sql = text(str(insert_sql) + """
            ON DUPLICATE KEY UPDATE result_json =
              IF(result_json IN ('{}', '[]', 'z:eJyrrgUAAXUA+Q==', 'z:eJyLjgUAARUAuQ=='),
                 VALUES(result_json), result_json)
        """)
    row_params = {
        "url":  service_url, "pair": pair, "day":  day,
        "dv":   date_val,    "ph":   p_hash,
        "pj":   json.dumps(params, sort_keys=True, ensure_ascii=False),
        "rj":   _rj_encode(result),   # OPT-6: zlib+b64, совместимо с brain_framework
    }

    async def _attempt() -> None:
        async with connection_scope(engine_vlad, transaction=True) as conn:
            await conn.execute(insert_sql, row_params)

    sem = await get_db_sem(engine_vlad)
    for attempt in range(1, 4):
        try:
            async with sem:
                await _attempt()
            return
        except InternalError as e:
            if not is_connection_error(e):
                raise
            if attempt < 3:
                log.warning(f"cache_set InternalError attempt {attempt}, retry: {e}")
                await asyncio.sleep(0.05 * attempt)
            else:
                log.warning("cache_set retry exhausted: %s", type(e).__name__)
                raise
        except OperationalError as e:
            orig_args = getattr(e.orig, "args", (None,))
            err_code  = orig_args[0] if orig_args else None
            if err_code in (_LOCK_WAIT_TIMEOUT, _DEADLOCK) and attempt < 3:
                delay = 0.1 * attempt + random.uniform(0, 0.05)
                log.warning(
                    f"cache_set attempt {attempt} failed (lock/deadlock), "
                    f"retry in {delay:.2f}s: {e}"
                )
                await asyncio.sleep(delay)
            else:
                log.warning("cache_set failed: %s", type(e).__name__)
                raise
        except Exception as e:
            log.warning("cache_set failed: %s", type(e).__name__)
            raise


async def cached_values(
    engine_vlad:  AsyncEngine,
    service_url:  str,
    pair:         int,
    day:          int,
    date:         str,
    extra_params: dict,
    compute_fn,
    node:         str = "",
    table_name:   str = _DEFAULT_CACHE_TABLE,
    compute_on_miss: bool = True,
    miss_fn=None,
    singleflight: bool = True,
) -> dict:
    """
    Универсальная обёртка для endpoint /values.
    Возвращает готовый FastAPI-совместимый dict.

    table_name — имя таблицы кеша (по умолчанию "vlad_values_cache").
    brain_framework передаёт s.cache_table для изоляции по сервисам.

    compute_on_miss=False запрещает локальный model() на proxy-only ноде.
    В таком режиме miss_fn может получить значение у upstream compute-worker и вернуть payload.

    compute_fn / miss_fn могут быть:
      - синхронной функцией, возвращающей dict/None,
      - асинхронной функцией (async def),
      - лямбдой, возвращающей корутину.

    PARITY-SAFE single-flight:
      после обычного cache MISS одинаковый exact-key исполняется только один раз;
      лидер выполняет прежнюю MISS-ветку без изменения результата, остальные
      await-ят тот же response. Разные ключи работают независимо.
    """
    from common import ok_response, err_response

    date_val = _parse_dt(date)
    if date_val is None:
        msg = f"Invalid date format: {date!r}"
        log.error(f"cached_values: {msg} | pair={pair} day={day} params={extra_params} node={node}")
        return err_response(msg)

    p_hash = cache_hash(extra_params)

    flight_key = (
        id(engine_vlad), table_name, service_url, int(pair), int(day), date_val, p_hash,
        bool(compute_on_miss),
    )
    cached = await _cache_get(engine_vlad, service_url, pair, day, date_val, p_hash,
                              table_name=table_name)
    # Non-empty historical data retains the exact fast path. Revalidate empty
    # entries through normal compute/upstream, with bounded negative-cache TTL.
    recently_checked = time.monotonic() - _EMPTY_CHECKED.get(flight_key, float("-inf")) < _EMPTY_RECHECK_SECONDS
    if cached is not None and (cached or recently_checked):
        log.debug(f"HIT  pair={pair} day={day} date={date} params={extra_params}")
        return ok_response(cached)

    async def _miss_once() -> dict:
        # A previous leader may have committed between our first read and
        # admission. Recheck the exact key, including negative-cache TTL.
        latest = await _cache_get(engine_vlad, service_url, pair, day, date_val, p_hash,
                                  table_name=table_name)
        checked = time.monotonic() - _EMPTY_CHECKED.get(flight_key, float("-inf")) < _EMPTY_RECHECK_SECONDS
        if latest is not None and (latest or checked):
            return ok_response(latest)
        # 2. MISS на proxy-only ноде: локальный model() запрещён.
        if not compute_on_miss:
            if miss_fn is None:
                msg = (
                    "Central cache MISS and no upstream fallback is configured | "
                    f"pair={pair} day={day} date={date!r} params={extra_params}"
                )
                log.warning(f"cached_values: {msg} node={node}")
                return err_response(msg)

            try:
                upstream_call = miss_fn()
                if asyncio.iscoroutine(upstream_call):
                    result = await upstream_call
                else:
                    result = await asyncio.to_thread(lambda: upstream_call)
            except Exception as exc:
                msg = (
                    f"Upstream cache fallback failed: {exc} | pair={pair} day={day} "
                    f"date={date!r} params={extra_params}"
                )
                log.warning(f"cached_values: {msg} node={node}")
                return err_response(msg)

            if result is None:
                msg = (
                    "Upstream returned no payload for central cache MISS | "
                    f"pair={pair} day={day} date={date!r} params={extra_params}"
                )
                log.warning(f"cached_values: {msg} node={node}")
                return err_response(msg)
            return ok_response(result)

        # 3. MISS на compute-worker — вычисляем локально и сохраняем в SUPER_* кеш.
        log.debug(f"MISS pair={pair} day={day} date={date} params={extra_params}")

        callable_result = compute_fn()

        if asyncio.iscoroutine(callable_result):
            result = await callable_result
        else:
            result = await asyncio.to_thread(lambda: callable_result)

        if result is None:
            msg = f"Computation returned None | date={date!r} pair={pair} day={day} params={extra_params}"
            log.error(f"cached_values: {msg} node={node}")
            return err_response(
                f"Computation failed (check date or params): date={date!r} params={extra_params}"
            )

        # INSERT IGNORE — прежняя атомарная защита от гонки и дублей.
        await _cache_set(engine_vlad, service_url, pair, day, date_val,
                         extra_params, p_hash, result, table_name=table_name)

        if not result:
            _EMPTY_CHECKED[flight_key] = time.monotonic()
            _EMPTY_CHECKED.move_to_end(flight_key)
            while len(_EMPTY_CHECKED) > _EMPTY_CHECKED_MAX:
                _EMPTY_CHECKED.popitem(last=False)
        else:
            _EMPTY_CHECKED.pop(flight_key, None)
        return ok_response(result)

    # A caller holding a task-owned snapshot lease must execute the MISS
    # in the same task. The caller coordinates its own outer singleflight.
    if not singleflight:
        return await _miss_once()
    return await _run_singleflight(flight_key, _miss_once)
