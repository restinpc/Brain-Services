"""
brain_framework.py v21.5 — autonomous dataset synchronization over v21.4.

Read-only SQL snapshots are compared with the current RAM state. Unchanged
rows and indexes are retained; changed snapshots publish atomically. Large
direct sources compare SHA-256 blocks before transferring changed rows.
Original compatibility and test/reverse-learning contracts below are retained.


Исправление v21.1 — PARAM/TEST-COMPAT:
  PRETEST/BACKTEST/CREATE_SCORE учитывают PARAM_RANGE вместо hardcoded param="".
  POSTTEST фильтрует cache по type/var/param, декодирует zlib result_json и
  показывает как агрегат, так и отдельные результаты по каждому param-slot.
  CREATE_SCORE сравнивает backtest с posttest ТОГО ЖЕ params_hash.
  CLEAR_CACHE умеет очищать конкретные params и учитывает PARAM_RANGE.
  DIAGNOSTICS при пропущенном param используют первый элемент PARAM_RANGE.

Рефакторинг v21.0:
  EVENT-OUTCOME-CONTRACT: stored_t1 сохранён как исторический outcome следующего
  интервала; close-open больше не подменяет T1.
  CAUSAL-OUTCOME: исторический outcome используется только после полного закрытия
  соответствующего часа/дня к моменту target_date.
  CURRENT-vs-ANALOG: отдельно выбираются текущие события и их исторические аналоги.
  SHIFT-SEMANTICS: outcome исторического аналога сдвигается так же, как событие
  относительно целевой даты.
  SINGLE-CORE: одиночный и fused multi-slot пути используют одну реализацию.
  NO-SILENT-FALLBACK: при отсутствии stored_t1 framework возвращает пустой outcome,
  а не синтезирует другое значение.

Оптимизации v20 над v19:
  AUTO-3: один проход по событиям сразу для всех type/var.
  AUTO-4: H1 рассчитывается для каждого точного target timestamp.
          Группировка по состоянию дня отключена как семантически небезопасная.
  AUTO-5: объединённые bulk INSERT и однократная сериализация одинаковых результатов.

Исправление v20.3:
  DAILY-CAUSAL: отдельная функция сохраняет строгую причинность H1,
                а для D1 при точном совпадении использует последнюю
                завершённую дневную свечу D-1 вместо пустого результата.

Критическое исправление v20.1:
  SAFE-STATE: модели с глобальным хронологическим состоянием автоматически
              считаются строго последовательно; fill/pretest/live разделены по scope.

Сохранены оптимизации v19:
  AUTO-1: zero-copy list views вместо rates[:idx] / dataset[:idx] на каждой свече.
  AUTO-2: run_standard_model автоматически выбирает события только из точного
          окна [date-shift_window, date] через NumPy searchsorted.
          MODEL_USES_RATE_HISTORY и MODEL_CAN_FILTER_DATASET_BY_DATE не нужны.

Сохранены оптимизации v18:
  OPT-1..5: fill_cache (см. v15).
  OPT-6: result_json сжимается zlib+base64 с префиксом 'z:' при записи.
          Старые строки (без префикса) читаются как обычный JSON — нулевая миграция.
          Экономия ~60% места. Точность float снижена 6→4 знака (достаточно для весов).
"""

from __future__ import annotations

FRAMEWORK_VERSION = "21.6-unified-causal-incremental-rc1+snapshot-v6"

import asyncio
import bisect
import concurrent.futures as _cf
import copy as _copy
import inspect
import hashlib
import json as _json
import zlib   as _zlib
import base64 as _b64
import math
import os
import random
import sys
import time as _time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta

try:
    import requests as _requests
except ImportError:
    _requests = None  # type: ignore

import numpy as np

from fastapi import FastAPI, Query, Request
from sqlalchemy import text
from db_runtime import _finish_cleanup
from dotenv import load_dotenv
from dataclasses import dataclass
from datetime import date
from typing import Any
import re

# BEGIN embedded dynamic synchronization (single-file deployment)
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z_0-9]*$")


def safe_identifier(value: str) -> str:
    if not isinstance(value, str) or not _IDENTIFIER.fullmatch(value):
        raise ValueError(f"Unsafe SQL identifier: {value!r}")
    return f"`{value}`"


def normalize_row(row: dict) -> dict:
    return {key: datetime(value.year, value.month, value.day)
            if type(value) is date else value for key, value in dict(row).items()}


@dataclass(frozen=True)
class TableContract:
    table: str
    primary_key: str
    updated_at: str
    date_alias: str | None = None

    def select_columns(self) -> str:
        suffix = (f", {safe_identifier(self.date_alias)} AS `date`"
                  if self.date_alias and self.date_alias != "date" else "")
        return "*" + suffix


async def discover_contract(engine, *, table: str, date_alias: str | None = None,
                            updated_column: str = "updated_at",
                            primary_key: str | None = None,
                            explicit_contract: bool = False) -> TableContract:
    """Validate read-only schema: column-level ON UPDATE or explicit writer contract.

    A SELECT with joins/custom transformations cannot be safely patched using
    table-level changes. Caller must only invoke this for a direct table source.
    """
    safe_identifier(table)
    safe_identifier(updated_column)
    if date_alias:
        safe_identifier(date_alias)
    if primary_key:
        safe_identifier(primary_key)
    async with engine.connect() as conn:
        result = await conn.execute(text("""
            SELECT COLUMN_NAME, EXTRA
            FROM information_schema.COLUMNS
            WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = :tbl
        """), {"tbl": table})
        cols = {str(row[0]): str(row[1] or "").lower() for row in result.fetchall()}
        result = await conn.execute(text("""
            SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE
            WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = :tbl
              AND CONSTRAINT_NAME = 'PRIMARY'
            ORDER BY ORDINAL_POSITION
        """), {"tbl": table})
        primary = [str(row[0]) for row in result.fetchall()]
        result = await conn.execute(text("""
            SELECT INDEX_NAME, COLUMN_NAME FROM information_schema.STATISTICS
            WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = :tbl
              AND SEQ_IN_INDEX = 1
        """), {"tbl": table})
        leading_indexed = {str(row[1]) for row in result.fetchall()}
    if updated_column not in leading_indexed:
        raise ValueError(f"{table}.{updated_column} lacks a leading index; 10s polling would scan the whole table")
    if len(primary) != 1:
        raise ValueError("A single-column PRIMARY KEY is required for delta replay")
    pk = primary[0]
    if primary_key and primary_key != pk:
        raise ValueError(f"Configured primary key {primary_key!r} differs from {pk!r}")
    if updated_column not in cols:
        raise ValueError(f"No {updated_column!r} column in {table}; reliable delta unavailable")
    if not explicit_contract and "on update" not in cols[updated_column]:
        raise ValueError(f"{table}.{updated_column} lacks ON UPDATE; cannot trust edits")
    if date_alias and date_alias not in cols:
        raise ValueError(f"Date alias source {date_alias!r} not present in {table}")
    return TableContract(table, pk, updated_column, date_alias)


def _normalized_date(row):
    value = row.get("date")
    if not isinstance(value, datetime):
        raise ValueError("Delta row lacks datetime 'date'; refusing to publish")
    return value


def apply_delta_snapshot(old_rows: list[dict], changes: dict[Any, dict | None],
                         *, pk: str, key_field: str,
                         old_by_key: dict | None = None,
                         old_key_dates: dict | None = None,
                         key_fn=None) -> dict:
    """Build new state without DB re-SELECT; reuse unaffected per-key indexes.

    Dataset/dates/timestamps must have new list identity for atomic publication;
    per-key groups are rebuilt only for affected keys when old_by_key exists.
    """
    if not changes:
        return {}
    changed_ids = set(changes)
    row_key = key_fn or (lambda row: row.get(pk))
    additions = [(row if key_fn else normalize_row(row)) for row in changes.values() if row is not None]
    for row in additions:
        if not key_fn and (pk not in row or row[pk] is None):
            raise ValueError(f"Delta missing PK {pk}")
        _normalized_date(row)
    survivors = [row for row in old_rows if row_key(row) not in changed_ids]
    additions.sort(key=lambda row: row["date"])
    out = _merge_sorted(survivors, additions)
    dates = [row["date"] for row in out]
    if old_by_key is None:
        by_key = {}
        for row in out:
            key = row.get(key_field)
            if key is not None:
                by_key.setdefault(key, []).append(row)
        key_dates = {key: [row["date"] for row in group]
                     for key, group in by_key.items()}
    else:
        by_key = dict(old_by_key)
        key_dates = dict(old_key_dates or {})
        changed_old_rows = (row for row in old_rows if row_key(row) in changed_ids)
        affected = {row[key_field] for row in changed_old_rows
                    if row.get(key_field) is not None}
        affected.update(row[key_field] for row in additions
                        if row.get(key_field) is not None)
        for key in affected:
            remaining = [row for row in old_by_key.get(key, ())
                         if row_key(row) not in changed_ids]
            new_group = [row for row in additions if row.get(key_field) == key]
            group = _merge_sorted(remaining, new_group)
            if group:
                by_key[key] = group
                key_dates[key] = [row["date"] for row in group]
            else:
                by_key.pop(key, None)
                key_dates.pop(key, None)
    timestamps = np.fromiter((int(value.timestamp()) for value in dates),
                             dtype=np.int64, count=len(dates))
    return {"dataset": out, "dataset_dates": dates,
            "dataset_by_key": by_key, "dataset_key_dates": key_dates,
            "_dataset_ts_arr": timestamps}


def _merge_sorted(left: list[dict], right: list[dict]) -> list[dict]:
    out = []
    i = j = 0
    while i < len(left) and j < len(right):
        if _normalized_date(left[i]) <= _normalized_date(right[j]):
            out.append(left[i]); i += 1
        else:
            out.append(right[j]); j += 1
    out.extend(left[i:])
    out.extend(right[j:])
    return out


class NamespaceSnapshot:
    """Stage existing standalone loaders; retain unchanged published objects.

    This is a compatibility adapter for services predating build_app. It reads
    their original SQL and does not add source tables, schedulers or triggers.
    """
    def __init__(self, namespace, names, *, poll_seconds=60, gate=None, loader=None, describe=None):
        self.namespace = namespace
        self.names = tuple(sorted(names))
        self.gate = gate if gate is not None else _AsyncRWGate()
        self.loader, self.describe = loader, describe
        self.on_publish = None
        self.check_lock = asyncio.Lock()
        self.poll_seconds = float(poll_seconds)
        self.revision = ''
        self.metrics = {'mode': 'initializing', 'strategy': 'namespace-snapshot',
                        'checks': 0, 'unchanged_checks': 0, 'changed_elements_total': 0,
                        'full_mysql_scan': True, 'hourly_dataset_ram_reload': False}

    def staging(self):
        from collections import defaultdict
        result = {}
        for name in self.names:
            old = self.namespace[name]
            if isinstance(old, defaultdict):
                result[name] = defaultdict(old.default_factory)
            elif isinstance(old, (dict, list, set)):
                result[name] = type(old)()
            elif isinstance(old, bool):
                result[name] = False
            else:
                result[name] = old
        return result

    @classmethod
    def _reuse(cls, old, new):
        if type(old) is not type(new):
            return new, 1
        if isinstance(new, np.ndarray):
            same = (old.dtype == new.dtype and old.shape == new.shape and
                    np.array_equal(old, new, equal_nan=True))
            return (old, 0) if same else (new, int(new.size))
        if isinstance(new, dict):
            changes = len(old.keys() - new.keys())
            for key, value in list(new.items()):
                if key in old:
                    new[key], count = cls._reuse(old[key], value)
                    changes += count
                else:
                    changes += 1
            return (old, 0) if not changes else (new, changes)
        if isinstance(new, tuple):
            changes = abs(len(old) - len(new))
            items = list(new)
            for index in range(min(len(old), len(new))):
                items[index], count = cls._reuse(old[index], new[index])
                changes += count
            return (old, 0) if not changes else (tuple(items), changes)
        if isinstance(new, list):
            changes = abs(len(old)-len(new))
            for index in range(min(len(old), len(new))):
                new[index], count = cls._reuse(old[index], new[index])
                changes += count
            return (old, 0) if not changes else (new, changes)
        return (old, 0) if old == new else (new, 1)

    async def publish(self, staged, started):
        import pickle
        # Serialization failures cannot partially change live state or cache keys.
        revision = hashlib.sha256(pickle.dumps(
            tuple((name, staged[name]) for name in self.names), protocol=5)).hexdigest()
        async with self.gate.write():
            updated = {}
            changes = 0
            for name in self.names:
                updated[name], count = self._reuse(self.namespace[name], staged[name])
                changes += count
            next_revision = revision if changes or not self.revision else self.revision
            if self.on_publish is not None:
                self.on_publish(next_revision, changes)
            self.namespace.update(updated)
            if changes or not self.revision:
                self.revision = revision
        elapsed = _time.monotonic()-started
        if elapsed > 3:
            self.poll_seconds = max(300.0, self.poll_seconds)
        self.metrics.update(mode='active', last_error=None, poll_seconds=self.poll_seconds,
            last_check_seconds=round(elapsed,4), last_checked_at=datetime.now().isoformat(),
            last_changed_elements=changes, snapshot_revision=self.revision)
        self.metrics['checks'] += 1
        self.metrics['unchanged_checks'] += int(changes == 0)
        self.metrics['changed_elements_total'] += changes
        return bool(changes)

    async def refresh(self):
        async with self.check_lock:
            started = _time.monotonic()
            if self.loader is None:
                raise RuntimeError('Snapshot provider has no loader')
            staged = await asyncio.to_thread(self.loader)
            changed = await self.publish(staged, started)
            if self.describe is not None:
                self.metrics.update(self.describe())
            return changed

    def params(self, params):
        return {**params, '__dataset_snapshot': self.revision}

    def owns_read_lease(self):
        task = asyncio.current_task()
        return self.gate._writer is task or self.gate._reader_depths.get(task, 0) > 0

    async def cached_values(self, callback, refresh, **kwargs):
        # cache_helper singleflight starts a child task. Do not hold the parent's
        # read lease while waiting for that child to acquire its own lease.
        if not self.owns_read_lease():
            await refresh(kwargs.get('pair', 1), kwargs.get('day', 1))
        compute = kwargs.get('compute_fn')
        params = kwargs.get('extra_params') or {}
        class Changed(RuntimeError):
            pass
        for _ in range(3):
            revision = self.revision
            async def guarded_compute():
                async with self.gate.read():
                    if revision != self.revision:
                        raise Changed('Snapshot changed before calculation')
                    result = compute()
                    return await result if asyncio.iscoroutine(result) else result
            call = {**kwargs, 'extra_params': self.params(params)}
            if compute is not None:
                call['compute_fn'] = guarded_compute
            try:
                result = await callback(**call)
            except Changed:
                continue
            if revision == self.revision:
                return result
        raise RuntimeError('Snapshot changed repeatedly during cached request; retry')



async def _cooperative_partitions(result, size=4096):
    async for part in result.partitions(size):
        yield part
        # Buffered driver packets can make every await complete immediately.
        # Let API, cancellation and connection cleanup run between batches.
        await asyncio.sleep(0)


class SnapshotDatasetPoller:
    """Read existing SQL, preserve unchanged RAM rows, publish a delta.

    No source columns, triggers or replication changes. Small/custom SQL uses
    a streamed content comparison, including duplicate rows. Large direct
    integer-PK sources use 256-bit server block hashes and fetch changed blocks.
    Full MySQL scans and rows transferred are deliberately separate metrics.
    """
    needs_reconcile = False

    def __init__(self, engine, query, *, table=None, date_alias=None,
                 threshold=100000, block_size=10000, poll_seconds=60):
        from types import SimpleNamespace
        self.engine, self.query = engine, query
        self.table, self.date_alias = table, date_alias
        self.threshold, self.block_size = threshold, block_size
        self.poll_seconds = float(poll_seconds)
        self.contract = SimpleNamespace(primary_key=None)
        self.watermark = 0
        self._rows = {}
        self._groups = {}
        self._blocks = {}
        self._hash_sql = None
        self._pending = None
        self._prefix_index_key = None
        self._prefix_index = None
        self.metrics = {'strategy': 'streamed-snapshot', 'checks': 0,
                        'unchanged_checks': 0, 'rows_applied_total': 0,
                        'inserted_total': 0, 'updated_total': 0, 'deleted_total': 0}

    @staticmethod
    def _digest(row):
        import pickle
        return hashlib.sha256(pickle.dumps(tuple(row.items()), protocol=5)).digest()

    def identity(self, row):
        pk = self.contract.primary_key
        return row[pk] if pk else id(row)

    @classmethod
    def _groups_for(cls, rows):
        groups = {}
        for row in rows:
            digest = cls._digest(row)
            bucket = groups.get(digest)
            if bucket is None:
                groups[digest] = row
            elif isinstance(bucket, list):
                bucket.append(row)
            else:
                groups[digest] = [bucket, row]
        return groups

    async def _stream(self, conn, query, params=None):
        driver = (await conn.get_raw_connection()).driver_connection
        result = await conn.stream(text(query), params or {},
                                   execution_options={'yield_per': 4096})
        keys = tuple(result.keys())
        try:
            async for part in _cooperative_partitions(result):
                for values in part:
                    yield normalize_row(dict(zip(keys, values)))
        finally:
            await _finish_cleanup(result.close(), driver, connection=conn)

    async def _enable_blocks(self, conn):
        if not self.table:
            return
        safe_identifier(self.table)
        columns = (await conn.execute(text('''SELECT COLUMN_NAME,DATA_TYPE,COLUMN_KEY
            FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE()
            AND TABLE_NAME=:table ORDER BY ORDINAL_POSITION'''),
            {'table': self.table})).mappings().all()
        primary = [c for c in columns if c['COLUMN_KEY'] == 'PRI']
        if len(primary) != 1 or primary[0]['DATA_TYPE'] not in {'tinyint','smallint','mediumint','int','bigint'}:
            return
        pk = primary[0]['COLUMN_NAME']
        self.contract.primary_key = pk
        expressions = []
        binary = {'binary','varbinary','blob','tinyblob','mediumblob','longblob','bit'}
        for column in columns:
            name = safe_identifier(column['COLUMN_NAME'])
            expressions.append(f'HEX({name})' if column['DATA_TYPE'] in binary else name)
        self._hash_sql = f'''SELECT FLOOR({safe_identifier(pk)} / {int(self.block_size)}) AS block_id,
            COUNT(*) AS n, BIT_XOR(UNHEX(SHA2(CAST(JSON_ARRAY({','.join(expressions)}) AS CHAR),256))) AS digest
            FROM {safe_identifier(self.table)} GROUP BY FLOOR({safe_identifier(pk)} / {int(self.block_size)})'''
        self.metrics['strategy'] = 'snapshot-sha256-blocks'

    async def _read_blocks(self, conn):
        result = (await conn.execute(text(self._hash_sql))).all()
        if any(not isinstance(r[2], bytes) or len(r[2]) != 32 for r in result):
            raise ValueError('MySQL did not return binary 256-bit block hashes')
        return {int(r[0]): (int(r[1]), r[2]) for r in result}

    async def bootstrap(self):
        async with self.engine.connect() as conn:
            await conn.execution_options(isolation_level='REPEATABLE READ')
            async with conn.begin():
                rows = [row async for row in self._stream(conn, self.query)]
                if len(rows) >= self.threshold:
                    self.poll_seconds = max(300.0, self.poll_seconds)
                await self._enable_blocks(conn)
                if self._hash_sql:
                    self._blocks = await self._read_blocks(conn)
        self._rows = {self.identity(row): row for row in rows}
        if len(self._rows) != len(rows):
            raise ValueError('Snapshot primary key is not unique')
        if not self._hash_sql:
            self._groups = self._groups_for(rows)
        self.metrics.update({'rows': len(rows), 'poll_seconds': self.poll_seconds})
        return rows

    async def changes(self, current):
        import time
        started = time.monotonic()
        if current.keys() != self._rows.keys():
            raise RuntimeError('Concurrent snapshot replacement; rebootstrap required')
        old, groups = self._rows, self._groups
        seen, duplicate_offsets, changes = set(), {}, {}
        transferred = 0
        blocks = self._blocks
        async with self.engine.connect() as conn:
            await conn.execution_options(isolation_level='REPEATABLE READ')
            async with conn.begin():
                if self._hash_sql:
                    blocks = await self._read_blocks(conn)
                    dirty = {k for k in self._blocks.keys() | blocks.keys()
                             if self._blocks.get(k) != blocks.get(k)}
                    old = {k:r for k,r in self._rows.items()
                           if int(k) // self.block_size in dirty}
                    pk = safe_identifier(self.contract.primary_key)
                    alias = f', {safe_identifier(self.date_alias)} AS date' if self.date_alias else ''
                    streams = [(f'SELECT *{alias} FROM {safe_identifier(self.table)} '
                                f'WHERE {pk}>=:lo AND {pk}<:hi',
                                {'lo': k*self.block_size, 'hi': (k+1)*self.block_size})
                               for k in sorted(dirty) if k in blocks]
                else:
                    streams = [(self.query, {})]
                for query, params in streams:
                    async for row in self._stream(conn, query, params):
                        transferred += 1
                        if self._hash_sql:
                            ident = self.identity(row)
                            seen.add(ident)
                            if ident not in old or row != old[ident]:
                                changes[ident] = row
                        else:
                            digest = self._digest(row)
                            bucket = groups.get(digest)
                            match = None
                            if isinstance(bucket, list):
                                offset = duplicate_offsets.get(digest, 0)
                                if offset < len(bucket):
                                    match = bucket[offset]
                                duplicate_offsets[digest] = offset + 1
                            elif bucket is not None and id(bucket) not in seen:
                                match = bucket
                            if match is not None:
                                seen.add(id(match))
                            else:
                                changes[id(row)] = row
                for ident in old.keys() - seen:
                    changes[ident] = None
        # Caller commits this index only after all staged RAM structures publish.
        next_rows = self._rows
        next_groups = self._groups
        if changes:
            next_rows = dict(self._rows)
            for ident, row in changes.items():
                if row is None:
                    next_rows.pop(ident, None)
                else:
                    next_rows[ident] = row
            if not self._hash_sql:
                next_groups = self._groups_for(next_rows.values())
        elapsed = time.monotonic() - started
        self._pending = (next_rows, next_groups, blocks, {
            'last_check_seconds': round(elapsed, 4), 'rows_received_sql': transferred,
            'rows_scanned_sql': sum(n for n,_ in blocks.values()) if self._hash_sql else transferred,
            'full_mysql_scan': True, 'rows': len(next_rows),
            'inserted': sum(k not in self._rows and v is not None for k,v in changes.items()),
            'updated': sum(k in self._rows and v is not None for k,v in changes.items()),
            'deleted': sum(v is None for v in changes.values()),
            'applied': len(changes), 'last_checked_at': datetime.now().isoformat(),
        })
        return changes

    def commit(self):
        if self._pending is None:
            return
        self._rows, self._groups, self._blocks, stats = self._pending
        self._pending = None
        self._prefix_index_key = None
        self._prefix_index = None
        self.watermark += 1
        self.metrics['checks'] += 1
        self.metrics['unchanged_checks'] += int(stats['applied'] == 0)
        for name in ['inserted','updated','deleted']:
            self.metrics[name + '_total'] += stats[name]
        self.metrics['rows_applied_total'] += stats['applied']
        self.metrics.update(stats)

    def discard(self):
        self._pending = None

    @staticmethod
    def _groups_cache_token(rows, groups):
        total = sum(
            int.from_bytes(digest, 'big') * (len(bucket) if isinstance(bucket, list) else 1)
            for digest, bucket in groups.items()
        ) % (1 << 256)
        return f'{len(rows)}:{total:064x}'

    def cache_token(self, *, pending=False, asof=None):
        rows, groups, blocks = self._rows, self._groups, self._blocks
        if pending and self._pending is not None:
            rows, groups, blocks, _ = self._pending
        if asof is not None:
            if not self.date_alias:
                raise ValueError('Snapshot prefix requires a configured date alias')
            key = (id(rows), self.date_alias)
            if key != self._prefix_index_key:
                by_stamp = {}
                source_groups = groups if groups else self._groups_for(rows.values())
                for digest, bucket in source_groups.items():
                    row = bucket[0] if isinstance(bucket, list) else bucket
                    stamp = row.get(self.date_alias)
                    if stamp is None:
                        raise ValueError('Snapshot prefix date is missing')
                    if hasattr(stamp, 'tzinfo') and hasattr(asof, 'tzinfo'):
                        if (stamp.tzinfo is None) != (asof.tzinfo is None):
                            raise ValueError('Snapshot prefix cutoff timezone mismatch')
                    try:
                        hash_value = int.from_bytes(digest, 'big')
                        count = len(bucket) if isinstance(bucket, list) else 1
                        current_count, current_hash = by_stamp.get(stamp, (0, 0))
                        by_stamp[stamp] = (current_count + count, current_hash + hash_value * count)
                    except TypeError as exc:
                        raise ValueError('Snapshot prefix date type mismatch') from exc
                try:
                    stamps = sorted(by_stamp)
                except TypeError as exc:
                    raise ValueError('Snapshot prefix date type mismatch') from exc
                counts, hashes = [], []
                count_total = hash_total = 0
                for stamp in stamps:
                    count, value = by_stamp[stamp]
                    count_total += count
                    hash_total = (hash_total + value) % (1 << 256)
                    counts.append(count_total)
                    hashes.append(hash_total)
                self._prefix_index_key = key
                self._prefix_index = (stamps, counts, hashes)
            stamps, counts, hashes = self._prefix_index
            try:
                stop = bisect.bisect_right(stamps, asof)
            except TypeError as exc:
                raise ValueError('Snapshot prefix cutoff type mismatch') from exc
            count = counts[stop - 1] if stop else 0
            token_hash = hashes[stop - 1] if stop else 0
            return f'{count}:{token_hash:064x}'
        if self._hash_sql:
            return hashlib.sha256(b''.join(str(k).encode() + str(n).encode() + digest
                for k, (n, digest) in sorted(blocks.items()))).hexdigest()
        return self._groups_cache_token(rows, groups)


class DatasetPoller:
    """Read-only CDC-by-updated_at with periodic complete PK/version reconciliation.

    Each poll uses timestamp overlap, keyset pagination, and a bounded staging
    batch. Every fetched record is compared to RAM. A separate PK inventory
    detects hard deletes and backfilled/late commits missed by the timestamp
    cursor. Does not claim deterministic binlog-level consistency.
    """

    def __init__(self, engine, contract: TableContract, *, overlap_seconds: int = 120,
                 page_size: int = 2048, max_poll_rows: int = 100000):
        self.engine = engine
        self.contract = contract
        self.overlap_seconds = max(1, int(overlap_seconds))
        self.page_size = max(10, min(10000, int(page_size)))
        self.max_poll_rows = max(self.page_size, int(max_poll_rows))
        self.watermark: datetime | None = None

    async def server_time(self) -> datetime:
        async with self.engine.connect() as conn:
            return (await conn.execute(text("SELECT NOW(6)"))).scalar_one()

    def seed(self, started_at: datetime):
        self.watermark = started_at

    async def changes(self, current: dict[Any, dict]) -> dict[Any, dict]:
        if self.watermark is None:
            raise RuntimeError("Poller was not seeded before snapshot preload")
        c = self.contract
        sql = text(
            f"SELECT {c.select_columns()} FROM {safe_identifier(c.table)} "
            f"WHERE ({safe_identifier(c.updated_at)} > :ts "
            f"OR ({safe_identifier(c.updated_at)} = :ts AND {safe_identifier(c.primary_key)} > :pk)) "
            f"AND {safe_identifier(c.updated_at)} >= :begin "
            f"ORDER BY {safe_identifier(c.updated_at)}, {safe_identifier(c.primary_key)} "
            "LIMIT :lim"
        )
        begin = self.watermark - timedelta(seconds=self.overlap_seconds)
        ts = begin
        # MySQL identifiers can be strings; a safe first page has no PK tie break
        # restriction because its comparison uses > :ts, where ts = begin - 1us.
        ts -= timedelta(microseconds=1)
        last_pk = 0
        observed_max = self.watermark
        changed: dict[Any, dict] = {}
        count = 0
        async with self.engine.connect() as conn:
            while True:
                result = await conn.execute(sql, {"ts": ts, "pk": last_pk,
                                                   "begin": begin, "lim": self.page_size})
                rows = result.mappings().all()
                if not rows:
                    break
                for raw in rows:
                    row = normalize_row(raw)
                    ident = row[c.primary_key]
                    stamp = row[c.updated_at]
                    if stamp is None or not isinstance(stamp, datetime):
                        raise ValueError("updated_at must be non-null DATETIME/TIMESTAMP")
                    ts, last_pk = stamp, ident
                    observed_max = max(observed_max, stamp)
                    if current.get(ident) != row:
                        changed[ident] = row
                count += len(rows)
                if len(rows) < self.page_size:
                    break
                if count >= self.max_poll_rows:
                    # Do not advance past an unconsumed suffix; retry with a
                    # larger budget/shorter overlap rather than falsely finishing.
                    raise RuntimeError("Delta poll exceeded max_poll_rows; watermark unchanged")
        self.watermark = observed_max
        return changed

    async def reconcile(self, current: dict[Any, dict]) -> dict[Any, dict | None]:
        """Full PK/updated_at inventory (NOT a full-width table reload).

        Detects deletions, replacement keys, and older timestamp corrections.
        Row content changes whose updated_at did not change violate contract.
        """
        c = self.contract
        sql = text(f"SELECT {safe_identifier(c.primary_key)}, {safe_identifier(c.updated_at)} "
                   f"FROM {safe_identifier(c.table)} ORDER BY {safe_identifier(c.primary_key)}")
        db_versions = {}
        async with self.engine.connect() as conn:
            result = await conn.stream(sql, execution_options={"yield_per": self.page_size})
            try:
                async for part in result.partitions(self.page_size):
                    for record in part:
                        db_versions[record[0]] = record[1]
            finally:
                await result.close()
        removals = {ident: None for ident in current.keys() - db_versions.keys()}
        fetch_ids = [ident for ident, stamp in db_versions.items()
                     if ident not in current or current[ident].get(c.updated_at) != stamp]
        fetch_size = 500
        for offset in range(0, len(fetch_ids), fetch_size):
            chunk = fetch_ids[offset: offset + fetch_size]
            params = {f"p{i}": value for i, value in enumerate(chunk)}
            placeholders = ",".join(f":p{i}" for i in range(len(chunk)))
            sql = text(f"SELECT {c.select_columns()} FROM {safe_identifier(c.table)} "
                       f"WHERE {safe_identifier(c.primary_key)} IN ({placeholders})")
            async with self.engine.connect() as conn:
                result = await conn.execute(sql, params)
                for raw in result.mappings().all():
                    row = normalize_row(raw)
                    removals[row[c.primary_key]] = row
        return removals

# END embedded dynamic synchronization

load_dotenv()


def _framework_file_sha256(path: str) -> str:
    try:
        h = hashlib.sha256()
        with open(path, "rb") as f:
            for chunk in iter(lambda: f.read(1024 * 1024), b""):
                h.update(chunk)
        return h.hexdigest()
    except Exception:
        return "unavailable"


def _hourly_rebuild_target_minute(
    service_identity: str, configured_minute: int | None = None,
) -> int:
    """Choose the hourly rebuild minute; keep 21.4's :30..:34 default.

    Operators may move a service's rebuild out of a forecasting window (for
    example :40).  Explicitly disabling the scheduler is a separate setting.
    """
    if configured_minute is not None:
        value = int(configured_minute)
        if not 0 <= value <= 59:
            raise ValueError("HOURLY_REBUILD_MINUTE must be in [0, 59]")
        return value
    digest = hashlib.sha256(str(service_identity).encode("utf-8")).digest()
    return 30 + (digest[0] % 5)


def _config_bool(value: object, *, name: str) -> bool:
    """Do not interpret the string 'false' as Python's truthy bool('false')."""
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and value in (0, 1):
        return bool(value)
    normalized = str(value).strip().lower()
    if normalized in {"true", "1", "yes", "on"}:
        return True
    if normalized in {"false", "0", "no", "off"}:
        return False
    raise ValueError(f"{name} must be a boolean, got {value!r}")


def _hourly_rebuild_slot(now: datetime, target_minute: int) -> tuple[str, datetime]:
    target = now.replace(minute=target_minute, second=0, microsecond=0)
    if now < target:
        target -= timedelta(hours=1)
    return target.strftime("%Y-%m-%dT%H"), target


def _hourly_rebuild_marker_path(service_identity: str) -> str:
    key = hashlib.sha256(str(service_identity).encode("utf-8")).hexdigest()[:24]
    return f"/tmp/brain_framework_hourly_rebuild_{key}.json"


def _hourly_rebuild_lock_path(service_identity: str) -> str:
    key = hashlib.sha256(str(service_identity).encode("utf-8")).hexdigest()[:24]
    return f"/tmp/brain_framework_hourly_rebuild_{key}.lock"


async def _run_serialized_dataset_pipeline(engine, lock_name: str, operation,
                                          table_name: str, *, wait: bool = True):
    """Run one target pipeline under a cancellable, session-scoped MySQL lock."""
    async with engine.connect() as lock_conn:
        acquired = 0
        ownership_uncertain = False

        async def execute_and_commit(statement, params):
            result = await lock_conn.execute(text(statement), params)
            value = result.scalar_one_or_none()
            await lock_conn.commit()
            return value

        try:
            while acquired == 0:
                # Mark uncertainty before the round-trip: cancellation or a
                # connection error can race a server-side successful grant.
                ownership_uncertain = True
                acquire_task = asyncio.create_task(execute_and_commit(
                    "SELECT GET_LOCK(:lock_name, 0)", {"lock_name": lock_name}
                ))
                try:
                    acquired = await asyncio.shield(acquire_task)
                except asyncio.CancelledError:
                    acquired = await acquire_task
                    ownership_uncertain = acquired == 1
                    raise
                ownership_uncertain = acquired == 1
                if acquired == 0:
                    if not wait:return None
                    await asyncio.sleep(0.25)
                elif acquired != 1:
                    raise RuntimeError(
                        "SHARED_DATASET_PIPELINE_LOCK_ACQUIRE_FAILED "
                        f"table={table_name} result={acquired!r}"
                    )
            return await operation()
        finally:
            if acquired == 1 or ownership_uncertain:
                release_task = asyncio.create_task(execute_and_commit(
                    "SELECT RELEASE_LOCK(:lock_name)", {"lock_name": lock_name}
                ))
                cancelled_during_release = False
                try:
                    try:
                        released = await asyncio.shield(release_task)
                    except asyncio.CancelledError:
                        released = await release_task
                        cancelled_during_release = True
                except BaseException:
                    await lock_conn.invalidate()
                    raise
                if (acquired == 1 and released != 1) or (
                    ownership_uncertain and acquired != 1 and released not in (1, 0, None)
                ):
                    await lock_conn.invalidate()
                    raise RuntimeError(
                        "SHARED_DATASET_PIPELINE_LOCK_RELEASE_FAILED "
                        f"table={table_name} result={released!r}"
                    )
                if cancelled_during_release:
                    raise asyncio.CancelledError


def _hourly_rebuild_retry_decision(
    marker: dict | None, slot: str, now: datetime, max_attempts: int = 2
) -> tuple[int | None, str | None]:
    """Return (next attempt, skip reason); STARTED is retryable after lock loss."""
    if not marker or marker.get("slot") != slot:
        return 1, None
    if marker.get("status") == "PASS":
        return None, "ALREADY_DONE"
    if marker.get("status") == "STARTED":
        # A process restart while STARTED is ambiguous: the rebuild may have
        # completed before its PASS marker was persisted. Fail closed this slot.
        return None, "INTERRUPTED_STARTED"
    attempts = int(marker.get("attempts") or 0)
    if attempts >= max_attempts:
        return None, "RETRY_LIMIT"
    retry_after = marker.get("retry_after")
    if marker.get("status") == "FAIL" and retry_after:
        try:
            if datetime.fromisoformat(retry_after) > now:
                return None, "RETRY_WAIT"
        except (TypeError, ValueError):
            pass
    return attempts + 1, None


_FRAMEWORK_LOADED_AT = datetime.now().isoformat(timespec="seconds")
_FRAMEWORK_SHA256 = _framework_file_sha256(__file__)

# ──────────────────────────────────────────────────────────────────────────────
# ZERO-COPY READ-ONLY VIEWS
# ──────────────────────────────────────────────────────────────────────────────

class _ListView:
    """Read-only list-compatible window without copying the underlying rows.

    fill_cache historically built ``rates[:idx]`` for every candle.  On a long
    H1 history this repeatedly copied millions of Python references.  This view
    preserves the observable prefix/window semantics used by model.py while
    making construction O(1).  An explicit slice requested *inside* a model is
    still returned as a normal list for backward compatibility.
    """
    __slots__ = ("_rows", "_start", "_end")

    def __init__(self, rows, start: int = 0, end: int | None = None):
        n = len(rows)
        start = max(0, min(int(start), n))
        end = n if end is None else max(start, min(int(end), n))
        self._rows = rows
        self._start = start
        self._end = end

    def __len__(self):
        return self._end - self._start

    def __iter__(self):
        rows = self._rows
        for i in range(self._start, self._end):
            yield rows[i]

    def __getitem__(self, item):
        n = len(self)
        if isinstance(item, slice):
            start, stop, step = item.indices(n)
            if step == 1:
                return list(_ListView(self._rows, self._start + start, self._start + stop))
            return [self[i] for i in range(start, stop, step)]
        idx = int(item)
        if idx < 0:
            idx += n
        if idx < 0 or idx >= n:
            raise IndexError("list index out of range")
        return self._rows[self._start + idx]

    def copy(self):
        return list(self)

    def __repr__(self):
        return repr(list(self))


def _list_view(rows, start: int = 0, end: int | None = None):
    """Return an O(1) list window; avoid wrapping an already exact full list."""
    n = len(rows)
    end = n if end is None else end
    if start <= 0 and end >= n:
        return rows
    return _ListView(rows, start, end)


# ──────────────────────────────────────────────────────────────────────────────
# Трассировка
# ──────────────────────────────────────────────────────────────────────────────
_TRACE_HANDLER = os.getenv("HANDLER", "https://server.brain-project.online").rstrip("/")
_TRACE_URL     = f"{_TRACE_HANDLER}/trace.php"
_DEFAULT_DEVELOPER_EMAIL = "vladyurjevitch@yandex.ru"
_ALERT_EMAIL = os.getenv("ALERT_EMAIL", _DEFAULT_DEVELOPER_EMAIL).strip() or _DEFAULT_DEVELOPER_EMAIL


def _send_trace(
    subject: str,
    body: str,
    node: str,
    is_error: bool = False,
    email: str | None = None,
) -> None:
    if _requests is None:
        return
    level = "ERROR" if is_error else "INFO"
    try:
        _requests.post(
            _TRACE_URL,
            data={"url": "fill_cache", "node": node,
                  "email": (str(email or "").strip() or _ALERT_EMAIL),
                  "logs": f"[{level}] {subject}\n\nNode: {node}\n\n{body}"},
            timeout=10,
        )
    except Exception:
        pass


_here = os.path.dirname(os.path.abspath(__file__))
if _here not in sys.path:
    sys.path.insert(0, _here)

from common import (
    MODE, IS_DEV,
    log, send_error_trace, set_alert_email,
    ok_response, err_response,
    resolve_workers, build_engines, build_cache_engine,
    auto_model_compute_limit, write_service_capacity, remove_service_capacity,
    schedule_service_capacity, stop_service_capacity, service_capacity_ready, service_capacity_path,
)
from cache_helper import ensure_cache_table, load_service_url, cached_values, singleflight_status, drain_singleflight
import reverse_learning as rl

# Лимит _ml_active_cache: без него _prewarm_ml_active_cache кешировал всю
# историю (сотни тысяч экстремумов → 1-2 GB RAM → glibc heap corruption).
_ML_ACTIVE_CACHE_MAX = 100_000

# ──────────────────────────────────────────────────────────────────────────────
# OPT-6: КОДЕК result_json  (zlib + base64, обратная совместимость)
# ──────────────────────────────────────────────────────────────────────────────
_RJ_PREFIX       = "z:"                       # маркер нового формата
_RJ_EMPTY_PLAIN  = "{}"                        # старый sentinel
_RJ_EMPTY_NEW    = "z:eJyrrgUAAXUA+Q=="        # zlib({}) level=6
_RJ_FLOAT_DIGITS = 4                           # 6→4: меньше JSON-мусора до сжатия


def _rj_encode(result: dict, *, strict: bool = False) -> str:
    """Use the shared wire-compatible cache codec for both ordinary fill and Init."""
    from cache_helper import _rj_encode as encode
    return encode(result, strict=strict)


def _rj_decode(s: str) -> dict:
    """Десериализует result_json строку → dict.
    Прозрачно обрабатывает старый (plain JSON) и новый ('z:...') форматы."""
    if not s or s == _RJ_EMPTY_PLAIN:
        return {}
    if s.startswith(_RJ_PREFIX):
        try:
            return _json.loads(_zlib.decompress(_b64.b64decode(s[2:])))
        except Exception:
            return {}
    # Старый формат — обычный JSON (обратная совместимость)
    try:
        return _json.loads(s)
    except Exception:
        return {}


# ──────────────────────────────────────────────────────────────────────────────
# THREADPOOL ДЛЯ ПАРАЛЛЕЛЬНЫХ ВЫЧИСЛЕНИЙ
# ──────────────────────────────────────────────────────────────────────────────
_FILL_EXECUTOR = _cf.ThreadPoolExecutor(
    max_workers=min(8, (os.cpu_count() or 4) * 2),
    thread_name_prefix="fill_worker",
)

class _AsyncRWGate:
    """Writer-preferring asyncio RW gate for shared framework state.

    Model evaluations take a read lease and may therefore run concurrently.
    Reload/refresh/rebuild operations take the write lease and wait for active
    readers to finish before mutating rates/dataset/index state.
    """

    def __init__(self):
        self._cond = asyncio.Condition()
        self._readers = 0
        self._reader_depths = {}
        self._writer = None
        self._write_depth = 0
        self._waiting_writers = 0

    async def acquire_read(self):
        task = asyncio.current_task()
        async with self._cond:
            # A task already holding the write lease may read its own state.
            if self._writer is task:
                return ("writer", task)
            if self._reader_depths.get(task, 0):
                self._reader_depths[task] += 1
                return ("reader", task)
            while self._writer is not None or self._waiting_writers > 0:
                await self._cond.wait()
            self._readers += 1
            self._reader_depths[task] = 1
            return ("reader", task)

    async def release_read(self, token):
        kind, _task = token
        if kind == "writer":
            return
        async with self._cond:
            depth = self._reader_depths.get(_task, 0)
            if depth > 1:
                self._reader_depths[_task] = depth-1
                return
            self._reader_depths.pop(_task, None)
            self._readers = max(0, self._readers - 1)
            if self._readers == 0:
                self._cond.notify_all()

    async def acquire_write(self):
        task = asyncio.current_task()
        async with self._cond:
            if self._writer is task:
                self._write_depth += 1
                return task
            self._waiting_writers += 1
            try:
                while self._writer is not None or self._readers > 0:
                    await self._cond.wait()
                self._writer = task
                self._write_depth = 1
                return task
            finally:
                self._waiting_writers = max(0, self._waiting_writers - 1)
                # A cancelled queued writer must wake readers blocked only by
                # writer preference, even while another reader remains active.
                self._cond.notify_all()

    async def release_write(self, token):
        async with self._cond:
            if self._writer is not token:
                raise RuntimeError("state gate write lease owner mismatch")
            self._write_depth -= 1
            if self._write_depth <= 0:
                self._writer = None
                self._write_depth = 0
                self._cond.notify_all()

    @asynccontextmanager
    async def read(self):
        token = await self.acquire_read()
        try:
            yield
        finally:
            await self.release_read(token)

    @asynccontextmanager
    async def write(self):
        token = await self.acquire_write()
        try:
            yield
        finally:
            await self.release_write(token)

    def snapshot(self) -> dict:
        return {
            "readers": self._readers,
            "writer": self._writer is not None,
            "waiting_writers": self._waiting_writers,
        }


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or str(raw).strip() == "":
        return int(default)
    try:
        return int(str(raw).strip())
    except Exception:
        return int(default)


def _auto_model_compute_limit() -> int:
    """Shared default for all framework services; never model-id specific.

    Keep enough CPU headroom for PHP/Rust/MySQL and for another active model on
    the same node.  Operators can override with MODEL_COMPUTE_CONCURRENCY.
    """
    return auto_model_compute_limit()


def _resolve_model_compute_limit(model_module, configured=None) -> tuple[int, str]:
    # Stateful chronological models must remain ordered unless explicitly opted in.
    model_fn = getattr(model_module, "model", None)
    fn_globals = getattr(model_fn, "__globals__", {}) or {}
    strict_state = (
        isinstance(fn_globals.get("_LAST_SIGNAL_TS"), dict)
        or bool(getattr(model_module, "MODEL_SERIAL_EXECUTION", False))
        or getattr(model_module, "MODEL_THREAD_SAFE", True) is False
    )
    if strict_state:
        return 1, "strict-model-state"

    env_raw = os.getenv("MODEL_COMPUTE_CONCURRENCY")
    if env_raw is not None and str(env_raw).strip().lower() not in {"", "0", "auto"}:
        try:
            return max(1, int(env_raw)), "env"
        except Exception:
            pass
    if configured is not None and str(configured).strip().lower() not in {"", "0", "auto"}:
        try:
            return max(1, int(configured)), "config/model"
        except Exception:
            pass
    return _auto_model_compute_limit(), "auto-cpu"


class _RuntimeCoordinator:
    """Bound synchronous model/proxy work without occupying the FastAPI event loop.

    One process hosts one Brain service, so this coordinator is intentionally
    process-local. Cache storage ownership and model-compute ownership are separate.
    Stateless/read-only models use shared CPU-aware parallelism; models detected as
    chronologically stateful remain serial automatically.
    """

    def __init__(self, service_id: int, *, model_limit: int = 1, model_limit_source: str = "default",
                 model_queue_limit=None, proxy_queue_limit=None):
        self.service_id = int(service_id)
        self.model_limit = max(1, int(model_limit))
        self.model_limit_source = str(model_limit_source)
        self.model_queue_limit = (max(0, _env_int("MODEL_COMPUTE_QUEUE", min(self.model_limit, 8)))
                                  if model_queue_limit is None else int(model_queue_limit))
        if not 0 <= self.model_queue_limit <= 64: raise ValueError('Invalid model queue limit')
        self.model_admission_limit = self.model_limit + self.model_queue_limit
        self.proxy_limit = max(1, int(os.getenv("CACHE_UPSTREAM_CONCURRENCY", str(self.model_limit))))
        self.model_executor = _cf.ThreadPoolExecutor(
            max_workers=self.model_limit,
            thread_name_prefix=f"model_{self.service_id}",
        )
        self.proxy_executor = _cf.ThreadPoolExecutor(
            max_workers=self.proxy_limit,
            thread_name_prefix=f"proxy_{self.service_id}",
        )
        self.model_sem = asyncio.Semaphore(self.model_limit)
        self._model_slot_owners = set()
        self.model_admission_sem = asyncio.Semaphore(self.model_admission_limit)
        self.proxy_sem = asyncio.Semaphore(self.proxy_limit)
        self.model_active = 0
        self.model_waiting = 0
        self.model_rejected = 0
        self.proxy_active = 0
        self.proxy_waiting = 0
        self._flights: dict[tuple, asyncio.Task] = {}
        self._flights_lock = asyncio.Lock()
        from request_runtime import BoundedSingleFlight, UpstreamCircuit
        self._bounded_flights = BoundedSingleFlight(tasks=self._flights)
        self.upstream_circuit = UpstreamCircuit()
        self.proxy_queue_limit = min(self.proxy_limit,8) if proxy_queue_limit is None else int(proxy_queue_limit)
        if not 0 <= self.proxy_queue_limit <= 64: raise ValueError('Invalid proxy queue limit')
        self.proxy_admission_limit = self.proxy_limit + self.proxy_queue_limit
        self.proxy_admission_sem = asyncio.Semaphore(self.proxy_admission_limit)

    async def _run_bounded(self, sem, executor, kind: str, fn, *args, **kwargs):
        from request_runtime import remaining, work_seconds
        waiting_attr = f"{kind}_waiting"
        active_attr = f"{kind}_active"
        setattr(self, waiting_attr, getattr(self, waiting_attr) + 1)
        acquired = False
        try:
            try:
                await asyncio.wait_for(
                    sem.acquire(),
                    timeout=remaining(work_seconds(max(1.0, float(os.getenv("CACHE_UPSTREAM_TIMEOUT", "480"))))),
                )
            except asyncio.TimeoutError as exc:
                raise RuntimeError("CACHE_UPSTREAM_ADMISSION_TIMEOUT") from exc
            acquired = True
            setattr(self, waiting_attr, max(0, getattr(self, waiting_attr) - 1))
            setattr(self, active_attr, getattr(self, active_attr) + 1)
            return await self._run_worker(executor, fn, *args, **kwargs)
        finally:
            if acquired:
                setattr(self, active_attr, max(0, getattr(self, active_attr) - 1))
                sem.release()
            else:
                setattr(self, waiting_attr, max(0, getattr(self, waiting_attr) - 1))

    async def _run_worker(self, executor, fn, *args, **kwargs):
        from request_runtime import run_worker
        return await run_worker(executor, fn, *args, **kwargs)

    async def acquire_model_slot(self):
        """Reserve capacity before acquiring a snapshot; reenter in the same task."""
        task = asyncio.current_task()
        if task in self._model_slot_owners:
            return False
        if self.model_admission_sem.locked():
            self.model_rejected += 1
            raise RuntimeError(
                f"SERVICE_BUSY model={self.service_id} "
                f"active={self.model_active} waiting={self.model_waiting} "
                f"limit={self.model_limit} queue={self.model_queue_limit}"
            )
        await self.model_admission_sem.acquire()
        self.model_waiting += 1
        try:
            await self.model_sem.acquire()
        except BaseException:
            self.model_admission_sem.release()
            raise
        finally:
            self.model_waiting -= 1
        self._model_slot_owners.add(task)
        self.model_active += 1
        return True

    def release_model_slot(self, acquired):
        if acquired:
            self._model_slot_owners.remove(asyncio.current_task())
            self.model_active -= 1
            self.model_sem.release()
            self.model_admission_sem.release()

    async def run_model(self, fn, *args, **kwargs):
        acquired = await self.acquire_model_slot()
        try:
            return await self._run_worker(self.model_executor, fn, *args, **kwargs)
        finally:
            self.release_model_slot(acquired)

    async def run_proxy(self, fn, *args, **kwargs):
        if self.proxy_admission_sem.locked():
            raise RuntimeError('CACHE_UPSTREAM_ADMISSION_TIMEOUT')
        await self.proxy_admission_sem.acquire()
        try:
            return await self._run_bounded(
                self.proxy_sem, self.proxy_executor, "proxy", fn, *args, **kwargs
            )
        finally:
            self.proxy_admission_sem.release()

    async def run_proxy_async(self, factory):
        from request_runtime import remaining, work_seconds
        if self.proxy_admission_sem.locked():
            raise RuntimeError('CACHE_UPSTREAM_ADMISSION_TIMEOUT')
        await self.proxy_admission_sem.acquire()
        self.proxy_waiting += 1
        acquired = False
        try:
            try:
                await asyncio.wait_for(self.proxy_sem.acquire(), remaining(work_seconds(float(os.getenv('CACHE_UPSTREAM_TIMEOUT','480')))))
            except TimeoutError as error:
                raise RuntimeError('CACHE_UPSTREAM_ADMISSION_TIMEOUT') from error
            acquired = True
            self.proxy_waiting -= 1
            self.proxy_active += 1
            async def bounded_request():
                try:
                    async with asyncio.timeout(remaining(work_seconds(float(os.getenv('CACHE_UPSTREAM_TIMEOUT','480'))))):
                        return await factory()
                except TimeoutError as error:
                    raise RuntimeError('CACHE_UPSTREAM_REQUEST_TIMEOUT') from error
            return await self.upstream_circuit.run(bounded_request)
        finally:
            if acquired:
                self.proxy_active -= 1
                self.proxy_sem.release()
            else:
                self.proxy_waiting -= 1
            self.proxy_admission_sem.release()

    async def singleflight(self, key: tuple, factory):
        """Run one coroutine per exact live key and share its result with waiters."""
        return await self._bounded_flights.run(key, factory)

    def snapshot(self) -> dict:
        return {
            "model_limit": self.model_limit,
            "model_limit_source": self.model_limit_source,
            "model_queue_limit": self.model_queue_limit,
            "model_admission_limit": self.model_admission_limit,
            "model_active": self.model_active,
            "model_waiting": self.model_waiting,
            "model_rejected": self.model_rejected,
            "proxy_limit": self.proxy_limit,
            "proxy_active": self.proxy_active,
            "proxy_waiting": self.proxy_waiting,
            "singleflight_keys": len(self._flights),
            "singleflight": self._bounded_flights.snapshot(),
            "upstream_circuit": self.upstream_circuit.snapshot(),
        }

    def shutdown(self) -> None:
        self.model_executor.shutdown(wait=False, cancel_futures=True)
        self.proxy_executor.shutdown(wait=False, cancel_futures=True)

    async def drain(self):
        await self._bounded_flights.drain()

# ══════════════════════════════════════════════════════════════════════════════
# NUMPY-УТИЛИТЫ
# ══════════════════════════════════════════════════════════════════════════════

def _dt_to_ts(dt: datetime) -> int:
    return int(dt.timestamp())


def _build_np_rates_for_table(rates, candle_ranges, extremums, global_rates_list=None):
    if not rates:
        return None
    sorted_dates = sorted(rates.keys())
    n            = len(sorted_dates)
    dates_ns     = np.array([_dt_to_ts(d) for d in sorted_dates], dtype=np.int64)
    t1_arr       = np.array([rates.get(d, 0.0) for d in sorted_dates], dtype=np.float64)
    ranges_arr   = np.array([candle_ranges.get(d, 0.0) for d in sorted_dates], dtype=np.float64)
    ext_min_set  = extremums.get("min", set())
    ext_max_set  = extremums.get("max", set())
    ext_min_arr  = np.fromiter((d in ext_min_set for d in sorted_dates), dtype=bool, count=n)
    ext_max_arr  = np.fromiter((d in ext_max_set for d in sorted_dates), dtype=bool, count=n)
    if global_rates_list:
        _gr_map   = {r["date"]: r for r in global_rates_list}
        close_arr = np.array([float(_gr_map[d]["close"]) if d in _gr_map else 0.0
                              for d in sorted_dates], dtype=np.float64)
        open_arr  = np.array([float(_gr_map[d]["open"])  if d in _gr_map else 0.0
                              for d in sorted_dates], dtype=np.float64)
        max_arr   = np.array([float(_gr_map[d]["max"])   if d in _gr_map else 0.0
                              for d in sorted_dates], dtype=np.float64)
        min_arr   = np.array([float(_gr_map[d]["min"])   if d in _gr_map else 0.0
                              for d in sorted_dates], dtype=np.float64)
    else:
        close_arr = np.zeros(n, dtype=np.float64)
        open_arr  = np.zeros(n, dtype=np.float64)
        max_arr   = np.zeros(n, dtype=np.float64)
        min_arr   = np.zeros(n, dtype=np.float64)
    return {
        "dates_ns": dates_ns, "t1": t1_arr, "ranges": ranges_arr,
        "ext_min": ext_min_arr, "ext_max": ext_max_arr,
        "close": close_arr, "open": open_arr,
        "max": max_arr, "min": min_arr,
    }


# ══════════════════════════════════════════════════════════════════════════════
# [A] КОНФИГ-ЛОАДЕР И run_standard_model
# ══════════════════════════════════════════════════════════════════════════════

import json as _json_cfg
import sys as _sys_cfg
from typing import Callable, Optional

# Глобальный кеш конфига текущего сервиса (один процесс = один сервис)
_SERVICE_CONFIG: dict = {}


def get_service_config() -> dict:
    """
    Публичный геттер — вызывается из model.py для чтения конфига.
    Безопасно вызывать из enrich_dataset() и model().
    """
    return _SERVICE_CONFIG


def _valid_developer_email(value) -> str | None:
    """Return a normalized email or None for an empty/invalid value."""
    email = str(value or "").strip()
    if not email or "@" not in email:
        return None
    local, domain = email.rsplit("@", 1)
    if not local or not domain or "." not in domain:
        return None
    return email


def _resolve_developer_email(config: dict, model_module) -> str:
    """Resolve per-model trace email with backward-compatible fallbacks.

    Priority:
      1. config.toml/config.json: [developer].email
      2. config alias: [service].developer_email
      3. model.py: DEVELOPER_EMAIL
      4. .env: ALERT_EMAIL
      5. historical framework default
    Invalid/empty candidates are skipped rather than breaking trace delivery.
    """
    developer_cfg = config.get("developer", {})
    service_cfg = config.get("service", {})
    if not isinstance(developer_cfg, dict):
        developer_cfg = {}
    if not isinstance(service_cfg, dict):
        service_cfg = {}

    candidates = (
        developer_cfg.get("email"),
        service_cfg.get("developer_email"),
        getattr(model_module, "DEVELOPER_EMAIL", None),
        os.getenv("ALERT_EMAIL"),
        _DEFAULT_DEVELOPER_EMAIL,
    )
    for candidate in candidates:
        email = _valid_developer_email(candidate)
        if email:
            return email
    return _DEFAULT_DEVELOPER_EMAIL


def _load_service_config(model_dir: str) -> dict:
    """
    Ищет конфиг в директории сервиса. Порядок приоритета:
      1. config.toml  — предпочтительный (поддерживает комментарии)
      2. config.json  — для PHP-совместимости
      3. {}           — дефолты подставит build_app из model.py атрибутов

    .env остаётся только для секретов (DB_HOST, DB_PASSWORD и т.д.)
    """
    import os

    # Host-only deltas stay out of Git; shared model defaults remain canonical.
    local_path = os.path.join(model_dir, "config.local.json")
    local_config = {}
    if os.path.exists(local_path):
        with open(local_path, "r", encoding="utf-8") as handle:
            local_config = _json_cfg.load(handle)
        if not isinstance(local_config, dict):
            raise ValueError("config.local.json must contain an object")

    def apply_local(data):
        def merge(base, patch):
            for key, value in patch.items():
                if value is None:
                    base.pop(key, None)
                elif isinstance(value, dict) and isinstance(base.get(key), dict):
                    merge(base[key], value)
                else:
                    base[key] = value
            return base
        explanation_path = os.path.join(model_dir, "explanations.toml")
        if os.path.exists(explanation_path):
            try:
                try:
                    import tomllib as _explanation_toml
                except ImportError:
                    import tomli as _explanation_toml
                with open(explanation_path, "rb") as handle:
                    extra = _explanation_toml.load(handle)
                data = merge(extra, data)
            except Exception:
                # Optional presentation configuration must never prevent Init.
                data.setdefault("explanations", {})["enabled"] = False
        return merge(data, local_config)

    toml_path = os.path.join(model_dir, "config.toml")
    if os.path.exists(toml_path):
        try:
            if _sys_cfg.version_info >= (3, 11):
                import tomllib
                with open(toml_path, "rb") as f:
                    data = tomllib.load(f)
            else:
                import tomli  # pip install tomli
                with open(toml_path, "rb") as f:
                    data = tomli.load(f)
            log(f"   config: {toml_path}", "brain-framework", force=True)
            return apply_local(data)
        except ImportError:
            log("   config: tomli not installed, trying config.json",
                "brain-framework", level="warning")
        except Exception as e:
            log(f"   config: toml error — {e}", "brain-framework", level="error")

    json_path = os.path.join(model_dir, "config.json")
    if os.path.exists(json_path):
        try:
            with open(json_path, "r", encoding="utf-8") as f:
                data = _json_cfg.load(f)
            log(f"   config: {json_path}", "brain-framework", force=True)
            return apply_local(data)
        except Exception as e:
            log(f"   config: json error — {e}", "brain-framework", level="error")

    log("   config: no config file, using model.py attributes",
        "brain-framework", force=True)
    return apply_local({})


# ── run_standard_model v21 ────────────────────────────────────────────────────
#
# Контракт исходного ТЗ
# ---------------------
# 1. ``stored_t1`` из brain_rates_* — исторический outcome следующего интервала.
#    Он НЕ является телом текущей свечи и никогда не заменяется на close-open.
# 2. Сначала выбираются события, актуальные для целевой даты:
#      • нулевой интервал: все события;
#      • смещённые интервалы: только редкие события.
# 3. Для каждого актуального события выбираются аналогичные события того же типа,
#    произошедшие строго раньше целевой даты.
# 4. Для исторического аналога outcome берётся со сдвигом:
#        outcome_time = analog_event_time + shift * timeframe
#    где shift = target_time - current_event_time в часах либо днях.
# 5. Outcome разрешён только если соответствующий прогнозный интервал полностью
#    завершился к target_date. Это устраняет утечку будущего без изменения смысла T1.
# 6. mode=0 суммирует historical stored_t1.
# 7. mode=1 оценивает долю исторических аналогов, попавших в нужный экстремум,
#    переводит вероятность из [0,1] в [-1,1] и задаёт торговое направление:
#      • ожидаемый min  -> положительный вес;
#      • ожидаемый max  -> отрицательный вес.
#
# Совместимость
# -------------
# • Публичная сигнатура run_standard_model сохранена.
# • type=0: mode 0 + mode 1; type=1: только mode 0; type=2: только mode 1.
# • apply_var_fn и signal_fn сохранены.
# • Редкость события должна быть задана явно полем is_rare/rare,
#   event_class/frequency_class либо rare_event_fn.
# • Для старых context-таблиц допускается явный fallback:
#       [model]
#       rare_occurrence_max = 24
#   Значение по умолчанию 0, чтобы framework не придумывал классификацию.
# • Все вычислительные пути (single и fused multi-slot) используют один core.


def _timeframe_delta(is_daily: bool) -> timedelta:
    return timedelta(days=1) if is_daily else timedelta(hours=1)


def _timeframe_seconds(is_daily: bool) -> int:
    return 86400 if is_daily else 3600


def model_input_cutoff(value: datetime, source: str, *, config=None) -> datetime:
    """Resolve a configured source timestamp to the feature cutoff; default is unchanged.

    This adapts input clocks only. Cache keys, control dates, extrema and learning
    remain on their established clocks. No missing or future bar is fabricated.
    """
    from datetime import timezone
    from zoneinfo import ZoneInfo
    settings = (get_service_config() if config is None else config).get('input_time', {})
    if not settings:
        return value
    sources = settings.get('sources', {})
    if source not in sources:
        raise ValueError('INPUT_TIME_SOURCE_NOT_CONFIGURED:' + source)
    contract = sources[source]
    frame = contract.get('timeframe')
    if frame not in ('H1', 'D1'):
        raise ValueError('INPUT_TIME_UNSUPPORTED_TIMEFRAME')
    semantics = contract.get('timestamp_semantics')
    if semantics not in ('bar_open', 'bar_close') or contract.get('context_semantics') != 'bar_close':
        raise ValueError('INPUT_TIME_UNSUPPORTED_SEMANTICS')
    zone = ZoneInfo(contract['timezone'])
    if value.tzinfo is None:
        early, late = value.replace(tzinfo=zone, fold=0), value.replace(tzinfo=zone, fold=1)
        if early.utcoffset() != late.utcoffset():
            raise ValueError('INPUT_TIME_AMBIGUOUS_OR_NONEXISTENT_LOCAL_CLOCK')
        value = early
    local = value.astimezone(zone)
    if local != _normalize_frame_date(local, frame == 'D1'):
        raise ValueError('INPUT_TIME_UNALIGNED_BAR')
    if semantics == 'bar_open':
        local += _timeframe_delta(frame == 'D1')
    return local.astimezone(timezone.utc)


def _normalize_frame_date(dt: datetime, is_daily: bool) -> datetime:
    if is_daily:
        return dt.replace(hour=0, minute=0, second=0, microsecond=0)
    return dt.replace(minute=0, second=0, microsecond=0)


def _signed_shift(
    target_date: datetime,
    current_event_time: datetime,
    is_daily: bool,
) -> int:
    """Сдвиг weight-code из ТЗ.

    Событие в прошлом  -> положительный shift.
    Событие в будущем  -> отрицательный shift.
    Событие в нулевом интервале -> 0.
    """
    seconds = (target_date - current_event_time).total_seconds()
    unit = _timeframe_seconds(is_daily)
    if seconds >= 0:
        return int(seconds // unit)
    return -int((-seconds) // unit)


def _is_zero_interval_event(
    event_time: datetime,
    target_date: datetime,
    is_daily: bool,
) -> bool:
    """Нулевой час/день: [target - timeframe, target)."""
    delta = _timeframe_delta(is_daily)
    return target_date - delta <= event_time < target_date


def _ctx_is_rare(
    ctx_info: dict,
    occurrence_count: int,
    *,
    rare_occurrence_max: int,
    rare_event_fn: Optional[Callable[[dict], bool]] = None,
) -> bool:
    """Явная семантика rare/frequent с контролируемым fallback."""
    if rare_event_fn is not None:
        return bool(rare_event_fn(ctx_info))

    for key in ("is_rare", "rare"):
        if key in ctx_info and ctx_info.get(key) is not None:
            return bool(ctx_info.get(key))

    value = str(
        ctx_info.get("event_class")
        or ctx_info.get("frequency_class")
        or ctx_info.get("event_frequency")
        or ""
    ).strip().lower()
    if value in ("rare", "редкое", "low", "sparse"):
        return True
    if value in ("frequent", "частое", "high", "dense"):
        return False

    return int(occurrence_count) <= int(rare_occurrence_max)


def _dataset_event_index(
    dataset,
    dataset_index: dict | None,
    get_event_fn: Callable[[dict], Optional[tuple]],
) -> dict[str, list[tuple[datetime, float, dict]]]:
    """Индекс всех исторических событий по event_type.

    Кешируется в dataset_index только для стандартного parser-а. Пользовательский
    get_event_fn может зависеть от внешнего состояния, поэтому для него кеш не
    используется.
    """
    di = dataset_index or {}
    use_cache = get_event_fn is _std_get_event
    cached = di.get("_standard_events_by_type") if use_cache else None
    if isinstance(cached, dict):
        return cached

    source = di.get("full_dataset") if di.get("full_dataset") is not None else dataset
    result: dict[str, list[tuple[datetime, float, dict]]] = {}
    for row in source or ():
        parsed = get_event_fn(row)
        if parsed is None:
            continue
        event_time, pct, event_type = parsed
        key = str(event_type).strip().lower()
        if not key:
            continue
        result.setdefault(key, []).append((event_time, float(pct), row))

    for values in result.values():
        values.sort(key=lambda item: item[0])

    if use_cache:
        di["_standard_events_by_type"] = result
    return result


def _select_current_events(
    events_by_type: dict[str, list[tuple[datetime, float, dict]]],
    target_date: datetime,
    *,
    is_daily: bool,
    shift_window: int,
    reverse: dict[str, tuple[int, dict]],
    rare_occurrence_max: int,
    rare_event_fn: Optional[Callable[[dict], bool]],
) -> list[tuple[datetime, float, str, int, dict, int]]:
    """Выбирает события, для которых надо сформировать weight-code."""
    # Точное окно из исходного ТЗ:
    #   H1: редкие события в пределах ±12 часов;
    #   D1: редкие события в пределах ±1 дня.
    # shift_window сохранён в сигнатуре для обратной совместимости, но не
    # подменяет это бизнес-правило.
    horizon = timedelta(days=1) if is_daily else timedelta(hours=12)
    left = target_date - horizon
    right = target_date + horizon
    selected = []

    for event_type, values in events_by_type.items():
        lookup = reverse.get(event_type)
        if lookup is None:
            continue
        ctx_id, ctx_info = lookup
        occ = int(ctx_info.get("occurrence_count") or len(values))
        rare = _ctx_is_rare(
            ctx_info,
            occ,
            rare_occurrence_max=rare_occurrence_max,
            rare_event_fn=rare_event_fn,
        )

        dates = [item[0] for item in values]
        lo = bisect.bisect_left(dates, left)
        # Never let future dataset rows become an input to a past forecast.
        hi = bisect.bisect_right(dates, min(right, target_date))

        for event_time, pct, _row in values[lo:hi]:
            if _is_zero_interval_event(event_time, target_date, is_daily):
                shift = 0
            else:
                if not rare:
                    continue
                shift = _signed_shift(target_date, event_time, is_daily)

            selected.append(
                (event_time, pct, event_type, int(ctx_id), ctx_info, int(shift))
            )

    selected.sort(key=lambda item: (item[0], item[2], item[5]))
    return selected


def _np_rate_exact_index(np_rates, dt: datetime) -> int | None:
    if np_rates is None:
        return None
    dates_ns = np_rates.get("dates_ns")
    if dates_ns is None:
        return None
    ts = int(_normalize_frame_date(dt, False).timestamp())
    idx = int(np.searchsorted(dates_ns, ts, side="left"))
    if idx >= len(dates_ns) or int(dates_ns[idx]) != ts:
        return None
    return idx


def _lookup_historical_outcome(
    np_rates,
    outcome_time: datetime,
    target_date: datetime,
    *,
    is_daily: bool,
) -> tuple[float | None, bool]:
    """Возвращает stored_t1 и попадание в экстремум без future leak."""
    frame_start = _normalize_frame_date(outcome_time, is_daily)
    frame_end = frame_start + _timeframe_delta(is_daily)

    # В момент target_date outcome уже обязан быть полностью известен.
    if frame_end > target_date:
        return None, False

    if np_rates is None:
        return None, False

    dates_ns = np_rates.get("dates_ns")
    if dates_ns is None:
        return None, False

    ts = int(frame_start.timestamp())
    idx = int(np.searchsorted(dates_ns, ts, side="left"))
    if idx >= len(dates_ns) or int(dates_ns[idx]) != ts:
        return None, False

    stored_t1 = float(np_rates["t1"][idx])
    return stored_t1, bool(
        np_rates.get("ext_max", np.zeros(0, dtype=bool))[idx]
        or np_rates.get("ext_min", np.zeros(0, dtype=bool))[idx]
    )


def _previous_completed_candle_direction(
    np_rates,
    target_date: datetime,
    *,
    is_daily: bool = False,
) -> tuple[bool, int | None]:
    """True = предыдущая свеча бычья, значит прогнозируется max."""
    if np_rates is None:
        return False, None
    dates_ns = np_rates.get("dates_ns")
    if dates_ns is None or len(dates_ns) == 0:
        return False, None

    # A start-time < target is insufficient when target falls within a candle.
    latest_completed_start = target_date - _timeframe_delta(is_daily)
    cut = int(np.searchsorted(
        dates_ns, int(latest_completed_start.timestamp()), side="right"
    ))
    if cut <= 0:
        return False, None
    idx = cut - 1
    is_bull = (
        float(np_rates["close"][idx])
        > float(np_rates["open"][idx])
    )
    return is_bull, idx


def _historical_analogs(
    values: list[tuple[datetime, float, dict]],
    target_date: datetime,
    current_event_time: datetime,
) -> list[tuple[datetime, float, dict]]:
    """Все аналоги строго раньше target_date, кроме самого текущего события."""
    dates = [item[0] for item in values]
    end = bisect.bisect_left(dates, target_date)
    return [
        item for item in values[:end]
        if item[0] != current_event_time
    ]


def _aggregate_event_history(
    *,
    current_event_time: datetime,
    current_pct: float,
    event_type: str,
    shift: int,
    ctx_info: dict,
    events_by_type: dict[str, list[tuple[datetime, float, dict]]],
    np_rates,
    target_date: datetime,
    is_daily: bool,
    var: int,
    apply_var_fn: Callable[[float, float, int, dict], float],
    min_occurrence: int,
) -> tuple[float, float, int, int]:
    """Считает mode=0 и mode=1 для одного актуального события."""
    analogs = _historical_analogs(
        events_by_type.get(event_type, []),
        target_date,
        current_event_time,
    )

    if len(analogs) < int(min_occurrence):
        return 0.0, 0.0, 0, 0

    # Направление extremum из предыдущей завершённой свечи target_date.
    predict_max, _prev_idx = _previous_completed_candle_direction(
        np_rates, target_date, is_daily=is_daily
    )

    t1_sum = 0.0
    outcomes = 0
    extremum_hits = 0
    extremum_eligible = 0

    unit = _timeframe_delta(is_daily)
    ext_array_name = "ext_max" if predict_max else "ext_min"

    for analog_time, analog_pct, _row in analogs:
        outcome_time = analog_time + (unit * int(shift))
        frame_start = _normalize_frame_date(outcome_time, is_daily)
        frame_end = frame_start + unit
        if frame_end > target_date:
            continue

        dates_ns = np_rates.get("dates_ns") if np_rates is not None else None
        if dates_ns is None:
            continue
        ts = int(frame_start.timestamp())
        idx = int(np.searchsorted(dates_ns, ts, side="left"))
        if idx >= len(dates_ns) or int(dates_ns[idx]) != ts:
            continue

        stored_t1 = float(np_rates["t1"][idx])
        weighted = float(
            apply_var_fn(stored_t1, analog_pct, var, ctx_info)
        )
        t1_sum += weighted
        outcomes += 1

        # Extrema require the RIGHT neighbor to be completed as well.
        # The precomputed ext_* array may include future candles; never read it
        # until the next candle's close was causally available at target_date.
        ext_arr = np_rates.get(ext_array_name)
        if (frame_end + unit <= target_date and ext_arr is not None
                and idx < len(ext_arr)):
            extremum_eligible += 1
            if bool(ext_arr[idx]):
                extremum_hits += 1

    if outcomes < int(min_occurrence):
        return 0.0, 0.0, outcomes, extremum_hits

    extremum_score = 0.0
    if extremum_eligible >= int(min_occurrence):
        probability = extremum_hits / extremum_eligible
        extremum_score = (probability * 2.0) - 1.0
        if predict_max:
            extremum_score = -extremum_score

    return t1_sum, extremum_score, outcomes, extremum_hits


def _standard_contribution(
    *,
    calc_type: int,
    ctx_id: int,
    shift: int,
    mode0_value: float,
    mode1_value: float,
) -> dict[str, float]:
    result: dict[str, float] = {}
    if calc_type in (0, 1) and mode0_value != 0.0:
        result[f"{ctx_id}_0_{shift}"] = round(mode0_value, 6)
    if calc_type in (0, 2) and mode1_value != 0.0:
        result[f"{ctx_id}_1_{shift}"] = round(mode1_value, 6)
    return result


def _run_standard_model_core(
    rates,
    dataset,
    date: datetime,
    *,
    slots: list[tuple[int, int]],
    dataset_index: dict | None,
    shift_window: int,
    apply_var_fn: Callable[[float, float, int, dict], float],
    min_occurrence: int,
    get_event_fn: Optional[Callable[[dict], Optional[tuple]]],
    signal_fn: Optional[Callable],
    rare_event_fn: Optional[Callable[[dict], bool]],
    rare_occurrence_max: int,
) -> dict[tuple[int, int], dict[str, float]]:
    slot_list = list(dict.fromkeys((int(t), int(v)) for t, v in slots))
    outputs = {slot: {} for slot in slot_list}
    if not dataset or not slot_list:
        return outputs

    di = dataset_index or {}
    ctx_index = di.get("ctx_index") or {}
    np_rates = di.get("np_rates")
    if not ctx_index or np_rates is None:
        return outputs

    reverse: dict[str, tuple[int, dict]] = {
        str(info.get("event_type") or "").strip().lower(): (
            int(info["id"]), info
        )
        for info in ctx_index.values()
        if info.get("id") and info.get("event_type")
    }
    if not reverse:
        return outputs

    is_daily = _execution_is_daily(rates, di)
    parser = get_event_fn or _std_get_event
    events_by_type = _dataset_event_index(dataset, di, parser)
    current_events = _select_current_events(
        events_by_type,
        date,
        is_daily=is_daily,
        shift_window=shift_window,
        reverse=reverse,
        rare_occurrence_max=rare_occurrence_max,
        rare_event_fn=rare_event_fn,
    )

    for (
        current_event_time,
        current_pct,
        event_type,
        ctx_id,
        ctx_info,
        shift,
    ) in current_events:
        for calc_type, var in slot_list:
            mode0, mode1, outcomes, hits = _aggregate_event_history(
                current_event_time=current_event_time,
                current_pct=current_pct,
                event_type=event_type,
                shift=shift,
                ctx_info=ctx_info,
                events_by_type=events_by_type,
                np_rates=np_rates,
                target_date=date,
                is_daily=is_daily,
                var=var,
                apply_var_fn=apply_var_fn,
                min_occurrence=min_occurrence,
            )

            if signal_fn is not None:
                direction = 1.0 if current_pct > 0 else -1.0
                custom = signal_fn(
                    calc_type,
                    ctx_id,
                    shift,
                    mode0,
                    bool(hits),
                    current_pct,
                    outcomes,
                    direction,
                    ctx_info,
                )
                contribution = (
                    _standard_contribution(
                        calc_type=calc_type,
                        ctx_id=ctx_id,
                        shift=shift,
                        mode0_value=mode0,
                        mode1_value=mode1,
                    )
                    if custom is None
                    else custom
                )
            else:
                contribution = _standard_contribution(
                    calc_type=calc_type,
                    ctx_id=ctx_id,
                    shift=shift,
                    mode0_value=mode0,
                    mode1_value=mode1,
                )

            out = outputs[(calc_type, var)]
            for code, value in contribution.items():
                value = float(value)
                if value != 0.0:
                    out[code] = out.get(code, 0.0) + value

    return {
        slot: {k: v for k, v in result.items() if v != 0.0}
        for slot, result in outputs.items()
    }


def _run_standard_model_multi_slots(
    rates,
    dataset,
    date: datetime,
    *,
    slots: list[tuple[int, int]],
    dataset_index: dict | None,
    shift_window: int,
    apply_var_fn: Callable[[float, float, int, dict], float],
    min_occurrence: int = 2,
    rare_event_fn: Optional[Callable[[dict], bool]] = None,
    rare_occurrence_max: int = 0,
) -> dict[tuple[int, int], dict[str, float]]:
    """Fused-расчёт, использующий тот же core, что и одиночный вызов."""
    return _run_standard_model_core(
        rates,
        dataset,
        date,
        slots=slots,
        dataset_index=dataset_index,
        shift_window=shift_window,
        apply_var_fn=apply_var_fn,
        min_occurrence=min_occurrence,
        get_event_fn=None,
        signal_fn=None,
        rare_event_fn=rare_event_fn,
        rare_occurrence_max=rare_occurrence_max,
    )


def _standard_dataset_is_midnight(dataset) -> bool:
    """True, если все события датасета привязаны ровно к полуночи."""
    if not dataset:
        return False
    for row in dataset:
        if not isinstance(row, dict):
            return False
        dt = row.get("date")
        if not isinstance(dt, datetime):
            return False
        if dt.hour or dt.minute or dt.second or dt.microsecond:
            return False
    return True


def _execution_is_daily(rates, dataset_index: dict | None = None) -> bool:
    """Таймфрейм берётся из явного execution-контракта."""
    di = dataset_index or {}
    if "is_daily" in di:
        return bool(di.get("is_daily"))
    rates_table = str(di.get("rates_table") or "")
    if rates_table:
        return rates_table.endswith("_day")
    if not rates:
        return False
    last_dt = rates[-1].get("date")
    return bool(
        isinstance(last_dt, datetime)
        and last_dt.hour == 0
        and last_dt.minute == 0
    )


def run_standard_model(
    rates: list[dict],
    dataset: list[dict],
    date: datetime,
    *,
    type: int,
    var: int,
    dataset_index: dict | None,
    shift_window: int,
    apply_var_fn: Callable[[float, float, int, dict], float],
    min_occurrence: int = 2,
    get_event_fn: Optional[Callable[[dict], Optional[tuple]]] = None,
    signal_fn: Optional[Callable] = None,
    rare_event_fn: Optional[Callable[[dict], bool]] = None,
    rare_occurrence_max: int | None = None,
) -> dict[str, float]:
    """Реализация исходного алгоритма событий и исторических outcomes.

    ``stored_t1`` читается только из ``dataset_index["np_rates"]["t1"]``.
    Тело свечи ``close-open`` используется исключительно для определения
    направления предыдущей завершённой свечи в mode=1.
    """
    if rare_occurrence_max is None:
        model_cfg = get_service_config().get("model", {})
        if not isinstance(model_cfg, dict):
            model_cfg = {}
        rare_occurrence_max = int(
            model_cfg.get("rare_occurrence_max", 0)
        )

    result = _run_standard_model_core(
        rates,
        dataset,
        date,
        slots=[(int(type), int(var))],
        dataset_index=dataset_index,
        shift_window=int(shift_window),
        apply_var_fn=apply_var_fn,
        min_occurrence=int(min_occurrence),
        get_event_fn=get_event_fn,
        signal_fn=signal_fn,
        rare_event_fn=rare_event_fn,
        rare_occurrence_max=int(rare_occurrence_max),
    )
    return result.get((int(type), int(var)), {})


def _std_get_event(row: dict) -> Optional[tuple]:
    """Парсит строку enriched-датасета."""
    value = row.get("event_time") or row.get("date_dt") or row.get("date")
    if value is None:
        return None
    if isinstance(value, str):
        parsed = None
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
            try:
                parsed = datetime.strptime(value[:19], fmt)
                break
            except ValueError:
                continue
        if parsed is None:
            return None
        value = parsed
    try:
        return (
            value,
            float(row.get("pct_change") or 0.0),
            str(row["event_type"]).strip().lower(),
        )
    except (KeyError, TypeError, ValueError):
        return None


# Deprecated compatibility helpers. Они оставлены, чтобы внешние model.py,
# которые импортировали приватные функции, не падали. Новый core их не использует.

def _std_slice_np(np_rates, date, rates):
    is_bull, cut_idx = _previous_completed_candle_direction(np_rates, date)
    if np_rates is None or cut_idx is None:
        return None, is_bull
    cut = cut_idx + 1
    return {
        "dates_ns": np_rates["dates_ns"][:cut],
        "t1": np_rates["t1"][:cut],
        "ext": (
            np_rates["ext_max"] if is_bull else np_rates["ext_min"]
        )[:cut],
        "cut": cut,
    }, is_bull


def _std_rate_dicts(rates, is_bull, is_daily, np_view):
    """Запрещено синтезировать T1 через close-open.

    Без np_rates stored_t1 недоступен, поэтому fallback возвращает пустые
    outcome-структуры. Это лучше, чем молча менять экономический смысл модели.
    """
    if np_view is not None:
        return {}, {}, set(), {}
    return {}, {}, set(), {}


def _std_candle(t_date, np_view, is_daily, r_t1, r_t1d, ext_set, ext_day):
    """Совместимый exact lookup. Не подменяет отсутствующий outcome."""
    if np_view is None:
        return 0.0, False
    frame = _normalize_frame_date(t_date, is_daily)
    ts = int(frame.timestamp())
    idx = int(np.searchsorted(np_view["dates_ns"], ts, side="left"))
    if idx >= len(np_view["dates_ns"]):
        return 0.0, False
    if int(np_view["dates_ns"][idx]) != ts:
        return 0.0, False
    return float(np_view["t1"][idx]), bool(np_view["ext"][idx])


# ══════════════════════════════════════════════════════════════════════════════
# ПУБЛИЧНЫЕ ХЕЛПЕРЫ ДЛЯ rebuild_index() В model.py
# ══════════════════════════════════════════════════════════════════════════════

async def ensure_ctx_table(engine, table: str, extra_columns: str = "") -> None:
    async with engine.begin() as conn:
        await conn.execute(text(f"""
            CREATE TABLE IF NOT EXISTS `{table}` (
                `id`               INT         NOT NULL AUTO_INCREMENT,
                {extra_columns}
                `fingerprint_hash` CHAR(32)    NOT NULL DEFAULT '',
                `occurrence_count` INT         NOT NULL DEFAULT 0,
                `first_dt`         DATETIME    NULL,
                `last_dt`          DATETIME    NULL,
                `updated_at`       TIMESTAMP   DEFAULT CURRENT_TIMESTAMP
                                               ON UPDATE CURRENT_TIMESTAMP,
                PRIMARY KEY (`id`),
                UNIQUE KEY `uk_fingerprint` (`fingerprint_hash`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """))


# === ПАТЧ 3: upsert_ctx_rows — BULK executemany ===
async def upsert_ctx_rows(engine, table: str, rows: list[dict]) -> dict[str, int]:
    if not rows:
        return {}

    _reserved  = {"fingerprint_hash", "occurrence_count", "first_dt", "last_dt"}
    extra_cols = [k for k in rows[0] if k not in _reserved]
    extra_insert = (", ".join(f"`{c}`" for c in extra_cols) + ", ") if extra_cols else ""
    extra_vals   = (", ".join(f":{c}" for c in extra_cols) + ", ") if extra_cols else ""

    params_list = []
    for row in rows:
        p = {"fp": row["fingerprint_hash"], "cnt": row["occurrence_count"],
             "fd": row.get("first_dt"), "ld": row.get("last_dt")}
        for c in extra_cols:
            p[c] = row.get(c)
        params_list.append(p)

    async with engine.begin() as conn:
        await conn.execute(text(f"""
            INSERT INTO `{table}`
                ({extra_insert}`fingerprint_hash`, `occurrence_count`, `first_dt`, `last_dt`)
            VALUES ({extra_vals}:fp, :cnt, :fd, :ld)
            ON DUPLICATE KEY UPDATE
                occurrence_count = occurrence_count + VALUES(`occurrence_count`),
                last_dt  = IF(VALUES(`last_dt`)  > last_dt  OR last_dt  IS NULL, VALUES(`last_dt`),  last_dt),
                first_dt = IF(VALUES(`first_dt`) < first_dt OR first_dt IS NULL, VALUES(`first_dt`), first_dt)
        """), params_list)

    fp_list  = [r["fingerprint_hash"] for r in rows]
    fp_to_id: dict[str, int] = {}
    async with engine.connect() as conn:
        for i in range(0, len(fp_list), 500):
            batch        = fp_list[i:i + 500]
            placeholders = ", ".join(f":fp{j}" for j in range(len(batch)))
            params       = {f"fp{j}": fp for j, fp in enumerate(batch)}
            res = await conn.execute(text(
                f"SELECT id, fingerprint_hash FROM `{table}` "
                f"WHERE fingerprint_hash IN ({placeholders})"), params)
            for r in res.fetchall():
                fp_to_id[r[1]] = r[0]
    return fp_to_id


async def ensure_weights_table(engine, table: str) -> None:
    async with engine.begin() as conn:
        await conn.execute(text(f"""
            CREATE TABLE IF NOT EXISTS `{table}` (
                `id`          INT         NOT NULL AUTO_INCREMENT,
                `weight_code` VARCHAR(64) NOT NULL,
                `ctx_id`      INT         NOT NULL,
                `mode`        TINYINT     NOT NULL DEFAULT 0,
                `shift`       SMALLINT    NOT NULL DEFAULT 0,
                PRIMARY KEY (`id`),
                UNIQUE KEY `uk_weight_code` (`weight_code`),
                INDEX idx_ctx_id (`ctx_id`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """))


# === ПАТЧ 4: insert_weight_codes — BULK INSERT ===
async def insert_weight_codes(engine, table, ctx_id, make_code_fn,
                               occurrence_count, recurring_min_count=2,
                               shift_max=24, modes=(0, 1)) -> int:
    max_shift = shift_max if occurrence_count >= recurring_min_count else 0
    rows = [
        {"wc": make_code_fn(ctx_id, mode, shift), "cid": ctx_id,
         "mode": mode, "shift": shift}
        for mode in modes
        for shift in range(0, max_shift + 1)
    ]
    if not rows:
        return 0
    async with engine.begin() as conn:
        r = await conn.execute(text(f"""
            INSERT IGNORE INTO `{table}` (weight_code, ctx_id, mode, shift)
            VALUES (:wc, :cid, :mode, :shift)
        """), rows)
    return r.rowcount


async def ensure_events_table(engine, table: str, extra_columns: str = "") -> None:
    pk = extra_columns if extra_columns else "PRIMARY KEY (`ctx_id`, `event_date`),"
    async with engine.begin() as conn:
        await conn.execute(text(f"""
            CREATE TABLE IF NOT EXISTS `{table}` (
                {pk}
                `ctx_id`     INT      NOT NULL,
                `event_date` DATETIME NULL,
                INDEX idx_ctx_id    (`ctx_id`),
                INDEX idx_event_date(`event_date`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """))


async def insert_events(engine, table, events: list[dict]) -> int:
    """Bulk INSERT IGNORE — одна транзакция, чанки по 500 строк вместо N запросов."""
    if not events:
        return 0
    _reserved  = {"ctx_id", "event_date"}
    extra_cols = [k for k in events[0] if k not in _reserved]
    extra_insert = (", ".join(f"`{c}`" for c in extra_cols) + ", ") if extra_cols else ""
    extra_vals   = (", ".join(f":{c}" for c in extra_cols) + ", ") if extra_cols else ""

    all_params = []
    for ev in events:
        p = {"cid": ev["ctx_id"], "ed": ev.get("event_date")}
        for c in extra_cols:
            p[c] = ev.get(c)
        all_params.append(p)

    added = 0
    sql = text(f"""
        INSERT IGNORE INTO `{table}`
            ({extra_insert}`ctx_id`, `event_date`)
        VALUES ({extra_vals}:cid, :ed)
    """)
    async with engine.begin() as conn:
        for i in range(0, len(all_params), 500):
            r = await conn.execute(sql, all_params[i: i + 500])
            added += r.rowcount
    return added


# ══════════════════════════════════════════════════════════════════════════════
# STATE
# ══════════════════════════════════════════════════════════════════════════════

class _State:
    SERVICE_ID:   int = 0
    PORT:         int = 9000
    NODE_NAME:    str = "brain-svc"
    SERVICE_TEXT: str = "Brain microservice"
    DEVELOPER_EMAIL: str = _DEFAULT_DEVELOPER_EMAIL

    WEIGHTS_TABLE:       str | None = None
    WEIGHTS_CODE_COLUMN: str        = "weight_code"
    CTX_TABLE:           str | None = None
    CTX_QUERY:           str | None = None
    CTX_KEY_COLUMNS:     list       = None
    DATASET_TABLE:       str | None = None
    DATASET_QUERY:       str | None = None
    DATASET_ENGINE:      str        = "vlad"
    FILTER_DATASET_BY_DATE: bool    = False
    DATASET_SNAPSHOT_IDENTITY: str = 'strict'
    DATASET_SNAPSHOT_ASOF: str = 'request_date'
    DATASET_SNAPSHOT_AVAILABILITY: str = 'full_date_assumed'
    FRAMEWORK_OPTIONS: object = None
    SHIFT_WINDOW:        int        = 12
    RELOAD_INTERVAL:     int        = 3600
    REBUILD_INTERVAL:    int        = 0  # historical config, not scheduler control
    DYNAMIC_SYNC_ENABLED: bool = True
    DYNAMIC_POLL_SECONDS: float = 60.0
    DYNAMIC_RECONCILE_SECONDS: float = 600.0
    DYNAMIC_AUX_SECONDS: float = 120.0
    DYNAMIC_MAX_STALE_SECONDS: float = 90.0
    DYNAMIC_UPDATED_COLUMN: str = "updated_at"
    DYNAMIC_PRIMARY_KEY: str | None = None
    DYNAMIC_EXPLICIT_CONTRACT: bool = False
    HOURLY_REBUILD_ENABLED: bool    = True
    HOURLY_REBUILD_MINUTE: int | None = None
    VAR_RANGE:           list       = None
    TYPES_RANGE:         list       = None
    PARAM_RANGE:         list       = None
    CACHE_DATE_FROM:     str        = "2025-01-15"
    CACHE_FRESH_LAG_DAYS: int        = 14  # последние N календарных дней не кешируем
    LABEL_FN:            object     = None

    URL_MAP_QUERY:  str | None = None
    URL_MAP_ENGINE: str        = "vlad"

    USE_ML_VALUES:        bool  = False
    ML_INIT_MODE:         str   = "constant"
    ML_TARGET_PRECISION:  float = 0.95
    ML_MAX_ITER:          int   = 20
    ML_STEP:              float = 0.10
    ML_EXTREMUM_LIMIT:    int   = 50
    ML_ACTIVE_TAIL:       int   = 0
    ML_PRECISION_METRIC:  str   = "mean"
    FILL_ML_WORKERS:      int   = 1
    FILL_ML_BATCH_SIZE:   int   = 2000
    # Maximum chunk passed to synchronous batch_model() during fill_cache.
    # A whole 14k+ candle history in one call creates huge temporary dicts,
    # delays the first DB commit and can push Brain 1 into swap/GC thrash.
    FILL_BATCH_MODEL_SIZE: int  = 1000

    # Новые поля для enriched-паттерна
    PARSER_TABLE:         str | None = None
    ENRICHED_TABLE:       str | None = None
    DATASET_INDEX_FIELDS: list | None = None
    DATASET_DATE_FIELD:   str = "date_dt"
    enrich_fn:            object = None

    def __init__(self):
        self.CTX_KEY_COLUMNS   = ["id"]
        self.VAR_RANGE         = []
        self.TYPES_RANGE       = [0, 1, 2, 3, 4]
        self.PARAM_RANGE       = [""]

        self.model_fn          = None
        self.batch_model_fn    = None
        self.index_builder_fn  = None
        self.weight_builder_fn = None
        self.model_needs_index = False
        self.model_can_filter_dataset_by_date = False
        self.model_uses_rate_history = True

        self.engine_vlad  = None
        self.engine_brain = None
        self.engine_super = None
        # Отдельный пул, но те же SUPER_* реквизиты: общий кеш находится на Brain 1.
        self.engine_cache = None
        self.cache_writer: bool | None = None
        self.cache_role: str = "unknown"
        # Compute ownership is intentionally independent from central-cache ownership.
        # By default every service node can compute its own MISS; COMPUTE_WORKER=0
        # switches a child back to the legacy proxy-only behaviour.
        self.compute_worker: bool | None = None
        self.compute_role: str = "unknown"
        self.init_cache_client: bool = False
        self.cache_upstream_url: str = ""
        self.runtime_coordinator: _RuntimeCoordinator | None = None
        self.state_gate: _AsyncRWGate = _AsyncRWGate()
        self.capacity_file: str = ""
        self.capacity_task = None

        self.weight_codes:  list       = []
        self.ctx_index:     dict       = {}
        self.url_map:       dict       = {}
        self.dataset:       list[dict] = []
        self.dataset_dates:     list = []
        self.dataset_by_key:    dict = {}
        self.dataset_key_dates: dict = {}
        self.dataset_key_field: str  = "ctx_id"
        self._dataset_ts_arr:   np.ndarray | None = None  # для быстрого searchsorted
        self._standard_events_by_type: dict | None = None
        self.dynamic_poller: DatasetPoller | SnapshotDatasetPoller | None = None
        self.snapshot_cache_revision = ""
        self.dynamic_status: dict = {"mode": "initializing"}
        self.dynamic_last_ok: datetime | None = None
        self.dynamic_cache_stale: bool = False
        self._dynamic_rows_by_pk: dict = {}
        self._dataset_bootstrap_db_time: datetime | None = None

        self.rates:         dict = {}
        self.extremums:     dict = {}
        self.candle_ranges: dict = {}
        self.avg_range:     dict = {}
        self.last_candles:  dict = {}
        self.global_rates:  dict = {}
        self.global_rates_dates: dict = {}
        self.last_rates_refresh: dict = {}

        self.ctx_row_count:     int = 0
        self.weights_row_count: int = 0
        self.service_url:   str  = ""
        self.last_reload:   datetime | None = None
        self.last_rebuild:  datetime | None = None

        self.fill_task:   asyncio.Task | None = None
        self.fill_cancel: asyncio.Event       = asyncio.Event()
        self.fill_status: dict                = {"state": "idle"}

        self.np_rates: dict      = {}
        self.np_built: bool      = False

        self.RATES_TABLE:         str   = "brain_rates_eur_usd"
        self.simple_rates:        list  = []
        self.simple_rates_dates:  list  = []
        self.last_simple_rate_dt: datetime | None = None
        self.np_simple_rates:     dict | None     = None

        self._cache_table: str  = "vlad_values_cache"
        self.CACHE_LEGACY_COMPATIBLE: bool = False
        self._label_cache:  dict = {}

        self.reverse_store: rl.ReverseStore | None = None
        self._ml_active_cache: dict = {}
        # Backward-compatible field; ML training is deduplicated inside ReverseStore
        # by per-train-key locks instead of one global /values semaphore.
        self._ml_semaphore: asyncio.Semaphore = asyncio.Semaphore(1)
        # Flag: True during fill_cache — skips vlad_reverse_universe DB writes for speed
        self._fill_cache_active: bool = False

    @property
    def cache_table(self) -> str:
        return self._cache_table


# ══════════════════════════════════════════════════════════════════════════════
# КОНСТАНТЫ
# ══════════════════════════════════════════════════════════════════════════════

_RATES_TABLES = [
    "brain_rates_eur_usd", "brain_rates_eur_usd_day",
    "brain_rates_btc_usd", "brain_rates_btc_usd_day",
    "brain_rates_eth_usd", "brain_rates_eth_usd_day",
]
_INSTRUMENTS = {
    1: {"hour": "brain_rates_eur_usd", "day": "brain_rates_eur_usd_day"},
    3: {"hour": "brain_rates_btc_usd", "day": "brain_rates_btc_usd_day"},
    4: {"hour": "brain_rates_eth_usd", "day": "brain_rates_eth_usd_day"},
}
_PAIR_CFG = {
    1: (0.0002, 100_000.0, 50_000.0),
    3: (60.0,        1.0, 100_000.0),
    4: (10.0,        1.0,   5_000.0),
}


# ══════════════════════════════════════════════════════════════════════════════
# ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ
# ══════════════════════════════════════════════════════════════════════════════

def _parse_date(s: str) -> datetime | None:
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f",
                "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d", "%Y-%d-%m %H:%M:%S"):
        try:
            return datetime.strptime(s.strip(), fmt)
        except ValueError:
            continue
    return None


def _rates_table(pair_id: int, day_flag: int) -> str:
    base = {1: "brain_rates_eur_usd", 3: "brain_rates_btc_usd",
            4: "brain_rates_eth_usd"}.get(pair_id, "brain_rates_eur_usd")
    return base + ("_day" if day_flag == 1 else "")


def _engine_for(name: str, s: _State):
    return {"vlad": s.engine_vlad, "brain": s.engine_brain,
            "super": s.engine_super, "cache": s.engine_cache}.get(name, s.engine_vlad)


def _env_bool_override(name: str) -> bool | None:
    raw = os.getenv(name, "auto").strip().lower()
    if raw in {"1", "true", "yes", "on", "writer"}:
        return True
    if raw in {"0", "false", "no", "off", "reader"}:
        return False
    return None


async def _mysql_server_identity(engine) -> tuple | None:
    """Идентификатор физического MySQL-сервера, независимо от имени схемы."""
    if engine is None:
        return None
    for query, prefix in (
        ("SELECT @@server_uuid", "uuid"),
        ("SELECT @@server_id, @@hostname, @@port", "server"),
        ("SELECT @@hostname, @@port", "host"),
    ):
        try:
            async with engine.connect() as conn:
                row = (await conn.execute(text(query))).fetchone()
            if row and row[0] is not None:
                return (prefix, *tuple(str(v) for v in row))
        except Exception:
            continue
    return None


def _build_cache_upstream_url(port: int) -> str:
    """URL Python-сервиса на Brain 1 для fallback при cache MISS.

    По умолчанию HTTP-хост берётся из SUPER_HOST, поскольку SUPER_* уже ведёт
    на первую ноду. При необходимости можно задать CACHE_UPSTREAM_URL:
      http://10.0.0.1          -> порт сервиса добавится автоматически
      http://cache/{port}      -> подстановка {port}
      http://10.0.0.1:8916     -> используется как есть
    """
    raw = os.getenv("CACHE_UPSTREAM_URL", "").strip().rstrip("/")
    if raw:
        if "{port}" in raw:
            return raw.format(port=port).rstrip("/")
        try:
            from urllib.parse import urlsplit
            parsed = urlsplit(raw if "://" in raw else f"http://{raw}")
            normalized = raw if "://" in raw else f"http://{raw}"
            if parsed.port is not None:
                return normalized.rstrip("/")
            return f"{normalized.rstrip('/')}:{port}"
        except Exception:
            return f"{raw}:{port}"

    host = os.getenv("SUPER_HOST", "").strip()
    if not host:
        return ""
    scheme = os.getenv("CACHE_UPSTREAM_SCHEME", "http").strip() or "http"
    return f"{scheme}://{host}:{port}"


async def _detect_cache_role(s: _State) -> bool:
    """Определяет, является ли текущая нода единственным cache-writer.

    CACHE_WRITER=1/0 имеет приоритет. В режиме auto Brain 1 определяется по
    совпадению физического MySQL-сервера DB_* и SUPER_*. При ошибке определения
    выбирается безопасная роль reader, чтобы дочерняя нода не начала считать.
    """
    override = _env_bool_override("CACHE_WRITER")
    local_id = super_id = None
    if override is None:
        local_id = await _mysql_server_identity(s.engine_vlad)
        super_id = await _mysql_server_identity(s.engine_cache)
        is_writer = bool(local_id and super_id and local_id == super_id)
        source = "mysql-auto" if (local_id and super_id) else "safe-reader-fallback"
    else:
        is_writer = override
        source = "CACHE_WRITER env"

    s.cache_writer = is_writer
    s.cache_role = "writer-brain1" if is_writer else "reader-child"

    # All ordinary child requests share B1's cache and compute owner as well.
    # The legacy metadata name remains compatible with already installed clients.
    compute_worker = is_writer
    compute_source = "canonical-cache-owner"
    s.init_cache_client = not is_writer
    s.compute_worker = compute_worker
    s.compute_role = "local-worker" if compute_worker else "proxy-only"
    s.cache_upstream_url = _build_cache_upstream_url(s.PORT)
    log(
        f" central cache role={s.cache_role} source={source} "
        f"compute_role={s.compute_role} compute_source={compute_source} "
        f"storage=SUPER_* upstream={s.cache_upstream_url or 'not-configured'} "
        f"local_mysql={local_id or 'n/a'} super_mysql={super_id or 'n/a'}",
        s.NODE_NAME, force=True,
    )
    return is_writer


async def _retry_service_admission(operation, deadline: float):
    # Only an explicit pre-compute rejection is safe to retry. Wait outside
    # the existing executor/admission slots; never repeat an admitted failure.
    delay = 0.25
    import random
    for attempt in range(3):
        if _time.monotonic() >= deadline:
            raise RuntimeError("CACHE_UPSTREAM_ADMISSION_TIMEOUT")
        try:
            return await operation()
        except RuntimeError as exc:
            if not str(exc).startswith("SERVICE_BUSY model="):
                raise
            if attempt == 2:
                raise RuntimeError('CACHE_UPSTREAM_ADMISSION_TIMEOUT') from exc
        remaining = deadline - _time.monotonic()
        if remaining <= 0:
            raise RuntimeError("CACHE_UPSTREAM_ADMISSION_TIMEOUT")
        await asyncio.sleep(min(random.uniform(.8, 1.2) * delay, remaining))
        delay = min(delay * 2, 2.0)


async def _proxy_values_to_brain1(
    s: _State, *, pair: int, day: int, date: str,
    calc_type: int, calc_var: int, param: str, include_response: bool = False,
) -> dict:
    """Получает cache MISS с Brain 1, не исполняя локальную model()."""
    import httpx
    from request_runtime import remaining, work_seconds
    if not s.cache_upstream_url:
        raise RuntimeError(
            "CACHE_UPSTREAM_URL is empty and SUPER_HOST is not configured"
        )

    connect_timeout = max(0.5, float(os.getenv("CACHE_UPSTREAM_CONNECT_TIMEOUT", "5")))
    # Proxy mode is now only a compatibility fallback (COMPUTE_WORKER=0). Keep
    # its deadline comfortably below the PHP -> service request deadline so the
    # service has time to serialize a useful JSON error instead of the caller
    # receiving "0 bytes received" at the exact same deadline.
    url = f"{s.cache_upstream_url.rstrip('/')}/values"
    params = {
        "pair": pair, "day": day, "date": date,
        "type": calc_type, "var": calc_var, "param": param,
        "_cache_hop": 1,
    }

    deadline = None  # initialized by the shared owner, not its first waiter
    from brain_explanations.provenance import final_requested
    if final_requested():
        params['_explain'] = 1

    async def _request():
        left = remaining(deadline - _time.monotonic())
        if left <= 0:
            raise RuntimeError("CACHE_UPSTREAM_ADMISSION_TIMEOUT")
        try:
            # Per-call context owns the socket through response decoding and
            # closes it on cancellation. No executor thread survives an HTTP wait.
            timeout = httpx.Timeout(left, connect=min(connect_timeout, left))
            async with httpx.AsyncClient(timeout=timeout, trust_env=False, follow_redirects=True,
                    limits=httpx.Limits(max_connections=1, max_keepalive_connections=0)) as client:
                response = await client.get(url, params=params,
                    headers={'X-Brain-Timeout':format(max(.001,left-.25),'.3f')})
                response.raise_for_status()
                data = response.json()
        except httpx.ConnectTimeout as exc:
            raise RuntimeError("CACHE_UPSTREAM_CONNECT_TIMEOUT") from exc
        except httpx.ReadTimeout as exc:
            raise RuntimeError("CACHE_UPSTREAM_READ_TIMEOUT") from exc
        except httpx.HTTPStatusError as exc:
            raise RuntimeError('CACHE_UPSTREAM_HTTP_ERROR status='+str(exc.response.status_code)) from exc
        except httpx.TransportError as exc:
            raise RuntimeError("CACHE_UPSTREAM_TRANSPORT_ERROR") from exc
        if not isinstance(data, dict) or data.get("status") != "ok":
            raise RuntimeError(
                (data.get("error") or "CACHE_UPSTREAM_ERROR_WITHOUT_MESSAGE")
                if isinstance(data, dict) else "invalid JSON response from Brain 1"
            )
        payload = data.get("payLoad")
        if payload is None:
            raise RuntimeError("Brain 1 response has no payLoad")
        return data if include_response else payload

    coordinator = s.runtime_coordinator
    if coordinator is None:
        raise RuntimeError("runtime coordinator is not initialized")
    async def fetch():
        nonlocal deadline
        deadline = _time.monotonic() + remaining(work_seconds(float(getattr(s, "CACHE_UPSTREAM_TIMEOUT", os.getenv("CACHE_UPSTREAM_TIMEOUT", "480")))))
        # Only a proven rejection before computation is retryable. Never replay
        # a timed-out admitted request whose reverse-learning commit is unknown.
        import random
        for attempt in range(3):
            try:
                return await coordinator.run_proxy_async(_request)
            except RuntimeError as error:
                if not str(error).startswith('SERVICE_BUSY model='):
                    raise
                if attempt == 2:
                    raise RuntimeError('CACHE_UPSTREAM_ADMISSION_TIMEOUT') from error
                await asyncio.sleep(remaining(random.uniform(.1, .2) * 2 ** attempt))
    key = ('proxy-values', pair, day, date, calc_type, calc_var, param,
           include_response, final_requested())
    return await coordinator.singleflight(key, fetch)


def _params_hash(params: dict) -> str:
    import hashlib
    return hashlib.md5(
        _json.dumps(params, sort_keys=True, ensure_ascii=False).encode()
    ).hexdigest()


def _snapshot_params_hash(
    params: dict,
    revision: str | None,
    *,
    legacy_compatible: bool = False,
    require_versioned: bool = False,
) -> str:
    """Use the same value-cache key recipe for request reads and cache writers."""
    if require_versioned and revision and legacy_compatible:
        raise ValueError('CAUSAL_PREFIX_REQUIRES_VERSIONED_VALUES_CACHE')
    scoped = dict(params) if not revision or legacy_compatible else {
        **params, "__dataset_snapshot": revision,
    }
    return _params_hash(scoped)


def _filter_rates_lte(table: str, date: datetime, s: _State) -> list[dict]:
    rows = s.global_rates.get(table, [])
    if not rows:
        return []
    dates = s.global_rates_dates.get(table)
    if dates is None or len(dates) != len(rows):
        dates = [r["date"] for r in rows]
        s.global_rates_dates[table] = dates
    idx = bisect.bisect_right(dates, date)
    return _list_view(rows, 0, idx)


# === ПАТЧ 1: _filter_dataset_lte — binary search ===
def _filter_dataset_lte(date: datetime, s: _State) -> list[dict]:
    if not s.FILTER_DATASET_BY_DATE:
        return s.dataset
    idx = bisect.bisect_right(s.dataset_dates, date)
    return _list_view(s.dataset, 0, idx)


# ══════════════════════════════════════════════════════════════════════════════
# NUMPY: BUILD / REBUILD / APPEND
# ══════════════════════════════════════════════════════════════════════════════

def _rebuild_np_rates(s: _State) -> None:
    s.np_built = False
    s.np_rates.clear()
    for table in _RATES_TABLES:
        np_r = _build_np_rates_for_table(
            s.rates.get(table, {}),
            s.candle_ranges.get(table, {}),
            s.extremums.get(table, {}),
            s.global_rates.get(table, []),
        )
        if np_r is not None:
            np_r["avg_range"] = s.avg_range.get(table, 0.0)
        s.np_rates[table] = np_r
    s.np_built = True


def _append_np_rates_row(table, dt, t1, rng, s: _State, close=0.0, open_=0.0,
                         max_=0.0, min_=0.0) -> None:
    np_r = s.np_rates.get(table)
    if np_r is None:
        return
    ts = np.int64(_dt_to_ts(dt))
    np_r["dates_ns"] = np.append(np_r["dates_ns"], ts)
    np_r["t1"]       = np.append(np_r["t1"],       np.float64(t1 if t1 is not None else 0.0))
    np_r["ranges"]   = np.append(np_r["ranges"],   np.float64(rng))
    np_r["ext_min"]  = np.append(np_r["ext_min"],  False)
    np_r["ext_max"]  = np.append(np_r["ext_max"],  False)
    np_r["close"]    = np.append(np_r["close"],    np.float64(close))
    np_r["open"]     = np.append(np_r["open"],     np.float64(open_))
    if "max" in np_r:
        np_r["max"] = np.append(np_r["max"], np.float64(max_))
    if "min" in np_r:
        np_r["min"] = np.append(np_r["min"], np.float64(min_))


# ══════════════════════════════════════════════════════════════════════════════
# ЗАГРУЗКА ДАННЫХ
# ══════════════════════════════════════════════════════════════════════════════

async def _load_rates(s: _State):
    for table in _RATES_TABLES:
        s.rates[table]        = {}
        s.last_candles[table] = []
        s.candle_ranges[table] = {}
        s.extremums[table]    = {"min": set(), "max": set()}
        s.global_rates[table] = []
        s.global_rates_dates[table] = []
        try:
            async with s.engine_brain.connect() as conn:
                res = await conn.execute(text(
                    f"SELECT date, open, close, `max`, `min`, t1 "
                    f"FROM `{table}` ORDER BY date"))
                ranges = []
                for r in res.mappings().all():
                    dt  = r["date"]
                    s.global_rates[table].append({
                        "date":  dt,
                        "open":  float(r["open"]  or 0),
                        "close": float(r["close"] or 0),
                        "min":   float(r["min"]   or 0),
                        "max":   float(r["max"]   or 0),
                    })
                    if r["t1"] is not None:
                        s.rates[table][dt] = float(r["t1"])
                    s.last_candles[table].append((dt, r["close"] > r["open"]))
                    rng = float(r["max"] or 0) - float(r["min"] or 0)
                    s.candle_ranges[table][dt] = rng
                    ranges.append(rng)
                s.global_rates_dates[table] = [r["date"] for r in s.global_rates[table]]
                s.avg_range[table] = sum(ranges) / len(ranges) if ranges else 0.0
                interval = "1 DAY" if table.endswith("_day") else "1 HOUR"
                for typ in ("min", "max"):
                    op = ">" if typ == "max" else "<"
                    q  = (f"SELECT t1.date FROM `{table}` t1 "
                          f"JOIN `{table}` tp ON tp.date = t1.date - INTERVAL {interval} "
                          f"JOIN `{table}` tn ON tn.date = t1.date + INTERVAL {interval} "
                          f"WHERE t1.`{typ}` {op} tp.`{typ}` AND t1.`{typ}` {op} tn.`{typ}`")
                    res_ext = await conn.execute(text(q))
                    s.extremums[table][typ] = {r["date"] for r in res_ext.mappings().all()}
            log(f"  {table}: {len(s.rates[table])} candles", s.NODE_NAME)
        except Exception as e:
            log(f"   {table}: {e}", s.NODE_NAME, level="error")
    try:
        _rebuild_np_rates(s)
        log(f"   NP_RATES built: {sum(1 for v in s.np_rates.values() if v)} tables",
            s.NODE_NAME)
    except Exception as e:
        log(f"   NP_RATES build failed: {e}", s.NODE_NAME, level="error")


def _patch_np_rates_delta(table: str, s: _State, affected: set[datetime]) -> None:
    """Patch only changed T1/OHLC/extrema cells; fallback for old-row insertion."""
    if not affected or not s.np_built:
        return
    candle_map = {row["date"]: row for row in s.global_rates.get(table, ())
                  if row["date"] in affected}
    np_r = s.np_rates.get(table)
    need_rebuild = np_r is None
    if not need_rebuild:
        timestamps = np_r["dates_ns"]
        for dt in sorted(affected):
            ts = _dt_to_ts(dt)
            index = int(np.searchsorted(timestamps, ts, side="left"))
            present = index < len(timestamps) and int(timestamps[index]) == ts
            has_t1 = dt in s.rates[table]
            if (has_t1 and not present and index != len(timestamps)) or (present and not has_t1):
                need_rebuild = True
                break
    if need_rebuild:
        np_r = _build_np_rates_for_table(
            s.rates.get(table, {}), s.candle_ranges.get(table, {}),
            s.extremums.get(table, {}), s.global_rates.get(table, [])
        )
        s.np_rates[table] = np_r
    else:
        for dt in sorted(affected):
            if dt not in s.rates[table]:
                continue
            row = candle_map[dt]
            ts = _dt_to_ts(dt)
            index = int(np.searchsorted(np_r["dates_ns"], ts, side="left"))
            if index == len(np_r["dates_ns"]):
                _append_np_rates_row(
                    table, dt, s.rates[table][dt], s.candle_ranges[table][dt], s,
                    close=row["close"], open_=row["open"],
                    max_=row["max"], min_=row["min"]
                )
            else:
                np_r["t1"][index] = s.rates[table][dt]
                np_r["ranges"][index] = s.candle_ranges[table][dt]
                for field in ("open", "close", "min", "max"):
                    if field in np_r:
                        np_r[field][index] = row[field]
        # Extrema of the new/updated bar and its immediate neighbors may change.
        delta = timedelta(days=1) if table.endswith("_day") else timedelta(hours=1)
        for dt in affected:
            for candidate in (dt - delta, dt, dt + delta):
                ts = _dt_to_ts(candidate)
                idx = int(np.searchsorted(np_r["dates_ns"], ts, side="left"))
                if idx < len(np_r["dates_ns"]) and int(np_r["dates_ns"][idx]) == ts:
                    np_r["ext_min"][idx] = candidate in s.extremums[table]["min"]
                    np_r["ext_max"][idx] = candidate in s.extremums[table]["max"]
    if np_r is not None:
        np_r["avg_range"] = s.avg_range.get(table, 0.0)


async def _refresh_rates_unlocked(table: str, s: _State):
    """Idempotent upsert of new/recent corrected candles and their extrema."""
    now = datetime.now()
    last = s.last_rates_refresh.get(table)
    throttle = max(2.0, float(getattr(s, "DYNAMIC_POLL_SECONDS", 60)))
    if last and (now - last).total_seconds() < throttle:
        return
    # Use the full candle history; t1 may be NULL for the newest row.
    dates = s.global_rates_dates.get(table, [])
    if not dates:
        return
    lookback = timedelta(days=50) if table.endswith("_day") else timedelta(hours=72)
    cutoff = dates[-1] - lookback
    try:
        async with s.engine_brain.connect() as conn:
            res = await conn.execute(text(
                f"SELECT date, open, close, `max`, `min`, t1 "
                f"FROM `{table}` WHERE date >= :cutoff ORDER BY date"
            ), {"cutoff": cutoff})
            changes = list(res.mappings().all())
        staged = _copy.copy(s)
        staged.global_rates = dict(s.global_rates)
        staged.global_rates_dates = dict(s.global_rates_dates)
        staged.rates = dict(s.rates)
        staged.candle_ranges = dict(s.candle_ranges)
        staged.last_candles = dict(s.last_candles)
        staged.extremums = dict(s.extremums)
        staged.avg_range = dict(s.avg_range)
        staged.np_rates = dict(s.np_rates)
        staged.global_rates[table] = list(s.global_rates.get(table, ()))
        staged.global_rates_dates[table] = list(s.global_rates_dates.get(table, ()))
        staged.rates[table] = dict(s.rates.get(table, {}))
        staged.candle_ranges[table] = dict(s.candle_ranges.get(table, {}))
        staged.last_candles[table] = list(s.last_candles.get(table, ()))
        old_ext = s.extremums.get(table, {"min": set(), "max": set()})
        staged.extremums[table] = {"min": set(old_ext["min"]), "max": set(old_ext["max"])}
        old_np = s.np_rates.get(table)
        staged.np_rates[table] = (
            {key: (value.copy() if isinstance(value, np.ndarray) else value)
             for key, value in old_np.items()} if old_np is not None else None
        )
        by_date = staged.global_rates[table]
        dates = staged.global_rates_dates[table]
        t1_map = staged.rates[table]
        ranges = staged.candle_ranges[table]
        last_candles = staged.last_candles[table]
        affected = set()
        for record in changes:
            dt = record["date"]
            candle = {"date": dt, "open": float(record["open"] or 0),
                      "close": float(record["close"] or 0),
                      "max": float(record["max"] or 0),
                      "min": float(record["min"] or 0)}
            t1 = float(record["t1"]) if record["t1"] is not None else None
            pos = bisect.bisect_left(dates, dt)
            found = pos < len(dates) and dates[pos] == dt
            if found and by_date[pos] == candle and t1_map.get(dt) == t1:
                continue
            if found:
                by_date[pos] = candle
                last_candles[pos] = (dt, candle["close"] > candle["open"])
            else:
                dates.insert(pos, dt)
                by_date.insert(pos, candle)
                last_candles.insert(pos, (dt, candle["close"] > candle["open"]))
            if t1 is None:
                t1_map.pop(dt, None)
            else:
                t1_map[dt] = t1
            ranges[dt] = candle["max"] - candle["min"]
            affected.add(dt)
        if affected:
            interval = timedelta(days=1) if table.endswith("_day") else timedelta(hours=1)
            extrema = staged.extremums[table]
            for dt in affected:
                for candidate in (dt - interval, dt, dt + interval):
                    extrema["min"].discard(candidate)
                    extrema["max"].discard(candidate)
                    pos = bisect.bisect_left(dates, candidate)
                    if not (0 < pos < len(dates) - 1) or dates[pos] != candidate:
                        continue
                    if dates[pos - 1] != candidate - interval or dates[pos + 1] != candidate + interval:
                        continue
                    prior, value, following = by_date[pos - 1], by_date[pos], by_date[pos + 1]
                    if value["max"] > prior["max"] and value["max"] > following["max"]:
                        extrema["max"].add(candidate)
                    if value["min"] < prior["min"] and value["min"] < following["min"]:
                        extrema["min"].add(candidate)
            staged.avg_range[table] = sum(ranges.values()) / len(ranges) if ranges else 0.0
            _patch_np_rates_delta(table, staged, affected)
            # All table-visible references switch together under state_gate.write.
            s.global_rates[table] = staged.global_rates[table]
            s.global_rates_dates[table] = staged.global_rates_dates[table]
            s.rates[table] = staged.rates[table]
            s.candle_ranges[table] = staged.candle_ranges[table]
            s.last_candles[table] = staged.last_candles[table]
            s.extremums[table] = staged.extremums[table]
            s.avg_range[table] = staged.avg_range[table]
            s.np_rates[table] = staged.np_rates[table]
            log(f" dynamic rates: {len(affected)} changed candle(s) {table}", s.NODE_NAME)
        s.last_rates_refresh[table] = now
    except Exception as exc:
        log(f" dynamic refresh rates {table}: {exc}", s.NODE_NAME, level="warning")


async def _refresh_rates(table: str, s: _State):
    # A throttled no-op must not queue a writer behind a long prediction.
    # The existing inner check still arbitrates concurrent due refreshes.
    last = s.last_rates_refresh.get(table)
    throttle = max(2.0, float(getattr(s, "DYNAMIC_POLL_SECONDS", 60)))
    if last and (datetime.now() - last).total_seconds() < throttle:
        return
    gate = getattr(s, "state_gate", None)
    if gate is None:
        return await _refresh_rates_unlocked(table, s)
    async with gate.write():
        return await _refresh_rates_unlocked(table, s)


# ── Котировки основного инструмента ─────────────────────────────────────────────

def _build_np_simple_rates(s: _State) -> None:
    if not s.simple_rates:
        s.np_simple_rates = None
        return
    n         = len(s.simple_rates)
    dates_ns  = np.array([_dt_to_ts(r["date"]) for r in s.simple_rates], dtype=np.int64)
    t1_arr    = np.array([float((r.get("close") or 0) - (r.get("open") or 0))
                          for r in s.simple_rates], dtype=np.float64)
    rng_arr   = np.array([float((r.get("max") or 0) - (r.get("min") or 0))
                          for r in s.simple_rates], dtype=np.float64)
    avg_rng   = float(np.mean(rng_arr)) if n > 0 else 0.0
    max_arr   = np.array([float(r.get("max") or 0) for r in s.simple_rates], dtype=np.float64)
    min_arr   = np.array([float(r.get("min") or 0) for r in s.simple_rates], dtype=np.float64)
    ext_max   = np.zeros(n, dtype=bool)
    ext_min   = np.zeros(n, dtype=bool)
    if n > 2:
        ext_max[1:-1] = (max_arr[1:-1] > max_arr[:-2]) & (max_arr[1:-1] > max_arr[2:])
        ext_min[1:-1] = (min_arr[1:-1] < min_arr[:-2]) & (min_arr[1:-1] < min_arr[2:])
    s.np_simple_rates = {
        "dates_ns":  dates_ns,
        "t1":        t1_arr,
        "ranges":    rng_arr,
        "avg_range": avg_rng,
        "ext_max":   ext_max,
        "ext_min":   ext_min,
        "close":     np.array([float(r.get("close") or 0) for r in s.simple_rates], dtype=np.float64),
        "open":      np.array([float(r.get("open")  or 0) for r in s.simple_rates], dtype=np.float64),
        "max":       max_arr,
        "min":       min_arr,
    }


async def _load_simple_rates(s: _State) -> None:
    table = s.RATES_TABLE
    try:
        async with s.engine_brain.connect() as conn:
            res = await conn.execute(text(
                f"SELECT date, open, close, `min`, `max` FROM `{table}` ORDER BY date"))
            s.simple_rates = [
                {"date":  r["date"],
                 "open":  float(r["open"]  or 0),
                 "close": float(r["close"] or 0),
                 "min":   float(r["min"]   or 0),
                 "max":   float(r["max"]   or 0)}
                for r in res.mappings().all()
            ]
            s.simple_rates_dates  = [r["date"] for r in s.simple_rates]
            s.last_simple_rate_dt = s.simple_rates_dates[-1] if s.simple_rates_dates else None
        _build_np_simple_rates(s)
        log(f"  simple_rates ({table}): {len(s.simple_rates)} candles", s.NODE_NAME)
    except Exception as e:
        log(f"   simple_rates: {e}", s.NODE_NAME, level="error")
        s.simple_rates, s.simple_rates_dates = [], []
        s.np_simple_rates = None


async def _refresh_simple_rates_unlocked(s: _State) -> None:
    if not s.last_simple_rate_dt:
        return
    table = s.RATES_TABLE
    cutoff = (s.last_simple_rate_dt -
              (timedelta(days=50) if table.endswith("_day") else timedelta(hours=72)))
    try:
        async with s.engine_brain.connect() as conn:
            res = await conn.execute(text(
                f"SELECT date, open, close, `min`, `max` "
                f"FROM `{table}` WHERE date >= :dt ORDER BY date"
            ), {"dt": cutoff})
            incoming = res.mappings().all()
        rows = list(s.simple_rates)
        dates = list(s.simple_rates_dates)
        changed = 0
        for record in incoming:
            row = {"date": record["date"], "open": float(record["open"] or 0),
                   "close": float(record["close"] or 0),
                   "min": float(record["min"] or 0),
                   "max": float(record["max"] or 0)}
            pos = bisect.bisect_left(dates, row["date"])
            if pos < len(dates) and dates[pos] == row["date"]:
                if rows[pos] != row:
                    rows[pos] = row
                    changed += 1
            else:
                dates.insert(pos, row["date"])
                rows.insert(pos, row)
                changed += 1
        if changed:
            staged = _copy.copy(s)
            staged.simple_rates = rows
            staged.simple_rates_dates = dates
            staged.last_simple_rate_dt = dates[-1]
            _build_np_simple_rates(staged)
            s.simple_rates = staged.simple_rates
            s.simple_rates_dates = staged.simple_rates_dates
            s.last_simple_rate_dt = staged.last_simple_rate_dt
            s.np_simple_rates = staged.np_simple_rates
            log(f" dynamic simple_rates: {changed} candle(s)", s.NODE_NAME)
    except Exception as exc:
        log(f" dynamic simple_rates: {exc}", s.NODE_NAME, level="warning")


async def _refresh_simple_rates(s: _State) -> None:
    gate = getattr(s, "state_gate", None)
    if gate is None:
        return await _refresh_simple_rates_unlocked(s)
    async with gate.write():
        return await _refresh_simple_rates_unlocked(s)


# ── Веса, контекст, датасет ───────────────────────────────────────────────────

def _invalidate_causal_aux_revision(s: _State) -> None:
    """Drop the memoized auxiliary digest before Framework-owned refreshes."""
    s._causal_aux_revision = None

async def _load_weight_codes(s: _State, *, strict: bool = False):
    _invalidate_causal_aux_revision(s)
    if not s.WEIGHTS_TABLE:
        s.weight_codes = []
        return
    try:
        async with s.engine_vlad.connect() as conn:
            res = await conn.execute(text(
                f"SELECT `{s.WEIGHTS_CODE_COLUMN}` FROM `{s.WEIGHTS_TABLE}`"))
            s.weight_codes        = [r[0] for r in res.fetchall()]
            s.weights_row_count   = len(s.weight_codes)
        log(f"  weight_codes: {len(s.weight_codes)}", s.NODE_NAME)
    except Exception as e:
        s.weight_codes = []
        log(f"   weight_codes: {e}", s.NODE_NAME, level="error")
        if strict:
            raise


async def _load_ctx_index(s: _State, *, strict: bool = False):
    _invalidate_causal_aux_revision(s)
    if not s.CTX_TABLE and not s.CTX_QUERY:
        s.ctx_index = {}
        return
    query = s.CTX_QUERY or f"SELECT * FROM `{s.CTX_TABLE}`"
    try:
        async with s.engine_vlad.connect() as conn:
            driver = (await conn.get_raw_connection()).driver_connection
            res = await conn.stream(text(query), execution_options={'yield_per': 4096})
            staged_index = {}
            try:
                async for part in _cooperative_partitions(res.mappings()):
                    for r in part:
                        key = tuple(r[col] for col in s.CTX_KEY_COLUMNS)
                        staged_index[key] = dict(r)
            finally:
                await _finish_cleanup(res.close(), driver, connection=conn)
        # Publish only a complete snapshot after its cursor/connection close.
        s.ctx_index = staged_index
        s.ctx_row_count = len(staged_index)
        log(f"  ctx_index: {s.ctx_row_count}", s.NODE_NAME)
    except Exception as e:
        s.ctx_index = {}
        log(f"   ctx_index: {e}", s.NODE_NAME, level="error")
        if strict:
            raise


async def _load_url_map(s: _State, *, strict: bool = False):
    _invalidate_causal_aux_revision(s)
    if not s.URL_MAP_QUERY:
        s.url_map = {}
        return
    try:
        async with _engine_for(s.URL_MAP_ENGINE, s).connect() as conn:
            res = await conn.execute(text(s.URL_MAP_QUERY))
            s.url_map = {r["url"]: r["event_id"] for r in res.mappings().all()
                         if r["url"] and r["event_id"] is not None}
        log(f"  url_map: {len(s.url_map)} entries", s.NODE_NAME)
    except Exception as e:
        s.url_map = {}
        log(f"   url_map: {e}", s.NODE_NAME, level="error")
        if strict:
            raise


def _build_label_from_row(info: dict, ctx_id: int) -> str:
    label = (info.get("person_token") or info.get("ctx_key") or
             info.get("event_name") or info.get("name"))
    if not label:
        dr  = info.get("debt_regime")
        tga = info.get("tga_level_class")
        mb  = info.get("maturity_bucket")
        acc = info.get("accepted")
        if dr and tga:
            label = f"{dr}_{tga}"
        elif mb is not None and acc is not None:
            label = f"{mb}_{'accepted' if int(acc) else 'rejected'}"
    return label or f"ctx_id={ctx_id}"


async def _load_label_cache(s: _State, *, strict: bool = False):
    _invalidate_causal_aux_revision(s)
    if not s.CTX_TABLE:
        return
    try:
        async with s.engine_vlad.connect() as conn:
            res = await conn.execute(text(f"SELECT * FROM `{s.CTX_TABLE}`"))
            s._label_cache = {}
            for r in res.mappings().all():
                info   = dict(r)
                ctx_id = info.get("id")
                if ctx_id is None:
                    continue
                s._label_cache[int(ctx_id)] = _build_label_from_row(info, int(ctx_id))
        log(f"  label_cache: {len(s._label_cache)}", s.NODE_NAME)
    except Exception as e:
        log(f"   label_cache: {e}", s.NODE_NAME, level="warning")
        if strict:
            raise


async def _load_dataset(s: _State, *, strict: bool = False):
    if not s.DATASET_QUERY and not s.DATASET_TABLE:
        s.dataset = []
        return
    query = s.DATASET_QUERY or f"SELECT * FROM `{s.DATASET_TABLE}`"
    s._dataset_load_ok = False
    try:
        if s.DYNAMIC_SYNC_ENABLED:
            direct = bool(s.DATASET_TABLE and not s.DATASET_QUERY)
            expected = (f"SELECT *, `{s.DATASET_DATE_FIELD}` AS date FROM `{s.ENRICHED_TABLE}` ORDER BY `{s.DATASET_DATE_FIELD}`"
                        if s.ENRICHED_TABLE else "")
            enriched = bool(expected and " ".join(query.split()).lower() == expected.lower())
            poller = SnapshotDatasetPoller(
                _engine_for(s.DATASET_ENGINE, s), query,
                table=(s.DATASET_TABLE if direct else s.ENRICHED_TABLE if enriched else None),
                date_alias=(s.DATASET_DATE_FIELD if enriched or s.DATASET_SNAPSHOT_IDENTITY == 'causal_prefix' else None),
                poll_seconds=s.DYNAMIC_POLL_SECONDS,
            )
            s.dataset = await poller.bootstrap()
            if s.DATASET_SNAPSHOT_IDENTITY == 'causal_prefix':
                if not poller.date_alias or any(row.get(poller.date_alias) is None for row in s.dataset):
                    raise ValueError('CAUSAL_PREFIX_DATE_ALIAS_MISSING')
            s.dynamic_poller = poller
            _build_dataset_index(s)
            s._dataset_load_ok = True
            log(f"  initial snapshot: {len(s.dataset)} rows", s.NODE_NAME)
            return
        from datetime import date as _date
        chunk_size = max(1, int(os.getenv("DATASET_STREAM_CHUNK", "4096")))
        async with _engine_for(s.DATASET_ENGINE, s).connect() as conn:
            rows = []
            # AsyncConnection.stream() keeps the DB cursor server-side / chunked
            # where supported. partitions() amortizes async iteration overhead and
            # avoids res.mappings().all(), which previously materialized a second
            # ~million-row Python list before we built the final list[dict].
            res = await conn.stream(
                text(query),
                execution_options={"yield_per": chunk_size},
            )
            try:
                # Read raw Row objects in bounded partitions and build the final
                # dict directly. This avoids both mappings().all() and creation of
                # ~1M transient RowMapping wrappers. Column order is retained by
                # result.keys(), so the resulting dict is observably identical.
                keys = tuple(res.keys())
                async for part in res.partitions(chunk_size):
                    for r in part:
                        row = {
                            k: (datetime(v.year, v.month, v.day)
                                if type(v) is _date else v)
                            for k, v in zip(keys, r)
                        }
                        rows.append(row)
            finally:
                await res.close()
            s.dataset = rows
        _build_dataset_index(s)
        s._dataset_load_ok = True
        log(f"  dataset: {len(s.dataset)} rows", s.NODE_NAME)
    except Exception as e:
        s.dataset = []
        log(f"   dataset: {e}", s.NODE_NAME, level="error")
        if strict:
            raise


# === ПАТЧ 2: _build_dataset_index — сортировка + numpy timestamps ===
def _build_dataset_index(s: _State) -> None:
    from collections import defaultdict as _dd
    from datetime import datetime as _dt
    import numpy as _np

    # Гарантируем сортировку
    s.dataset.sort(key=lambda e: e.get("date") or _dt.min)

    key_field = s.dataset_key_field
    dates = []
    by_key = _dd(list)
    for e in s.dataset:
        dates.append(e.get("date"))
        k = e.get(key_field)
        if k is not None:
            by_key[k].append(e)
    by_key = dict(by_key)
    s.dataset_dates     = dates
    s.dataset_by_key    = by_key
    s.dataset_key_dates = {k: [e["date"] for e in evts] for k, evts in by_key.items()}

    # numpy-массив unix-timestamps для быстрого searchsorted в model()
    s._dataset_ts_arr = _np.array(
        [int(d.timestamp()) if isinstance(d, _dt) and d is not None else 0
         for d in dates],
        dtype=_np.int64,
    )

    log(f"  dataset_index: {len(by_key)} unique {key_field}s", s.NODE_NAME)


# ══════════════════════════════════════════════════════════════════════════════
# DDL
# ══════════════════════════════════════════════════════════════════════════════

_DDL_BT_RESULTS = """
CREATE TABLE IF NOT EXISTS vlad_backtest_results_fw216snapshot1 (
    id BIGINT NOT NULL AUTO_INCREMENT,
    service_url VARCHAR(255) NOT NULL,
    model_id INT NOT NULL DEFAULT 0,
    pair TINYINT NOT NULL, day_flag TINYINT NOT NULL, tier TINYINT NOT NULL,
    params_hash CHAR(32) NOT NULL, params_json TEXT NOT NULL,
    snapshot_revision CHAR(64) NOT NULL DEFAULT '',
    date_from DATETIME NOT NULL, date_to DATETIME NOT NULL,
    balance_final DECIMAL(18,4) NOT NULL DEFAULT 0,
    total_result DECIMAL(18,4) NOT NULL DEFAULT 0,
    summary_lost DECIMAL(18,6) NOT NULL DEFAULT 0,
    value_score DECIMAL(18,4) NOT NULL DEFAULT 0,
    trade_count INT NOT NULL DEFAULT 0, win_count INT NOT NULL DEFAULT 0,
    accuracy DECIMAL(7,4) NOT NULL DEFAULT 0,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uq_bt (service_url(100), pair, day_flag, tier, params_hash, date_from, date_to),
    INDEX idx_score (service_url(100), pair, day_flag, tier, value_score DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
"""

_DDL_BT_SUMMARY = """
CREATE TABLE IF NOT EXISTS vlad_backtest_summary_fw216snapshot1 (
    id INT NOT NULL AUTO_INCREMENT,
    model_id INT NOT NULL, service_url VARCHAR(255) NOT NULL,
    snapshot_revision CHAR(64) NOT NULL DEFAULT '',
    pair TINYINT NOT NULL, day_flag TINYINT NOT NULL, tier TINYINT NOT NULL,
    date_from DATETIME NOT NULL, date_to DATETIME NOT NULL,
    total_combinations INT NOT NULL DEFAULT 0,
    best_score DECIMAL(18,4) NOT NULL DEFAULT 0,
    avg_score DECIMAL(18,4) NOT NULL DEFAULT 0,
    best_accuracy DECIMAL(7,4) NOT NULL DEFAULT 0,
    avg_accuracy DECIMAL(7,4) NOT NULL DEFAULT 0,
    best_params_json TEXT,
    computed_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uq_sum (model_id, pair, day_flag, tier, date_from, date_to, snapshot_revision)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
"""


# ══════════════════════════════════════════════════════════════════════════════
# __detail__ УТИЛИТЫ
# ══════════════════════════════════════════════════════════════════════════════

_DETAIL_KEY = "__detail__"


def _extract_detail(result: dict | None) -> tuple[dict | None, object]:
    if result is None:
        return result, None
    detail = result.pop(_DETAIL_KEY, None)
    return result, detail


def _make_detail_serializable(detail) -> object:
    if detail is None:
        return None
    if isinstance(detail, dict):
        return {str(k): _make_detail_serializable(v) for k, v in detail.items()}
    if isinstance(detail, (list, tuple)):
        return [_make_detail_serializable(v) for v in detail]
    if isinstance(detail, datetime):
        return detail.isoformat()
    if isinstance(detail, float):
        return None if (math.isnan(detail) or math.isinf(detail)) else detail
    if isinstance(detail, (int, str, bool)):
        return detail
    return str(detail)


# ══════════════════════════════════════════════════════════════════════════════
# НАРРАТИВ
# ══════════════════════════════════════════════════════════════════════════════

def _pluralize_n(n: int, forms: tuple[str, str, str]) -> str:
    abs_n = abs(n)
    if abs_n % 100 in range(11, 20):
        return forms[2]
    r = abs_n % 10
    if r == 1:         return forms[0]
    if r in (2, 3, 4): return forms[1]
    return forms[2]


def _shift_label(shift: int | None, day_flag: int) -> str:
    if shift is None or shift == 0:
        return "в момент целевой свечи"
    forms = ("день", "дня", "дней") if day_flag else ("час", "часа", "часов")
    unit  = _pluralize_n(shift, forms)
    return f"{abs(shift)} {unit} назад" if shift > 0 else f"через {abs(shift)} {unit}"


# ══════════════════════════════════════════════════════════════════════════════
# AUTO-DISCOVERY
# ══════════════════════════════════════════════════════════════════════════════

def _discover_builders(model_module):
    import importlib.util as _ilu
    import os as _os

    model_dir = _os.path.dirname(_os.path.abspath(
        sys.modules[model_module.__name__].__file__
    ))

    def _load(filename, fn_name):
        path = _os.path.join(model_dir, filename)
        if not _os.path.exists(path):
            return None
        try:
            spec   = _ilu.spec_from_file_location(filename[:-3], path)
            module = _ilu.module_from_spec(spec)
            spec.loader.exec_module(module)
            fn = getattr(module, fn_name, None)
            if fn is None:
                log(f"   {filename} найден, но {fn_name}() отсутствует",
                    "brain-framework", level="warning")
            return fn
        except Exception as e:
            log(f"   ошибка импорта {filename}: {e}",
                "brain-framework", level="error")
            return None

    build_index_fn   = _load("context_idx.py", "build_index")
    build_weights_fn = _load("weights.py",     "build_weights")

    if build_index_fn:
        log("   context_idx.py (build_index)",   "brain-framework", force=True)
    if build_weights_fn:
        log("   weights.py (build_weights)",      "brain-framework", force=True)

    return build_index_fn, build_weights_fn


# ══════════════════════════════════════════════════════════════════════════════
# build_app
# ══════════════════════════════════════════════════════════════════════════════

def build_app(model_module) -> FastAPI:
    s = _State()

    # ── Загрузка конфига ──────────────────────────────────────────────────────
    global _SERVICE_CONFIG
    _model_dir = os.path.dirname(os.path.abspath(
        sys.modules[model_module.__name__].__file__
    ))
    _SERVICE_CONFIG = _load_service_config(_model_dir)
    _c = _SERVICE_CONFIG  # алиас
    _eml_values_runtime = None
    if getattr(model_module,'USE_EML_VALUES',False):
        from brain_eml.prepared_runtime import install as install_prepared_values
        _eml_values_runtime = install_prepared_values(model_module)

    # Хелпер: config.toml[section][key] → model.py attr → .env → default
    def _get(section: str, key: str, attr: str, env_key: str = "", default=None):
        v = _c.get(section, {}).get(key)
        if v is not None:
            return v
        v = getattr(model_module, attr, None)
        if v is not None:
            return v
        if env_key:
            v = os.getenv(env_key)
            if v is not None:
                try:
                    return type(default)(v) if default is not None else v
                except Exception:
                    return v
        return default

    # ── Идентификация ─────────────────────────────────────────────────────────
    s.SERVICE_ID   = int(_get("service", "id",   "SERVICE_ID",   "SERVICE_ID",   0))
    s.PORT         = int(_get("service", "port", "PORT",         "PORT",         9000))
    s.NODE_NAME    =     _get("service", "name", "NODE_NAME",    "NODE_NAME",    "brain-svc")
    s.SERVICE_TEXT =     _get("service", "text", "SERVICE_TEXT", "SERVICE_TEXT", "Brain microservice")
    _configured_parallelism = _get(
        "runtime", "model_compute_concurrency", "MODEL_COMPUTE_CONCURRENCY", "", 0
    )
    _model_limit, _model_limit_source = _resolve_model_compute_limit(
        model_module, _configured_parallelism
    )
    s.runtime_coordinator = _RuntimeCoordinator(
        s.SERVICE_ID,
        model_limit=_model_limit,
        model_limit_source=_model_limit_source,
        model_queue_limit=_get('runtime','model_compute_queue','MODEL_COMPUTE_QUEUE','',None),
        proxy_queue_limit=_get('runtime','proxy_queue_limit','CACHE_UPSTREAM_QUEUE','',None),
    )
    s.HTTP_INFLIGHT_LIMIT = int(_get('runtime','http_inflight_limit','HTTP_INFLIGHT_LIMIT','',0))

    # Почта разработчика конкретной модели. Стандартный ключ:
    #   [developer]
    #   email = "developer@example.com"
    # Старые модели без параметра продолжают использовать ALERT_EMAIL/.env
    # либо исторический адрес vladyurjevitch@yandex.ru.
    s.DEVELOPER_EMAIL = set_alert_email(
        _resolve_developer_email(_c, model_module)
    )

    # ── Котировки ─────────────────────────────────────────────────────────────
    s.RATES_TABLE = _get("rates", "table", "RATES_TABLE", "RATES_TABLE", "brain_rates_eur_usd")

    # ── Кеш ───────────────────────────────────────────────────────────────────
    s.CACHE_UPSTREAM_TIMEOUT = max(1.0, float(_get(
        "cache", "upstream_timeout", "CACHE_UPSTREAM_TIMEOUT", "CACHE_UPSTREAM_TIMEOUT", 480)))
    from request_runtime import positive_budget
    from service_init import compute_read_timeout
    # Reuse the service's established compute contract, including long EML fits.
    # An observer override must not silently shorten the useful-work policy.
    _model_values_budget = compute_read_timeout(_c)
    s.VALUES_REQUEST_TIMEOUT = positive_budget(_get('runtime','values_request_timeout','VALUES_REQUEST_TIMEOUT','',_model_values_budget), 'VALUES_REQUEST_TIMEOUT',3600)
    s.VALUES_WORK_TIMEOUT = positive_budget(_get('runtime','values_work_timeout','VALUES_WORK_TIMEOUT','',_model_values_budget), 'VALUES_WORK_TIMEOUT',3600)
    s.CACHE_DATE_FROM  =      _get("cache", "date_from",        "CACHE_DATE_FROM",  "", "2025-01-15")
    s.CACHE_FRESH_LAG_DAYS = max(0, int(_get("cache", "fresh_lag_days", "CACHE_FRESH_LAG_DAYS", "", 14)))
    s.CACHE_LEGACY_COMPATIBLE = _config_bool(
        _get("cache", "shared_legacy_compatible", "CACHE_SHARED_LEGACY_COMPATIBLE", "", False),
        name="CACHE_SHARED_LEGACY_COMPATIBLE",
    )
    s.VAR_RANGE        =      _get("cache", "var_range",        "VAR_RANGE",        "", [0])
    s.TYPES_RANGE      =      _get("cache", "types_range",      "TYPES_RANGE",      "", [0, 1, 2, 3, 4])
    s.PARAM_RANGE      =      _get("cache", "param_range",      "PARAM_RANGE",      "", [""])
    if not isinstance(s.PARAM_RANGE, list):
        s.PARAM_RANGE = [str(s.PARAM_RANGE)]
    s.PARAM_RANGE = [str(v) for v in s.PARAM_RANGE] or [""]
    s.SHIFT_WINDOW     = int( _get("cache", "shift_window",     "SHIFT_WINDOW",     "", 12))
    s.REBUILD_INTERVAL = int(_get("cache", "rebuild_interval", "REBUILD_INTERVAL", "", 0))
    s.RELOAD_INTERVAL = int(_get("cache", "reload_interval", "RELOAD_INTERVAL", "", 3600))
    s.DYNAMIC_SYNC_ENABLED = _config_bool(
        _get("dataset", "dynamic_sync", "DYNAMIC_SYNC_ENABLED", "DYNAMIC_SYNC_ENABLED", "true"),
        name="DYNAMIC_SYNC_ENABLED",
    )
    s.DYNAMIC_POLL_SECONDS = max(2.0, float(_get(
        "dataset", "dynamic_poll_seconds", "DYNAMIC_POLL_SECONDS", "DYNAMIC_POLL_SECONDS", 60)))
    s.DYNAMIC_RECONCILE_SECONDS = max(60.0, float(_get(
        "dataset", "dynamic_reconcile_seconds", "DYNAMIC_RECONCILE_SECONDS",
        "DYNAMIC_RECONCILE_SECONDS", 600)))
    s.DYNAMIC_AUX_SECONDS = max(20.0, float(_get(
        "dataset", "dynamic_aux_seconds", "DYNAMIC_AUX_SECONDS", "DYNAMIC_AUX_SECONDS", 120)))
    s.DYNAMIC_MAX_STALE_SECONDS = max(10.0, float(_get(
        "dataset", "dynamic_max_stale_seconds", "DYNAMIC_MAX_STALE_SECONDS",
        "DYNAMIC_MAX_STALE_SECONDS", 90)))
    s.DYNAMIC_UPDATED_COLUMN = str(_get(
        "dataset", "dynamic_updated_column", "DYNAMIC_UPDATED_COLUMN",
        "DYNAMIC_UPDATED_COLUMN", "updated_at"))
    s.DYNAMIC_PRIMARY_KEY = _get(
        "dataset", "dynamic_primary_key", "DYNAMIC_PRIMARY_KEY", "DYNAMIC_PRIMARY_KEY", None)
    s.DYNAMIC_EXPLICIT_CONTRACT = _config_bool(_get(
        "dataset", "dynamic_explicit_contract", "DYNAMIC_EXPLICIT_CONTRACT",
        "DYNAMIC_EXPLICIT_CONTRACT", "false"), name="DYNAMIC_EXPLICIT_CONTRACT")
    # Separate scheduler switches, opt-in: defaults are identical to v21.4.
    s.HOURLY_REBUILD_ENABLED = _config_bool(
        _get("cache", "hourly_rebuild_enabled", "HOURLY_REBUILD_ENABLED",
             "HOURLY_REBUILD_ENABLED", True),
        name="HOURLY_REBUILD_ENABLED",
    )
    _configured_rebuild_minute = _get(
        "cache", "hourly_rebuild_minute", "HOURLY_REBUILD_MINUTE",
        "HOURLY_REBUILD_MINUTE", None,
    )
    if _configured_rebuild_minute is not None and str(_configured_rebuild_minute).strip() != "":
        s.HOURLY_REBUILD_MINUTE = int(_configured_rebuild_minute)
        if not 0 <= s.HOURLY_REBUILD_MINUTE <= 59:
            raise ValueError("HOURLY_REBUILD_MINUTE must be in [0, 59]")

    # ── Датасет (новый способ — через enriched_table) ─────────────────────────
    s.PARSER_TABLE         = _get("dataset", "parser_table",   "PARSER_TABLE",         "", None)
    s.ENRICHED_TABLE       = _get("dataset", "enriched_table", "ENRICHED_TABLE",       "", None)
    s.DATASET_INDEX_FIELDS = _get("dataset", "index_fields",   "DATASET_INDEX_FIELDS", "", None)
    s.DATASET_DATE_FIELD   = _get("dataset", "date_field",     "DATASET_DATE_FIELD",   "", "date_dt")

    # ── Датасет (старый способ — прямой запрос, обратная совместимость) ───────
    s.DATASET_TABLE          = _get("dataset", "table",          "DATASET_TABLE",          "", None)
    s.DATASET_QUERY          = _get("dataset", "query",          "DATASET_QUERY",           "", None)
    s.DATASET_ENGINE         = _get("dataset", "engine",         "DATASET_ENGINE",          "", "vlad")
    s.FILTER_DATASET_BY_DATE = bool(_get("dataset", "filter_by_date", "FILTER_DATASET_BY_DATE", "", False))
    from types import MappingProxyType
    raw_framework_options = getattr(model_module, 'FRAMEWORK_OPTIONS', {})
    if not isinstance(raw_framework_options, dict):
        raise ValueError('FRAMEWORK_OPTIONS must be a mapping')
    unknown_framework_sections = set(raw_framework_options) - {'dataset'}
    if unknown_framework_sections:
        raise ValueError('Unsupported Framework option section: ' + ','.join(sorted(unknown_framework_sections)))
    dataset_policy = raw_framework_options.get('dataset', {})
    if not isinstance(dataset_policy, dict) or set(dataset_policy) - {
        'snapshot_identity', 'snapshot_asof', 'snapshot_availability', 'date_field'
    }:
        raise ValueError('Invalid Framework dataset policy')
    frozen_policy = {
        'snapshot_identity': str(dataset_policy.get('snapshot_identity', 'strict')).strip().lower(),
        'snapshot_asof': str(dataset_policy.get('snapshot_asof', 'request_date')).strip().lower(),
        'snapshot_availability': str(dataset_policy.get('snapshot_availability', 'full_date_assumed')).strip().lower(),
        'date_field': str(dataset_policy.get('date_field', 'date_dt')).strip(),
    }
    s.FRAMEWORK_OPTIONS = MappingProxyType({'dataset': MappingProxyType(frozen_policy)})
    s.DATASET_SNAPSHOT_IDENTITY = frozen_policy['snapshot_identity']
    s.DATASET_SNAPSHOT_ASOF = frozen_policy['snapshot_asof']
    s.DATASET_SNAPSHOT_AVAILABILITY = frozen_policy['snapshot_availability']
    if 'date_field' in dataset_policy:
        s.DATASET_DATE_FIELD = frozen_policy['date_field']
    if s.DATASET_SNAPSHOT_IDENTITY not in ('strict', 'causal_prefix'):
        raise ValueError('DATASET_SNAPSHOT_IDENTITY must be strict or causal_prefix')
    if s.DATASET_SNAPSHOT_IDENTITY == 'causal_prefix':
        if (not s.FILTER_DATASET_BY_DATE or s.DATASET_SNAPSHOT_ASOF != 'request_date'
                or not s.DYNAMIC_SYNC_ENABLED or not (s.DATASET_QUERY or s.DATASET_TABLE)
                or not s.DATASET_DATE_FIELD):
            raise ValueError('CAUSAL_PREFIX_REQUIRES_DATE_FILTER_AND_REQUEST_DATE')
        if s.DATASET_SNAPSHOT_AVAILABILITY != 'full_date_assumed':
            raise ValueError('CAUSAL_PREFIX_AVAILABILITY_CONTRACT_UNSUPPORTED')
        if s.CACHE_LEGACY_COMPATIBLE:
            raise ValueError('CAUSAL_PREFIX_REQUIRES_VERSIONED_VALUES_CACHE')
    s.dataset_key_field = _get("dataset", "key_field", "DATASET_KEY", "", "ctx_id")

    # ── Контекст и веса ───────────────────────────────────────────────────────
    s.CTX_KEY_COLUMNS    = _get("ctx", "key_columns",        "CTX_KEY_COLUMNS",    "", ["id"])
    s.CTX_TABLE          = _get("ctx", "table",              "CTX_TABLE",          "", None)
    s.CTX_QUERY          = _get("ctx", "query",              "CTX_QUERY",          "", None)
    s.WEIGHTS_TABLE      = _get("ctx", "weights_table",      "WEIGHTS_TABLE",      "", None)
    s.WEIGHTS_CODE_COLUMN= _get("ctx", "weights_code_column","WEIGHTS_CODE_COLUMN","", "weight_code")
    s.URL_MAP_QUERY      = _get("ctx", "url_map_query",      "URL_MAP_QUERY",      "", None)
    s.URL_MAP_ENGINE     = _get("ctx", "url_map_engine",     "URL_MAP_ENGINE",     "", "vlad")

    # ── ML ────────────────────────────────────────────────────────────────────
    s.USE_ML_VALUES       = bool( _get("ml", "enabled",          "USE_ML_VALUES",       "", False))
    s.ML_INIT_MODE        =       _get("ml", "init_mode",        "ML_INIT_MODE",        "", "constant")
    s.ML_TARGET_PRECISION = float(_get("ml", "target_precision", "ML_TARGET_PRECISION", "", 0.95))
    s.ML_MAX_ITER         = int(  _get("ml", "max_iter",         "ML_MAX_ITER",         "", 20))
    s.ML_STEP             = float(_get("ml", "step",             "ML_STEP",             "", 0.10))
    s.ML_EXTREMUM_LIMIT   = int(  _get("ml", "extremum_limit",   "ML_EXTREMUM_LIMIT",   "", 50))
    s.ML_ACTIVE_TAIL      = int(  _get("ml", "active_tail",      "ML_ACTIVE_TAIL",      "", 0))
    s.ML_PRECISION_METRIC =       _get("ml", "precision_metric", "ML_PRECISION_METRIC", "", "mean")
    s.FILL_ML_WORKERS     = max(1, int(_get("cache", "ml_workers", "FILL_ML_WORKERS", "FILL_ML_WORKERS", getattr(rl, "_RL_TRAIN_WORKERS", 1))))
    s.FILL_ML_BATCH_SIZE  = max(100, int(_get("cache", "ml_batch_size", "FILL_ML_BATCH_SIZE", "FILL_ML_BATCH_SIZE", 2000)))
    s.FILL_BATCH_MODEL_SIZE = max(100, int(_get(
        "cache", "batch_model_size", "FILL_BATCH_MODEL_SIZE",
        "FILL_BATCH_MODEL_SIZE", 1000,
    )))

    # ── Прочее ────────────────────────────────────────────────────────────────
    s.LABEL_FN  = getattr(model_module, "LABEL_FN",  None)
    s.enrich_fn = getattr(model_module, "enrich_dataset", None)

    # ── Авто-деривация для новых сервисов с ENRICHED_TABLE ───────────────────
    if s.ENRICHED_TABLE:
        et = s.ENRICHED_TABLE
        df = s.DATASET_DATE_FIELD

        if not s.WEIGHTS_TABLE:
            s.WEIGHTS_TABLE = f"{et}_weights"

        if not s.DATASET_QUERY and not s.DATASET_TABLE:
            s.DATASET_QUERY  = f"SELECT *, `{df}` AS date FROM `{et}` ORDER BY `{df}`"
            s.DATASET_ENGINE = _get("dataset", "engine", "DATASET_ENGINE", "", "vlad")

        if not s.CTX_TABLE and not s.CTX_QUERY:
            s.CTX_QUERY = f"""
                SELECT
                    idx.id,
                    idx.event_type,
                    idx.date_added,
                    COALESCE(agg.occurrence_count,   0) AS occurrence_count,
                    COALESCE(agg.avg_abs_pct_change, 0) AS avg_abs_pct_change,
                    COALESCE(agg.avg_pct_change,     0) AS avg_pct_change
                FROM `{et}_indexes` idx
                LEFT JOIN (
                    SELECT
                        event_type,
                        COUNT(*)             AS occurrence_count,
                        AVG(ABS(pct_change)) AS avg_abs_pct_change,
                        AVG(pct_change)      AS avg_pct_change
                    FROM `{et}`
                    GROUP BY event_type
                ) agg ON agg.event_type = idx.event_type
                WHERE idx.mask_id = 1
            """

    # ── model() и batch_model() ──────────────────────────────────────────────
    s.model_fn = getattr(model_module, "model", None)
    if s.model_fn is None:
        raise RuntimeError("model_module должен определять функцию model()")

    # batch_model() — опциональная пакетная точка входа (O(N) fill_cache).
    s.batch_model_fn = getattr(model_module, "batch_model", None)

    sig = inspect.signature(s.model_fn)
    s.model_needs_index = "dataset_index" in sig.parameters
    s.model_can_filter_dataset_by_date = bool(_get("dataset", "model_can_filter", "MODEL_CAN_FILTER_DATASET_BY_DATE", "", False))
    s.model_uses_rate_history = bool(_get("dataset", "model_uses_rates", "MODEL_USES_RATE_HISTORY", "", True))

    s.index_builder_fn, s.weight_builder_fn = _discover_builders(model_module)

    _has_rebuild = s.index_builder_fn or s.weight_builder_fn
    log(f"  VAR_RANGE={s.VAR_RANGE} | "
        f"dataset_index={'yes' if s.model_needs_index else 'no'} | "
        f"rebuild={'builders' if _has_rebuild else 'no'} | "
        f"ml={'ON' if s.USE_ML_VALUES else 'off'} | "
        f"batch_model={'yes' if s.batch_model_fn else 'no'} | "
        f"enriched_table={s.ENRICHED_TABLE or 'no'} | "
        f"normal_cache=zero-copy | standard_window=auto",
        s.NODE_NAME, force=True)

    s.engine_vlad, s.engine_brain, s.engine_super = build_engines()
    s.engine_cache = build_cache_engine()

    # Pool liveness/timeouts are configured through the public builder API.
    # Do not mutate SQLAlchemy's private pool fields after construction.

    s.reverse_store = rl.ReverseStore(s.engine_vlad, port=s.PORT)

    # Shared runtime state is protected by a writer-preferring RW gate.
    # Model calls are concurrent readers; refresh/reload/rebuild are exclusive
    # writers. Strict chronological models are still forced to model_limit=1 by
    # _resolve_model_compute_limit().
    _framework_state = s
    _model_state_gate = s.state_gate

    async def _run_model_offloop(fn, *args, **kwargs):
        from request_runtime import remaining, work_seconds
        coordinator = s.runtime_coordinator
        if coordinator is None:
            raise RuntimeError("runtime coordinator is not initialized")
        deadline = _time.monotonic() + remaining(work_seconds(max(1.0, float(getattr(s, "CACHE_UPSTREAM_TIMEOUT", os.getenv("CACHE_UPSTREAM_TIMEOUT", "480"))))))
        operation = lambda: coordinator.run_model(fn, *args, **kwargs)
        if _explanations.config.enabled:
            from contextvars import copy_context
            from functools import partial
            context = copy_context()
            operation = lambda: coordinator.run_model(context.run, partial(fn, *args, **kwargs))
        return await _retry_service_admission(operation, deadline)

    async def _run_batch_model_offloop(fn, **kwargs):
        # Batch and ordinary model calls share the existing compute capacity.
        from contextvars import copy_context
        from functools import partial
        return await _run_model_offloop(copy_context().run, partial(fn, **kwargs))

    @asynccontextmanager
    async def _model_read_slot():
        from request_runtime import remaining, work_seconds
        # Admission precedes the read lease. Retry only before accepting work;
        # nested model/provider calls reuse the reservation of this asyncio task.
        coordinator = s.runtime_coordinator
        if coordinator is None:
            raise RuntimeError("runtime coordinator is not initialized")
        deadline = _time.monotonic() + remaining(work_seconds(max(1.0, float(getattr(s, "CACHE_UPSTREAM_TIMEOUT", os.getenv("CACHE_UPSTREAM_TIMEOUT", "480"))))))
        acquired = await _retry_service_admission(coordinator.acquire_model_slot, deadline)
        try:
            async with _model_state_gate.read():
                yield
        finally:
            coordinator.release_model_slot(acquired)

    async def _run_model_guarded(fn, *args, **kwargs):
        async with _model_read_slot():
            return await _run_model_offloop(fn, *args, **kwargs)

    async def _run_live_singleflight(key: tuple, factory):
        coordinator = s.runtime_coordinator
        if coordinator is None:
            raise RuntimeError("runtime coordinator is not initialized")
        return await coordinator.singleflight(("fresh-values",) + tuple(key), factory)

    # ── _call_model ───────────────────────────────────────────────────────────

    async def _call_raw_model_impl(pair, day, date_str, calc_type=0, calc_var=0, param="",
                              _skip_refresh: bool = False):
        """Execute model.py directly, bypassing values cache and ML universe."""
        if s.compute_worker is False:
            raise RuntimeError("Direct model() is disabled on this proxy-only node")
        target_date = _parse_date(date_str)
        if not target_date:
            return None
        _check_dynamic_freshness(target_date)
        table = _rates_table(pair, day)
        if not _skip_refresh:
            await _refresh_rates(table, s)
        np_r = s.np_rates.get(table)
        rates_x = (
            _filter_rates_lte(table, target_date, s)
            if s.model_uses_rate_history
            else [{"date": target_date.replace(hour=0, minute=0, second=0, microsecond=0) if day else target_date}]
        )
        dataset_x = (
            s.dataset if s.model_can_filter_dataset_by_date
            else _filter_dataset_lte(target_date, s)
        )
        dataset_index_dict = None
        if s.model_needs_index:
            dataset_index_dict = {
                "dates": s.dataset_dates,
                "by_key": s.dataset_by_key,
                "native_snapshot_token": s.dataset_by_key,
                "key_dates": s.dataset_key_dates,
                "key_field": s.dataset_key_field,
                "np_rates": np_r,
                "ctx_index": s.ctx_index,
                "url_map": s.url_map,
                "dataset_timestamps": getattr(s, "_dataset_ts_arr", None),
                "filter_dataset_by_date": bool(s.FILTER_DATASET_BY_DATE),
                "dataset_cutoff_ts": float(target_date.timestamp()),
                "is_daily": bool(day),
                "rates_table": table,
                "execution_scope": "diagnostic_raw",
                "full_dataset": s.dataset,
                "_standard_events_by_type": s._standard_events_by_type,
            }
        result = await _run_model_offloop(
            s.model_fn,
            rates=rates_x, dataset=dataset_x, date=target_date,
            type=calc_type, var=calc_var, param=param,
            dataset_index=dataset_index_dict,
        )
        result, _ = _extract_detail(result)
        return result or {}

    async def _call_raw_model(pair, day, date_str, calc_type=0, calc_var=0, param="",
                              _skip_refresh: bool = False):
        if not _skip_refresh:
            target_date = _parse_date(date_str)
            if target_date is not None:
                await _refresh_rates(_rates_table(pair, day), s)
        async with _model_read_slot():
            return await _call_raw_model_impl(
                pair, day, date_str, calc_type=calc_type, calc_var=calc_var,
                param=param, _skip_refresh=True,
            )

    async def _call_model_impl(pair, day, date_str, calc_type=0, calc_var=0, param="",
                          _skip_refresh: bool = False, _state=None):
        s = _state if _state is not None else _framework_state
        if s.compute_worker is False:
            raise RuntimeError(
                "Local model() is disabled on this proxy-only node; cache MISS must "
                "be provided by the configured upstream service"
            )
        target_date = _parse_date(date_str)
        if not target_date:
            return None
        _check_dynamic_freshness(target_date)
        table = _rates_table(pair, day)

        # Non-ML live calls share the read-only state snapshot and execute through
        # the bounded model executor. Chronologically stateful models are detected
        # at startup and keep model_limit=1; ordinary models may run concurrently.
        if not s.USE_ML_VALUES:
            if not _skip_refresh:
                await _refresh_rates(table, s)
            np_r_live = s.np_rates.get(table)

            if s.model_uses_rate_history:
                rates_live = _filter_rates_lte(table, target_date, s)
            else:
                marker_dt = (
                    target_date.replace(hour=0, minute=0, second=0, microsecond=0)
                    if day else target_date
                )
                rates_live = [{"date": marker_dt}]

            dataset_live = (
                s.dataset if s.model_can_filter_dataset_by_date
                else _filter_dataset_lte(target_date, s)
            )
            dataset_index_live = None
            if s.model_needs_index:
                dataset_index_live = {
                    "dates": s.dataset_dates,
                    "by_key": s.dataset_by_key,
                    "native_snapshot_token": s.dataset_by_key,
                    "key_dates": s.dataset_key_dates,
                    "key_field": s.dataset_key_field,
                    "np_rates": np_r_live,
                    "ctx_index": s.ctx_index,
                    "url_map": s.url_map,
                    "dataset_timestamps": getattr(s, "_dataset_ts_arr", None),
                    "filter_dataset_by_date": bool(s.FILTER_DATASET_BY_DATE),
                    "dataset_cutoff_ts": float(target_date.timestamp()),
                    "is_daily": bool(day),
                    "rates_table": table,
                    "execution_scope": "live",
                    "full_dataset": s.dataset,
                "_standard_events_by_type": s._standard_events_by_type,
                }

            def _invoke_non_ml():
                r = s.model_fn(
                    rates=rates_live, dataset=dataset_live, date=target_date,
                    type=calc_type, var=calc_var, param=param,
                    dataset_index=dataset_index_live,
                )
                r, _ = _extract_detail(r)
                return r or {}

            return await _run_model_offloop(_invoke_non_ml)
        if not _skip_refresh:
            await _refresh_rates(table, s)
        np_r = s.np_rates.get(table)

        def _dataset_index_for(date_x: datetime):
            if not s.model_needs_index:
                return None
            di = {
                "dates": s.dataset_dates,
                "by_key": s.dataset_by_key,
                "native_snapshot_token": s.dataset_by_key,
                "key_dates": s.dataset_key_dates,
                "key_field": s.dataset_key_field,
                "np_rates": np_r,
                "ctx_index": s.ctx_index,
                "url_map": s.url_map,
                "dataset_timestamps": getattr(s, "_dataset_ts_arr", None),
                "filter_dataset_by_date": bool(s.FILTER_DATASET_BY_DATE),
                "dataset_cutoff_ts": float(date_x.timestamp()),
                "is_daily": bool(day),
                "rates_table": table,
                "execution_scope": "live",
            }
            # Safe internal accelerator for run_standard_model(); no model flag required.
            di["full_dataset"] = s.dataset
            return di

        def _model_inputs_for(date_x: datetime):
            if s.model_uses_rate_history:
                rates_x = _filter_rates_lte(table, date_x, s)
            else:
                # Generic capability path: model declared that it does not need
                # the historical rate slice. Keep a non-empty marker for backward
                # compatibility with models that only check truthiness/timeframe.
                marker_dt = date_x.replace(hour=0, minute=0, second=0, microsecond=0) if day else date_x
                rates_x = [{"date": marker_dt}]

            dataset_x = s.dataset if s.model_can_filter_dataset_by_date else _filter_dataset_lte(date_x, s)
            return rates_x, dataset_x, _dataset_index_for(date_x)

        def _model_at(date_x: datetime) -> dict:
            rates_x, dataset_x, dataset_index_dict = _model_inputs_for(date_x)
            r = s.model_fn(
                rates=rates_x, dataset=dataset_x, date=date_x,
                type=calc_type, var=calc_var, param=param,
                dataset_index=dataset_index_dict,
            )
            r, _ = _extract_detail(r)
            return r or {}

        # ── ML-РЕЖИМ ─────────────────────────────────────────────────────────
        # Prewarm lazily, inside ReverseStore's existing cold-sequence lock.
        # Eager prewarm before maybe_retrain can enqueue the same batch for
        # every concurrent request even when its sequence will be a ready hit.
        prewarm_attempted = False

        async def _prewarm_provider():
            if s.batch_model_fn is not None:
                try:
                    _provider_rates = np_r or s.np_simple_rates
                    _provider_forward = calc_type in (1, 3, 4)
                    _provider_seq = (
                        rl.collect_extremums_forward(
                            _provider_rates, target_date,
                            limit=s.ML_EXTREMUM_LIMIT, extremum_interval=calc_var,
                        )
                        if _provider_forward else
                        rl.collect_extremums_back(
                            _provider_rates, target_date,
                            limit=s.ML_EXTREMUM_LIMIT, extremum_interval=calc_var,
                        )
                    )
                    _provider_model_tag = f"{pair}_{day}_{calc_type}_{calc_var}_{param}"
                    _provider_seq_tuple = tuple(
                        (int(ext_dt.timestamp()), sign)
                        for ext_dt, sign in _provider_seq
                    )
                    # maybe_retrain skips active_codes_at entirely when its complete
                    # sequence cache is already present; avoid prewarming that hit.
                    if (
                        _provider_seq
                        and rl._seq_codes_cache.get(
                            (_provider_model_tag, _provider_seq_tuple)
                        ) is None
                    ):
                        await _prewarm_ml_active_cache(
                            pair, day, [(calc_type, calc_var, param)],
                            _state=s,
                            exact_ext_dates=[ext_dt for ext_dt, _ in _provider_seq],
                            request_context=True,
                        )
                except Exception as _prewarm_exc:
                    if str(_prewarm_exc) in ('SERVICE_REQUEST_DEADLINE', 'SERVICE_REQUEST_CANCELLED'):
                        raise
                    # Provider fallback below remains authoritative on any batch error.
                    log(f"   ML batch prewarm {target_date}: {_prewarm_exc}",
                        s.NODE_NAME, level="warning")

        async def _active_codes_at(ext_dt: datetime) -> list[str]:
            nonlocal prewarm_attempted
            ts  = int(ext_dt.timestamp())
            key = (pair, day, ts, calc_type, calc_var, param)
            cached = s._ml_active_cache.get(key)
            if cached is not None:
                return cached
            if not prewarm_attempted:
                prewarm_attempted = True
                await _prewarm_provider()
                cached = s._ml_active_cache.get(key)
                if cached is not None:
                    return cached
            # A failed provider is not a successful empty universe.
            # Memoize only successfully computed codes, including legitimate [].
            model_result = await _run_model_offloop(_model_at, ext_dt)
            codes = list(model_result.keys())
            s._ml_active_cache[key] = codes
            return codes

        params_hash = _params_hash({
            "type": calc_type, "var": calc_var, "param": param,
        })

        try:
            universe, _pr = await s.reverse_store.maybe_retrain(
                pair=pair, day_flag=day, control_date=target_date,
                params_hash=params_hash,
                np_simple_rates=(np_r or s.np_simple_rates),
                active_codes_at=_active_codes_at,
                train_mode=calc_type,
                max_iter=s.ML_MAX_ITER,
                step=s.ML_STEP,
                target_precision=s.ML_TARGET_PRECISION,
                extremum_limit=s.ML_EXTREMUM_LIMIT,
                extremum_interval=calc_var,
                active_tail=s.ML_ACTIVE_TAIL,
                metric=s.ML_PRECISION_METRIC,
                log_fn=lambda m: log(m, s.NODE_NAME),
                skip_db_writes=s._fill_cache_active,
                model_tag=f"{pair}_{day}_{calc_type}_{calc_var}_{param}",
            )
            return universe
        except Exception as e:
            log(f"   ML _call_model {target_date}: {e}",
                s.NODE_NAME, level="error")
            send_error_trace(e, s.NODE_NAME, "ml_call_model")
            raise

    async def _call_model(pair, day, date_str, calc_type=0, calc_var=0, param="",
                          _skip_refresh: bool = False, _snapshot_revision=None,
                          _snapshot_asof=None, _state=None):
        if not _skip_refresh:
            target_date = _parse_date(date_str)
            if target_date is not None:
                await _refresh_rates(_rates_table(pair, day), s)
        async with _model_read_slot():
            current_revision = (
                _calculate_snapshot_cache_revision(s, asof=_snapshot_asof)
                if _snapshot_asof is not None and s.DATASET_SNAPSHOT_IDENTITY == 'causal_prefix'
                else s.snapshot_cache_revision
            )
            if _snapshot_revision is not None and _snapshot_revision != current_revision:
                raise _SnapshotChanged("Dataset changed before prediction acquired its read lease")
            return await _explanations.capture_call(
                [pair, day, str(date_str), calc_type, calc_var, str(param)], current_revision,
                lambda: _call_model_impl(pair, day, date_str, calc_type=calc_type,
                    calc_var=calc_var, param=param, _skip_refresh=True, _state=_state),
                rates_table=_rates_table(pair, day),
            )

    from brain_explanations.runtime import Runtime as ExplanationRuntime
    _explanations = ExplanationRuntime(s, _c, _model_state_gate)
    _explanations.install_capture(model_module)
    if _explanations.config.enabled:
        s.reverse_store.evidence_observer = _explanations.training

    # ── Autonomous dataset delta / reconciliation ────────────────────────────

    def _standard_events_snapshot(changes: dict):
        """Update event cache only for changed event types; no full event scan."""
        previous = s._standard_events_by_type
        if previous is None:
            return None
        pk = s.dynamic_poller.contract.primary_key
        row_key = getattr(s.dynamic_poller, "identity", lambda row: row.get(pk))
        updated = dict(previous)
        dirty = set()
        for ident, row in changes.items():
            old = s._dynamic_rows_by_pk.get(ident)
            for candidate in (old, row):
                if candidate is not None:
                    parsed = _std_get_event(candidate)
                    if parsed is not None:
                        dirty.add(str(parsed[2]).strip().lower())
        for kind in dirty:
            group = [entry for entry in previous.get(kind, ())
                     if row_key(entry[2]) not in changes]
            for row in changes.values():
                if row is None:
                    continue
                parsed = _std_get_event(row)
                if parsed and str(parsed[2]).strip().lower() == kind:
                    group.append((parsed[0], float(parsed[1]), row))
            group.sort(key=lambda item: item[0])
            if group:
                updated[kind] = group
            else:
                updated.pop(kind, None)
        return updated

    custom_snapshot = None

    def _publish_custom_revision(revision, changes):
        if changes:
            if s.reverse_store is not None:
                s.reverse_store.clear_universe_cache()
            s._ml_active_cache.clear()
        s.snapshot_cache_revision = revision
        s.dynamic_cache_stale = False

    async def _refresh_custom_snapshot_once():
        if custom_snapshot is None:
            return
        try:
            await custom_snapshot.refresh()
            s.dynamic_status = {**custom_snapshot.metrics, 'mode': 'active'}
            s.dynamic_last_ok = datetime.now()
            s.dynamic_status['last_success'] = s.dynamic_last_ok.isoformat()
            return dict(s.dynamic_status)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            s.dynamic_status.update(mode='degraded', last_error=str(exc)[:300])
            log(f' CUSTOM_SNAPSHOT failure: {exc}', s.NODE_NAME, level='error', force=True)
            return {'error': str(exc)[:300]}

    def _calculate_snapshot_cache_revision(state, *, pending=False, asof=None):
        import pickle
        poller = state.dynamic_poller
        if not isinstance(poller, SnapshotDatasetPoller):
            return custom_snapshot.revision if custom_snapshot is not None else None
        # Values/backtest namespaces only; ReverseStore training hashes and weights
        # keep their established identities. Existing result rows are preserved.
        causal = state.DATASET_SNAPSHOT_IDENTITY == 'causal_prefix'
        causal_asof = asof if causal else None
        auxiliary = (state.ctx_index, state.weight_codes, state.url_map, state._label_cache)
        model_cache_version = getattr(model_module, 'MODEL_CACHE_VERSION', None)
        if causal:
            policy = dict(state.FRAMEWORK_OPTIONS['dataset'])
            aux_key = (id(state.ctx_index), id(state.weight_codes), id(state.url_map),
                       id(state._label_cache), str(model_cache_version), tuple(sorted(policy.items())))
            cached_aux = getattr(state, '_causal_aux_revision', None)
            if cached_aux is None or cached_aux[0] != aux_key:
                aux_payload = (policy, auxiliary, str(model_cache_version))
                cached_aux = (aux_key, hashlib.sha256(pickle.dumps(aux_payload, protocol=5)).digest())
                state._causal_aux_revision = cached_aux
        dataset_token = poller.cache_token(pending=pending, asof=causal_asof)
        if causal:
            payload = (dataset_token, cached_aux[1])
        else:
            payload = (dataset_token, *auxiliary)
            if model_cache_version:
                payload = (str(model_cache_version), payload)
        return hashlib.sha256(pickle.dumps(payload, protocol=5)).hexdigest()

    def _refresh_snapshot_cache_revision():
        s.snapshot_cache_revision = _calculate_snapshot_cache_revision(s) or ""

    def _values_params(params, state=None, *, asof=None):
        cache_state = state or s
        revision = (
            _calculate_snapshot_cache_revision(cache_state, asof=asof)
            if asof is not None and cache_state.DATASET_SNAPSHOT_IDENTITY == 'causal_prefix'
            else cache_state.snapshot_cache_revision
        )
        if not revision or cache_state.CACHE_LEGACY_COMPATIBLE:
            return dict(params)
        return {**params, "__dataset_snapshot": revision}

    # EML Init can validate its frozen inputs through the same date-aware identity
    # used by /values. The full operational snapshot revision remains unchanged.
    s.snapshot_revision_for_asof = lambda asof: _calculate_snapshot_cache_revision(s, asof=asof)

    def _values_hash(params, *, asof=None):
        scoped = _values_params(params, asof=asof)
        return _params_hash(scoped)

    async def _init_dynamic_dataset():
        nonlocal custom_snapshot
        if not s.DYNAMIC_SYNC_ENABLED:
            s.dynamic_status = {"mode": "disabled"}
            return
        poller = s.dynamic_poller
        if poller is None:
            factory = getattr(model_module, 'dataset_snapshot_factory', None)
            if callable(factory):
                custom_snapshot = factory(_model_state_gate)
                if not isinstance(custom_snapshot, NamespaceSnapshot):
                    raise TypeError('dataset_snapshot_factory must return NamespaceSnapshot')
                custom_snapshot.on_publish = _publish_custom_revision
                initial = await _refresh_custom_snapshot_once()
                if initial and 'error' in initial:
                    raise RuntimeError('Initial custom snapshot load failed: '+initial['error'])
            else:
                s.dynamic_status = {"mode": "model-managed", "reason": "No Framework dataset SQL"}
            return
        s._dynamic_rows_by_pk = {poller.identity(row): row for row in s.dataset}
        s.dynamic_last_ok = datetime.now()
        s.dynamic_status = {"mode": "active", **poller.metrics}
        if s.model_needs_index and "run_standard_model" in (
            getattr(getattr(s.model_fn, "__code__", None), "co_names", ())
        ):
            s._standard_events_by_type = _dataset_event_index(
                s.dataset, {"full_dataset": s.dataset}, _std_get_event)

    async def _legacy_dynamic_refresh_once(*, reconcile: bool = False):
        poller = s.dynamic_poller
        if poller is None:
            return
        starting_watermark = poller.watermark
        try:
            base_data = s.dataset
            base_map = s._dynamic_rows_by_pk
            changes = await (poller.reconcile(base_map) if reconcile
                             else poller.changes(base_map))
            if changes:
                updated_state = apply_delta_snapshot(
                    base_data, changes, pk=poller.contract.primary_key,
                    key_field=s.dataset_key_field,
                    old_by_key=s.dataset_by_key,
                    old_key_dates=s.dataset_key_dates,
                )
                # Load related values from MySQL before publishing a new version.
                # Derived ctx queries (enriched aggregations) are recalculated
                # only when data changes, not on every periodic poll.
                staged = _copy.copy(s)
                await _load_ctx_index(staged, strict=True)
                await _load_weight_codes(staged, strict=True)
                await _load_url_map(staged, strict=True)
                await _load_label_cache(staged, strict=True)
                next_events = _standard_events_snapshot(changes)
                next_map = dict(base_map)
                for ident, value in changes.items():
                    if value is None:
                        next_map.pop(ident, None)
                    else:
                        next_map[ident] = value
                async with _model_state_gate.write():
                    if s.dataset is not base_data:
                        raise RuntimeError("Concurrent rebuild: delta snapshot changed; retry")
                    for name, value in updated_state.items():
                        setattr(s, name, value)
                    for name in ("ctx_index", "ctx_row_count", "weight_codes",
                                 "weights_row_count", "url_map", "_label_cache"):
                        setattr(s, name, getattr(staged, name))
                    s._dynamic_rows_by_pk = next_map
                    s._standard_events_by_type = next_events
                    s.last_reload = datetime.now()
                    if s.reverse_store is not None:
                        s.reverse_store.clear_universe_cache()
                    # Cached historical values may depend on revised events.
                    # Do not silently serve a known-stale historical cache.
                    cutoff = datetime.now() - timedelta(days=s.CACHE_FRESH_LAG_DAYS)
                    if any((r or base_map.get(k) or {}).get("date", datetime.max) <= cutoff
                           for k, r in changes.items()):
                        s.dynamic_cache_stale = True
                log(f" DYNAMIC_SYNC applied {len(changes)} row delta(s)",
                    s.NODE_NAME, force=True)
            s.dynamic_last_ok = datetime.now()
            s.dynamic_status.update({"mode": "active", "last_delta_rows": len(changes),
                                     "last_success": s.dynamic_last_ok.isoformat(),
                                     "watermark": str(poller.watermark), "last_error": None})
            if reconcile:
                s.dynamic_status["last_reconcile"] = s.dynamic_last_ok.isoformat()
        except asyncio.CancelledError:
            poller.watermark = starting_watermark
            raise
        except Exception as exc:
            poller.watermark = starting_watermark
            s.dynamic_status.update({"mode": "degraded", "last_error": str(exc)[:300]})
            log(f" DYNAMIC_SYNC failure: {exc}", s.NODE_NAME, level="error", force=True)

    _snapshot_check_lock = asyncio.Lock()

    async def _dynamic_refresh_once(*, reconcile=False, force_aux=False, check_dataset=True):
        async with _snapshot_check_lock:
            if s.dynamic_poller is not None and not isinstance(s.dynamic_poller, SnapshotDatasetPoller):
                return await _legacy_dynamic_refresh_once(reconcile=reconcile)
            return await _dynamic_refresh_once_unlocked(
                reconcile=reconcile, force_aux=force_aux, check_dataset=check_dataset)

    async def _dynamic_refresh_once_unlocked(*, reconcile=False, force_aux=False, check_dataset=True):
        poller = s.dynamic_poller
        if poller is None:
            return
        base_data, base_map = s.dataset, s._dynamic_rows_by_pk
        started = _time.monotonic()
        try:
            changes = await poller.changes(base_map) if check_dataset else {}
            staged = _copy.copy(s)
            names = ('ctx_index', 'ctx_row_count', 'weight_codes',
                     'weights_row_count', 'url_map', '_label_cache')
            if changes or force_aux:
                await _load_ctx_index(staged, strict=True)
                await _load_weight_codes(staged, strict=True)
                await _load_url_map(staged, strict=True)
                await _load_label_cache(staged, strict=True)
            aux_changed = any(getattr(staged, name) != getattr(s, name) for name in names)
            if changes or aux_changed:
                updated = apply_delta_snapshot(
                    base_data, changes, pk=poller.contract.primary_key,
                    key_field=s.dataset_key_field, old_by_key=s.dataset_by_key,
                    old_key_dates=s.dataset_key_dates, key_fn=poller.identity,
                ) if changes else {}
                next_events = _standard_events_snapshot(changes) if changes else s._standard_events_by_type
                next_map = dict(base_map) if changes else base_map
                for ident, row in changes.items():
                    if row is None:
                        next_map.pop(ident, None)
                    else:
                        next_map[ident] = row
                # All fallible staging precedes publication, including cache hashing.
                revision = _calculate_snapshot_cache_revision(staged, pending=check_dataset)
                publication_wait = _time.monotonic()
                async with _model_state_gate.write():
                    if s.dataset is not base_data or s.dynamic_poller is not poller:
                        raise RuntimeError('Concurrent dataset replacement; retry')
                    if s.reverse_store is not None:
                        s.reverse_store.clear_universe_cache()
                    for name, value in updated.items():
                        setattr(s, name, value)
                    for name in names:
                        setattr(s, name, getattr(staged, name))
                    s._dynamic_rows_by_pk = next_map
                    s._standard_events_by_type = next_events
                    s.snapshot_cache_revision = revision
                    s.dynamic_cache_stale = False
                    s.last_reload = datetime.now()
                    s._ml_active_cache.clear()
                    if check_dataset:
                        poller.commit()
                    s.dynamic_status.update(last_applied_at=datetime.now().isoformat(),
                        last_publish_wait_seconds=round(_time.monotonic()-publication_wait, 4))
                log(f' SNAPSHOT_SYNC applied {len(changes)} row delta(s); aux={aux_changed}',
                    s.NODE_NAME, force=True)
            elif check_dataset:
                poller.commit()
            s.dynamic_status.update(poller.metrics)
            s.dynamic_status.update(snapshot_revision=s.snapshot_cache_revision,
                last_sync_seconds=round(_time.monotonic()-started, 4),
                hourly_dataset_ram_reload=False)
            if check_dataset:
                s.dynamic_last_ok = datetime.now()
                s.dynamic_status.update(mode='active', last_delta_rows=len(changes),
                    last_success=s.dynamic_last_ok.isoformat(), last_error=None)
            if changes or force_aux:
                s.dynamic_status.update(aux_last_success=datetime.now().isoformat(), aux_last_error=None)
            return {'changed_rows': len(changes), 'aux_changed': aux_changed}
        except asyncio.CancelledError:
            poller.discard()
            raise
        except Exception as exc:
            poller.discard()
            error = str(exc)[:300]
            if check_dataset:
                s.dynamic_status.update(mode='degraded', last_error=error)
            else:
                s.dynamic_status['aux_last_error'] = error
            log(f' SNAPSHOT_SYNC failure: {exc}', s.NODE_NAME, level='error', force=True)
            return {'error': error}

    async def _bg_dynamic_dataset():
        if custom_snapshot is not None:
            while True:
                await asyncio.sleep(custom_snapshot.poll_seconds)
                await _refresh_custom_snapshot_once()
        if s.dynamic_poller is None:
            return
        while True:
            await asyncio.sleep(s.dynamic_poller.poll_seconds)
            await _dynamic_refresh_once()

    async def _bg_dynamic_aux():
        # Serialize auxiliary publication with the dataset path without another
        # expensive scan of the main source.
        while True:
            await asyncio.sleep(s.DYNAMIC_AUX_SECONDS)
            await _dynamic_refresh_once(force_aux=True, check_dataset=False)


    async def _bg_dynamic_rates():
        while True:
            try:
                await _refresh_simple_rates(s)
                for table in _RATES_TABLES:
                    await _refresh_rates(table, s)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log(f" DYNAMIC_RATES background failure: {exc}", s.NODE_NAME, level="error")
            await asyncio.sleep(max(10.0, s.DYNAMIC_POLL_SECONDS))

    def _check_dynamic_freshness(target_date: datetime):
        if s.dynamic_poller is None and custom_snapshot is None:
            return
        if custom_snapshot is not None and not custom_snapshot.metrics.get("checks"):
            raise RuntimeError("CUSTOM_DATASET_NOT_READY")
        # The historic/backtest paths are allowed to use frozen snapshots.
        # Live/near-live calculations must not silently use an outdated dataset.
        if abs((datetime.now() - target_date).total_seconds()) > 7200:
            return
        age = ((datetime.now() - s.dynamic_last_ok).total_seconds()
               if s.dynamic_last_ok is not None else float("inf"))
        max_age = max(s.DYNAMIC_MAX_STALE_SECONDS, getattr(s.dynamic_poller or custom_snapshot, "poll_seconds", 0) * 3)
        if age > max_age:
            raise RuntimeError(f"DYNAMIC_DATASET_STALE: last successful poll {age:.0f}s ago")

    # ── _preload ──────────────────────────────────────────────────────────────

    async def _preload():
        if s.cache_writer is None:
            await _detect_cache_role(s)
        s.service_url = f"http://localhost:{s.PORT}"
        s._cache_table = (
            f"vlad_values_cache_svc{s.PORT}"
            if s.CACHE_LEGACY_COMPATIBLE
            else f"vlad_values_cache_svc{s.PORT}_fw216rc1"
        )
        if s.init_cache_client:
            # Metadata for the public contracts is not a historical Init dataset.
            # Ordinary requests read/proxy B1; no local cache is prepared here.
            await _load_weight_codes(s)
            await _load_ctx_index(s)
            await _load_url_map(s)
            log(" Init cache client ready; history and model preparation belong to B1",
                s.NODE_NAME, force=True)
            return
        log(" FULL DATA RELOAD", s.NODE_NAME, force=True)
        s.np_built = False
        s.weight_codes.clear()
        s.ctx_index.clear()
        s.dataset.clear()
        s.url_map.clear()
        s._dataset_ts_arr = None
        if s.reverse_store:
            s.reverse_store.clear_universe_cache()

        await _load_simple_rates(s)
        await _load_rates(s)
        s._dataset_bootstrap_db_time = None
        if s.DYNAMIC_SYNC_ENABLED and (s.DATASET_TABLE or s.ENRICHED_TABLE):
            try:
                s._dataset_bootstrap_db_time = await DatasetPoller(
                    _engine_for(s.DATASET_ENGINE, s),
                    # Placeholder contract is used only for NOW(6), before discovery.
                    TableContract(
                        s.DATASET_TABLE or s.ENRICHED_TABLE, "id", s.DYNAMIC_UPDATED_COLUMN
                    ),
            ).server_time()
            except Exception as exc:
                log(f" dynamic bootstrap time unavailable: {exc}", s.NODE_NAME,
                    level="warning")
        await _load_dataset(s)
        await _init_dynamic_dataset()
        await _load_weight_codes(s)
        await _load_ctx_index(s)
        await _load_url_map(s)
        await _load_label_cache(s)
        _refresh_snapshot_cache_revision()

        if s.cache_writer:
            # Only the cache owner creates shared tables. Child workers are read/write
            # clients and may not have DDL rights on the central MySQL instance.
            try:
                await ensure_cache_table(s.engine_cache, s.cache_table)
            except Exception as e:
                log(f"   central cache table: {e}", s.NODE_NAME, level="error")
        if not s.cache_writer:
            log(
                f" central cache client: SUPER_* / {s.cache_table}; compute_role={s.compute_role}",
                s.NODE_NAME, force=True,
            )

        if s.USE_ML_VALUES:
            try:
                await s.reverse_store.ensure_tables()
                s._ml_active_cache.clear()
                _warm_workers = await rl.warmup_train_executor()
                if _warm_workers:
                    log(f"   RL process workers ready: {_warm_workers}", s.NODE_NAME)
            except Exception as e:
                log(f"   reverse tables: {e}", s.NODE_NAME, level="error")

        try:
            async with s.engine_vlad.begin() as conn:
                await conn.execute(text(_DDL_BT_RESULTS))
                await conn.execute(text(_DDL_BT_SUMMARY))
        except Exception as e:
            log(f"   bt tables: {e}", s.NODE_NAME, level="error")

        s.last_reload = datetime.now()
        log(f" RELOAD DONE: rates={len(s.simple_rates)} "
            f"global_rates={sum(len(v) for v in s.global_rates.values())} "
            f"dataset={len(s.dataset)} weights={len(s.weight_codes)} "
            f"url_map={len(s.url_map)}",
            s.NODE_NAME, force=True)

    # ── _do_rebuild [C] ───────────────────────────────────────────────────────

    _rebuild_lock = asyncio.Lock()

    def _rebuild_supported() -> bool:
        # Proxy-only nodes consume the upstream result and own no local dataset.
        if s.compute_worker is False:
            return False
        # Keep hourly capability identical to the established /rebuild_index
        # contract; enrich_fn alone is not the complete contract.
        return bool(
            s.index_builder_fn is not None
            or s.weight_builder_fn is not None
            or s.enrich_fn is not None
            or s.ENRICHED_TABLE
        )

    async def _do_rebuild_locked() -> dict:
        stats = {}

        # Шаг 0: enrich_dataset() — трансформация raw → enriched
        # Вызывается если model.py содержит функцию enrich_dataset()
        if s.enrich_fn is not None:
            try:
                r = await s.enrich_fn(s.engine_vlad, s.engine_brain)
                stats["enrich"] = r or {}
                log(f"   enrich_dataset: {r}", s.NODE_NAME, force=True)
            except Exception as e:
                log(f"   enrich_dataset: {e}", s.NODE_NAME, level="error")
                send_error_trace(e, s.NODE_NAME, "enrich_dataset")
                return {"error": str(e)}

        # Шаг 1: dataset_indexer — строит _mask и _indexes таблицы
        # Вызывается если заданы ENRICHED_TABLE + DATASET_INDEX_FIELDS
        if s.ENRICHED_TABLE and s.DATASET_INDEX_FIELDS:
            try:
                from dataset_indexer import build_indexes, parse_indexes
                await build_indexes(
                    s.engine_vlad, s.ENRICHED_TABLE, s.DATASET_INDEX_FIELDS
                )
                indexes_ok = await parse_indexes(
                    s.engine_vlad, s.ENRICHED_TABLE, s.DATASET_DATE_FIELD
                )
                if not indexes_ok:
                    raise RuntimeError(
                        f"parse_indexes did not complete for {s.ENRICHED_TABLE}"
                    )
                stats["dataset_indexer"] = {
                    "mask_table":    f"{s.ENRICHED_TABLE}_mask",
                    "indexes_table": f"{s.ENRICHED_TABLE}_indexes",
                }
                stats["auto_weights"] = await _auto_build_weights()
                if isinstance(stats["auto_weights"], dict) and stats["auto_weights"].get("error"):
                    raise RuntimeError(stats["auto_weights"]["error"])
                log(f"   dataset_indexer: {s.ENRICHED_TABLE}", s.NODE_NAME, force=True)
            except Exception as e:
                log(f"   dataset_indexer: {e}", s.NODE_NAME, level="error")
                send_error_trace(e, s.NODE_NAME, "dataset_indexer")
                return {"error": str(e)}

        # Шаг 2: кастомные context_idx.py + weights.py (старый способ)
        # Запускается если рядом с model.py лежат эти файлы
        _RETRIES = 3

        async def _attempt(fn, *args):
            for attempt in range(_RETRIES):
                try:
                    return await fn(*args)
                except Exception as exc:
                    if attempt < _RETRIES - 1 and (
                        "Packet sequence" in str(exc)
                        or "InternalError" in type(exc).__name__
                    ):
                        try:
                            await s.engine_vlad.dispose()
                        except Exception:
                            pass
                        await asyncio.sleep(1.5 * (attempt + 1))
                    else:
                        raise

        if s.index_builder_fn is not None:
            try:
                r = await _attempt(s.index_builder_fn, s.engine_vlad, s.engine_brain)
                stats["index"] = r or {}
                log(f"   build_index: {r}", s.NODE_NAME, force=True)
            except Exception as e:
                log(f"   build_index: {e}", s.NODE_NAME, level="error")
                send_error_trace(e, s.NODE_NAME, "build_index")
                return {"error": str(e)}

        if s.weight_builder_fn is not None:
            try:
                r = await _attempt(s.weight_builder_fn, s.engine_vlad)
                stats["weights"] = r or {}
                log(f"   build_weights: {r}", s.NODE_NAME, force=True)
            except Exception as e:
                log(f"   build_weights: {e}", s.NODE_NAME, level="error")
                send_error_trace(e, s.NODE_NAME, "build_weights")
                return {"error": str(e)}

        # NEWS_79_80_FIX: refresh enriched dataset after rebuild.
        # _preload() runs before enrich_dataset() on first service start, so the
        # in-memory dataset can still be empty/stale even though enrichment has
        # just materialized rows in MySQL. Reload only when enrichment actually
        # changed the shared dataset; noop/locked means the current snapshot is
        # already suitable (or another service owns the refresh).
        _enrich_result = stats.get("enrich")
        _enrich_mode = (
            str(_enrich_result.get("mode") or "").lower()
            if isinstance(_enrich_result, dict) else ""
        )
        if custom_snapshot is not None:
            stats['snapshot_sync'] = await _refresh_custom_snapshot_once()
            s.last_rebuild = datetime.now()
            return stats
        if isinstance(s.dynamic_poller, SnapshotDatasetPoller):
            sync = await _dynamic_refresh_once_unlocked(force_aux=True)
            stats["snapshot_sync"] = sync
            if sync and "error" in sync:
                return {"error": sync["error"], **stats}
            s.last_rebuild = datetime.now()
            return stats
        staged = _copy.copy(s)
        if s.enrich_fn is not None and _enrich_mode not in ("noop", "locked") and not isinstance(s.dynamic_poller, SnapshotDatasetPoller):
            await _load_dataset(staged, strict=True)
            stats["dataset_reload"] = {"rows": len(staged.dataset), "mode": _enrich_mode or "changed"}
            log(
                f"   dataset reload after enrich: {len(staged.dataset)} rows",
                s.NODE_NAME, force=True,
            )

        await _load_weight_codes(staged, strict=True)
        await _load_ctx_index(staged, strict=True)
        await _load_label_cache(staged, strict=True)
        await _load_url_map(staged, strict=True)
        rebuilt_at = datetime.now()
        staged.last_rebuild = rebuilt_at
        # Build while readers continue using the old good snapshot. Publish only
        # after every staged loader has succeeded.
        async with _model_state_gate.write():
            for name in (
                "dataset", "dataset_dates", "dataset_by_key", "dataset_key_dates",
                "_dataset_ts_arr", "weight_codes", "weights_row_count",
                "ctx_index", "ctx_row_count", "_label_cache", "url_map",
                "last_rebuild",
            ):
                if hasattr(staged, name):
                    setattr(s, name, getattr(staged, name))
        if s.dynamic_poller is not None:
            try:
                async with _model_state_gate.write():
                    pk = s.dynamic_poller.contract.primary_key
                    row_key = getattr(s.dynamic_poller, "identity", lambda row: row[pk])
                    s._dynamic_rows_by_pk = {row_key(r): r for r in s.dataset}
                    s._standard_events_by_type = (
                        _dataset_event_index(s.dataset, {"full_dataset": s.dataset}, _std_get_event)
                        if s.model_needs_index and "run_standard_model" in (
                            getattr(getattr(s.model_fn, "__code__", None), "co_names", ()))
                        else None
                    )
                # Poll's overlap window covers concurrent writes. Reconciliation
                # additionally catches prior changes/deletions after a rebuild.
            except Exception as exc:
                s.dynamic_status["mode"] = "degraded"
                s.dynamic_status["last_error"] = f"post_rebuild: {exc}"
        if isinstance(s.dynamic_poller, SnapshotDatasetPoller):
            await _dynamic_refresh_once()
            _refresh_snapshot_cache_revision()
        log(
            f" rebuild done: weights={len(s.weight_codes)} ctx={len(s.ctx_index)}",
            s.NODE_NAME, force=True,
        )
        return {
            **stats,
            "ctx_total":     len(s.ctx_index),
            "weights_total": len(s.weight_codes),
            "rebuilt_at":    s.last_rebuild.isoformat(),
        }

    async def _do_rebuild() -> dict:
        async with _rebuild_lock:
            async with _snapshot_check_lock:
                if not s.ENRICHED_TABLE or s.compute_worker is False:
                    return await _do_rebuild_locked()

                # M81/M85 can share the same enriched, mask, indexes and weights
                # tables on one node-local MySQL instance. Serialize the whole
                # target pipeline (including enrichment and index publication),
                # not just the final INSERT IGNORE, on that database session.
                lock_digest = hashlib.sha256(
                    str(s.ENRICHED_TABLE).encode("utf-8")
                ).hexdigest()[:40]
                lock_name = f"brain:dataset-pipeline:{lock_digest}"
                return await _run_serialized_dataset_pipeline(
                    s.engine_vlad, lock_name, _do_rebuild_locked,
                    str(s.ENRICHED_TABLE),
                )

    async def _auto_build_weights() -> dict:
        """
        Авто-генерация весов из _indexes-таблицы.
        Вызывается только для новых сервисов (ENRICHED_TABLE задан).
        Формат {idx_id}_{mode}_{shift} — совместим с run_standard_model.
        Использует INSERT IGNORE чтобы не менять id при повторных запусках
        и не инвалидировать кеш.
        """
        if not s.ENRICHED_TABLE or not s.WEIGHTS_TABLE:
            return {"skipped": True}

        et        = s.ENRICHED_TABLE
        idx_table = f"{et}_indexes"

        try:
            async with s.engine_vlad.connect() as conn:
                res = await conn.execute(text(f"""
                    SELECT idx.id, COALESCE(agg.cnt, 0) AS occ
                    FROM `{idx_table}` idx
                    LEFT JOIN (
                        SELECT event_type, COUNT(*) AS cnt
                        FROM   `{et}` GROUP BY event_type
                    ) agg ON agg.event_type = idx.event_type
                    WHERE idx.mask_id = 1
                    ORDER BY idx.id
                """))
                ctx_rows = res.fetchall()
        except Exception as e:
            return {"error": str(e)}

        rows = [
            {
                "wc":     f"{ctx_id}_{mode}_{shift}",
                "ctx_id": int(ctx_id),
                "mode":   int(mode),
                "shift":  int(shift),
            }
            for ctx_id, occ in ctx_rows
            for mode in (0, 1)
            for shift in range(0, (s.SHIFT_WINDOW if (occ or 0) >= 2 else 0) + 1)
        ]
        async with s.engine_vlad.begin() as conn:
            await conn.execute(text(f"""
                CREATE TABLE IF NOT EXISTS `{s.WEIGHTS_TABLE}` (
                    id          INT         NOT NULL AUTO_INCREMENT,
                    weight_code VARCHAR(40) NOT NULL,
                    ctx_id      INT         NOT NULL,
                    mode        TINYINT     NOT NULL,
                    shift       SMALLINT    NOT NULL DEFAULT 0,
                    PRIMARY KEY (id),
                    UNIQUE KEY  uk_wc (weight_code),
                    INDEX       idx_ctx_id (ctx_id)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            """))
            # INSERT IGNORE — не меняет существующие id, не инвалидирует кеш
            for i in range(0, len(rows), 500):
                await conn.execute(text(f"""
                    INSERT IGNORE INTO `{s.WEIGHTS_TABLE}`
                        (weight_code, ctx_id, mode, shift)
                    VALUES (:wc, :ctx_id, :mode, :shift)
                """), rows[i: i + 500])

        return {"contexts": len(ctx_rows), "weights": len(rows)}

    # ── _bg_reload + framework-default hourly rebuild ────────────────────────

    _hourly_identity = f"{s.NODE_NAME}:{int(s.SERVICE_ID)}:{int(s.PORT)}"
    _hourly_target_minute = _hourly_rebuild_target_minute(
        _hourly_identity, (s.HOURLY_REBUILD_MINUTE if s.HOURLY_REBUILD_MINUTE is not None
                           else (40 if s.DYNAMIC_SYNC_ENABLED else None))
    )
    _hourly_marker = _hourly_rebuild_marker_path(_hourly_identity)
    _hourly_lock_path = _hourly_rebuild_lock_path(_hourly_identity)
    _hourly_seen_slot = None
    _hourly_seen_unsupported_slot = None

    def _hourly_source_watermark(stats: dict):
        def _find(value):
            if isinstance(value, dict):
                for key in ("source_watermark", "source_max_ts", "watermark"):
                    if value.get(key) is not None:
                        return value[key]
                for child in value.values():
                    found = _find(child)
                    if found is not None:
                        return found
            elif isinstance(value, (list, tuple)):
                for child in value:
                    found = _find(child)
                    if found is not None:
                        return found
            return None
        return _find(stats)

    def _hourly_read_marker():
        try:
            with open(_hourly_marker, "r", encoding="utf-8") as fh:
                marker = _json.load(fh)
            if not isinstance(marker, dict):
                raise ValueError("marker root is not an object")
            return marker
        except FileNotFoundError:
            return None

    def _hourly_write_marker(marker: dict):
        tmp = f"{_hourly_marker}.{os.getpid()}.{_time.time_ns()}.tmp"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                _json.dump(marker, fh, sort_keys=True, separators=(",", ":"))
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, _hourly_marker)
        finally:
            try:
                if os.path.exists(tmp):
                    os.unlink(tmp)
            except OSError:
                pass

    async def _run_hourly_rebuild(slot: str, scheduled_at: datetime):
        nonlocal _hourly_seen_slot, _hourly_seen_unsupported_slot
        if not _rebuild_supported():
            if _hourly_seen_unsupported_slot != slot:
                log(
                    f"FRAMEWORK_HOURLY_REBUILD_SKIP service={s.SERVICE_ID} "
                    f"slot={slot} reason=UNSUPPORTED",
                    s.NODE_NAME, force=True,
                )
                _hourly_seen_unsupported_slot = slot
            return
        if _hourly_seen_slot == slot:
            return

        try:
            import fcntl as _fcntl
        except ImportError as exc:
            log(
                f"FRAMEWORK_HOURLY_REBUILD_FAIL service={s.SERVICE_ID} "
                f"slot={slot} reason=FLOCK_UNAVAILABLE",
                s.NODE_NAME, level="error", force=True,
            )
            _hourly_seen_slot = slot
            return

        lock_fd = os.open(_hourly_lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            try:
                _fcntl.flock(lock_fd, _fcntl.LOCK_EX | _fcntl.LOCK_NB)
            except BlockingIOError:
                log(
                    f"FRAMEWORK_HOURLY_REBUILD_SKIP service={s.SERVICE_ID} "
                    f"slot={slot} reason=ACTIVE",
                    s.NODE_NAME,
                )
                return

            try:
                marker = _hourly_read_marker()
            except Exception as exc:
                log(
                    f"FRAMEWORK_HOURLY_REBUILD_FAIL service={s.SERVICE_ID} "
                    f"slot={slot} reason=INVALID_SLOT_STATE error={exc}",
                    s.NODE_NAME, level="error", force=True,
                )
                _hourly_seen_slot = slot
                return

            attempt, skip_reason = _hourly_rebuild_retry_decision(
                marker, slot, datetime.now(), max_attempts=2
            )
            if skip_reason:
                if skip_reason != "RETRY_WAIT":
                    log(
                        f"FRAMEWORK_HOURLY_REBUILD_SKIP service={s.SERVICE_ID} "
                        f"slot={slot} reason={skip_reason}",
                        s.NODE_NAME,
                    )
                if skip_reason != "RETRY_WAIT":
                    _hourly_seen_slot = slot
                return

            started_at = datetime.now()
            marker = {
                "slot": slot,
                "status": "STARTED",
                "attempts": attempt,
                "pid": os.getpid(),
                "started_at": started_at.isoformat(),
                "scheduled_at": scheduled_at.isoformat(),
            }
            _hourly_write_marker(marker)
            log(
                f"FRAMEWORK_HOURLY_REBUILD_START service={s.SERVICE_ID} "
                f"slot={slot} attempt={attempt}",
                s.NODE_NAME, force=True,
            )
            try:
                stats = await _do_rebuild()
                if not isinstance(stats, dict) or stats.get("error"):
                    raise RuntimeError((stats or {}).get("error") or "invalid rebuild result")
            except Exception as exc:
                failed_at = datetime.now()
                can_retry = attempt < 2
                try:
                    _hourly_write_marker({
                        **marker,
                        "status": "FAIL",
                        "failed_at": failed_at.isoformat(),
                        "retry_after": (failed_at + timedelta(seconds=60)).isoformat()
                            if can_retry else None,
                        "error": str(exc)[:1000],
                    })
                except Exception as state_exc:
                    can_retry = False
                    log(
                        f"FRAMEWORK_HOURLY_REBUILD_FAIL service={s.SERVICE_ID} "
                        f"slot={slot} reason=SLOT_STATE_WRITE error={state_exc}",
                        s.NODE_NAME, level="error", force=True,
                    )
                log(
                    f"FRAMEWORK_HOURLY_REBUILD_FAIL service={s.SERVICE_ID} "
                    f"slot={slot} attempt={attempt} retry={int(can_retry)} reason={exc}",
                    s.NODE_NAME, level="error", force=True,
                )
                send_error_trace(exc, s.NODE_NAME, "hourly_rebuild")
                if not can_retry:
                    _hourly_seen_slot = slot
                return

            watermark = _hourly_source_watermark(stats)
            completed_at = datetime.now()
            try:
                _hourly_write_marker({
                    **marker,
                    "status": "PASS",
                    "completed_at": completed_at.isoformat(),
                    "duration_ms": int((completed_at - started_at).total_seconds() * 1000),
                    "source_watermark": str(watermark) if watermark is not None else None,
                })
            except Exception as state_exc:
                # STARTED remains durable; do not retry an operation that already
                # returned success because its completion marker could not persist.
                _hourly_seen_slot = slot
                log(
                    f"FRAMEWORK_HOURLY_REBUILD_FAIL service={s.SERVICE_ID} "
                    f"slot={slot} reason=PASS_STATE_WRITE error={state_exc}",
                    s.NODE_NAME, level="error", force=True,
                )
                return
            log(
                f"FRAMEWORK_HOURLY_REBUILD_PASS service={s.SERVICE_ID} "
                f"slot={slot} duration_ms={int((completed_at-started_at).total_seconds()*1000)} "
                f"source_watermark={watermark if watermark is not None else 'unavailable'}",
                s.NODE_NAME, force=True,
            )
            _hourly_seen_slot = slot
        finally:
            try:
                _fcntl.flock(lock_fd, _fcntl.LOCK_UN)
            finally:
                os.close(lock_fd)

    async def _bg_reload():
        last_reload_mono = _time.monotonic()
        reload_every = max(1, int(s.RELOAD_INTERVAL or 3600))
        while True:
            hourly_needed = s.HOURLY_REBUILD_ENABLED
            try:
                now = datetime.now()
                requires_builders = bool(
                    s.index_builder_fn or s.weight_builder_fn or s.enrich_fn or
                    (s.ENRICHED_TABLE and s.DATASET_INDEX_FIELDS)
                )
                hourly_needed = (s.HOURLY_REBUILD_ENABLED and
                                 (s.dynamic_poller is None or requires_builders))
                if hourly_needed:
                    slot, slot_target = _hourly_rebuild_slot(now, _hourly_target_minute)
                    if now.strftime("%Y-%m-%dT%H") == slot and now >= slot_target:
                        await _run_hourly_rebuild(slot, slot_target)

                if _time.monotonic() - last_reload_mono >= reload_every:
                    await _refresh_simple_rates(s)
                    for table in _RATES_TABLES:
                        await _refresh_rates(table, s)
                    s.last_reload = datetime.now()
                    last_reload_mono = _time.monotonic()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log(f" bg_reload: {e}", s.NODE_NAME, level="error", force=True)
                send_error_trace(e, s.NODE_NAME, "bg_reload")

            now = datetime.now()
            until_reload = max(0.5, reload_every - (_time.monotonic() - last_reload_mono))
            if hourly_needed:
                next_target = now.replace(minute=_hourly_target_minute, second=0, microsecond=0)
                if next_target <= now:
                    next_target += timedelta(hours=1)
                until_rebuild = max(0.5, (next_target - now).total_seconds())
                await asyncio.sleep(min(60.0, until_rebuild, until_reload))
            else:
                await asyncio.sleep(min(60.0, until_reload))

    # ── fill_cache helpers ────────────────────────────────────────────────────

    async def _cached_dates(pair, day, p_hash) -> set:
        try:
            async with s.engine_cache.connect() as conn:
                res = await conn.execute(text(f"""
                    SELECT date_val FROM `{s.cache_table}`
                    WHERE service_url=:url AND pair=:pair
                      AND day_flag=:day AND params_hash=:ph
                """), {"url": s.service_url, "pair": pair, "day": day, "ph": p_hash})
                return {row[0] for row in res.fetchall()}
        except Exception:
            return set()

    def _ordered_fill_control(s_state):
        """Return (ordered, reset_fn) for models with chronological global state.

        Such models must not be evaluated by several slot/chunk workers: the output
        depends on the exact ascending date order.  Detection is automatic and does
        not require an .env/config flag.  A model may expose
        ``reset_fill_cache_state(pair, day_flag, type, var)`` to clear only its
        fill-cache namespace before replaying the complete timeline.
        """
        fn_globals = getattr(s_state.model_fn, "__globals__", {}) or {}
        last_signal_state = fn_globals.get("_LAST_SIGNAL_TS")
        ordered = isinstance(last_signal_state, dict)
        reset_fn = fn_globals.get("reset_fill_cache_state")
        return ordered, reset_fn if callable(reset_fn) else None

    # ── _sync_compute для поточной обработки ─────────────────────────────────
    def _sync_compute(candle, calc_type, calc_var, calc_param, all_rows, all_dates, np_rates_pd, s_state, rates_tbl=""):
        td = candle["date"]

        # Обычный fill_cache обязан соблюдать те же capability-флаги, что /values.
        # Раньше здесь безусловно копировался весь исторический prefix rates[:idx]
        # и заново создавался срез dataset для КАЖДОЙ свечи, даже когда модель
        # прямо объявила, что умеет фильтровать данные сама или не использует
        # историю котировок. На длинной H1-истории это давало O(N^2) копирования.
        if s_state.model_uses_rate_history:
            idx = bisect.bisect_right(all_dates, td)
            rates_f = _list_view(all_rows, 0, idx)
        else:
            is_daily = bool(str(rates_tbl or s_state.RATES_TABLE or "").endswith("_day"))
            marker_dt = td.replace(hour=0, minute=0, second=0, microsecond=0) if is_daily else td
            rates_f = [{"date": marker_dt}]

        ds_f = (s_state.dataset if s_state.model_can_filter_dataset_by_date
                else _filter_dataset_lte(td, s_state))

        dataset_index_dict = None
        if s_state.model_needs_index:
            dataset_index_dict = {
                "dates": s_state.dataset_dates,
                "by_key": s_state.dataset_by_key,
                "native_snapshot_token": s_state.dataset_by_key,
                "key_dates": s_state.dataset_key_dates,
                "key_field": s_state.dataset_key_field,
                "np_rates": np_rates_pd,
                "ctx_index": s_state.ctx_index,
                "url_map": s_state.url_map,
                "dataset_timestamps": getattr(s_state, "_dataset_ts_arr", None),
                "filter_dataset_by_date": bool(s_state.FILTER_DATASET_BY_DATE),
                "dataset_cutoff_ts": float(td.timestamp()),
                "is_daily": bool(str(rates_tbl or s_state.RATES_TABLE or "").endswith("_day")),
                "rates_table": rates_tbl or s_state.RATES_TABLE,
                "execution_scope": "fill_cache",
            }
            # Safe internal accelerator for run_standard_model(); no model flag required.
            dataset_index_dict["full_dataset"] = s_state.dataset
            dataset_index_dict["_standard_events_by_type"] = s_state._standard_events_by_type

        try:
            res = s_state.model_fn(
                rates=rates_f, dataset=ds_f, date=td,
                type=calc_type, var=calc_var, param=calc_param,
                dataset_index=dataset_index_dict,
            )
            res, _ = _extract_detail(res)
            return res or {}
        except Exception as _e:
            import traceback as _tb
            log(f"   fill {td} t={calc_type} v={calc_var}: {_e}\n{_tb.format_exc()}",
                s_state.NODE_NAME, level="error", force=True)
            return None

    def _sync_compute_chunk(candles_chunk, calc_type, calc_var, calc_param,
                            all_rows, all_dates, np_rates_pd, s_state, rates_tbl=""):
        """Один executor-job обрабатывает пачку свечей вместо job на каждую свечу."""
        return [
            _sync_compute(
                candle=c,
                calc_type=calc_type,
                calc_var=calc_var,
                calc_param=calc_param,
                all_rows=all_rows,
                all_dates=all_dates,
                np_rates_pd=np_rates_pd,
                s_state=s_state,
                rates_tbl=rates_tbl,
            )
            for c in candles_chunk
        ]

    def _standard_fast_apply_var(s_state):
        """Detect the exact simple run_standard_model wrapper automatically."""
        if s_state.USE_ML_VALUES or s_state.batch_model_fn is not None:
            return None
        fn = s_state.model_fn
        code = getattr(fn, "__code__", None)
        if code is None or "run_standard_model" not in set(code.co_names):
            return None
        apply_var = getattr(fn, "__globals__", {}).get("_apply_var")
        if not callable(apply_var):
            return None
        # Custom hooks change semantics; leave them on the generic path.
        try:
            import ast as _ast
            import textwrap as _textwrap
            tree = _ast.parse(_textwrap.dedent(inspect.getsource(fn)))
            calls = [
                node for node in _ast.walk(tree)
                if isinstance(node, _ast.Call)
                and ((isinstance(node.func, _ast.Name) and node.func.id == "run_standard_model")
                     or (isinstance(node.func, _ast.Attribute) and node.func.attr == "run_standard_model"))
            ]
            if len(calls) != 1:
                return None
            allowed = {
                "type", "var", "dataset_index", "shift_window", "apply_var_fn"
            }
            keyword_names = {kw.arg for kw in calls[0].keywords if kw.arg is not None}
            if not keyword_names.issubset(allowed):
                return None
        except Exception:
            # Runtime validation below remains the final safety gate.
            pass
        return apply_var

    def _standard_fast_compute_dates(
        candles_chunk,
        type_var_slots,
        all_rows,
        all_dates,
        np_rates_pd,
        rates_tbl,
        apply_var_fn,
        dataset_midnight,
        s_state,
    ):
        """Compute all requested slots; H1 targets are always exact timestamps."""
        dataset_index_dict = {
            "dates": s_state.dataset_dates,
            "by_key": s_state.dataset_by_key,
            "native_snapshot_token": s_state.dataset_by_key,
            "key_dates": s_state.dataset_key_dates,
            "key_field": s_state.dataset_key_field,
            "np_rates": np_rates_pd,
            "ctx_index": s_state.ctx_index,
            "url_map": s_state.url_map,
            "dataset_timestamps": getattr(s_state, "_dataset_ts_arr", None),
            "filter_dataset_by_date": bool(s_state.FILTER_DATASET_BY_DATE),
            "is_daily": bool(str(rates_tbl or s_state.RATES_TABLE or "").endswith("_day")),
            "rates_table": rates_tbl or s_state.RATES_TABLE,
            "full_dataset": s_state.dataset,
            "_standard_events_by_type": s_state._standard_events_by_type,
            "execution_scope": "fill_cache",
        }

        is_hourly_table = not bool(str(rates_tbl or "").endswith("_day"))

        # H1 must always be calculated for the exact target timestamp.
        # Even with a midnight-only dataset, the causal event window, available
        # historical outcomes and previous completed candle can change each hour.
        # Grouping H1 timestamps by (day, legacy_daily, bull/bear) copied a
        # representative result into non-equivalent hours.
        can_group_day = False

        group_for_date: dict[datetime, tuple] = {}
        representatives: dict[tuple, dict] = {}

        dn = np_rates_pd.get("dates_ns") if np_rates_pd is not None else None
        opens = np_rates_pd.get("open") if np_rates_pd is not None else None
        closes = np_rates_pd.get("close") if np_rates_pd is not None else None

        for candle in candles_chunk:
            td = candle["date"]
            cut = bisect.bisect_right(all_dates, td)
            if cut <= 0:
                key = ("empty", td)
            elif can_group_day and dn is not None and opens is not None and closes is not None:
                # The standard model's output within an H1 day depends on:
                #   1) midnight-vs-non-midnight (legacy is_daily semantics),
                #   2) current candle bull/bear (selects max/min extrema),
                # while all enriched events are fixed at midnight.
                np_cut = int(np.searchsorted(dn, int(td.timestamp()), side="left"))
                if np_cut <= 0:
                    key = ("empty", td)
                else:
                    last_dt = all_rows[cut - 1]["date"]
                    legacy_daily = last_dt.hour == 0 and last_dt.minute == 0
                    is_bull = float(closes[np_cut - 1]) > float(opens[np_cut - 1])
                    key = (td.date(), legacy_daily, is_bull)
            else:
                key = ("exact", td)
            group_for_date[td] = key
            representatives.setdefault(key, candle)

        group_results: dict[tuple, dict | None] = {}
        for key, candle in representatives.items():
            td = candle["date"]
            cut = bisect.bisect_right(all_dates, td)
            rates_f = _list_view(all_rows, 0, cut)
            try:
                group_results[key] = _run_standard_model_multi_slots(
                    rates_f,
                    s_state.dataset,
                    td,
                    slots=type_var_slots,
                    dataset_index=dataset_index_dict,
                    shift_window=s_state.SHIFT_WINDOW,
                    apply_var_fn=apply_var_fn,
                )
            except Exception as exc:
                import traceback as _tb
                log(
                    f"   standard fast batch {td}: {exc}\n{_tb.format_exc()}",
                    s_state.NODE_NAME,
                    level="error",
                    force=True,
                )
                group_results[key] = None

        return {
            candle["date"]: group_results.get(group_for_date[candle["date"]])
            for candle in candles_chunk
        }, len(representatives)

    async def _try_fill_standard_fast(
        pair_id,
        day_flag,
        candles,
        type_var_slots,
        cached_by_hash,
        all_rows,
        all_dates,
        np_rates_pd,
        rates_tbl,
        batch_size,
        _state=None,
    ):
        """Automatic fused fill for standard services; returns handled + counters."""
        s = _state if _state is not None else _framework_state
        if s.DATASET_SNAPSHOT_IDENTITY == 'causal_prefix':
            return False, 0, 0, 0
        _values_hash = lambda params: _params_hash(_values_params(params, s))
        if not type_var_slots:
            return False, 0, 0, 0
        _ordered_model, _ = _ordered_fill_control(s)
        if _ordered_model:
            return False, 0, 0, 0
        apply_var_fn = _standard_fast_apply_var(s)
        if apply_var_fn is None or not s.model_needs_index:
            return False, 0, 0, 0

        slot_meta = []
        for calc_type, var in type_var_slots:
            extra = {"type": calc_type, "var": var, "param": ""}
            p_hash = _values_hash(extra)
            slot_meta.append((
                (calc_type, var),
                p_hash,
                _json.dumps(extra, ensure_ascii=False),
                cached_by_hash.get(p_hash, set()),
            ))

        skipped_inc = 0
        pending = []
        for candle in candles:
            dv = candle["date"]
            missing_any = False
            for _slot, _ph, _pj, cached in slot_meta:
                if dv in cached:
                    skipped_inc += 1
                else:
                    missing_any = True
            if missing_any:
                pending.append(candle)

        if not pending:
            return True, 0, skipped_inc, 0

        dataset_midnight = _standard_dataset_is_midnight(s.dataset)

        # Safety gate: compare the fused implementation with the actual model
        # on representative first/middle/last dates before using it for a fill.
        sample_idx = sorted(set((0, len(pending) // 2, len(pending) - 1)))
        sample = [pending[i] for i in sample_idx]
        fast_sample, _ = _standard_fast_compute_dates(
            sample,
            type_var_slots,
            all_rows,
            all_dates,
            np_rates_pd,
            rates_tbl,
            apply_var_fn,
            dataset_midnight,
            s,
        )
        for candle in sample:
            td = candle["date"]
            slot_results = fast_sample.get(td)
            if slot_results is None:
                return False, 0, 0, 0
            for calc_type, var in type_var_slots:
                expected = _sync_compute(
                    candle=candle,
                    calc_type=calc_type,
                    calc_var=var,
                    calc_param="",
                    all_rows=all_rows,
                    all_dates=all_dates,
                    np_rates_pd=np_rates_pd,
                    s_state=s,
                    rates_tbl=rates_tbl,
                )
                actual = slot_results.get((calc_type, var))
                if expected != actual:
                    log(
                        f"  [pair{pair_id}/{'d' if day_flag else 'h'}] "
                        f"standard fast validation mismatch at {td} "
                        f"t={calc_type} v={var}; generic fallback",
                        s.NODE_NAME,
                        level="warning",
                        force=True,
                    )
                    return False, 0, 0, 0

        done_inc = 0
        errors_inc = 0
        groups_total = 0
        eff_batch = max(int(batch_size or 0), 5000)
        cache_table = s.cache_table

        for i in range(0, len(pending), eff_batch):
            if s.fill_cancel.is_set():
                break
            chunk = pending[i:i + eff_batch]
            by_date, groups_count = _standard_fast_compute_dates(
                chunk,
                type_var_slots,
                all_rows,
                all_dates,
                np_rates_pd,
                rates_tbl,
                apply_var_fn,
                dataset_midnight,
                s,
            )
            groups_total += groups_count

            insert_rows = []
            # The same group dictionary is shared by all equivalent H1 dates;
            # serialize each distinct result/slot only once.
            encoded_cache: dict[tuple[int, tuple[int, int]], str] = {}
            for candle in chunk:
                dv = candle["date"]
                slot_results = by_date.get(dv)
                for slot, p_hash, params_json, cached in slot_meta:
                    if dv in cached:
                        continue
                    done_inc += 1
                    result = None if slot_results is None else slot_results.get(slot)
                    if result is None:
                        errors_inc += 1
                        continue
                    enc_key = (id(result), slot)
                    result_json = encoded_cache.get(enc_key)
                    if result_json is None:
                        result_json = _rj_encode(result)
                        encoded_cache[enc_key] = result_json
                    insert_rows.append({
                        "url": s.service_url,
                        "pair": pair_id,
                        "day": day_flag,
                        "dv": dv,
                        "ph": p_hash,
                        "pj": params_json,
                        "rj": result_json,
                    })

            if insert_rows:
                try:
                    async with s.engine_cache.begin() as conn:
                        for j in range(0, len(insert_rows), 5000):
                            await conn.execute(text(f"""
                                INSERT IGNORE INTO `{cache_table}`
                                    (service_url, pair, day_flag, date_val,
                                     params_hash, params_json, result_json)
                                VALUES (:url, :pair, :day, :dv, :ph, :pj, :rj)
                            """), insert_rows[j:j + 5000])
                except Exception as exc:
                    log(
                        f"   standard fast bulk insert: {exc}",
                        s.NODE_NAME,
                        level="warning",
                    )

            log(
                f"  [pair{pair_id}/{'d' if day_flag else 'h'} fast] "
                f"processed={min(i + len(chunk), len(pending))}/{len(pending)} "
                f"groups={groups_total} err={errors_inc}",
                s.NODE_NAME,
                force=True,
            )

        log(
            f"  [pair{pair_id}/{'d' if day_flag else 'h'}] "
            f"standard fused path: {len(pending)} dates -> {groups_total} states, "
            f"slots={len(type_var_slots)}",
            s.NODE_NAME,
            force=True,
        )
        return True, done_inc, skipped_inc, errors_inc

    # ── _prewarm_ml_active_cache ──────────────────────────────────────────────
    #
    # Суть оптимизации:
    #   maybe_retrain() при каждом вызове проходит по историческим экстремумам
    #   и для каждого вызывает _active_codes_at(ext_dt) → model(rates[:idx]).
    #   Это та же O(N²) проблема, что и в основном цикле.
    #
    #   Если batch_model доступен — вычисляем активные коды для ВСЕХ экстремумов
    #   одним вызовом (O(N)) и кладём в _ml_active_cache.
    #   После этого каждый _active_codes_at внутри maybe_retrain = O(1) lookup.

    async def _prewarm_ml_active_cache(
        pair_id: int,
        day_flag: int,
        type_var_slots: list,
        dt_from: datetime | None = None,
        dt_to: datetime | None = None,
        _state=None,
        exact_ext_dates: list[datetime] | None = None,
        request_context: bool = False,
    ) -> int:
        """
        Прогревает _ml_active_cache для всех экстремумов пары/таймфрейма.
        Возвращает количество прогретых записей.

        ИСПРАВЛЕНИЕ: ext_dates вычисляются ВНУТРИ цикла по calc_var, т.к. каждый
        интервал (3/5/7/9) даёт разный набор экстремумов. Предыдущая версия
        вычисляла ext_dates один раз с interval=3 и использовала их для всех
        calc_var — для var=5/7/9 кеш был бесполезен, каждый active_codes_at
        запускал model() (~5ms), 50 вызовов × 5ms = 250ms на каждую свечу.

        ИСПРАВЛЕНИЕ 2 (double free): _get_all_extremums возвращает ВСЕ экстремумы
        за полную историю np_r (до 119k свечей), порождая сотни тысяч записей в
        _ml_active_cache (574k для pair1/h) и вызывая OOM → glibc heap corruption.
        Теперь фильтруем ext_dates по окну fill_cache + 90-дневный lookback-буфер.
        """
        s = _state if _state is not None else _framework_state
        def _update_fill_status(values):
            if not request_context:
                s.fill_status.update(values)
        if s.batch_model_fn is None:
            return 0

        tbl    = _rates_table(pair_id, day_flag)
        np_r   = s.np_rates.get(tbl)
        rows   = s.global_rates.get(tbl, [])
        if not rows or np_r is None:
            return 0

        dataset_index_dict = None
        if s.model_needs_index:
            dataset_index_dict = {
                "dates":              s.dataset_dates,
                "by_key":             s.dataset_by_key,
                "native_snapshot_token": s.dataset_by_key,
                "key_dates":          s.dataset_key_dates,
                "key_field":          s.dataset_key_field,
                "np_rates":           np_r,
                "ctx_index":          s.ctx_index,
                "url_map":            s.url_map,
                "dataset_timestamps": getattr(s, "_dataset_ts_arr", None),
                "filter_dataset_by_date": bool(s.FILTER_DATASET_BY_DATE),
                "is_daily": bool(day_flag),
                "rates_table": tbl,
            }
            dataset_index_dict["full_dataset"] = s.dataset
            dataset_index_dict["_standard_events_by_type"] = s._standard_events_by_type

        # Группируем слоты по calc_var — один batch_model call на интервал
        # (train_mode не влияет на набор дат экстремумов, только на обучение).
        from itertools import groupby as _groupby
        slots_by_var: dict[int, list[int]] = {}
        slots_by_var: dict[tuple[int, str], list[int]] = {}
        for calc_type, calc_var, calc_param in type_var_slots:
            slots_by_var.setdefault((calc_var, calc_param), []).append(calc_type)

        warmed = 0

        for (calc_var, calc_param), calc_types in slots_by_var.items():
            if not request_context and s.fill_cancel.is_set():
                break

            # ── Получаем экстремумы ДЛЯ ДАННОГО ИНТЕРВАЛА через reverse_learning ──
            # np_r["ext_max"] вычислен с interval≈3 (одна свеча слева/справа).
            # Для calc_var=5/7/9 это неверный набор дат.
            # _get_all_extremums кеширует результат: O(1) для повторных вызовов.
            if exact_ext_dates is not None:
                # Direct ML requests supply ReverseStore's already bounded,
                # ordered sequence. Do not broaden it to the fill-cache window.
                ext_dates = list(exact_ext_dates)
            else:
                try:
                    all_ext, _ = rl._get_all_extremums(np_r, interval=calc_var)
                    # FIX: фильтруем по окну fill_cache + 90-дневный lookback-буфер.
                    # collect_extremums_back с limit=50 и interval=9 смотрит назад
                    # не более ~450 свечей ≈ 18 дней ч/б. 90 дней с запасом.
                    if dt_from is not None:
                        _lb_ts  = int((dt_from - timedelta(days=90)).timestamp())
                        _end_ts = int((dt_to or datetime.now()).timestamp()) + 86400
                        ext_dates = [
                            datetime.fromtimestamp(t)
                            for t, _ in all_ext
                            if _lb_ts <= t <= _end_ts
                        ]
                    else:
                        ext_dates = [datetime.fromtimestamp(t) for t, _ in all_ext]
                except Exception:
                    # Fallback: если rl недоступен — используем np_r["ext_max"] (interval≈3)
                    ext_max = np_r.get("ext_max")
                    ext_min = np_r.get("ext_min")
                    ext_dates_raw: list[datetime] = []
                    if ext_max is not None:
                        ext_dates_raw += [rows[i]["date"] for i, v in enumerate(ext_max) if v]
                    if ext_min is not None:
                        ext_dates_raw += [rows[i]["date"] for i, v in enumerate(ext_min) if v]
                    # Fallback тоже фильтруем
                    if dt_from is not None:
                        _lb  = dt_from - timedelta(days=90)
                        _end = dt_to or datetime.now()
                        ext_dates_raw = [d for d in ext_dates_raw if _lb <= d <= _end + timedelta(days=1)]
                    ext_dates = sorted(set(ext_dates_raw))

            if not ext_dates:
                continue

            # ── Для каждого train_mode прогреваем кеш ────────────────────────
            for calc_type in calc_types:
                if not request_context and s.fill_cancel.is_set():
                    break

                missing = [
                    d for d in ext_dates
                    if (pair_id, day_flag, int(d.timestamp()), calc_type, calc_var, calc_param)
                       not in s._ml_active_cache
                ]
                if not missing:
                    continue

                try:
                    # Stream prewarm too.  One call with thousands of extrema
                    # creates the same giant-result-map problem as normal fill.
                    _prewarm_bs = max(100, min(
                        s.FILL_ML_BATCH_SIZE, s.FILL_BATCH_MODEL_SIZE
                    ))
                    _prewarm_total = len(missing)
                    _prewarm_done = 0
                    for _j in range(0, _prewarm_total, _prewarm_bs):
                        if not request_context and s.fill_cancel.is_set():
                            break
                        _missing_chunk = missing[_j:_j + _prewarm_bs]
                        rates_for_prewarm = (
                            rows if s.model_uses_rate_history
                            else [{"date": _missing_chunk[-1]}]
                        )
                        dataset_for_prewarm = (
                            s.dataset if s.model_can_filter_dataset_by_date
                            else _filter_dataset_lte(_missing_chunk[-1], s)
                        )
                        batch_results = await _run_batch_model_offloop(s.batch_model_fn,
                            rates=rates_for_prewarm,
                            dataset=dataset_for_prewarm,
                            dates=_missing_chunk,
                            type=calc_type, var=calc_var, param=calc_param,
                            dataset_index=dataset_index_dict,
                        )
                        for ext_dt, result in batch_results.items():
                            key = (pair_id, day_flag, int(ext_dt.timestamp()),
                                   calc_type, calc_var, calc_param)
                            s._ml_active_cache[key] = list(result.keys())
                            warmed += 1
                        _prewarm_done += len(_missing_chunk)
                        _update_fill_status({
                            "phase": "ml_prewarm",
                            "prewarm_done": _prewarm_done,
                            "prewarm_total": _prewarm_total,
                            "current_pair": pair_id,
                            "current_day": day_flag,
                            "current_type": calc_type,
                            "current_var": calc_var,
                            "current_param": calc_param,
                        })
                        # Safety cap; with per-slot prewarm the entries currently
                        # needed for calculation are newest and survive eviction.
                        if len(s._ml_active_cache) > _ML_ACTIVE_CACHE_MAX:
                            _evict = len(s._ml_active_cache) - _ML_ACTIVE_CACHE_MAX
                            for _k in list(s._ml_active_cache.keys())[:_evict]:
                                del s._ml_active_cache[_k]
                except Exception as _e:
                    log(f"   prewarm pair{pair_id}/{'d' if day_flag else 'h'} "
                        f"t={calc_type} v={calc_var}: {_e}",
                        s.NODE_NAME, level="warning")

        return warmed

    # ── _fill_worker ──────────────────────────────────────────────────────────

    async def _fill_worker(pairs, days, date_from_str, date_to_str, types, params, batch_size, *, planned_tasks=None, init_mode=False):
        s = _copy.copy(_framework_state)
        s._ml_active_cache = dict(_framework_state._ml_active_cache)
        for name in ('rates', 'np_rates', 'global_rates', 'global_rates_dates', 'last_rates_refresh'):
            setattr(s, name, dict(getattr(s, name)))
        causal_prefix = s.DATASET_SNAPSHOT_IDENTITY == 'causal_prefix'
        date_revision_by_date = {}
        if causal_prefix:
            s.dynamic_poller = _copy.copy(_framework_state.dynamic_poller)
            s.dynamic_poller._pending = None
            s.snapshot_revision_for_asof = lambda asof: _calculate_snapshot_cache_revision(s, asof=asof)

        def _values_hash(params, asof=None):
            if causal_prefix and asof is not None:
                revision = date_revision_by_date.get(asof)
                if revision is None:
                    revision = s.snapshot_revision_for_asof(asof)
                return _snapshot_params_hash(
                    params, revision, legacy_compatible=s.CACHE_LEGACY_COMPATIBLE,
                    require_versioned=causal_prefix,
                )
            return _params_hash(_values_params(params, s))
        if not s.cache_writer:
            _framework_state.fill_status = s.fill_status = {
                "state": "error",
                "error": "fill_cache разрешён только на Brain 1",
                "cache_role": s.cache_role,
            }
            return
        s.fill_cancel.clear()
        _framework_state._fill_cache_active = s._fill_cache_active = True   # skip vlad_reverse_universe writes for speed
        # Preparation also needs cleanup protection.  Failures here happen
        # before the main processing loop (for example while refreshing rates),
        # so the loop's finally block cannot reset _fill_cache_active for us.
        try:
            # Clear ML universe cache so fill_cache starts fresh
            if s.reverse_store:
                s.reverse_store.clear_universe_cache()
            dt_from = _parse_date(date_from_str) if date_from_str else None
            dt_to   = _parse_date(date_to_str)   if date_to_str   else None

            # Build one consistent data snapshot for the whole fill.  The previous
            # ML path refreshed rates before every batch and repeatedly hit MySQL.
            if planned_tasks is None:await _refresh_simple_rates(s)

            pd_slots       = [(p, d) for p in pairs for d in days]
            type_var_slots = [(tp, var, param) for tp in types for var in s.VAR_RANGE for param in params]
            planned_dates = None
            if planned_tasks is not None:
                # Ready checkpoint groups are exact task sets, never a Cartesian
                # expansion of dates/params which could fit unfinished work.
                planned_dates = {}
                for task in planned_tasks:
                    key = (task['pair'], task['day'], task['type'], task['var'], task['param'])
                    dates = planned_dates.setdefault(key, set())
                    date = _parse_date(task['date'])
                    if date is None:raise ValueError('Invalid planned cache date')
                    dates.add(date)
                pd_slots = list(dict.fromkeys(key[:2] for key in planned_dates))
                type_var_slots = list(dict.fromkeys(key[2:] for key in planned_dates))
            total_slots    = len(planned_dates) if planned_dates is not None else len(pd_slots) * len(type_var_slots)

            if planned_dates is not None:
                total = sum(map(len, planned_dates.values()))
            else:
                total_candles = sum(
                    len({r["date"] for r in s.global_rates.get(_rates_table(p, d), [])
                        if (dt_from is None or r["date"] >= dt_from)
                        and (dt_to is None or r["date"] <= dt_to)}) if init_mode else
                    sum(1 for r in s.global_rates.get(_rates_table(p, d), [])
                        if (dt_from is None or r["date"] >= dt_from)
                        and (dt_to is None or r["date"] <= dt_to))
                    for p, d in pd_slots
                )
                total = total_candles * len(type_var_slots)
            done   = skipped = errors = 0
            completed_slots = 0
            _framework_state.fill_status = s.fill_status = {
                "state": "running", "phase": "preparing",
                "total": total, "done": 0,
                "skipped": 0, "errors": 0,
                "pairs": pairs, "days": days,
                "slots_total": total_slots, "slots_done": 0,
                "started_at": datetime.now().isoformat(),
            }
            log(f" fill_cache: {len(pd_slots)} инструментов × "
                f"{len(type_var_slots)} type/var/param слотов", s.NODE_NAME, force=True)
        except Exception:
            _framework_state._fill_cache_active = s._fill_cache_active = False
            raise

        try:
            for slot_idx, (pair_id, day_flag) in enumerate(pd_slots):
                if s.fill_cancel.is_set():
                    break

                _pd_type_var_slots = [slot for slot in type_var_slots if planned_dates is None or (pair_id, day_flag, *slot) in planned_dates]
                tbl = _rates_table(pair_id, day_flag)
                if planned_tasks is None:await _refresh_rates(tbl, s)
                all_rows = s.global_rates.get(tbl, [])
                candles  = [r for r in all_rows
                            if (dt_from is None or r["date"] >= dt_from)
                            and (dt_to   is None or r["date"] <= dt_to)]
                if init_mode:
                    candle_by_date = {r['date']: r for r in candles}
                    candles = list(candle_by_date.values())
                if not candles:
                    if planned_dates is not None:raise RuntimeError('INIT_PLANNED_RATES_MISSING')
                    completed_slots += len(_pd_type_var_slots)
                    s.fill_status["slots_done"] = completed_slots
                    log(f"  [pair{pair_id}/{'d' if day_flag else 'h'}] нет свечей, пропуск",
                        s.NODE_NAME, force=True)
                    continue

                date_revision_by_date = (
                    {r['date']: s.snapshot_revision_for_asof(r['date']) for r in candles}
                    if causal_prefix else {}
                )

                np_rates_pd  = s.np_rates.get(tbl)
                all_dates_pd = [r["date"] for r in all_rows]
                instr_label  = f"pair{pair_id}/{'d' if day_flag else 'h'}"
                s.fill_status.update({
                    "phase": "cache_prefetch",
                    "current_pair": pair_id,
                    "current_day": day_flag,
                })
                log(f"  [{instr_label}] {len(candles)} свечей × "
                    f"{len(_pd_type_var_slots)} type/var/param слотов", s.NODE_NAME, force=True)

                def _validate_cached_payload(raw):
                    from cache_helper import _rj_decode
                    value = _rj_decode(raw)
                    if not isinstance(value, dict):raise RuntimeError('INIT_CACHE_PAYLOAD_INVALID')
                    try:_json.dumps(value, allow_nan=False)
                    except ValueError as exc:raise RuntimeError('INIT_CACHE_PAYLOAD_INVALID') from exc

                # OPT-1: один prefetch всех cached_dates для данного инструмента
                # вместо N отдельных SELECT на каждый (calc_type, var) слот.
                _tbl_c = s.cache_table
                cached_by_hash: dict[str, set] = {}
                cached_by_params: dict[str, set] = {}
                try:
                    _where_ch = ["service_url=:url", "pair=:pair", "day_flag=:day"]
                    _params_ch = {"url": s.service_url, "pair": pair_id, "day": day_flag}
                    if dt_from is not None:
                        _where_ch.append("date_val>=:df")
                        _params_ch["df"] = dt_from
                    if dt_to is not None:
                        _where_ch.append("date_val<=:dt")
                        _params_ch["dt"] = dt_to
                    if s.DATASET_SNAPSHOT_IDENTITY == 'causal_prefix':
                        _where_ch.append('params_json IS NOT NULL')
                        async with s.engine_cache.connect() as conn:
                            _res_ch = await conn.stream(text(f"""
                                SELECT params_hash, date_val, params_json{', result_json' if init_mode else ''} FROM `{_tbl_c}`
                                WHERE {' AND '.join(_where_ch)}
                            """), _params_ch, execution_options={'yield_per': 8192})
                            try:
                                async for _part in _res_ch.partitions(8192):
                                    for _cached_row in _part:
                                        _ph, _dv, _pj = _cached_row[:3]
                                        try:
                                            _cached_params = _json.loads(_pj)
                                            _cached_params.pop('__dataset_snapshot', None)
                                            _expected = _values_hash(_cached_params, asof=_dv)
                                            if _expected == _ph:
                                                if init_mode:_validate_cached_payload(_cached_row[3])
                                                _params_key = _params_hash(_cached_params)
                                                cached_by_params.setdefault(_params_key, set()).add(_dv)
                                        except (TypeError, ValueError, AttributeError):
                                            continue
                            finally:
                                await _res_ch.close()
                    else:
                        _wanted_hashes = [
                            _values_hash({"type": ct, "var": vv, "param": prm})
                            for ct, vv, prm in _pd_type_var_slots
                        ]
                        if _wanted_hashes:
                            _ph_marks = []
                            for _i, _ph in enumerate(_wanted_hashes):
                                _name = f"ph{_i}"
                                _ph_marks.append(f":{_name}")
                                _params_ch[_name] = _ph
                            _where_ch.append(f"params_hash IN ({','.join(_ph_marks)})")
                        async with s.engine_cache.connect() as conn:
                            _res_ch = await conn.execute(text(f"""
                                SELECT params_hash, date_val{', result_json' if init_mode else ''} FROM `{_tbl_c}`
                                WHERE {' AND '.join(_where_ch)}
                            """), _params_ch)
                            for _cached_row in _res_ch.fetchall():
                                _ph, _dv = _cached_row[:2]
                                if init_mode:_validate_cached_payload(_cached_row[2])
                                cached_by_hash.setdefault(_ph, set()).add(_dv)
                    log(f"  [{instr_label}] cached prefetch: "
                        f"{sum(len(v) for v in cached_by_hash.values())} строк "
                        f"по {len(cached_by_hash)} hash-слотам",
                        s.NODE_NAME, force=True)
                except Exception as _ce:
                    if init_mode:raise
                    log(f"  [{instr_label}] cached prefetch failed: {_ce}",
                        s.NODE_NAME, level="warning")

                _ordered_model, _ordered_reset_fn = _ordered_fill_control(s)
                if _ordered_model:
                    log(
                        f"  [{instr_label}] stateful model detected: "
                        "strict date/slot order enabled",
                        s.NODE_NAME,
                        force=True,
                    )

                # AUTO-3/4/5: exact fused path for the standard wrappers used by
                # services 53, 56 and 62-70. Detection and result validation are automatic;
                # custom models continue through the generic implementation below.
                _fast_slots = [(t, v) for t, v, prm in _pd_type_var_slots] if not init_mode and planned_dates is None and all(prm == "" for _, _, prm in _pd_type_var_slots) else []
                _fast_handled, _fast_done, _fast_skipped, _fast_errors = (
                    await _try_fill_standard_fast(
                        pair_id, day_flag, candles, _fast_slots, cached_by_hash,
                        all_rows, all_dates_pd, np_rates_pd, tbl, batch_size, _state=s,
                    )
                )
                if _fast_handled:
                    done += _fast_done
                    skipped += _fast_skipped
                    errors += _fast_errors
                    completed_slots += len(_pd_type_var_slots)
                    s.fill_status.update({
                        "done": done, "skipped": skipped, "errors": errors,
                        "slots_done": completed_slots,
                    })
                    continue

                # OPT-2: параллельный запуск _pd_type_var_slots через asyncio.gather
                # (только для не-ML пути — ML-обучение state-dependent, нельзя параллелить).
                # Счётчики done/skipped/errors защищены asyncio-lock (однопоточный event loop).
                _slot_lock = asyncio.Lock()
                _ml_compute_sem = asyncio.Semaphore(max(1, s.FILL_ML_WORKERS))

                async def _fill_one_slot(calc_type: int, var: int, calc_param: str, ready_dates=None) -> None:
                    nonlocal done, skipped, errors, completed_slots

                    slot_candles = candles
                    if ready_dates is not None:
                        slot_candles = [candle_by_date[date] for date in sorted(ready_dates)]
                    elif planned_dates is not None:
                        allowed = planned_dates.get((pair_id, day_flag, calc_type, var, calc_param), set())
                        slot_candles = [c for c in candles if c['date'] in allowed]
                        if len(slot_candles) != len(allowed):raise RuntimeError('INIT_PLANNED_RATES_MISSING')

                    extra       = {"type": calc_type, "var": var, "param": calc_param}
                    params_json = _json.dumps(extra, ensure_ascii=False)
                    if init_mode and len(params_json.encode('utf-8')) > 65535:
                        raise ValueError('Init cache parameters exceed TEXT capacity')

                    # OPT-1: используем prefetch вместо отдельного SELECT
                    if causal_prefix:
                        cached = cached_by_params.get(_params_hash(extra), set())
                    else:
                        p_hash = _values_hash(extra)
                        cached = cached_by_hash.get(p_hash, set())

                    if _ordered_model:
                        # Stateful models must replay the complete ascending timeline,
                        # including already cached dates, to reconstruct their state.
                        # Existing rows are not reinserted below.
                        if _ordered_reset_fn is not None:
                            try:
                                _ordered_reset_fn(pair_id, day_flag, calc_type, var)
                            except Exception as _reset_exc:
                                log(
                                    f"   state reset t={calc_type} v={var}: {_reset_exc}",
                                    s.NODE_NAME, level="warning", force=True,
                                )
                        to_fetch = sorted(slot_candles, key=lambda c: c["date"])
                        skipped_local = sum(1 for c in slot_candles if c["date"] in cached)
                    else:
                        to_fetch = [c for c in slot_candles if c["date"] not in cached]
                        skipped_local = len(slot_candles) - len(to_fetch)
                    async with _slot_lock:
                        skipped += skipped_local
                        s.fill_status["skipped"] = skipped

                    # Streaming batches are intentional even for batch_model().
                    # Passing the whole 2025→now hourly range (≈14k candles) made
                    # model-side result caches enormous and `done` stayed at zero
                    # until one giant calculation + INSERT finished.  A bounded
                    # chunk keeps memory flat and commits visible progress quickly.
                    if s.batch_model_fn is not None and not s.USE_ML_VALUES:
                        _eff_bs = min(
                            max(1, len(to_fetch)),
                            max(batch_size, s.FILL_BATCH_MODEL_SIZE),
                        )
                    elif s.USE_ML_VALUES:
                        _eff_bs = max(batch_size, s.FILL_ML_BATCH_SIZE)
                    else:
                        _eff_bs = batch_size

                    # ML results are slot-specific: train_mode / var / param are
                    # part of model semantics, so never leak a state result into
                    # another slot merely because the extremum sequence is equal.
                    _ml_state_results: dict[tuple, dict | None] = {}

                    # Prewarm only the ML slot that is about to be consumed.
                    # The previous implementation warmed ALL type/var slots for a
                    # pair before writing the first cache row; on 78/80 this could
                    # spend hours in a phase invisible to fill_status.done and also
                    # evict early prewarm entries before those slots were processed.
                    if s.USE_ML_VALUES and s.batch_model_fn is not None and to_fetch:
                        s.fill_status.update({
                            "phase": "ml_prewarm",
                            "current_pair": pair_id,
                            "current_day": day_flag,
                            "current_type": calc_type,
                            "current_var": var,
                            "current_param": calc_param,
                        })
                        warmed = await _prewarm_ml_active_cache(
                            pair_id, day_flag, [(calc_type, var, calc_param)],
                            dt_from=dt_from, dt_to=dt_to, _state=s,
                        )
                        if warmed:
                            log(
                                f"  [{instr_label} t={calc_type}/v={var}] "
                                f"ML-кеш прогрет: {warmed} экстремумов",
                                s.NODE_NAME, force=True,
                            )

                    for i in range(0, len(to_fetch), _eff_bs):
                        s.fill_status.update({
                            "phase": "calculating",
                            "current_pair": pair_id,
                            "current_day": day_flag,
                            "current_type": calc_type,
                            "current_var": var,
                            "current_param": calc_param,
                            "slot_batch_from": i,
                            "slot_total": len(to_fetch),
                        })
                        if s.fill_cancel.is_set():
                            break
                        batch = to_fetch[i:i + _eff_bs]

                        if s.USE_ML_VALUES:
                            # OPT-ML-BATCH: соседние свечи обычно имеют один и тот же
                            # набор последних N экстремумов. Для таких свечей результат
                            # train_at_date() идентичен, поэтому считаем ML только один
                            # раз на уникальный seq_tuple и размножаем universe по датам.
                            results = [None] * len(batch)
                            try:
                                # Exact incremental-by-extremum-state path:
                                # train once per unique extremum sequence, then copy
                                # that universe to all candles that have the same
                                # training state. This preserves answers because
                                # train_at_date()/maybe_retrain() depend on control_date
                                # only through this exact sequence of extrema.
                                _batch_dates = [c["date"] for c in batch]
                                grouped, _seq_by_key = rl.group_control_dates_by_extremum_state(
                                    np_rates_pd or s.np_simple_rates,
                                    _batch_dates,
                                    train_mode=calc_type,
                                    extremum_limit=s.ML_EXTREMUM_LIMIT,
                                    extremum_interval=var,
                                )

                                if len(grouped) < len(batch):
                                    log(
                                        f"  [{instr_label} t={calc_type}/v={var}] "
                                        f"ML groups: {len(batch)} candles -> {len(grouped)} seq",
                                        s.NODE_NAME, force=True,
                                    )

                                async def _compute_ml_state(_state_key, _indices):
                                    if _state_key in _ml_state_results:
                                        return
                                    if s.fill_cancel.is_set():
                                        _ml_state_results[_state_key] = None
                                        return
                                    _rep = batch[_indices[0]]
                                    async with _ml_compute_sem:
                                        try:
                                            _result = await _call_model(
                                                pair_id, day_flag,
                                                _rep["date"].strftime("%Y-%m-%d %H:%M:%S"),
                                                calc_type=calc_type, calc_var=var, param=calc_param,
                                                _skip_refresh=True, _state=s,
                                            )
                                        except Exception as _e:
                                            import traceback as _tb
                                            log(
                                                f"   ml-fill {_rep['date']} t={calc_type} v={var}: "
                                                f"{_e}\n{_tb.format_exc()}",
                                                s.NODE_NAME, level="error", force=True,
                                            )
                                            _result = None
                                    _ml_state_results[_state_key] = _result

                                await asyncio.gather(*(
                                    _compute_ml_state(_state_key, _indices)
                                    for _state_key, _indices in grouped.items()
                                ))
                                for _state_key, _indices in grouped.items():
                                    _result = _ml_state_results.get(_state_key)
                                    for _idx in _indices:
                                        results[_idx] = _result
                            except Exception as _e:
                                # Safety fallback: if grouping fails for any unexpected
                                # edge case, preserve old per-candle behavior.
                                import traceback as _tb
                                log(
                                    f"   ml-group-fill fallback t={calc_type} v={var}: "
                                    f"{_e}\n{_tb.format_exc()}",
                                    s.NODE_NAME, level="warning", force=True,
                                )
                                results = []
                                for candle in batch:
                                    try:
                                        result = await _call_model(
                                            pair_id, day_flag,
                                            candle["date"].strftime("%Y-%m-%d %H:%M:%S"),
                                            calc_type=calc_type, calc_var=var, param=calc_param,
                                            _skip_refresh=True, _state=s,
                                        )
                                    except Exception as _e2:
                                        import traceback as _tb2
                                        log(
                                            f"   ml-fill {candle['date']} t={calc_type} v={var}: "
                                            f"{_e2}\n{_tb2.format_exc()}",
                                            s.NODE_NAME, level="error", force=True,
                                        )
                                        result = None
                                    results.append(result)
                        elif s.batch_model_fn is not None:
                            # ОПТИМИЗАЦИЯ: batch_model вычисляет траекторию ОДИН РАЗ
                            # для всего ряда (O(N)), а не O(N²) через per-candle вызовы.
                            dataset_index_dict_b = None
                            if s.model_needs_index:
                                dataset_index_dict_b = {
                                    "dates": s.dataset_dates,
                                    "by_key": s.dataset_by_key,
                                    "native_snapshot_token": s.dataset_by_key,
                                    "key_dates": s.dataset_key_dates,
                                    "key_field": s.dataset_key_field,
                                    "np_rates": np_rates_pd,
                                    "ctx_index": s.ctx_index,
                                    "url_map": s.url_map,
                                    "dataset_timestamps": getattr(s, "_dataset_ts_arr", None),
                                    "filter_dataset_by_date": bool(s.FILTER_DATASET_BY_DATE),
                                    "is_daily": bool(day_flag),
                                }
                                dataset_index_dict_b["full_dataset"] = s.dataset
                            try:
                                batch_dates = [c["date"] for c in batch]
                                # Полный срез all_rows до последней целевой даты.
                                max_batch_date = batch_dates[-1]
                                idx_end = bisect.bisect_right(all_dates_pd, max_batch_date)
                                rates_for_batch = (_list_view(all_rows, 0, idx_end)
                                                   if s.model_uses_rate_history
                                                   else [{"date": max_batch_date}])
                                dataset_f_b = s.dataset if s.model_can_filter_dataset_by_date else _filter_dataset_lte(max_batch_date, s)

                                batch_map = await _run_batch_model_offloop(s.batch_model_fn,
                                    rates=rates_for_batch,
                                    dataset=dataset_f_b,
                                    dates=batch_dates,
                                    type=calc_type, var=var, param=calc_param,
                                    dataset_index=dataset_index_dict_b,
                                )
                                results = [batch_map.get(c["date"]) for c in batch]
                            except Exception as _e:
                                import traceback as _tb
                                log(f"   batch_model t={calc_type} v={var}: {_e}\n{_tb.format_exc()}",
                                    s.NODE_NAME, level="error", force=True)
                                results = [None] * len(batch)
                        elif _ordered_model:
                            # One executor job, one ascending sequence.  Splitting this
                            # batch into workers would make stateful output depend on
                            # thread scheduling rather than candle chronology.
                            loop = asyncio.get_running_loop()
                            results = await loop.run_in_executor(
                                _FILL_EXECUTOR,
                                _sync_compute_chunk,
                                batch, calc_type, var, calc_param,
                                all_rows, all_dates_pd, np_rates_pd, s, tbl,
                            )
                        else:
                            # Обычный model(): дробим батч максимум на число worker-ов.
                            # Раньше создавался Future на КАЖДУЮ свечу; на лёгких моделях
                            # диспетчеризация могла занимать больше времени, чем model().
                            loop = asyncio.get_running_loop()
                            workers = min(
                                max(1, getattr(_FILL_EXECUTOR, "_max_workers", 1)),
                                len(batch),
                            )
                            chunk_len = max(1, (len(batch) + workers - 1) // workers)
                            chunks = [batch[j:j + chunk_len]
                                      for j in range(0, len(batch), chunk_len)]
                            futs = [
                                loop.run_in_executor(
                                    _FILL_EXECUTOR,
                                    _sync_compute_chunk,
                                    chunk, calc_type, var, calc_param,
                                    all_rows, all_dates_pd, np_rates_pd, s, tbl,
                                )
                                for chunk in chunks
                            ]
                            chunk_results = await asyncio.gather(*futs)
                            results = [item for part in chunk_results for item in part]

                        insert_rows = []
                        batch_done = sum(
                            1 for candle in batch
                            if not (_ordered_model and candle["date"] in cached)
                        )
                        for candle, result in zip(batch, results):
                            already_cached = _ordered_model and candle["date"] in cached
                            if result is None:
                                # A failure while replaying a cached date is still
                                # relevant because subsequent state may be affected.
                                errors += 1
                                continue
                            if already_cached:
                                continue
                            insert_rows.append({
                                "url":  s.service_url, "pair": pair_id,
                                "day":  day_flag,      "dv":   candle["date"],
                                "ph":   _values_hash(extra, asof=candle["date"]),
                                "pj":   params_json,
                                "rj":   _rj_encode(result, strict=init_mode),  # existing codec, strict Init payload
                            })
                        if insert_rows:
                            try:
                                async with s.engine_cache.begin() as conn:
                                    # Init uses strict INSERT: no ignored duplicates or
                                    # downgraded data errors. Existing fill behavior stays intact.
                                    insert = 'INSERT' if init_mode else 'INSERT IGNORE'
                                    inserted = await conn.execute(text(f"""
                                        {insert} INTO `{_tbl_c}`
                                            (service_url, pair, day_flag, date_val,
                                             params_hash, params_json, result_json)
                                        VALUES (:url, :pair, :day, :dv, :ph, :pj, :rj)
                                    """), insert_rows)
                                    if init_mode and inserted.rowcount != len(insert_rows):
                                        raise RuntimeError('INIT_CACHE_INSERT_INCOMPLETE')
                            except Exception as e:
                                log(f"   bulk insert: {e}", s.NODE_NAME, level="warning")
                                # A failed commit is never durable cache progress.
                                raise
                        async with _slot_lock:
                            done += len(insert_rows)
                            s.fill_status.update({"done": done, "skipped": skipped, "errors": errors})
                        log(f"  [{instr_label} t={calc_type}/v={var}/p={calc_param!r}] "
                            f"{done}/{total} err={errors}", s.NODE_NAME, force=True)

                    if ready_dates is None and not s.fill_cancel.is_set():
                        async with _slot_lock:
                            completed_slots += 1
                            s.fill_status["slots_done"] = completed_slots

                # EML keeps its native parallel checkpoint pool. Feed ready dates
                # into this filler's existing prediction/transaction path, once.
                if init_mode and getattr(model_module, 'USE_EML_VALUES', False):
                    from brain_eml.init_batch import prewarm, runtime_settings
                    if runtime_settings(model_module).get('init_optimized', False):
                        pending = []
                        for ct, var, prm in _pd_type_var_slots:
                            extra = {"type": ct, "var": var, "param": prm}
                            cached = (cached_by_params.get(_params_hash(extra), set()) if causal_prefix
                                      else cached_by_hash.get(_values_hash(extra), set()))
                            allowed = (planned_dates.get((pair_id, day_flag, ct, var, prm), set())
                                       if planned_dates is not None else {c['date'] for c in candles})
                            if not allowed.issubset(candle_by_date):
                                raise RuntimeError('INIT_PLANNED_RATES_MISSING')
                            skipped += len(allowed & cached)
                            missing = allowed - cached
                            pending.extend(dict(pair=pair_id, day=day_flag, type=ct, var=var,
                                                param=prm, date=c['date'].strftime('%Y-%m-%d %H:%M:%S'))
                                           for c in candles if c['date'] in missing)
                        s.fill_status['skipped'] = skipped
                        async def publish(ready):
                            if s.fill_cancel.is_set():raise asyncio.CancelledError()
                            groups = {}
                            for task in ready:
                                groups.setdefault((task['type'], task['var'], task['param']), set()).add(_parse_date(task['date']))
                            for slot, dates in groups.items():
                                await _fill_one_slot(*slot, ready_dates=dates)
                        if pending:
                            await prewarm(model_module, _framework_state, pending, _rates_table, _model_state_gate, publish)
                        completed_slots += len(_pd_type_var_slots)
                        s.fill_status['slots_done'] = completed_slots
                        continue

                # ── Запуск слотов ─────────────────────────────────────────────────
                # ML/stateful path is sequential by definition.  Synchronous
                # batch_model() also runs sequentially: wrapping 30-40 sync calls
                # in asyncio.gather never made them CPU-parallel, but did allow many
                # large DB inserts / result maps to coexist in memory.  Process
                # var-first so model-side base-result caches are reused by all types.
                if s.USE_ML_VALUES or _ordered_model or s.batch_model_fn is not None:
                    _slots_to_run = _pd_type_var_slots
                    if s.batch_model_fn is not None and not s.USE_ML_VALUES and not _ordered_model:
                        _slots_to_run = sorted(
                            _pd_type_var_slots, key=lambda x: (x[1], x[2], x[0])
                        )
                    for calc_type, var, calc_param in _slots_to_run:
                        if s.fill_cancel.is_set():
                            break
                        await _fill_one_slot(calc_type, var, calc_param)
                else:
                    # Plain model() can still use executor-backed slot parallelism.
                    await asyncio.gather(*[
                        _fill_one_slot(ct, v, prm)
                        for ct, v, prm in _pd_type_var_slots
                        if not s.fill_cancel.is_set()
                    ])

        finally:
            # Guaranteed cleanup — runs even if an exception aborts the loop.
            # Without this, _fill_cache_active stays True forever after a crash,
            # causing all subsequent /values calls to also use skip_db_writes=True.
            _framework_state._fill_cache_active = s._fill_cache_active = False

        state = "stopped" if s.fill_cancel.is_set() else "done"
        s.fill_status.update({
            "state": state, "phase": state,
            "finished_at": datetime.now().isoformat(),
        })
        log(f" fill_cache {state}: done={done} skip={skipped} err={errors}",
            s.NODE_NAME, force=True)
        if init_mode:return

        # ── Авто-бэктест ──────────────────────────────────────────────────────
        if not s.fill_cancel.is_set():
            log(" auto-backtest после fill_cache...", s.NODE_NAME, force=True)
            bt_df = _parse_date(date_from_str) if date_from_str else datetime(2025, 1, 1)
            bt_dt = _parse_date(date_to_str)   if date_to_str   else datetime.now()
            for bt_pair, bt_day in pd_slots:
                for bt_type, bt_var, bt_param in type_var_slots:
                    try:
                        bt = await _backtest(
                            bt_pair, bt_day, tier=0,
                            extra_params={
                                "type": bt_type, "var": bt_var, "param": bt_param,
                            },
                            df=bt_df, dt=bt_dt,
                        )
                        label = (
                            f"pair{bt_pair}/{'d' if bt_day else 'h'} "
                            f"t={bt_type} v={bt_var} p={bt_param!r}"
                        )
                        if "error" in bt:
                            log(f"   backtest [{label}]: {bt['error']}",
                                s.NODE_NAME, force=True)
                        else:
                            log(f"   backtest [{label}]: "
                                f"score={bt.get('value_score')} "
                                f"acc={bt.get('accuracy')} "
                                f"trades={bt.get('trade_count')}",
                                s.NODE_NAME, force=True)
                    except Exception as e:
                        log(f"   backtest pair={bt_pair} day={bt_day}: {e}",
                            s.NODE_NAME, level="error")
                try:
                    await _upsert_summary(bt_pair, bt_day, tier=0, df=bt_df, dt=bt_dt)
                except Exception as e:
                    log(f"   summary pair={bt_pair} day={bt_day}: {e}",
                        s.NODE_NAME, level="warning")
            s.fill_status["auto_backtest"] = "done"
            log(" auto-backtest завершён", s.NODE_NAME, force=True)

        # ── Трассировка ───────────────────────────────────────────────────────
        _fc_el  = datetime.now() - datetime.fromisoformat(
            s.fill_status.get("started_at", datetime.now().isoformat()))
        _h, _r  = divmod(int(_fc_el.total_seconds()), 3600)
        _m, _sc = divmod(_r, 60)
        await asyncio.to_thread(
            _send_trace,
            subject  = f"{'' if state == 'done' else ''} fill_cache {state} — {s.service_url}",
            body     = (f"Сервис : {s.service_url}\n"
                        f"Пары   : {pairs}  Дни: {days}\n"
                        f"Период : {date_from_str or s.CACHE_DATE_FROM} → {date_to_str or 'now'}\n"
                        f"Кеш    : done={done}  skip={skipped}  err={errors}\n"
                        f"Бэктест: {'done' if not s.fill_cancel.is_set() else 'skipped'}\n"
                        f"Прошло : {_h}h {_m}m {_sc}s"),
            node     = s.NODE_NAME,
            is_error = (state != "done"),
            email    = s.DEVELOPER_EMAIL,
        )

    # ── _backtest ─────────────────────────────────────────────────────────────

    async def _read_compatible_values_cache(pair, day, params, df, dt):
        """Prefer this framework's snapshot cache, then read the shared legacy namespace."""
        primary_table = s.cache_table
        primary_hash = _values_hash(params)
        legacy_table = f"vlad_values_cache_svc{s.PORT}"
        legacy_hash = _params_hash(params)
        attempts = [(primary_table, primary_hash, "versioned")]
        if s.DATASET_SNAPSHOT_IDENTITY != 'causal_prefix' and (legacy_table, legacy_hash) != (primary_table, primary_hash):
            attempts.append((legacy_table, legacy_hash, "shared-legacy"))

        errors = []
        if s.DATASET_SNAPSHOT_IDENTITY == 'causal_prefix':
            try:
                dates = [
                    row['date'] for row in s.global_rates.get(_rates_table(pair, day), [])
                    if (df is None or row['date'] >= df) and (dt is None or row['date'] <= dt)
                ]
                hashes_by_date = {date_val: _values_hash(params, asof=date_val) for date_val in dates}
                wanted_hashes = list(dict.fromkeys(hashes_by_date.values()))
                cache_map = {}
                # Keep the existing params_hash index selective. A single scan of
                # all cached slots for this model could be orders of magnitude larger.
                for start in range(0, len(wanted_hashes), 1000):
                    batch_hashes = wanted_hashes[start:start + 1000]
                    if not batch_hashes:
                        continue
                    query_params = {"url": s.service_url, "pair": pair, "day": day,
                                    "df": df, "dt": dt}
                    marks = []
                    for i, cache_hash in enumerate(batch_hashes):
                        name = f"ph{i}"
                        marks.append(f":{name}")
                        query_params[name] = cache_hash
                    async with s.engine_cache.connect() as conn:
                        res = await conn.execute(text(f"""
                            SELECT params_hash, date_val, params_json, result_json
                            FROM `{primary_table}`
                            WHERE service_url=:url AND pair=:pair AND day_flag=:day
                              AND params_hash IN ({','.join(marks)})
                              AND (:df IS NULL OR date_val>=:df)
                              AND (:dt IS NULL OR date_val<=:dt)
                            ORDER BY date_val
                        """), query_params)
                        rows = res.fetchall()
                    for params_hash, date_val, params_json, result_json in rows:
                        if hashes_by_date.get(date_val) != params_hash:
                            continue
                        try:
                            stored_params = _json.loads(params_json)
                            stored_params.pop('__dataset_snapshot', None)
                            if (_params_hash(stored_params) == _params_hash(params)
                                    and params_hash == _values_hash(stored_params, asof=date_val)):
                                cache_map[date_val] = _rj_decode(result_json)
                        except (TypeError, ValueError, AttributeError):
                            continue
                return cache_map, ("versioned" if cache_map else None), errors
            except Exception as exc:
                errors.append({"table": primary_table, "params_hash": primary_hash,
                               "error": str(exc)})
                return {}, None, errors
        for table_name, params_hash, source in attempts:
            try:
                async with s.engine_cache.connect() as conn:
                    res = await conn.execute(text(f"""
                        SELECT date_val, result_json FROM {table_name}
                        WHERE service_url=:url AND pair=:pair AND day_flag=:day
                          AND params_hash=:ph
                          AND (:df IS NULL OR date_val >= :df)
                          AND (:dt IS NULL OR date_val <= :dt)
                        ORDER BY date_val
                    """), {"url": s.service_url, "pair": pair, "day": day,
                           "ph": params_hash, "df": df, "dt": dt})
                    rows = res.fetchall()
                cache_map = {row[0]: _rj_decode(row[1]) for row in rows}
                if cache_map:
                    if source == "shared-legacy":
                        log(
                            f"CACHE_COMPAT_FALLBACK service={s.PORT} pair={pair} day={day} "
                            f"primary={primary_table}/{primary_hash} fallback={table_name}/{params_hash} "
                            f"rows={len(cache_map)}",
                            s.NODE_NAME, force=True,
                        )
                    return cache_map, source, errors
            except Exception as exc:
                errors.append({"table": table_name, "params_hash": params_hash,
                               "error": str(exc)})
        return {}, None, errors

    async def _backtest(pair, day, tier, extra_params, df, dt):
        async with _model_state_gate.read():
            return await _backtest_snapshot_locked(pair, day, tier, extra_params, df, dt)

    async def _backtest_snapshot_locked(pair, day, tier, extra_params, df, dt) -> dict:
        p_hash = _values_hash(extra_params)
        async with s.engine_vlad.connect() as conn:
            ex = (await conn.execute(text("""
                SELECT value_score, accuracy, trade_count FROM vlad_backtest_results_fw216snapshot1
                WHERE service_url=:url AND pair=:pair AND day_flag=:day
                  AND tier=:tier AND params_hash=:ph AND date_from=:df AND date_to=:dt
                LIMIT 1
            """), {"url": s.service_url, "pair": pair, "day": day, "tier": tier,
                   "ph": p_hash, "df": df, "dt": dt})).fetchone()
        if ex:
            return {"value_score": float(ex[0]), "accuracy": float(ex[1]),
                    "trade_count": int(ex[2]), "params": extra_params, "skipped": True}

        cache_map, cache_source, cache_errors = await _read_compatible_values_cache(
            pair, day, extra_params, df, dt
        )
        if not cache_map:
            # PARAM-DIAGNOSTIC: a cache miss must explain WHICH hash was requested
            # and which parameter slots actually exist for this pair/timeframe.
            available_params = []
            try:
                async with s.engine_cache.connect() as conn:
                    diag = await conn.execute(text(f"""
                        SELECT params_hash, params_json, COUNT(*) AS rows_count,
                               MIN(date_val) AS first_date, MAX(date_val) AS last_date
                        FROM `{s.cache_table}`
                        WHERE service_url=:url AND pair=:pair AND day_flag=:day
                          AND date_val>=:df AND date_val<=:dt
                        GROUP BY params_hash, params_json
                        ORDER BY rows_count DESC
                        LIMIT 50
                    """), {"url": s.service_url, "pair": pair, "day": day,
                           "df": df, "dt": dt})
                    for row in diag.mappings().all():
                        try:
                            parsed_params = _json.loads(row["params_json"]) if row["params_json"] else {}
                        except Exception:
                            parsed_params = {"raw": row["params_json"]}
                        available_params.append({
                            "params_hash": row["params_hash"],
                            "params": parsed_params,
                            "rows": int(row["rows_count"] or 0),
                            "first_date": row["first_date"].isoformat() if row["first_date"] else None,
                            "last_date": row["last_date"].isoformat() if row["last_date"] else None,
                        })
            except Exception as diag_exc:
                available_params = [{"diagnostic_error": str(diag_exc)}]

            return {
                "error": "no cached data for requested params",
                "framework_version": FRAMEWORK_VERSION,
                "params": extra_params,
                "params_hash": p_hash,
                "cache_table": s.cache_table,
                "cache_errors": cache_errors,
                "available_params": available_params,
                "hint": (
                    "Если available_params содержит нужный param с другим hash — "
                    "запущен несовместимый/старый framework. Если нужного param нет — "
                    "сначала заполните этот slot через /fill_cache?param=<value>."
                ),
            }

        table  = _rates_table(pair, day)
        rows   = [r for r in s.global_rates.get(table, []) if df <= r["date"] <= dt]
        _, mod, lot_div = _PAIR_CFG.get(pair, (0.0002, 100_000.0, 50_000.0))

        balance = highest = 10_000.0
        summary_lost = 0.0
        trade_count  = win_count = 0
        position     = None
        for candle in rows:
            vals   = cache_map.get(candle["date"])
            signal = sum(vals.values()) if vals else 0.0
            if position is not None:
                direction, entry_price = position
                if (signal == 0.0 or (signal > 0 and direction < 0)
                        or (signal < 0 and direction > 0)):
                    op = candle["open"]
                    if op:
                        lot = max(round(balance / lot_div, 2), 0.01)
                        pnl = lot * mod * (op - entry_price) / entry_price * direction
                        balance     += pnl
                        trade_count += 1
                        if pnl >= 0:
                            win_count   += 1
                        else:
                            summary_lost += abs(pnl)
                        if balance > highest:
                            highest = balance
                    position = None
            if signal != 0.0 and position is None:
                position = (1.0 if signal > 0 else -1.0, candle["open"])

        if trade_count < 5:
            return {"error": f"not enough trades: {trade_count}"}

        total_result = balance - 10_000.0
        value_score  = total_result - summary_lost
        result = {
            "balance_final": round(balance, 4), "total_result": round(total_result, 4),
            "summary_lost":  round(summary_lost, 6), "value_score": round(value_score, 4),
            "trade_count":   trade_count, "win_count": win_count,
            "accuracy":      round(win_count / trade_count, 4), "params": extra_params,
        }
        try:
            async with s.engine_vlad.begin() as conn:
                await conn.execute(text("""
                    INSERT INTO vlad_backtest_results_fw216snapshot1
                        (service_url, model_id, pair, day_flag, tier,
                         params_hash, params_json, snapshot_revision, date_from, date_to,
                         balance_final, total_result, summary_lost,
                         value_score, trade_count, win_count, accuracy)
                    VALUES (:url,:mid,:pair,:day,:tier,:ph,:pj,:revision,:df,:dt,
                            :bf,:tr,:sl,:vs,:tc,:wc,:acc)
                    ON DUPLICATE KEY UPDATE
                        balance_final=VALUES(balance_final),
                        total_result=VALUES(total_result),
                        summary_lost=VALUES(summary_lost),
                        value_score=VALUES(value_score),
                        trade_count=VALUES(trade_count),
                        win_count=VALUES(win_count),
                        accuracy=VALUES(accuracy),
                        created_at=CURRENT_TIMESTAMP
                """), {
                    "url": s.service_url, "mid": s.SERVICE_ID,
                    "pair": pair, "day": day, "tier": tier,
                    "ph": p_hash, "pj": _json.dumps(_values_params(extra_params), ensure_ascii=False), "revision": s.snapshot_cache_revision,
                    "df": df, "dt": dt,
                    "bf": result["balance_final"], "tr": result["total_result"],
                    "sl": result["summary_lost"],  "vs": result["value_score"],
                    "tc": trade_count, "wc": win_count, "acc": result["accuracy"],
                })
        except Exception as e:
            log(f"   backtest save: {e}", s.NODE_NAME, level="warning")
        return result

    async def _upsert_summary(pair, day, tier, df, dt):
        async with _model_state_gate.read():
            return await _upsert_summary_snapshot_locked(pair, day, tier, df, dt)

    async def _upsert_summary_snapshot_locked(pair, day, tier, df, dt):
        async with s.engine_vlad.connect() as conn:
            row = (await conn.execute(text("""
                SELECT COUNT(*), MAX(value_score), AVG(value_score),
                       MAX(accuracy), AVG(accuracy),
                       MAX(CASE WHEN value_score=(
                           SELECT MAX(value_score) FROM vlad_backtest_results_fw216snapshot1 r2
                           WHERE r2.service_url=:url AND r2.pair=:pair
                             AND r2.day_flag=:day AND r2.tier=:tier
                             AND r2.date_from=:df AND r2.date_to=:dt AND r2.snapshot_revision=:revision)
                       THEN params_json END)
                FROM vlad_backtest_results_fw216snapshot1
                WHERE service_url=:url AND pair=:pair AND day_flag=:day
                  AND tier=:tier AND date_from=:df AND date_to=:dt AND snapshot_revision=:revision
            """), {"url": s.service_url, "pair": pair, "day": day,
                   "tier": tier, "df": df, "dt": dt, "revision": s.snapshot_cache_revision})).fetchone()
        if not row or not row[0]:
            return
        async with s.engine_vlad.begin() as conn:
            await conn.execute(text("""
                INSERT INTO vlad_backtest_summary_fw216snapshot1
                    (model_id,service_url,pair,day_flag,tier,date_from,date_to,snapshot_revision,
                     total_combinations,best_score,avg_score,
                     best_accuracy,avg_accuracy,best_params_json)
                VALUES (:mid,:url,:pair,:day,:tier,:df,:dt,:revision,
                        :cnt,:bs,:as_,:ba,:aa,:bpj)
                ON DUPLICATE KEY UPDATE
                    total_combinations=VALUES(total_combinations),
                    best_score=VALUES(best_score), avg_score=VALUES(avg_score),
                    best_accuracy=VALUES(best_accuracy), avg_accuracy=VALUES(avg_accuracy),
                    best_params_json=VALUES(best_params_json),
                    computed_at=CURRENT_TIMESTAMP
            """), {
                "mid": s.SERVICE_ID, "url": s.service_url,
                "pair": pair, "day": day, "tier": tier, "df": df, "dt": dt,
                "revision": s.snapshot_cache_revision, "cnt": row[0], "bs": float(row[1] or 0), "as_": float(row[2] or 0),
                "ba": float(row[3] or 0), "aa": float(row[4] or 0), "bpj": row[5],
            })

    # ══════════════════════════════════════════════════════════════════════════
    # FastAPI endpoints
    # ══════════════════════════════════════════════════════════════════════════

    def _capacity_file_payload() -> dict:
        rc = s.runtime_coordinator
        configured_http = getattr(s,'HTTP_INFLIGHT_LIMIT',0)
        maximum_http = (rc.proxy_admission_limit if s.compute_worker is False else rc.model_admission_limit) if rc else 1
        if configured_http < 0 or configured_http > maximum_http:
            raise ValueError('HTTP inflight capacity exceeds bounded runtime admission')
        return {
            "service_id": int(s.SERVICE_ID),
            "port": int(s.PORT),
            "pid": int(os.getpid()),
            "framework_version": FRAMEWORK_VERSION,
            "model_compute_concurrency": int(rc.model_limit if rc else 1),
            "http_inflight_limit": int(configured_http or ((rc.proxy_limit if s.compute_worker is False else rc.model_limit) if rc else 1)),
            "model_queue_limit": int(rc.model_queue_limit if rc else 0),
            "values_request_timeout": getattr(s,'VALUES_REQUEST_TIMEOUT',60),
        }

    def _write_capacity_file() -> None:
        try:
            data = _capacity_file_payload()
            s.capacity_file = service_capacity_path(s.SERVICE_ID)
            s.capacity_task = schedule_service_capacity(data['service_id'], data['port'],
                data['model_compute_concurrency'], http_inflight_limit=data['http_inflight_limit'],
                model_queue_limit=data['model_queue_limit'], framework_version=data['framework_version'],
                values_request_timeout=data['values_request_timeout'])
        except Exception as exc:
            log(f" capacity file write failed: {exc}", s.NODE_NAME, level="warning")
            raise  # Never advertise a listening service without PHP admission metadata.

    async def _remove_capacity_file() -> None:
        await stop_service_capacity(s.capacity_task, s.SERVICE_ID)
        s.capacity_task = None

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        try:
            await _preload()
        except Exception as e:
            log(f" initial load: {e}", s.NODE_NAME, level="error", force=True)
            raise  # A failed preload must never publish readiness/capacity.
        _write_capacity_file()
        _explanations.start()
        task = None if s.init_cache_client else asyncio.create_task(_bg_reload())
        dynamic_task = (asyncio.create_task(_bg_dynamic_dataset())
                        if not s.init_cache_client and (s.dynamic_poller is not None or custom_snapshot is not None) else None)
        rate_task = (asyncio.create_task(_bg_dynamic_rates())
                     if not s.init_cache_client and s.DYNAMIC_SYNC_ENABLED else None)
        aux_task = (asyncio.create_task(_bg_dynamic_aux())
                    if not s.init_cache_client and s.DYNAMIC_SYNC_ENABLED else None)
        yield
        await _remove_capacity_file()
        s.fill_cancel.set()
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        if aux_task is not None:
            aux_task.cancel()
            try:
                await aux_task
            except asyncio.CancelledError:
                pass
        if rate_task is not None:
            rate_task.cancel()
            try:
                await rate_task
            except asyncio.CancelledError:
                pass
        if dynamic_task is not None:
            dynamic_task.cancel()
            try:
                await dynamic_task
            except asyncio.CancelledError:
                pass
        # HTTP observers can finish before their useful shared computation.
        # Drain outer cache leaders first; they may still need model leaders,
        # explanation capture and live DB engines to publish their result.
        await drain_singleflight()
        if s.runtime_coordinator is not None:
            await s.runtime_coordinator.drain()
        await _explanations.close()
        if s.runtime_coordinator is not None:
            s.runtime_coordinator.shutdown()
        for eng in (s.engine_vlad, s.engine_brain, s.engine_super, s.engine_cache):
            try:
                await eng.dispose()
            except Exception:
                pass

    app = FastAPI(lifespan=lifespan)
    _explanations.install(app)

    @app.get("/")
    async def ep_root():
        version = 0
        try:
            async with s.engine_vlad.connect() as conn:
                row = (await conn.execute(text(
                    "SELECT version FROM version_microservice WHERE microservice_id=:id"),
                    {"id": s.SERVICE_ID})).fetchone()
                if row:
                    version = row[0]
        except Exception:
            pass
        return {
            "status": "ok", "version": f"1.{version}.0",
            "mode": MODE, "name": s.NODE_NAME, "text": s.SERVICE_TEXT,
            "service_id": s.SERVICE_ID,
            "metadata": {
                "init_contract":      getattr(app.state, 'init_contract', None),
                "framework_version":  FRAMEWORK_VERSION,
                "framework_sha":      _FRAMEWORK_SHA256,
                "framework_loaded_at": _FRAMEWORK_LOADED_AT,
                "eml_values_runtime": _eml_values_runtime() if _eml_values_runtime else None,
                "pid":                os.getpid(),
                "model_active":       (s.runtime_coordinator.model_active if s.runtime_coordinator else 0),
                "model_waiting":      (s.runtime_coordinator.model_waiting if s.runtime_coordinator else 0),
                "proxy_active":       (s.runtime_coordinator.proxy_active if s.runtime_coordinator else 0),
                "proxy_waiting":      (s.runtime_coordinator.proxy_waiting if s.runtime_coordinator else 0),
                "singleflight_keys":  (len(s.runtime_coordinator._flights) if s.runtime_coordinator else 0),
                "runtime":            (s.runtime_coordinator.snapshot() if s.runtime_coordinator else {}),
                "state_gate":         s.state_gate.snapshot(),
                "http_inflight_limit": _capacity_file_payload()["http_inflight_limit"],
                "capacity_file":      s.capacity_file or None,
                "capacity_ready":     service_capacity_ready(s.capacity_task),
                "weight_codes":       len(s.weight_codes),
                "ctx_index":          len(s.ctx_index),
                "url_map":            len(s.url_map),
                "dataset":            len(s.dataset),
                "var_range":          s.VAR_RANGE,
                "types_range":        s.TYPES_RANGE,
                "param_range":        s.PARAM_RANGE,
                "np_built":           s.np_built,
                "simple_rates":       len(s.simple_rates),
                "cache_role":         s.cache_role,
                "cache_writer":       s.cache_writer,
                "explanations":       dict(_explanations.status),
                "compute_role":       s.compute_role,
                "compute_worker":     bool(s.compute_worker),
                "init_cache_client":  s.init_cache_client,
                "cache_storage":      "SUPER_*",
                "cache_table":        s.cache_table,
                "cache_upstream":     s.cache_upstream_url if not s.compute_worker else None,
                "values_request_timeout": s.VALUES_REQUEST_TIMEOUT,
                "values_work_timeout": s.VALUES_WORK_TIMEOUT,
                "cache_upstream_timeout": min(s.CACHE_UPSTREAM_TIMEOUT, s.VALUES_WORK_TIMEOUT),
                "cache_upstream_configured_timeout": s.CACHE_UPSTREAM_TIMEOUT,
                "cache_singleflight": singleflight_status(),
                "last_reload":        s.last_reload.isoformat() if s.last_reload else None,
                "last_rebuild":       s.last_rebuild.isoformat() if s.last_rebuild else None,
                "dynamic_dataset":      dict(s.dynamic_status),
                "dynamic_historical_cache_stale": s.dynamic_cache_stale,
                "rebuild_auto":       _rebuild_supported(),
                "hourly_rebuild_default": _rebuild_supported() and s.HOURLY_REBUILD_ENABLED,
                "hourly_rebuild_enabled": s.HOURLY_REBUILD_ENABLED,
                "hourly_rebuild_effective": (s.HOURLY_REBUILD_ENABLED and
                    (s.dynamic_poller is None or bool(s.index_builder_fn or
                     s.weight_builder_fn or s.enrich_fn or
                     (s.ENRICHED_TABLE and s.DATASET_INDEX_FIELDS)))),
                "hourly_rebuild_target_minute": _hourly_target_minute,
                "rebuild_interval_s": s.REBUILD_INTERVAL,
                "enriched_table":     s.ENRICHED_TABLE,
                "ml_mode": ({
                    "enabled":          True,
                    "init_mode":        s.ML_INIT_MODE,
                    "target_precision": s.ML_TARGET_PRECISION,
                    "max_iter":         s.ML_MAX_ITER,
                    "step":             s.ML_STEP,
                    "extremum_limit":   s.ML_EXTREMUM_LIMIT,
                    "active_tail":      s.ML_ACTIVE_TAIL,
                    "precision_metric": s.ML_PRECISION_METRIC,
                } if s.USE_ML_VALUES else {"enabled": False}),
            },
        }

    @app.get("/weights")
    async def ep_weights():
        return ok_response(s.weight_codes)

    # ── _build_narrative ──────────────────────────────────────────────────────────

    def _build_narrative(payload: dict, date_str: str, day_flag: int, calc_type: int) -> list[str]:
        from request_runtime import check_deadline
        check_deadline()
        if not payload:
            return ["Нет данных для текущей даты."]
        target_date = _parse_date(date_str)
        if not target_date:
            return [f"Не удалось разобрать дату: {date_str!r}"]

        du       = timedelta(days=1) if day_flag else timedelta(hours=1)
        start_dt = target_date - du * s.SHIFT_WINDOW
        type_desc = {
            0: "Type = 0: учитывается и сумма свечей (T1), и вероятность экстремума.",
            1: "Type = 1: учитывается только сумма свечей (T1).",
            2: "Type = 2: учитывается только вероятность экстремума.",
        }.get(calc_type, f"Type = {calc_type}.")

        import re as _re
        _wc_pat = _re.compile(r'^[A-Za-z]*(\d+)_(\d+)_(-?\d+)$')

        groups: dict[tuple, dict] = {}
        unmatched: dict[str, float] = {}
        # Preserve the first matching context in insertion order, exactly as
        # the previous per-group scans did. This request-local index avoids
        # quadratic narrative work on the event loop; no snapshot is mutated.
        first_context = {}
        # Unmatched feature codes never consume context labels/occurrences.
        # Avoid scanning the entire historical index on this response path.
        if any(_wc_pat.match(wc) for wc in payload):
            for key, info in s.ctx_index.items():
                first_context.setdefault(key[0], info)

        for position, (wc, val) in enumerate(payload.items()):
            if position % 256 == 0:
                check_deadline()
            m = _wc_pat.match(wc)
            if not m:
                unmatched[wc] = val
                continue
            ctx_id = int(m.group(1))
            mode   = int(m.group(2))
            shift  = int(m.group(3))
            gk     = (ctx_id, shift)
            if gk not in groups:
                label = None
                if s.LABEL_FN:
                    try:
                        label = s.LABEL_FN((ctx_id,))
                    except Exception:
                        pass
                if not label:
                    label = s._label_cache.get(ctx_id)
                if not label:
                    info = first_context.get(ctx_id)
                    if info is not None:
                        label = _build_label_from_row(info, ctx_id)
                if not label:
                    label = f"ctx_id={ctx_id}"
                info = first_context.get(ctx_id)
                occ = info.get("occurrence_count", 0) if info is not None else 0
                groups[gk] = {"ctx_id": ctx_id, "shift": shift, "label": label,
                               "occ": occ, "t1": {}, "ext": {}}
            g = groups[gk]
            if mode == 0:   g["t1"][wc]  = val
            elif mode == 1: g["ext"][wc] = val

        if not groups and not unmatched:
            return ["Нет событий для декодирования."]

        sorted_groups = sorted(groups.values(), key=lambda g: (-g["shift"], g["ctx_id"]))
        n        = len(sorted_groups)
        evt_word = _pluralize_n(n, ("событие", "события", "событий"))
        lines: list[str] = []
        lines.append(
            f"Окно поиска: {start_dt.strftime('%Y-%m-%d %H:%M')} — "
            f"{target_date.strftime('%Y-%m-%d %H:%M')}. Найдено {n} {evt_word}.")
        lines.append("")

        for i, g in enumerate(sorted_groups, 1):
            if i % 256 == 0:
                check_deadline()
            lines.append(f'{i}. "{g["label"]}" — {_shift_label(g["shift"], day_flag)}')

        lines.append("")
        lines.append(type_desc)
        lines.append("")

        for i, g in enumerate(sorted_groups, 1):
            if i % 256 == 0:
                check_deadline()
            tl      = _shift_label(g["shift"], day_flag)
            t1_sum  = round(sum(g["t1"].values()),  6) if g["t1"]  else None
            ext_sum = round(sum(g["ext"].values()), 6) if g["ext"] else None
            lines.append(f'Событие {i}. "{g["label"]}", {tl}.')
            hist_parts = [f"В истории это событие повторялось {g['occ']} раз(а)"]
            if t1_sum is not None and calc_type in (0, 1):
                hist_parts.append(f"сумма свечей (T1) = {t1_sum}")
            if ext_sum is not None and calc_type in (0, 2):
                hist_parts.append(f"вероятность экстремума = {ext_sum}")
            lines.append(", ".join(hist_parts) + ".")
            codes = [f"{wc}: {v}" for wc, v in {**g["t1"], **g["ext"]}.items()]
            if codes:
                lines.append("Веса: " + ", ".join(codes) + ".")
            lines.append("")

        if unmatched:
            lines.append(f"Прочие веса ({len(unmatched)}): " +
                         ", ".join(f"{k}: {v}" for k, v in list(unmatched.items())[:10]) +
                         ("..." if len(unmatched) > 10 else "") + ".")
        return lines

    # ── Cache freshness guard ────────────────────────────────────────────────

    def _cache_cutoff_dt() -> datetime:
        """Последний календарный момент, который разрешено хранить в values-cache.

        При CACHE_FRESH_LAG_DAYS=14 сегодня и предыдущие 13 календарных дней
        всегда считаются live и не читаются/не записываются в SUPER_* cache.
        Кеш разрешён до конца дня (today - 14 days) включительно.
        """
        cutoff_day = (datetime.now() - timedelta(days=s.CACHE_FRESH_LAG_DAYS)).date()
        return datetime.combine(cutoff_day, datetime.max.time())

    # ── /values ───────────────────────────────────────────────────────────────

    class _SnapshotChanged(RuntimeError):
        pass

    async def _cached_snapshot_values(pair, day, date, calc_type, calc_var, param):
        params = {'type': calc_type, 'var': calc_var, 'param': param}
        asof = _parse_date(date) if s.DATASET_SNAPSHOT_IDENTITY == 'causal_prefix' else None
        if s.DATASET_SNAPSHOT_IDENTITY == 'causal_prefix' and asof is None:
            raise ValueError('CAUSAL_PREFIX_REQUEST_DATE_INVALID')
        for attempt in range(3):
            if s.dynamic_cache_stale:
                raise RuntimeError('HISTORICAL_CACHE_STALE: invalidate historical cache before serving /values')
            revision = _values_params({}, asof=asof).get('__dataset_snapshot', s.snapshot_cache_revision)
            async def compute():
                return await _call_model(pair, day, date, calc_type=calc_type,
                    calc_var=calc_var, param=param, _snapshot_revision=revision,
                    _snapshot_asof=asof)
            try:
                response = await cached_values(
                    engine_vlad=s.engine_cache, service_url=s.service_url,
                    pair=pair, day=day, date=date,
                    extra_params=_values_params(params, asof=asof),
                    compute_fn=compute, node=s.NODE_NAME, table_name=s.cache_table,
                    compute_on_miss=bool(s.compute_worker),
                    miss_fn=(None if s.compute_worker else lambda: _proxy_values_to_brain1(
                        s, pair=pair, day=day, date=date, calc_type=calc_type,
                        calc_var=calc_var, param=param)),
                )
            except _SnapshotChanged:
                continue
            current_revision = _values_params({}, asof=asof).get('__dataset_snapshot', s.snapshot_cache_revision)
            if revision == current_revision and not s.dynamic_cache_stale:
                return response
        # A busy publisher can win every optimistic race. On a local compute
        # worker, take the existing read lease before selecting the cache key
        # and keep it through calculation AND cache publication. Bypass only
        # the inner child-task singleflight (it could wait behind a queued
        # writer while this task owns a read lease). The outer flight preserves
        # deduplication for concurrent requests entering this slow path.
        if not s.compute_worker:
            raise RuntimeError('Dataset changed repeatedly during cached prediction; retry request')

        async def stable_local_values():
            target_date = _parse_date(date)
            if target_date is not None:
                await _refresh_rates(_rates_table(pair, day), s)
            async with _model_read_slot():
                if s.dynamic_cache_stale:
                    raise RuntimeError('HISTORICAL_CACHE_STALE: invalidate historical cache before serving /values')
                async def compute():
                    revision = _values_params({}, asof=asof).get('__dataset_snapshot', s.snapshot_cache_revision)
                    return await _explanations.capture_call(
                        [pair, day, str(date), calc_type, calc_var, str(param)], revision,
                        lambda: _call_model_impl(pair, day, date, calc_type=calc_type,
                            calc_var=calc_var, param=param, _skip_refresh=True),
                        rates_table=_rates_table(pair, day),
                    )
                return await cached_values(
                    engine_vlad=s.engine_cache, service_url=s.service_url,
                    pair=pair, day=day, date=date,
                    extra_params=_values_params(params, asof=asof), compute_fn=compute,
                    node=s.NODE_NAME, table_name=s.cache_table,
                    compute_on_miss=True, singleflight=False,
                )

        response = await _run_live_singleflight(
            ('historical-stable', s.service_url, int(pair), int(day),
             str(date), int(calc_type), int(calc_var), str(param)), stable_local_values)
        # The endpoint attaches request-local narrative to the response.
        return dict(response)


    from brain_explanations.provenance import final_request, final_requested

    from request_runtime import request_budget, request_seconds

    @app.get("/values")
    @final_request
    @request_budget(lambda error: send_error_trace(error, node=s.NODE_NAME, script='get_values'),
                    timeout=lambda:s.VALUES_REQUEST_TIMEOUT, work_timeout=lambda:s.VALUES_WORK_TIMEOUT)
    async def ep_values(
        pair: int = Query(1), day: int = Query(1),
        date: str = Query(...),
        type: int = Query(0, ge=0, le=6),
        var:  int = Query(0),
        param: str = Query(""),
        _cache_hop: int = Query(0, ge=0, le=1, include_in_schema=False),
        _explain: bool = Query(False, include_in_schema=False),
        request: Request = None,
    ):
        if s.TYPES_RANGE and type not in s.TYPES_RANGE:
            return err_response(f"type={type} не входит в TYPES_RANGE={s.TYPES_RANGE}")
        if s.VAR_RANGE and var not in s.VAR_RANGE:
            return err_response(f"var={var} не входит в VAR_RANGE={s.VAR_RANGE}")
        try:
            if not s.compute_worker and _cache_hop:
                return err_response(
                    "Central cache proxy loop detected: upstream service is not a compute worker"
                )

            if s.init_cache_client:
                # No child snapshot revision, cutoff or model call is needed.
                # Preserve B1's full response, including empty values and details.
                return await _proxy_values_to_brain1(
                    s, pair=pair, day=day, date=date, calc_type=type,
                    calc_var=var, param=param, include_response=True,
                )

            # Последние CACHE_FRESH_LAG_DAYS календарных дней намеренно живут
            # вне persistent values-cache. Это исключает залипание старого {}
            # после того, как parser/enriched догоняет свежие даты.
            request_dt = _parse_date(date)
            if request_dt is None:
                return err_response(f"Invalid date format: {date!r}")
            if request_dt > _cache_cutoff_dt():
                async def _compute_fresh_value():
                    if s.compute_worker:
                        return await _call_model(
                            pair, day, date, calc_type=type, calc_var=var, param=param
                        )
                    return await _proxy_values_to_brain1(
                        s, pair=pair, day=day, date=date, calc_type=type,
                        calc_var=var, param=param,
                    )

                live_key = (
                    s.service_url, int(pair), int(day),
                    request_dt.isoformat(), int(type), int(var), str(param),
                    bool(s.compute_worker), final_requested(),
                )
                payload = await _run_live_singleflight(live_key, _compute_fresh_value)
                payload = payload or {}
                resp = ok_response(payload)
                resp["details"] = _build_narrative(
                    payload, date, 1 if day == 1 else 0, type
                )
                if _explanations.config.enabled:
                    await _explanations.attach_saved(resp, [pair, day, str(date), type, var, str(param)])
                return resp

            if s.dynamic_cache_stale:
                return err_response(
                    "HISTORICAL_CACHE_STALE: dataset changed in a cached period. "
                    "Invalidate service historical cache through the existing "
                    "cache administration path before serving cached /values."
                )
            resp = await _cached_snapshot_values(pair, day, date, type, var, param)
            if _explanations.config.enabled:
                await _explanations.attach_saved(resp, [pair, day, str(date), type, var, str(param)])
            payload = resp.get("payLoad") or {}
            resp["details"] = _build_narrative(payload, date, 1 if day == 1 else 0, type)
            return resp
        except Exception as e:
            send_error_trace(e, node=s.NODE_NAME, script="get_values")
            return err_response(str(e) or type(e).__name__+': service operation failed without a message')

    @app.post("/compute_batch")
    async def ep_compute_batch(
        dates: list[str],
        pair: int = Query(1), day: int = Query(1),
        type: int = Query(0), var: int = Query(0), param: str = Query(""),
    ):
        if not s.compute_worker:
            return err_response(
                "compute_batch недоступен: эта нода запущена в режиме COMPUTE_WORKER=0"
            )
        result = {}
        for date_str in dates:
            try:
                r = await _call_model(pair, day, date_str,
                                      calc_type=type, calc_var=var, param=param)
                result[date_str] = r or {}
            except Exception:
                result[date_str] = {}
        return result

    # ── Диагностика live-расчёта и утечки будущего ────────────────────────────

    _diagnostic_lock = asyncio.Lock()

    def _diag_dataset_date_bounds() -> tuple[datetime | None, datetime | None]:
        """Best-effort bounds for the loaded dataset, without model-specific SQL."""
        values: list[datetime] = []
        for row in s.dataset:
            if not isinstance(row, dict):
                continue
            raw = (
                row.get("event_time") or row.get("date_dt") or row.get("date")
                or row.get("event_date") or row.get("published_at")
            )
            if isinstance(raw, datetime):
                values.append(raw)
            elif isinstance(raw, str):
                parsed = _parse_date(raw)
                if parsed is not None:
                    values.append(parsed)
        if not values:
            return None, None
        return min(values), max(values)

    async def _diag_db_last_rate(table: str) -> datetime | None:
        try:
            async with s.engine_brain.connect() as conn:
                row = (await conn.execute(text(
                    f"SELECT MAX(`date`) FROM `{table}`"
                ))).fetchone()
            return row[0] if row and isinstance(row[0], datetime) else None
        except Exception:
            return None

    def _diag_result_summary(result: dict | None) -> dict:
        payload = result if isinstance(result, dict) else {}
        numeric = [float(v) for v in payload.values()
                   if isinstance(v, (int, float)) and not isinstance(v, bool)]
        return {
            "keys": len(payload),
            "sum": round(sum(numeric), 10) if numeric else 0.0,
            "min": min(numeric) if numeric else None,
            "max": max(numeric) if numeric else None,
            "nonzero": sum(1 for v in numeric if v != 0.0),
        }

    def _diag_compare(a: dict | None, b: dict | None, tol: float = 1e-12) -> dict:
        left = a if isinstance(a, dict) else {}
        right = b if isinstance(b, dict) else {}
        keys = sorted(set(left) | set(right))
        changed: list[dict] = []
        max_abs_delta = 0.0
        for key in keys:
            av = left.get(key)
            bv = right.get(key)
            if isinstance(av, (int, float)) and isinstance(bv, (int, float)):
                delta = abs(float(av) - float(bv))
                max_abs_delta = max(max_abs_delta, delta)
                if delta > tol:
                    changed.append({"key": key, "before": av, "after": bv,
                                    "abs_delta": delta})
            elif av != bv:
                changed.append({"key": key, "before": av, "after": bv,
                                "abs_delta": None})
        return {
            "equal": not changed,
            "changed_count": len(changed),
            "max_abs_delta": max_abs_delta,
            "changed_preview": changed[:20],
        }

    def _diag_t1_slot(table: str, target: datetime):
        """Return mutable T1 locations for one exact candle and their originals."""
        slots: list[tuple[str, object, object, object]] = []
        rates_map = s.rates.get(table) or {}
        if target in rates_map:
            slots.append(("dict", rates_map, target, rates_map[target]))

        np_r = s.np_rates.get(table)
        if np_r is not None and np_r.get("dates_ns") is not None:
            dates_ns = np_r["dates_ns"]
            idx = int(np.searchsorted(dates_ns, int(target.timestamp()), side="left"))
            if idx < len(dates_ns) and int(dates_ns[idx]) == int(target.timestamp()):
                slots.append(("np", np_r["t1"], idx, float(np_r["t1"][idx])))
        return slots

    def _diag_future_t1_slots(table: str, target: datetime, limit: int = 256):
        slots: list[tuple[str, object, object, object]] = []
        rates_map = s.rates.get(table) or {}
        for dt in sorted((d for d in rates_map if d > target))[:limit]:
            slots.append(("dict", rates_map, dt, rates_map[dt]))

        np_r = s.np_rates.get(table)
        if np_r is not None and np_r.get("dates_ns") is not None:
            dates_ns = np_r["dates_ns"]
            start = int(np.searchsorted(dates_ns, int(target.timestamp()), side="right"))
            end = min(len(dates_ns), start + limit)
            for idx in range(start, end):
                slots.append(("np", np_r["t1"], idx, float(np_r["t1"][idx])))
        return slots

    def _diag_write_slots(slots, seed: float) -> None:
        for pos, (_, owner, key, old) in enumerate(slots):
            # Deliberately extreme, deterministic values. They are restored in finally.
            value = seed + pos * 17.0
            owner[key] = value

    def _diag_restore_slots(slots) -> None:
        for _, owner, key, old in slots:
            owner[key] = old

    async def _diag_future_leak_one(
        pair: int, day: int, target: datetime,
        calc_type: int, calc_var: int, param: str,
    ) -> dict:
        table = _rates_table(pair, day)
        date_str = target.strftime("%Y-%m-%d %H:%M:%S")
        baseline = await _call_raw_model(
            pair, day, date_str, calc_type=calc_type, calc_var=calc_var,
            param=param, _skip_refresh=True,
        )

        target_slots = _diag_t1_slot(table, target)
        future_slots = _diag_future_t1_slots(table, target)

        target_mutated = None
        future_mutated = None
        try:
            _diag_write_slots(target_slots, 987654321.0)
            target_mutated = await _call_raw_model(
                pair, day, date_str, calc_type=calc_type, calc_var=calc_var,
                param=param, _skip_refresh=True,
            )
        finally:
            _diag_restore_slots(target_slots)

        try:
            _diag_write_slots(future_slots, -987654321.0)
            future_mutated = await _call_raw_model(
                pair, day, date_str, calc_type=calc_type, calc_var=calc_var,
                param=param, _skip_refresh=True,
            )
        finally:
            _diag_restore_slots(future_slots)

        target_cmp = _diag_compare(baseline, target_mutated)
        future_cmp = _diag_compare(baseline, future_mutated)
        passed = target_cmp["equal"] and future_cmp["equal"]
        return {
            "date": date_str,
            "table": table,
            "baseline": _diag_result_summary(baseline),
            "target_t1_locations": len(target_slots),
            "future_t1_locations": len(future_slots),
            "target_t1_mutation": target_cmp,
            "future_t1_mutation": future_cmp,
            "status": "PASS" if passed else "FAIL",
            "meaning": (
                "Результат не зависит от T1 целевой и будущих свечей."
                if passed else
                "Результат изменился после подмены недоступного T1: возможен просмотр в будущее."
            ),
        }

    @app.get("/diagnostics/timeframes")
    async def ep_diagnostics_timeframes(
        pair: int = Query(1),
        type: int = Query(0),
        var: int = Query(0),
        param: str | None = Query(
            None, description="param; если не указан, используется первый PARAM_RANGE"
        ),
        samples: int = Query(3, ge=1, le=24),
    ):
        """Direct live diagnostics for both H1 and D1, bypassing values-cache."""
        if pair not in _INSTRUMENTS:
            return err_response("Допустимые pair: 1, 3, 4")
        if not s.compute_worker:
            return err_response("Диагностика прямого model() недоступна на proxy-only ноде")

        effective_param = str(param) if param is not None else str((s.PARAM_RANGE or [""])[0])
        dataset_first, dataset_last = _diag_dataset_date_bounds()
        payload: dict[str, object] = {
            "service_id": s.SERVICE_ID,
            "framework_diagnostics_version": "21.1-param-aware",
            "service": s.NODE_NAME,
            "pair": pair,
            "type": type,
            "var": var,
            "param": effective_param,
            "param_source": "query" if param is not None else "PARAM_RANGE[0]",
            "dataset": {
                "rows": len(s.dataset),
                "first": dataset_first.isoformat(sep=" ") if dataset_first else None,
                "last": dataset_last.isoformat(sep=" ") if dataset_last else None,
                "ctx_index": len(s.ctx_index),
                "weights": len(s.weight_codes),
                "last_reload": s.last_reload.isoformat() if s.last_reload else None,
            },
            "frames": {},
        }

        async with _diagnostic_lock:
            for day_flag, frame_name in ((0, "hour"), (1, "day")):
                table = _rates_table(pair, day_flag)
                await _refresh_rates(table, s)
                rows = s.global_rates.get(table, [])
                ram_last = rows[-1]["date"] if rows else None
                db_last = await _diag_db_last_rate(table)
                targets = [r["date"] for r in rows[-samples:]] if rows else []
                checks = []
                for target in targets:
                    date_str = target.strftime("%Y-%m-%d %H:%M:%S")
                    try:
                        result = await _call_raw_model(
                            pair, day_flag, date_str,
                            calc_type=type, calc_var=var, param=effective_param,
                            _skip_refresh=True,
                        )
                        summary = _diag_result_summary(result)
                        summary.update({
                            "date": date_str,
                            "status": "OK" if summary["keys"] else "EMPTY",
                        })
                    except Exception as exc:
                        summary = {
                            "date": date_str, "status": "ERROR",
                            "error": f"{exc.__class__.__name__}: {exc}",
                        }
                    checks.append(summary)

                payload["frames"][frame_name] = {
                    "day_flag": day_flag,
                    "table": table,
                    "ram_rows": len(rows),
                    "ram_last": ram_last.isoformat(sep=" ") if ram_last else None,
                    "db_last": db_last.isoformat(sep=" ") if db_last else None,
                    "ram_matches_db": bool(ram_last and db_last and ram_last == db_last),
                    "checks": checks,
                    "empty_is_not_automatically_error": True,
                }
        return ok_response(payload)

    @app.get("/diagnostics/future_leak")
    async def ep_diagnostics_future_leak(
        pair: int = Query(1),
        type: int = Query(0),
        var: int = Query(0),
        param: str | None = Query(
            None, description="param; если не указан, используется первый PARAM_RANGE"
        ),
        samples: int = Query(3, ge=1, le=12),
    ):
        """Mutation test for target/future T1 on both hourly and daily frames."""
        if pair not in _INSTRUMENTS:
            return err_response("Допустимые pair: 1, 3, 4")
        if not s.compute_worker:
            return err_response("Диагностика прямого model() недоступна на proxy-only ноде")

        effective_param = str(param) if param is not None else str((s.PARAM_RANGE or [""])[0])
        report = {
            "service_id": s.SERVICE_ID,
            "framework_diagnostics_version": "21.1-param-aware",
            "service": s.NODE_NAME,
            "pair": pair,
            "type": type,
            "var": var,
            "param": effective_param,
            "param_source": "query" if param is not None else "PARAM_RANGE[0]",
            "frames": {},
            "warning": (
                "Endpoint временно подменяет T1 только под внутренним lock и всегда "
                "восстанавливает значения. Не запускайте несколько процессов uvicorn "
                "с общим портом во время проверки."
            ),
        }
        overall = True
        async with _diagnostic_lock:
            for day_flag, frame_name in ((0, "hour"), (1, "day")):
                table = _rates_table(pair, day_flag)
                await _refresh_rates(table, s)
                rows = s.global_rates.get(table, [])
                targets = [r["date"] for r in rows[-samples:]] if rows else []
                tests = []
                for target in targets:
                    try:
                        item = await _diag_future_leak_one(
                            pair, day_flag, target, type, var, effective_param,
                        )
                    except Exception as exc:
                        item = {
                            "date": target.strftime("%Y-%m-%d %H:%M:%S"),
                            "status": "ERROR",
                            "error": f"{exc.__class__.__name__}: {exc}",
                        }
                    if item.get("status") != "PASS":
                        overall = False
                    tests.append(item)
                report["frames"][frame_name] = {
                    "day_flag": day_flag,
                    "table": table,
                    "tests": tests,
                }
        report["status"] = "PASS" if overall else "FAIL"
        return ok_response(report)

    # ── fill_cache ────────────────────────────────────────────────────────────

    async def _start_fill(pairs_str: str, days_str: str,
                          date_from: str, date_to: str, batch_size: int,
                          param: str | None = None, *, planned_tasks=None, init_mode=False):
        if not s.cache_writer:
            return err_response(
                "fill_cache запрещён на дочерней ноде. Запустите его на Brain 1; "
                "дочерние ноды читают общий кеш из SUPER_* и проксируют MISS."
            )
        if s.fill_task and not s.fill_task.done():
            return err_response("Fill already running.")
        try:
            pl = [int(p.strip()) for p in pairs_str.split(",") if p.strip()]
            dl = [int(d.strip()) for d in days_str.split(",")  if d.strip()]
        except ValueError:
            return err_response("pairs и days — числа через запятую")
        if not all(p in {1, 3, 4} for p in pl):
            return err_response("Допустимые pair: 1 (EUR), 3 (BTC), 4 (ETH)")
        if not all(d in {0, 1} for d in dl):
            return err_response("Допустимые day: 0 (hourly), 1 (daily)")
        all_types  = list(s.TYPES_RANGE or [0, 1, 2, 3, 4])
        all_params = [param] if param is not None else list(s.PARAM_RANGE or [""])
        eff_from   = date_from if date_from.strip() else s.CACHE_DATE_FROM

        # Persistent cache никогда не строим внутри свежего окна. Даже если
        # caller передал date_to позднее, жёстко ограничиваем его D-N.
        cutoff_dt = _cache_cutoff_dt()
        requested_to = _parse_date(date_to) if date_to.strip() else None
        if date_to.strip() and requested_to is None:
            return err_response("Invalid date_to format")
        eff_to_dt = min(requested_to, cutoff_dt) if requested_to else cutoff_dt
        eff_to = eff_to_dt.strftime("%Y-%m-%d %H:%M:%S")

        eff_from_dt = _parse_date(eff_from)
        if eff_from_dt is None:
            return err_response("Invalid date_from format")
        if eff_from_dt > eff_to_dt:
            return err_response(
                f"date_from={eff_from} позже cache cutoff={eff_to}; "
                f"fresh_lag_days={s.CACHE_FRESH_LAG_DAYS}"
            )
        s.fill_cancel.clear()

        async def _run_fill():
            try:
                await _fill_worker(
                    pl, dl, eff_from, eff_to, all_types, all_params, batch_size,
                    planned_tasks=planned_tasks, init_mode=init_mode
                )
            except asyncio.CancelledError:
                s.fill_status.update(state="stopped", phase="stopped", finished_at=datetime.now().isoformat())
                raise
            except Exception as exc:
                import traceback as _tb
                s.fill_status.update({
                    "state": "error",
                    "error": repr(exc),
                    "finished_at": datetime.now().isoformat(),
                })
                log(
                    f" fill_cache crashed: {exc}\n{_tb.format_exc()}",
                    s.NODE_NAME, level="error", force=True,
                )

        s.fill_status = {"state": "starting"}
        s.fill_task = asyncio.create_task(
            _run_fill())
        return ok_response({
            "started":     True, "pairs": pl, "days": dl,
            "types":       all_types, "var_range": s.VAR_RANGE,
            "param_range": all_params,
            "batch_size":  batch_size, "date_from": eff_from,
            "date_to":     eff_to,
            "fresh_lag_days": s.CACHE_FRESH_LAG_DAYS,
            "slots_total": len(pl) * len(dl) * len(all_types) * len(s.VAR_RANGE) * len(all_params),
        })

    @app.get("/fill_cache")
    async def ep_fill_cache(
        pairs: str = Query("1,3,4"), days: str = Query("0,1"),
        date_from: str = Query(""), date_to: str = Query(""),
        batch_size: int = Query(300),
        param: str | None = Query(None, description="Один param; если не указан, используется PARAM_RANGE"),
    ):
        return await _start_fill(pairs, days, date_from, date_to, batch_size, param)

    @app.get("/fill_cache_day")
    async def ep_fill_cache_day(
        pairs: str = Query("1,3,4"),
        date_from: str = Query(""), date_to: str = Query(""),
        batch_size: int = Query(300),
        param: str | None = Query(None, description="Один param; если не указан, используется PARAM_RANGE"),
    ):
        return await _start_fill(pairs, "1", date_from, date_to, batch_size, param)

    @app.get("/fill_cache_hour")
    async def ep_fill_cache_hour(
        pairs: str = Query("1,3,4"),
        date_from: str = Query(""), date_to: str = Query(""),
        batch_size: int = Query(300),
        param: str | None = Query(None, description="Один param; если не указан, используется PARAM_RANGE"),
    ):
        return await _start_fill(pairs, "0", date_from, date_to, batch_size, param)

    @app.get("/fill_status")
    async def ep_fill_status():
        return ok_response(s.fill_status)

    @app.get("/fill_stop")
    async def ep_fill_stop():
        s.fill_cancel.set()
        return ok_response({"stopped": True})

    @app.get("/clear_cache")
    async def ep_clear_cache(
        pairs:        str  = Query("", description="Пары через запятую: 1,3,4 — пусто = все"),
        days:         str  = Query("", description="Таймфреймы: 0=hour,1=day — пусто = все"),
        date_from:    str  = Query("", description="От даты YYYY-MM-DD — пусто = без ограничения"),
        date_to:      str  = Query("", description="До даты YYYY-MM-DD — пусто = без ограничения"),
        types:        str  = Query("", description="type через запятую — пусто = все"),
        vars_:        str  = Query("", alias="vars", description="var через запятую — пусто = все"),
        params_:      str  = Query("", alias="params", description="param через запятую — пусто = все PARAM_RANGE"),
        also_backtest: bool = Query(False, description="Также очистить vlad_backtest_results_fw216snapshot1"),
        stop_fill:    bool  = Query(True,  description="Остановить fill_cache если запущен"),
    ):
        """
        Очищает кеш текущего сервиса (таблица vlad_values_cache_svcPORT).

        Параметры позволяют точечно удалить только нужный срез:
            /clear_cache                        — весь кеш сервиса
            /clear_cache?pairs=1&days=0         — только EUR/USD hour
            /clear_cache?date_from=2025-01-01   — с определённой даты
            /clear_cache?types=0&vars=0,1       — конкретные type/var слоты
            /clear_cache?params=currcir,wm2ns   — конкретные param
            /clear_cache?also_backtest=true     — + vlad_backtest_results_fw216snapshot1
        """
        if not s.cache_writer:
            return err_response(
                "clear_cache разрешён только на Brain 1; общий кеш находится в SUPER_*"
            )
        # ── Остановить fill если запущен ──────────────────────────────────────
        was_running = False
        if stop_fill and s.fill_status.get("state") == "running":
            s.fill_cancel.set()
            was_running = True
            # Даём воркеру секунду завершить текущий батч
            await asyncio.sleep(1.0)

        # ── Парсим фильтры ────────────────────────────────────────────────────
        pair_list  = [int(p.strip()) for p in pairs.split(",")  if p.strip().isdigit()]
        day_list   = [int(d.strip()) for d in days.split(",")   if d.strip().isdigit()]
        type_list  = [int(t.strip()) for t in types.split(",")  if t.strip().isdigit()]
        var_list   = [int(v.strip()) for v in vars_.split(",")  if v.strip().isdigit()]
        param_list = [p.strip() for p in params_.split(",") if p.strip()]

        dt_from = _parse_date(date_from) if date_from.strip() else None
        dt_to   = _parse_date(date_to)   if date_to.strip()   else None

        if dt_from and dt_to and dt_from > dt_to:
            return err_response("date_from не может быть позже date_to")

        # ── Строим WHERE для cache-таблицы ────────────────────────────────────
        def _build_where(extra_params: dict) -> tuple[str, dict]:
            clauses = ["service_url = :svc_url"]
            params  = {"svc_url": s.service_url, **extra_params}

            if pair_list:
                placeholders = ", ".join(f":pair{i}" for i in range(len(pair_list)))
                clauses.append(f"pair IN ({placeholders})")
                for i, p in enumerate(pair_list):
                    params[f"pair{i}"] = p

            if day_list:
                placeholders = ", ".join(f":day{i}" for i in range(len(day_list)))
                clauses.append(f"day_flag IN ({placeholders})")
                for i, d in enumerate(day_list):
                    params[f"day{i}"] = d

            if dt_from:
                clauses.append("date_val >= :dt_from")
                params["dt_from"] = dt_from
            if dt_to:
                clauses.append("date_val <= :dt_to")
                params["dt_to"] = dt_to

            # Фильтр по type/var/param через params_hash. Если param явно не
            # задан, точечный type/var-фильтр обязан охватить весь PARAM_RANGE.
            if type_list or var_list or param_list:
                t_range = type_list or list(s.TYPES_RANGE or [0])
                v_range = var_list  or list(s.VAR_RANGE or [0])
                p_range = param_list or list(s.PARAM_RANGE or [""])
                if s.DATASET_SNAPSHOT_IDENTITY == 'causal_prefix':
                    # Causal keys vary by date. Filter their stored semantic slot
                    # fields instead of applying one global snapshot hash.
                    for field_name, values, prefix in (
                        ("type", t_range, "ct"),
                        ("var", v_range, "cv"),
                        ("param", p_range, "cp"),
                    ):
                        marks = []
                        for i, value in enumerate(values):
                            key = f"{prefix}{i}"
                            marks.append(f":{key}")
                            params[key] = value
                        expression = (
                            f"JSON_UNQUOTE(JSON_EXTRACT(CASE WHEN JSON_VALID(params_json) "
                            f"THEN params_json ELSE '{{}}' END, '$.{field_name}'))"
                        )
                        if field_name in ("type", "var"):
                            expression = f"CAST({expression} AS SIGNED)"
                        clauses.append(f"{expression} IN ({', '.join(marks)})")
                else:
                    hashes  = [
                        _values_hash({"type": t, "var": v, "param": prm})
                        for t in t_range for v in v_range for prm in p_range
                    ]
                    placeholders = ", ".join(f":ph{i}" for i in range(len(hashes)))
                    clauses.append(f"params_hash IN ({placeholders})")
                    for i, h in enumerate(hashes):
                        params[f"ph{i}"] = h

            return " AND ".join(clauses), params

        deleted_cache     = 0
        deleted_backtest  = 0
        errors: list[str] = []

        # ── Удаляем из cache-таблицы ──────────────────────────────────────────
        try:
            where, params = _build_where({})
            async with s.engine_cache.begin() as conn:
                res = await conn.execute(
                    text(f"DELETE FROM `{s.cache_table}` WHERE {where}"), params
                )
                deleted_cache = res.rowcount
            if not (pair_list or day_list or dt_from or dt_to or
                    type_list or var_list or param_list):
                s.dynamic_cache_stale = False
        except Exception as e:
            errors.append(f"cache: {e}")
            log(f"   clear_cache error: {e}", s.NODE_NAME, level="error")

        # ── Опционально — backtest results ────────────────────────────────────
        if also_backtest:
            try:
                # vlad_backtest_results_fw216snapshot1 фильтруется аналогично, без date_val
                clauses = ["service_url = :svc_url"]
                params2: dict = {"svc_url": s.service_url}
                if pair_list:
                    pls = ", ".join(f":pair{i}" for i in range(len(pair_list)))
                    clauses.append(f"pair IN ({pls})")
                    for i, p in enumerate(pair_list):
                        params2[f"pair{i}"] = p
                if day_list:
                    pls = ", ".join(f":day{i}" for i in range(len(day_list)))
                    clauses.append(f"day_flag IN ({pls})")
                    for i, d in enumerate(day_list):
                        params2[f"day{i}"] = d
                if type_list or var_list or param_list:
                    t_range = type_list or list(s.TYPES_RANGE or [0])
                    v_range = var_list  or list(s.VAR_RANGE or [0])
                    p_range = param_list or list(s.PARAM_RANGE or [""])
                    hashes  = [
                        _values_hash({"type": t, "var": v, "param": prm})
                        for t in t_range for v in v_range for prm in p_range
                    ]
                    pls = ", ".join(f":ph{i}" for i in range(len(hashes)))
                    clauses.append(f"params_hash IN ({pls})")
                    for i, h in enumerate(hashes):
                        params2[f"ph{i}"] = h
                where2 = " AND ".join(clauses)
                async with s.engine_vlad.begin() as conn:
                    res = await conn.execute(
                        text(f"DELETE FROM vlad_backtest_results_fw216snapshot1 WHERE {where2}"), params2
                    )
                    deleted_backtest = res.rowcount
            except Exception as e:
                errors.append(f"backtest: {e}")
                log(f"   clear_cache backtest error: {e}", s.NODE_NAME, level="error")

        # ── Сбрасываем ML-кеш если чистим всё ────────────────────────────────
        if not pair_list and not day_list and not dt_from and not dt_to \
                and not type_list and not var_list and not param_list:
            s._ml_active_cache.clear()
            if s.reverse_store:
                s.reverse_store.clear_universe_cache()

        log(
            f" clear_cache: удалено {deleted_cache} записей кеша"
            + (f", {deleted_backtest} backtest" if also_backtest else "")
            + (f" | фильтры: pairs={pair_list or 'all'} days={day_list or 'all'}"
               f" dates=[{dt_from or '*'} → {dt_to or '*'}]"
               f" types={type_list or 'all'} vars={var_list or 'all'}"
               f" params={param_list or 'all'}" if any(
                   [pair_list, day_list, dt_from, dt_to, type_list, var_list, param_list]) else " (полная очистка)"),
            s.NODE_NAME, force=True,
        )

        payload: dict = {
            "service_url":      s.service_url,
            "cache_table":      s.cache_table,
            "deleted_cache":    deleted_cache,
            "deleted_backtest": deleted_backtest,
            "fill_was_running": was_running,
            "filters": {
                "pairs":     pair_list  or "all",
                "days":      day_list   or "all",
                "date_from": dt_from.isoformat() if dt_from else None,
                "date_to":   dt_to.isoformat()   if dt_to   else None,
                "types":     type_list  or "all",
                "vars":      var_list   or "all",
                "params":    param_list or "all",
            },
        }
        if errors:
            payload["errors"] = errors
        return ok_response(payload)

    @app.get("/reload")
    async def ep_reload():
        try:
            async with _rebuild_lock:
                async with _snapshot_check_lock:
                    async with _model_state_gate.write():
                        await _preload()
            return ok_response({"reloaded_at": s.last_reload.isoformat()})
        except Exception as e:
            send_error_trace(e, s.NODE_NAME, "reload")
            return err_response(str(e))

    @app.get("/rebuild_index")
    async def ep_rebuild_index():
        if not _rebuild_supported():
            return err_response(
                "Rebuild не настроен. "
                "Добавь context_idx.py + weights.py (старый стиль) "
                "или enrich_dataset() + ENRICHED_TABLE в model.py (новый стиль).")
        result = await _do_rebuild()
        if "error" in result:
            return err_response(result["error"])
        return ok_response(result)

    @app.get("/patch")
    async def ep_patch():
        try:
            async with s.engine_vlad.begin() as conn:
                res = await conn.execute(text(
                    "SELECT version FROM version_microservice WHERE microservice_id=:id"),
                    {"id": s.SERVICE_ID})
                row = res.fetchone()
                if not row:
                    return err_response(f"SID {s.SERVICE_ID} not found")
                old = row[0]
                new = old + 1
                await conn.execute(text(
                    "UPDATE version_microservice SET version=:v WHERE microservice_id=:id"),
                    {"v": new, "id": s.SERVICE_ID})
            return {"status": "ok", "from": old, "to": new}
        except Exception as e:
            return err_response(str(e))

    @app.get("/backtest")
    async def ep_backtest(
        pairs: str = Query("1,3,4"), days: str = Query("0,1"),
        tier:  int = Query(0, ge=0, le=1),
        date_from: str = Query(""), date_to: str = Query(""),
        type:  int = Query(0), var: int = Query(-1),
        param: str | None = Query(None, description="Один param; если не указан, используется PARAM_RANGE"),
    ):
        try:
            pl = [int(p.strip()) for p in pairs.split(",") if p.strip()]
            dl = [int(d.strip()) for d in days.split(",")  if d.strip()]
        except ValueError:
            return err_response("pairs и days — числа через запятую")
        if not pl or not dl:
            return err_response("pairs и days не могут быть пустыми")

        df = _parse_date(date_from) if date_from.strip() else _parse_date(s.CACHE_DATE_FROM)
        dt = _parse_date(date_to)   if date_to.strip()   else datetime.now()
        if df is None or dt is None:
            return err_response("Invalid date format")

        vars_to_run = s.VAR_RANGE if var == -1 else [var]
        params_to_run = [param] if param is not None else list(s.PARAM_RANGE or [""])
        all_results = {}

        for bt_pair in pl:
            for bt_day in dl:
                key = f"pair={bt_pair} day={'d' if bt_day else 'h'}"
                all_results[key] = {}
                for v in vars_to_run:
                    for prm in params_to_run:
                        result_key = (f"var={v}" if len(params_to_run) == 1
                                      else f"var={v} param={prm!r}")
                        try:
                            all_results[key][result_key] = await _backtest(
                                bt_pair, bt_day, tier,
                                {"type": type, "var": v, "param": prm}, df, dt)
                        except Exception as e:
                            all_results[key][result_key] = {"error": str(e)}
                try:
                    await _upsert_summary(bt_pair, bt_day, tier, df, dt)
                except Exception as e:
                    log(f"   summary pair={bt_pair} day={bt_day}: {e}",
                        s.NODE_NAME, level="warning")

        return ok_response({
            "framework_version": FRAMEWORK_VERSION,
            "pairs": pl, "days": dl, "tier": tier,
            "date_from": df.isoformat(), "date_to": dt.isoformat(),
            "vars": vars_to_run, "params": params_to_run,
            "requested_slots": [
                {
                    "type": int(type), "var": int(v), "param": str(prm),
                    "params_hash": _values_hash({"type": int(type), "var": int(v), "param": str(prm)}),
                }
                for v in vars_to_run for prm in params_to_run
            ],
            "results": all_results,
        })

    @app.get("/summary")
    async def ep_summary(pair: int = Query(-1), day: int = Query(-1),
                         tier: int = Query(-1)):
        conds  = ["service_url=:url", "snapshot_revision=:revision"]
        params = {"url": s.service_url, "revision": s.snapshot_cache_revision}
        if pair >= 0: conds.append("pair=:pair");    params["pair"] = pair
        if day  >= 0: conds.append("day_flag=:day"); params["day"]  = day
        if tier >= 0: conds.append("tier=:tier");    params["tier"] = tier
        try:
            async with s.engine_vlad.connect() as conn:
                res = await conn.execute(text(
                    f"SELECT model_id,pair,day_flag,tier,date_from,date_to,"
                    f"total_combinations,best_score,avg_score,"
                    f"best_accuracy,avg_accuracy,best_params_json,computed_at "
                    f"FROM vlad_backtest_summary_fw216snapshot1 WHERE {' AND '.join(conds)} "
                    f"ORDER BY computed_at DESC"), params)
                rows = []
                for r in res.mappings().all():
                    rows.append({
                        "model_id": r["model_id"], "pair": r["pair"],
                        "day_flag": r["day_flag"], "tier": r["tier"],
                        "date_from": r["date_from"].isoformat() if r["date_from"] else None,
                        "date_to":   r["date_to"].isoformat()   if r["date_to"]   else None,
                        "total_combinations": r["total_combinations"],
                        "best_score":    float(r["best_score"]),
                        "avg_score":     float(r["avg_score"]),
                        "best_accuracy": float(r["best_accuracy"]),
                        "avg_accuracy":  float(r["avg_accuracy"]),
                        "best_params":   _json.loads(r["best_params_json"])
                                         if r["best_params_json"] else None,
                        "computed_at":   r["computed_at"].isoformat()
                                         if r["computed_at"] else None,
                    })
            return ok_response(rows)
        except Exception as e:
            return err_response(str(e))

    @app.get("/pretest")
    async def ep_pretest():
        log(" PRETEST START", s.NODE_NAME, force=True)
        model_path = os.path.join(os.path.dirname(os.path.abspath(
            sys.modules[model_module.__name__].__file__)), "model.py")

        # ── Тест 1: синтаксис model.py ────────────────────────────────────────
        try:
            import ast as _ast
            with open(model_path, "r", encoding="utf-8") as f:
                _ast.parse(f.read())
        except SyntaxError as e:
            return {"status": "error",
                    "error": f"[Тест 1 — Синтаксис] строка {e.lineno}: {e.msg}"}
        except OSError:
            pass
        log("   Тест 1: синтаксис model.py OK", s.NODE_NAME, force=True)

        # ── Тест 2: структура model() на одной дате ───────────────────────────
        _eur_rows = s.global_rates.get(s.RATES_TABLE, [])
        if not _eur_rows:
            return {"status": "error",
                    "error": "[Тест 2 — Структура] global_rates пустой"}
        if not s.dataset:
            return {"status": "error",
                    "error": "[Тест 2 — Структура] dataset пустой"}

        _ds_dates2 = sorted(e["date"] for e in s.dataset if e.get("date") is not None)
        _mid2      = _ds_dates2[len(_ds_dates2) // 2]
        _eur_dts2  = [r["date"] for r in _eur_rows]
        _td2       = next((d for d in _eur_dts2 if d >= _mid2),
                          _eur_rows[-1]["date"] if _eur_rows else _mid2)
        _rf2  = _eur_rows[:bisect.bisect_right(_eur_dts2, _td2)]
        _ds2  = _filter_dataset_lte(_td2, s)

        dataset_index_dict2 = None
        if s.model_needs_index:
            _np2 = s.np_rates.get(s.RATES_TABLE) or s.np_simple_rates
            dataset_index_dict2 = {
                "dates": s.dataset_dates,
                "by_key": s.dataset_by_key,
                "native_snapshot_token": s.dataset_by_key,
                "key_dates": s.dataset_key_dates,
                "key_field": s.dataset_key_field,
                "np_rates": _np2,
                "ctx_index": s.ctx_index,
                "url_map": s.url_map,
                "dataset_timestamps": getattr(s, "_dataset_ts_arr", None),
                "full_dataset": s.dataset,
                "_standard_events_by_type": s._standard_events_by_type,
                "rates_table": s.RATES_TABLE,
                "execution_scope": "pretest",
            }

        _pretest_params = list(s.PARAM_RANGE or [""])
        _pretest_var = (s.VAR_RANGE or [0])[0]
        _res2_counts: dict[str, int] = {}
        for _param2 in _pretest_params:
            try:
                _res2 = await _run_model_guarded(
                    s.model_fn,
                    rates=_rf2, dataset=_ds2, date=_td2,
                    type=0, var=_pretest_var, param=_param2,
                    dataset_index=dataset_index_dict2,
                )
                _res2, _ = _extract_detail(_res2)
            except Exception as _e2:
                return {"status": "error",
                        "error": f"[Тест 2 — Структура] param={_param2!r}: model() exception: {_e2}"}

            if _res2 is None:
                return {"status": "error",
                        "error": f"[Тест 2 — Структура] param={_param2!r}: model() вернул None"}
            if not isinstance(_res2, dict):
                return {"status": "error",
                        "error": f"[Тест 2 — Структура] param={_param2!r}: ожидается dict, получен {type(_res2).__name__}"}
            for _k2, _v2 in _res2.items():
                if not isinstance(_k2, str):
                    return {"status": "error",
                            "error": f"[Тест 2 — Структура] param={_param2!r}: ключ {_k2!r} не str"}
                if not isinstance(_v2, (int, float)) or _v2 != _v2 or abs(_v2) == float("inf"):
                    return {"status": "error",
                            "error": f"[Тест 2 — Структура] param={_param2!r}: значение '{_k2}' не конечный float"}
            _res2_counts[str(_param2)] = len(_res2)
        log(f"   Тест 2: структура model() OK — params={_res2_counts}",
            s.NODE_NAME, force=True)

        # ── Тест 3: 10 случайных дат по каждому из 6 инструментов (≥90%) ─────
        _instr_dates: dict[str, list] = {
            tbl: [r["date"] for r in s.global_rates.get(tbl, [])]
            for tbl in sum([[v["hour"], v["day"]] for v in _INSTRUMENTS.values()], [])
        }

        _pt3_date_start: datetime = datetime(2025, 1, 15)
        try:
            async with s.engine_brain.connect() as _conn_pt3:
                _row_pt3 = (await _conn_pt3.execute(
                    text("SELECT `date` FROM `brain_models` WHERE `id` = :sid LIMIT 1"),
                    {"sid": s.SERVICE_ID})).fetchone()
                if _row_pt3 and _row_pt3[0] is not None:
                    _val = _row_pt3[0]
                    _pt3_date_start = (_val if isinstance(_val, datetime)
                                       else datetime(_val.year, _val.month, _val.day))
                    log(f"  [Тест 3] date_start из brain_models: {_pt3_date_start.date()}",
                        s.NODE_NAME, force=True)
        except Exception as _e_pt3:
            log(f"  [Тест 3] brain_models недоступна ({_e_pt3}), фолбэк 2025-01-15",
                s.NODE_NAME, level="warning", force=True)

        _tasks3: list = []
        _coros3: list = []

        for _pid3, _tfs3 in _INSTRUMENTS.items():
            for _tf3, _tbl3 in _tfs3.items():
                _dts3  = _instr_dates.get(_tbl3, [])
                _day3  = 1 if _tf3 == "day" else 0
                _rows3 = s.global_rates.get(_tbl3, [])
                if not _dts3:
                    continue

                # ── пул дат: только те, где модель уже «прогрелась» ──────
                # Требуем минимум _MIN_CTX3 свечей контекста до тестовой даты,
                # чтобы не попадать на "холодный старт" начала истории.
                _MIN_CTX3 = 50
                _pool3 = [
                    d for i, d in enumerate(_dts3)
                    if d >= _pt3_date_start and i >= _MIN_CTX3
                ]
                # Фолбэк: мало данных — берём последние 75% дат от date_start
                if len(_pool3) < 10:
                    _base3 = [d for d in _dts3 if d >= _pt3_date_start] or list(_dts3)
                    _pool3 = _base3[max(0, len(_base3) // 4):]

                # ── стратифицированный сэмплинг ───────────────────────────
                # Делим пул на 10 временны́х бакетов, берём 1 дату из каждого.
                # Гарантирует равномерное покрытие всей истории и убирает
                # нестабильность результатов между запусками.
                _n3 = min(10, len(_pool3))
                if _n3 == 0:
                    continue
                if len(_pool3) >= _n3 * 2:
                    _bsz3 = len(_pool3) // _n3
                    _sample3 = sorted([
                        random.choice(_pool3[_i3 * _bsz3: (_i3 + 1) * _bsz3])
                        for _i3 in range(_n3)
                    ])
                else:
                    _sample3 = sorted(
                        random.sample(_pool3, _n3) if len(_pool3) >= _n3 else _pool3
                    )
                # ─────────────────────────────────────────────────────────

                log(f"  [Тест 3] pair{_pid3}/{_tf3}: {len(_sample3)} дат "
                    f"(от {_sample3[0].date() if _sample3 else '—'} "
                    f"до {_sample3[-1].date() if _sample3 else '—'})...",
                    s.NODE_NAME, force=True)

                for _td3 in _sample3:
                    _rf3 = _rows3[:bisect.bisect_right(_dts3, _td3)]
                    _ds3 = _filter_dataset_lte(_td3, s)

                    dataset_index_dict3 = None
                    if s.model_needs_index:
                        _np3 = s.np_rates.get(_tbl3) or s.np_simple_rates
                        dataset_index_dict3 = {
                            "dates": s.dataset_dates,
                            "by_key": s.dataset_by_key,
                            "native_snapshot_token": s.dataset_by_key,
                            "key_dates": s.dataset_key_dates,
                            "key_field": s.dataset_key_field,
                            "np_rates": _np3,
                            "ctx_index": s.ctx_index,
                            "url_map": s.url_map,
                            "dataset_timestamps": getattr(s, "_dataset_ts_arr", None),
                            "full_dataset": s.dataset,
                "_standard_events_by_type": s._standard_events_by_type,
                            "rates_table": _tbl3,
                        }

                    for _param3 in _pretest_params:
                        def _mk3(_r=_rf3, _d=_ds3, _t=_td3,
                                 _di=dataset_index_dict3, _p=_param3, _v=_pretest_var):
                            res, _ = _extract_detail(
                                s.model_fn(
                                    rates=_r, dataset=_d, date=_t,
                                    type=0, var=_v, param=_p,
                                    dataset_index=_di,
                                )
                            )
                            # PRETEST_ALLOW_EMPTY=True: модель объявила, что {} —
                            # валидный ответ (напр. стратегия с состоянием FLAT).
                            # Считаем успехом любой dict, включая пустой.
                            # PRETEST_ALLOW_EMPTY=False (умолчание): обычный
                            # микросервис обязан возвращать непустой dict — {}
                            # считается провалом.
                            _allow_empty = getattr(model_module, "PRETEST_ALLOW_EMPTY", False)
                            if _allow_empty:
                                return res is not None and isinstance(res, dict)
                            return bool(res)

                        _tasks3.append((_pid3, _tf3, _param3))
                        _coros3.append(_run_model_guarded(_mk3))

        _results3    = await asyncio.gather(*_coros3, return_exceptions=True)
        _instr_counts: dict = {}
        for (_pid3, _tf3, _param3), _r3 in zip(_tasks3, _results3):
            key = (_pid3, _tf3, _param3)
            if key not in _instr_counts:
                _instr_counts[key] = [0, 0]
            _instr_counts[key][1] += 1
            if isinstance(_r3, Exception):
                log(f"     pair{_pid3}/{_tf3} param={_param3!r}: {_r3}",
                    s.NODE_NAME, level="warning")
            elif _r3:
                _instr_counts[key][0] += 1

        _failures3: list = []
        for (_pid3, _tf3, _param3), (_ne3, _tot3) in _instr_counts.items():
            _cov3 = _ne3 / _tot3 if _tot3 else 0
            _ok3  = _cov3 >= 0.90
            log(f"  {chr(9989) if _ok3 else chr(10060)} pair{_pid3}/{_tf3} "
                f"param={_param3!r}: {_ne3}/{_tot3} ({_cov3:.0%}) без ошибки, порог 90%",
                s.NODE_NAME, force=True)
            if not _ok3:
                _failures3.append(
                    f"pair{_pid3}/{_tf3} param={_param3!r}: "
                    f"{_ne3}/{_tot3} ({_cov3:.0%}) < 90%"
                )

        if _failures3:
            log(f" PRETEST FAILED: {_failures3}", s.NODE_NAME, force=True)
            return {"status": "error",
                    "error": f"[Тест 3 — Покрытие] {' | '.join(_failures3)}"}

        # ── Тест 4: rebuild_index ─────────────────────────────────────────────
        _has_any_rebuild4 = _rebuild_supported()
        if _has_any_rebuild4:
            log("  [Тест 4] проверяем rebuild_index...", s.NODE_NAME, force=True)
            try:
                _rb4 = await _do_rebuild()
                if "error" in _rb4:
                    log(f" Тест 4: rebuild вернул ошибку: {_rb4['error']}",
                        s.NODE_NAME, force=True)
                    return {"status": "error",
                            "error": f"[Тест 4 — Rebuild] {_rb4['error']}"}

                if s.ENRICHED_TABLE:
                    _idx_table = f"{s.ENRICHED_TABLE}_indexes"
                    try:
                        async with s.engine_vlad.connect() as _conn4:
                            _cnt4 = (await _conn4.execute(
                                text(f"SELECT COUNT(*) FROM `{_idx_table}`")
                            )).scalar()
                        if not _cnt4:
                            return {"status": "error",
                                    "error": f"[Тест 4 — Rebuild] {_idx_table} пуста после rebuild"}
                        log(f"   Тест 4: {_idx_table} — {_cnt4} строк",
                            s.NODE_NAME, force=True)
                    except Exception as _e4chk:
                        return {"status": "error",
                                "error": f"[Тест 4 — Rebuild] проверка {_idx_table}: {_e4chk}"}

                log(f"   Тест 4: rebuild OK — "
                    f"ctx={_rb4.get('ctx_total')} "
                    f"weights={_rb4.get('weights_total')} "
                    f"enrich={_rb4.get('enrich')} "
                    f"indexer={_rb4.get('dataset_indexer')}",
                    s.NODE_NAME, force=True)
            except Exception as _e4:
                log(f" Тест 4: exception: {_e4}", s.NODE_NAME, force=True)
                return {"status": "error", "error": f"[Тест 4 — Rebuild] {_e4}"}
        else:
            log("   Тест 4: rebuild не настроен, пропуск", s.NODE_NAME, force=True)

        log(" PRETEST OK", s.NODE_NAME, force=True)
        return {"status": "ok", "framework_version": FRAMEWORK_VERSION,
                "param_range": list(s.PARAM_RANGE or [""])}

    @app.get("/posttest")
    async def ep_posttest(
        pairs: str = Query("1,3,4"), days: str = Query("0,1"),
        date_from: str = Query(""), date_to: str = Query(""),
        type: int = Query(0), var: int = Query(-1),
        param: str | None = Query(
            None, description="Один param; если не указан, используется PARAM_RANGE"
        ),
    ):
        """
        Проверяет фактически заполненный values-cache.

        v21.1: posttest больше не смешивает произвольные type/var/param строки.
        По умолчанию берётся указанный type, все VAR_RANGE и все PARAM_RANGE;
        для каждого params_hash возвращается отдельный slot, а legacy-поля
        data/values/sync/hole/history считаются по агрегату выбранных slot-ов.
        """
        try:
            pl = [int(p.strip()) for p in pairs.split(",") if p.strip()]
            dl = [int(d.strip()) for d in days.split(",") if d.strip()]
        except ValueError:
            return err_response("pairs и days — числа через запятую")
        if not pl or not dl:
            return err_response("pairs и days не могут быть пустыми")
        if not all(p in _INSTRUMENTS for p in pl):
            return err_response("Допустимые pair: 1, 3, 4")
        if not all(d in (0, 1) for d in dl):
            return err_response("Допустимые day: 0, 1")

        dt_from = _parse_date(date_from) if date_from.strip() else _parse_date(s.CACHE_DATE_FROM)
        dt_to   = _parse_date(date_to)   if date_to.strip()   else datetime.now()
        if dt_from is None or dt_to is None:
            return err_response("Invalid date format")

        vars_to_run = (list(s.VAR_RANGE or [0]) if var == -1 else [var])
        params_to_run = ([str(param)] if param is not None
                         else [str(v) for v in (s.PARAM_RANGE or [""])])
        slot_specs = []
        for v in vars_to_run:
            for prm in params_to_run:
                extra = {"type": int(type), "var": int(v), "param": str(prm)}
                slot_specs.append({
                    "type": int(type), "var": int(v), "param": str(prm),
                    "hash": _values_hash(extra),
                    "key": f"type={int(type)} var={int(v)} param={str(prm)!r}",
                })

        async def _process_pair_tf(pair_id: int, day_flag: int) -> dict:
            tf_name = "day" if day_flag else "hour"
            table = _rates_table(pair_id, day_flag)
            all_rows = s.global_rates.get(table, [])
            rows = [r for r in all_rows
                    if r["date"] >= dt_from and r["date"] <= dt_to]

            slot_by_hash = {spec["hash"]: spec for spec in slot_specs}
            slot_by_params = {
                _params_hash({"type": spec["type"], "var": spec["var"], "param": spec["param"]}): spec
                for spec in slot_specs
            }
            per_slot: dict[str, dict] = {
                spec["key"]: {
                    "params": {"type": spec["type"], "var": spec["var"], "param": spec["param"]},
                    "data_lengths": [],
                    "plus": 0, "minus": 0,
                    "signals": {},
                } for spec in slot_specs
            }
            all_lengths: list[int] = []
            plus_cnt = minus_cnt = 0
            cache_signals: dict[datetime, tuple[bool, float]] = {}

            query_params = {"url": s.service_url, "pair": pair_id, "day": day_flag,
                            "df": dt_from, "dt": dt_to}
            ph_marks = []
            for i, spec in enumerate(slot_specs):
                name = f"ph{i}"
                ph_marks.append(f":{name}")
                query_params[name] = spec["hash"]

            try:
                async with s.engine_cache.connect() as conn:
                    if s.DATASET_SNAPSHOT_IDENTITY == 'causal_prefix':
                        res = await conn.execute(text(f"""
                            SELECT params_hash, date_val, result_json, params_json
                            FROM `{s.cache_table}`
                            WHERE service_url=:url AND pair=:pair AND day_flag=:day
                              AND date_val >= :df AND date_val <= :dt
                              AND params_json IS NOT NULL
                            ORDER BY date_val
                        """), {"url": s.service_url, "pair": pair_id, "day": day_flag,
                               "df": dt_from, "dt": dt_to})
                        cache_rows = res.fetchall()
                    else:
                        res = await conn.execute(text(f"""
                            SELECT params_hash, date_val, result_json
                            FROM `{s.cache_table}`
                            WHERE service_url=:url AND pair=:pair AND day_flag=:day
                              AND params_hash IN ({','.join(ph_marks)})
                              AND date_val >= :df AND date_val <= :dt
                            ORDER BY date_val
                        """), query_params)
                        cache_rows = res.fetchall()
                    for row in cache_rows:
                        p_hash, dt_val, rj_str = row[:3]
                        if s.DATASET_SNAPSHOT_IDENTITY == 'causal_prefix':
                            try:
                                stored_params = _json.loads(row[3])
                                stored_params.pop('__dataset_snapshot', None)
                                if p_hash != _values_hash(stored_params, asof=dt_val):
                                    continue
                                spec = slot_by_params.get(_params_hash(stored_params))
                            except (TypeError, ValueError, AttributeError):
                                continue
                        else:
                            spec = slot_by_hash.get(p_hash)
                        if spec is None:
                            continue
                        slot = per_slot[spec["key"]]
                        try:
                            rj = _rj_decode(rj_str)
                        except Exception:
                            rj = {}

                        if rj:
                            ln = len(rj)
                            all_lengths.append(ln)
                            slot["data_lengths"].append(ln)

                        signal = 0.0
                        for value in rj.values():
                            try:
                                fv = float(value)
                            except Exception:
                                continue
                            signal += fv
                            if fv > 0:
                                plus_cnt += 1
                                slot["plus"] += 1
                            elif fv < 0:
                                minus_cnt += 1
                                slot["minus"] += 1

                        slot["signals"][dt_val] = (bool(rj), signal)
                        prev_non_empty, prev_signal = cache_signals.get(dt_val, (False, 0.0))
                        cache_signals[dt_val] = (
                            prev_non_empty or bool(rj),
                            prev_signal + signal,
                        )
            except Exception as e:
                log(f"   posttest cache {pair_id}/{tf_name}: {e}",
                    s.NODE_NAME, level="warning")

            def _data_stats(lengths: list[int]) -> dict:
                if not lengths:
                    return {"min": 0.0, "max": 0.0, "avg": 0.0}
                return {
                    "min": float(min(lengths)),
                    "max": float(max(lengths)),
                    "avg": round(float(sum(lengths) / len(lengths)), 4),
                }

            def _simulate(signal_map: dict[datetime, tuple[bool, float]]) -> tuple[int, dict]:
                non_empty = np.array(
                    [signal_map.get(r["date"], (False, 0.0))[0] for r in rows], dtype=bool
                )
                if len(non_empty) == 0 or np.all(non_empty):
                    hole = 0
                elif not np.any(non_empty):
                    hole = len(rows)
                else:
                    padded = np.concatenate(([False], ~non_empty, [False]))
                    diffs = np.diff(padded.astype(np.int8))
                    runs = np.where(diffs == -1)[0] - np.where(diffs == 1)[0]
                    hole = int(np.max(runs)) if len(runs) > 0 else 0

                equity = 10_000.0
                total_profit = total_dropdown = 0.0
                wins = trades = 0
                position = None
                entry_price = direction = 0.0

                for i, r in enumerate(rows):
                    _, signal = signal_map.get(r["date"], (False, 0.0))
                    if i + 1 >= len(rows):
                        continue
                    op = rows[i + 1]["open"]
                    if not op:
                        continue
                    if position is not None:
                        if (signal == 0.0 or (signal > 0 and direction < 0)
                                or (signal < 0 and direction > 0)):
                            pnl = equity * 0.10 * (op - entry_price) / entry_price * direction
                            equity += pnl
                            trades += 1
                            if pnl >= 0:
                                total_profit += pnl
                                wins += 1
                            else:
                                total_dropdown += abs(pnl)
                            position = None
                    if signal != 0.0 and position is None:
                        direction = 1.0 if signal > 0 else -1.0
                        entry_price = op
                        position = (direction, entry_price)

                if position is not None and rows:
                    lp = rows[-1]["close"]
                    if lp and entry_price:
                        pnl = equity * 0.10 * (lp - entry_price) / entry_price * direction
                        equity += pnl
                        trades += 1
                        if pnl >= 0:
                            total_profit += pnl
                            wins += 1
                        else:
                            total_dropdown += abs(pnl)

                cw = round(wins / trades, 4) if trades > 0 else 0.0
                return hole, {
                    "profit": round(total_profit, 2),
                    "dropdown": round(total_dropdown, 2),
                    "cw": cw,
                    "result": round(total_profit - total_dropdown, 2),
                    "trade_count": trades,
                }

            # Live/sync check is also done for the exact selected params.
            async def _sync_one(spec: dict) -> tuple[str, dict]:
                try:
                    out = await _call_model(
                        pair_id, day_flag, datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                        calc_type=spec["type"], calc_var=spec["var"], param=spec["param"],
                    ) or {}
                except Exception as exc:
                    out = {"error": str(exc)}
                return spec["key"], out

            sync_pairs = await asyncio.gather(*[_sync_one(spec) for spec in slot_specs])
            sync_by_slot = dict(sync_pairs)
            sync_aggregate: dict[str, float] = {}
            sync_errors: dict[str, str] = {}
            for key, out in sync_pairs:
                if not isinstance(out, dict):
                    continue
                if "error" in out:
                    sync_errors[key] = str(out["error"])
                    continue
                for code, value in out.items():
                    try:
                        fv = float(value)
                    except Exception:
                        continue
                    sync_aggregate[code] = sync_aggregate.get(code, 0.0) + fv

            hole, history_stats = await asyncio.to_thread(_simulate, cache_signals)
            slot_output: dict[str, dict] = {}
            for spec in slot_specs:
                key = spec["key"]
                raw = per_slot[key]
                slot_hole, slot_history = await asyncio.to_thread(_simulate, raw["signals"])
                slot_output[key] = {
                    "params": raw["params"],
                    "data": _data_stats(raw["data_lengths"]),
                    "values": {"plus": raw["plus"], "minus": raw["minus"]},
                    "sync": sync_by_slot.get(key, {}),
                    "hole": slot_hole,
                    "history": slot_history,
                }

            return {
                "type": int(type),
                "vars": vars_to_run,
                "params": params_to_run,
                "data": _data_stats(all_lengths),
                "values": {"plus": plus_cnt, "minus": minus_cnt},
                "sync": sync_aggregate if not sync_errors else {
                    "values": sync_aggregate, "errors": sync_errors
                },
                "hole": hole,
                "history": history_stats,
                "slots": slot_output,
            }

        slots = [(p, d) for p in pl for d in dl]
        tasks = [asyncio.create_task(_process_pair_tf(p, d)) for p, d in slots]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        output: dict = {}
        for (pair_id, day_flag), result in zip(slots, results):
            output.setdefault(str(pair_id), {})[
                "day" if day_flag else "hour"
            ] = ({"error": str(result)} if isinstance(result, Exception) else result)

        return ok_response(output)


    # ══════════════════════════════════════════════════════════════════════════
    # CREATE SCORE — формула отбора моделей из backtest + posttest
    # ══════════════════════════════════════════════════════════════════════════

    def _rank_norm_desc(values: dict[int, float | None]) -> dict[int, float]:
        """
        Нормированный ранг: худший=0.0, лучший=1.0.
        Значения с None/NaN/Inf получают 0.0. При равенстве — средний ранг.
        """
        valid: list[tuple[int, float]] = []
        for k, v in values.items():
            if v is None:
                continue
            try:
                fv = float(v)
            except Exception:
                continue
            if math.isnan(fv) or math.isinf(fv):
                continue
            valid.append((k, fv))

        out = {k: 0.0 for k in values.keys()}
        n = len(valid)
        if n == 0:
            return out
        if n == 1:
            out[valid[0][0]] = 1.0
            return out

        # ascending: минимальное значение получает 0, максимальное — 1
        valid.sort(key=lambda x: x[1])
        i = 0
        while i < n:
            j = i
            while j + 1 < n and valid[j + 1][1] == valid[i][1]:
                j += 1
            avg_pos = (i + j) / 2.0
            rank = avg_pos / (n - 1)
            for pos in range(i, j + 1):
                out[valid[pos][0]] = round(float(rank), 4)
            i = j + 1
        return out

    async def _create_score_post_history(
        pair_id: int, day_flag: int, extra_params: dict,
        dt_from: datetime | None, dt_to: datetime | None,
    ) -> dict:
        """Posttest.history для ТОГО ЖЕ type/var/param, что и выбранный backtest."""
        tf_name = "day" if day_flag else "hour"
        table = _rates_table(pair_id, day_flag)
        rows = [r for r in s.global_rates.get(table, [])
                if (dt_from is None or r["date"] >= dt_from)
                and (dt_to is None or r["date"] <= dt_to)]
        p_hash = _values_hash(extra_params)

        cache_signals: dict[datetime, float] = {}
        cache_map, cache_source, cache_errors = await _read_compatible_values_cache(
            pair_id, day_flag, extra_params, dt_from, dt_to
        )
        for dt_val, rj in cache_map.items():
            try:
                cache_signals[dt_val] = sum(float(v) for v in rj.values()) if rj else 0.0
            except Exception:
                cache_signals[dt_val] = 0.0
        if cache_errors and not cache_map:
            log(f"   create_score posttest {pair_id}/{tf_name} cache errors: {cache_errors}",
                s.NODE_NAME, level="warning")

        def _simulate():
            equity = 10_000.0
            total_profit = 0.0
            total_dropdown = 0.0
            wins = trades = 0
            position = None
            direction = entry_price = 0.0

            for i, r in enumerate(rows):
                signal = cache_signals.get(r["date"], 0.0)
                if i + 1 >= len(rows):
                    continue
                op = rows[i + 1]["open"]
                if not op:
                    continue

                if position is not None:
                    should_close = (
                        signal == 0.0
                        or (signal > 0 and direction < 0)
                        or (signal < 0 and direction > 0)
                    )
                    if should_close:
                        pnl = equity * 0.10 * (op - entry_price) / entry_price * direction
                        equity += pnl
                        trades += 1
                        if pnl >= 0:
                            total_profit += pnl
                            wins += 1
                        else:
                            total_dropdown += abs(pnl)
                        position = None

                if signal != 0.0 and position is None:
                    direction = 1.0 if signal > 0 else -1.0
                    entry_price = op
                    position = (direction, entry_price)

            if position is not None and rows:
                lp = rows[-1]["close"]
                if lp and entry_price:
                    pnl = equity * 0.10 * (lp - entry_price) / entry_price * direction
                    equity += pnl
                    trades += 1
                    if pnl >= 0:
                        total_profit += pnl
                        wins += 1
                    else:
                        total_dropdown += abs(pnl)

            cw = round(wins / trades, 4) if trades > 0 else 0.0
            return {
                "profit": round(total_profit, 2),
                "dropdown": round(total_dropdown, 2),
                "cw": cw,
                "result": round(total_profit - total_dropdown, 2),
                "trade_count": trades,
                "params": extra_params,
                "cache_rows": len(cache_signals),
            }

        return await asyncio.to_thread(_simulate)

    async def _create_score_best_backtest(pair_id: int, day_flag: int, tier: int,
                                          calc_type: int,
                                          vars_to_run: list[int],
                                          params_to_run: list[str],
                                          df: datetime, dt: datetime,
                                          run_backtest: bool) -> dict:
        """Возвращает лучший backtest по value_score для выбранного timeframe."""
        results: list[dict] = []
        diagnostics: list[dict] = []

        if run_backtest:
            for v in vars_to_run:
                for prm in params_to_run:
                    params = {"type": calc_type, "var": v, "param": prm}
                    try:
                        bt = await _backtest(pair_id, day_flag, tier, params, df, dt)
                    except Exception as e:
                        bt = {"error": str(e), "params": params}
                    if "error" not in bt:
                        results.append(bt)
                    else:
                        diagnostics.append({"params": params, "error": str(bt["error"])})
        else:
            try:
                async with s.engine_vlad.connect() as conn:
                    res = await conn.execute(text("""
                        SELECT value_score, accuracy, trade_count, params_json
                        FROM vlad_backtest_results_fw216snapshot1
                        WHERE service_url=:url AND pair=:pair AND day_flag=:day
                          AND tier=:tier AND date_from=:df AND date_to=:dt AND snapshot_revision=:revision
                        ORDER BY value_score DESC
                    """), {"url": s.service_url, "pair": pair_id, "day": day_flag,
                           "tier": tier, "df": df, "dt": dt, "revision": s.snapshot_cache_revision})
                    for r in res.mappings().all():
                        params = _json.loads(r["params_json"]) if r["params_json"] else {}
                        if vars_to_run and params.get("var") not in vars_to_run:
                            continue
                        if params.get("type", calc_type) != calc_type:
                            continue
                        if params_to_run and str(params.get("param", "")) not in params_to_run:
                            continue
                        results.append({
                            "value_score": float(r["value_score"]),
                            "accuracy": float(r["accuracy"]),
                            "trade_count": int(r["trade_count"]),
                            "params": params,
                            "skipped": True,
                        })
            except Exception as e:
                return {"error": str(e)}

        if not results:
            tf_name = "day" if day_flag else "hour"
            return {"error": f"no valid {tf_name} backtest", "diagnostics": diagnostics}
        return max(results, key=lambda x: float(x.get("value_score", -1e100)))

    @app.get("/create_score")
    async def ep_create_score(
        pairs: str = Query("1,3,4"),
        days: str = Query("0,1"),
        tier: int = Query(0, ge=0, le=1),
        date_from: str = Query(""), date_to: str = Query(""),
        type: int = Query(0), var: int = Query(-1),
        param: str | None = Query(
            None, description="Один param; если не указан, используется PARAM_RANGE"
        ),
        run_backtest: bool = Query(True),
        accept_score: float = Query(0.60),
        watch_score: float = Query(0.30),
        min_day_trades: int = Query(20, ge=0),
        min_hour_trades: int = Query(200, ge=0),
    ):
        """
        Считает оценку создания модели отдельно для day и hour в одном endpoint.

        DayScore/HourScore = 0.75 * rank(backtest value_score)
                           + 0.25 * rank(posttest result)

        Важно: day и hour НЕ смешиваются. У каждого timeframe свои ранги,
        свой score, своё решение create/watch/reject.
        """
        try:
            pl = [int(p.strip()) for p in pairs.split(",") if p.strip()]
            dl = [int(d.strip()) for d in days.split(",") if d.strip()]
        except ValueError:
            return err_response("pairs и days — числа через запятую")
        if not pl:
            return err_response("pairs не может быть пустым")
        if not dl:
            return err_response("days не может быть пустым")

        # Оставляем только допустимые таймфреймы и сохраняем порядок без дублей.
        clean_days: list[int] = []
        for d in dl:
            if d not in (0, 1):
                return err_response("days поддерживает только 0=hour и 1=day")
            if d not in clean_days:
                clean_days.append(d)
        dl = clean_days

        df = _parse_date(date_from) if date_from.strip() else _parse_date(s.CACHE_DATE_FROM)
        dt = _parse_date(date_to) if date_to.strip() else datetime.now()
        if df is None or dt is None:
            return err_response("Invalid date format")

        vars_to_run = (s.VAR_RANGE if var == -1 else [var]) or [0]
        params_to_run = ([str(param)] if param is not None
                         else [str(v) for v in (s.PARAM_RANGE or [""])])
        pair_labels = {1: "EUR/USD", 3: "BTC/USD", 4: "ETH/USD"}
        tf_labels = {0: "hour", 1: "day"}

        raw: dict[int, dict[int, dict]] = {}
        for pair_id in pl:
            raw[pair_id] = {}
            for day_flag in dl:
                bt_best = await _create_score_best_backtest(
                    pair_id, day_flag, tier, type, vars_to_run, params_to_run,
                    df, dt, run_backtest
                )
                if isinstance(bt_best, dict) and isinstance(bt_best.get("params"), dict):
                    post_tf = await _create_score_post_history(
                        pair_id, day_flag, bt_best["params"], df, dt
                    )
                else:
                    post_tf = {
                        "profit": 0.0, "dropdown": 0.0, "cw": 0.0,
                        "result": 0.0, "trade_count": 0,
                        "error": "posttest skipped: no valid backtest params",
                    }
                raw[pair_id][day_flag] = {
                    "pair": pair_id,
                    "pair_label": pair_labels.get(pair_id, str(pair_id)),
                    "timeframe": tf_labels[day_flag],
                    "day_flag": day_flag,
                    "backtest": bt_best,
                    "posttest": post_tf,
                    "value_score": (
                        float(bt_best["value_score"]) if "value_score" in bt_best else None
                    ),
                    "posttest_result": float(post_tf.get("result", 0.0)),
                }

        results: dict[str, dict] = {str(pair_id): {
            "pair": pair_id,
            "pair_label": pair_labels.get(pair_id, str(pair_id)),
        } for pair_id in pl}
        ranking: dict[str, list[dict]] = {}
        selected: dict[str, list[int]] = {}

        for day_flag in dl:
            tf_name = tf_labels[day_flag]
            min_trades = min_day_trades if day_flag == 1 else min_hour_trades

            v_rank = _rank_norm_desc({
                pair_id: raw[pair_id][day_flag]["value_score"] for pair_id in pl
            })
            p_rank = _rank_norm_desc({
                pair_id: raw[pair_id][day_flag]["posttest_result"] for pair_id in pl
            })

            ranking[tf_name] = []
            selected[tf_name] = []

            for pair_id in pl:
                item_raw = raw[pair_id][day_flag]
                bt = item_raw["backtest"]
                post = item_raw["posttest"]

                score = round(
                    0.75 * v_rank.get(pair_id, 0.0)
                    + 0.25 * p_rank.get(pair_id, 0.0),
                    4,
                )

                reasons: list[str] = []
                value_score = item_raw["value_score"]
                bt_trade_count = bt.get("trade_count") if isinstance(bt, dict) else None
                post_trade_count = int(post.get("trade_count", 0) or 0)
                post_result = item_raw["posttest_result"]

                hard_reject = False
                if value_score is None:
                    reasons.append(f"нет валидного backtest {tf_name}")
                    hard_reject = True
                if bt_trade_count is not None and int(bt_trade_count) < min_trades:
                    reasons.append(
                        f"мало сделок backtest {tf_name}: {int(bt_trade_count)} < {min_trades}"
                    )
                    hard_reject = True
                if post_trade_count == 0:
                    reasons.append(f"posttest {tf_name} без сделок")
                if post_result < 0:
                    reasons.append(f"posttest {tf_name} отрицательный")

                if hard_reject:
                    decision = "reject"
                elif score >= accept_score:
                    decision = "create"
                    selected[tf_name].append(pair_id)
                elif score >= watch_score:
                    decision = "watch"
                else:
                    decision = "reject"

                tf_item = {
                    "timeframe": tf_name,
                    "day_flag": day_flag,
                    "score": score,
                    "decision": decision,
                    "reasons": reasons,
                    "metrics": {
                        "value_score": value_score,
                        "best_backtest_params": bt.get("params") if isinstance(bt, dict) else None,
                        "backtest_accuracy": bt.get("accuracy") if isinstance(bt, dict) else None,
                        "backtest_trade_count": bt_trade_count,
                        "posttest_result": post_result,
                        "posttest_cw": post.get("cw"),
                        "posttest_trades": post_trade_count,
                    },
                    "ranks": {
                        "V_rank": v_rank.get(pair_id, 0.0),
                        "P_rank": p_rank.get(pair_id, 0.0),
                    },
                }

                results[str(pair_id)][tf_name] = tf_item
                ranking[tf_name].append({
                    "pair": pair_id,
                    "pair_label": results[str(pair_id)]["pair_label"],
                    "score": score,
                    "decision": decision,
                })

            ranking[tf_name].sort(key=lambda x: x["score"], reverse=True)

        return ok_response({
            "formula": {
                "day": "DayScore = 0.75*V_day_rank + 0.25*P_day_rank",
                "hour": "HourScore = 0.75*V_hour_rank + 0.25*P_hour_rank",
            },
            "rank_rule": "ранги считаются отдельно внутри каждого timeframe: худший=0.0, лучший=1.0",
            "thresholds": {
                "create": accept_score,
                "watch": watch_score,
                "min_day_trades": min_day_trades,
                "min_hour_trades": min_hour_trades,
            },
            "pairs": pl,
            "days": dl,
            "tier": tier,
            "type": type,
            "vars": vars_to_run,
            "run_backtest": run_backtest,
            "date_from": df.isoformat(),
            "date_to": dt.isoformat(),
            "selected": selected,
            "ranking": ranking,
            "results": results,
        })

    # Init is owned by the microservice; legacy Models Init is independent.
    from service_init import install_framework
    install_framework(app, s, model_module, ep_values, _refresh_rates, _rates_table,
                      _values_params, _cache_cutoff_dt, _model_state_gate, _engine_for, _start_fill)
    return app

