"""GDELT 2.0 Events/Mentions/GKG → MySQL, архив с 2015-02-19.

python parser/GDELT.py sasha_gdelt_news --start 2019-01-01 --end 2019-01-02
Даты отбора — время архивного 15-минутного пакета, а не публикации.
Схема БД включена; кодек GCAM находится рядом в gdelt_gcam_storage.py.
Зависимости: pip install requests python-dotenv mysql-connector-python
.env: рядом со скриптом, иначе на один каталог выше.
"""
from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import io
import json
import math
import os
import re
import shlex
import sys
import tempfile
import time
import traceback
import zipfile
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlsplit

try:
    from parser.gdelt_gcam_storage import (GCAM_MIGRATION_COMMENT_PREFIX,
                                         compressed_column, decode_gcam, encode_gcam)
except ModuleNotFoundError:
    from gdelt_gcam_storage import (GCAM_MIGRATION_COMMENT_PREFIX,
                                   compressed_column, decode_gcam, encode_gcam)


def utc_now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def timestamp(value):
    """UTC без tzinfo для MySQL DATETIME; неизвестное время остаётся NULL."""
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        result = value
    else:
        value = str(value).strip()
        if re.fullmatch(r"\d{14}", value):
            result = datetime.strptime(value, "%Y%m%d%H%M%S")
        elif re.fullmatch(r"\d{8}", value):
            result = datetime.strptime(value, "%Y%m%d")
        else:
            result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is not None:
        result = result.astimezone(timezone.utc).replace(tzinfo=None)
    return result


def json_text(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str, allow_nan=False)


def digest(value):
    return hashlib.sha256(json_text(value).encode("utf-8")).hexdigest()


FEATURE_PAYLOAD_FIELDS = {
    "event": ("EventRootCode", "GoldsteinScale", "QuadClass", "AvgTone"),
    "mention": ("Confidence", "MentionDocTone"),
    "article_metadata": ("V2Tone", "Themes", "V2Themes"),
}


def feature_payload(kind, raw):
    """Keep the source fields consumed after parsing; identity uses full input."""
    if not isinstance(kind, str) or kind not in FEATURE_PAYLOAD_FIELDS or not isinstance(raw, dict):
        raise ValueError(
            f"GDELT_FEATURE_PAYLOAD_INVALID kind={str(kind)[:32]} "
            f"payload_type={type(raw).__name__} source_sha256={digest(raw)}"
        )
    return {key: raw[key] for key in FEATURE_PAYLOAD_FIELDS[kind] if key in raw}


GKG_AUXILIARY_ENCODING_FIELDS = {18: "SharingImage", 19: "RelatedImages",
                                 20: "SocialImageEmbeds", 21: "SocialVideoEmbeds",
                                 22: "Quotations", 25: "TranslationInfo", 26: "Extras"}
GKG_AUXILIARY_ENCODING_FIELDS = {str(k): v for k, v in GKG_AUXILIARY_ENCODING_FIELDS.items()}


def storage_inputs(row):
    """One compact-input policy for database writes and explicit JSONL export."""
    raw = row.get("raw_payload")
    if isinstance(raw, dict) and raw.get("_encoding_errors"):
        errors = raw["_encoding_errors"]
        # These auxiliary fields are not consumed by typed GKG inputs. Preserve exact
        # source bytes in the durable diagnostic before compacting the payload.
        retained = (row.get("provider") == "gdelt"
                    and row.get("record_type") == "article_metadata"
                    and isinstance(errors, dict) and set(errors) <= GKG_AUXILIARY_ENCODING_FIELDS.keys()
                    and all(any(e.get("column") == GKG_AUXILIARY_ENCODING_FIELDS[index]
                            and e.get("error") == "INVALID_UTF8"
                            and e.get("source_base64") == original
                            for e in row.get("feature_parse_errors") or [])
                            for index, original in errors.items()))
        if retained:
            return feature_payload(row["record_type"], raw)
        raise ValueError("GDELT_INPUT_ENCODING_INVALID record_key="
                         + str(row.get("record_key"))[:64]
                         + " source_sha256=" + digest(raw))
    return feature_payload(row["record_type"], raw)


def without_materialized_gkg_fields(payload, row):
    """Remove only fallbacks already covered by the typed reader inputs.

    Model100 gives typed tone precedence and unions the typed/raw theme names.
    Keep missing or partially parsed legacy inputs; never infer equivalence from
    rounded numbers, a theme-family configuration, or a particular model ID.
    """
    result = dict(payload)
    tone = row.get("v2_tone")
    if isinstance(tone, dict) and tone.get("tone") is not None:
        result.pop("V2Tone", None)
    themes, v2_themes = row.get("themes"), row.get("v2_themes")
    names = {t.upper() for t in (themes if isinstance(themes, list) else []) if isinstance(t, str)}
    names.update(t["theme"].upper() for t in (v2_themes if isinstance(v2_themes, list) else [])
                 if isinstance(t, dict) and isinstance(t.get("theme"), str))
    for key in ("Themes", "V2Themes"):
        source_names = {t.upper() if key == "Themes" else t.split(",")[0].upper()
                        for t in str(result.get(key) or "").split(";") if t}
        if source_names <= names:
            result.pop(key, None)
    return result


def record(provider, kind, raw, **fields):
    row = dict.fromkeys(DB_COLUMNS)
    row.update(provider=provider, record_type=kind, raw_payload=raw,
               entities=[], themes=[], relationships=[])
    row.update(fields)
    # Сохраняем разные версии/аналитические строки, удаляем только точные повторы.
    row["record_key"] = digest([provider, kind, raw])
    errors = row.get("feature_parse_errors") or []
    encoding_errors = raw.get("_encoding_errors") if isinstance(raw, dict) else None
    if (provider == "gdelt" and kind == "article_metadata"
            and isinstance(encoding_errors, dict) and encoding_errors
            and set(encoding_errors) <= GKG_AUXILIARY_ENCODING_FIELDS.keys()):
        # Do not reinterpret malformed bytes as a guessed character encoding.
        errors = list(errors) + [{"column": GKG_AUXILIARY_ENCODING_FIELDS[index],
                                  "error": "INVALID_UTF8", "source_base64": original}
                                 for index, original in encoding_errors.items()]
        row["feature_parse_errors"] = errors
    projected = feature_payload(kind, raw)
    # Incomplete auxiliary/encoding interpretation retains the original source,
    # following the current canonical ingestion policy. Only complete records
    # can discard materialized feature fallbacks.
    if errors or encoding_errors:
        row["raw_payload"] = raw
    elif kind == "article_metadata":
        row["raw_payload"] = without_materialized_gkg_fields(projected, row)
    else:
        row["raw_payload"] = projected
    return row


def argument_parser(description):
    from dotenv import load_dotenv
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    # Standalone: .env next to this file; repository layout: .env one level above.
    env_path = Path(__file__).resolve().parent / ".env"
    if not env_path.is_file():
        env_path = env_path.parent.parent / ".env"
    load_dotenv(env_path)
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("table_name", help="Целевая таблица MySQL")
    for name, env, default in [("host", "DB_HOST", None), ("port", "DB_PORT", "3306"),
                               ("user", "DB_USER", None), ("password", "DB_PASSWORD", None),
                               ("database", "DB_NAME", None)]:
        parser.add_argument(name, nargs="?", default=os.getenv(env, default))
    parser.add_argument("--start", help="UTC, включительно; для истории по умолчанию 2019-01-01")
    parser.add_argument("--end", help="UTC, исключительно; для истории по умолчанию начало сегодня")
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--max-units", type=int, default=0, help="Максимум новых файлов/интервалов; 0 = все")
    parser.add_argument("--jsonl", type=Path, help="Писать JSONL вместо MySQL (без checkpoint, режим append)")
    parser.add_argument("--replay", action="store_true", help="Повторно обработать завершённые блоки; строки дедуплицируются")
    return parser


def validate_args(args):
    # Оставляем место для суффикса _state (MySQL: максимум 64 символа).
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,57}", args.table_name):
        raise ValueError("Имя таблицы: 1–58 латинских букв, цифр или _, первая не цифра")
    args.start = timestamp(args.start if args.start is not None else "2019-01-01")
    args.end = timestamp(args.end if args.end is not None else utc_now().date().isoformat())
    if args.start >= args.end:
        raise ValueError("--start должен быть меньше --end")
    if args.batch_size < 1 or args.max_units < 0:
        raise ValueError("--batch-size > 0, --max-units >= 0")


def http_session():
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry
    session = requests.Session()
    retry = Retry(total=4, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504],
                  allowed_methods=["GET"], respect_retry_after_header=True)
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers["User-Agent"] = "BrainHistoricalNews/1.0"
    return session


def download(session, url, target):
    """Скачиваем в файл, без хранения всего архива в RAM."""
    from requests.exceptions import ChunkedEncodingError, ConnectionError, HTTPError, Timeout
    # Retry в HTTPAdapter не повторяет ошибки, возникшие ПОСЛЕ получения headers.
    for attempt in range(3):
        try:
            with session.get(url, stream=True, timeout=(20, 60)) as response:
                response.raise_for_status()
                with open(target, "wb") as out:
                    for chunk in response.iter_content(1024 * 1024):
                        out.write(chunk)
            return
        except HTTPError as error:
            # Manifest-listed archives can be published a few minutes after
            # their 15-minute interval. Retry only a transient 404; all other
            # HTTP failures remain visible and fail the run.
            if error.response is None or error.response.status_code != 404 or attempt == 2:
                raise
            print(f"GDELT archive not ready (HTTP 404), retry {attempt + 2}/3", flush=True)
            time.sleep(2 ** attempt)
        except (ChunkedEncodingError, ConnectionError, Timeout):
            if attempt == 2:
                raise
            print(f"Сбой при скачивании, повтор {attempt + 2}/3", flush=True)
            time.sleep(2 ** attempt)


GKG_FEATURE_COLUMNS = ("v2_themes", "v2_locations", "v2_persons", "v2_organizations",
                       "v2_tone", "gcam", "amounts", "dates", "all_names", "feature_parse_errors")
EXTENDED_COLUMNS = {
    "available_at": "DATETIME(6)",
    "observation_id": "CHAR(64) CHARACTER SET ascii COLLATE ascii_bin",
    **{name: "JSON" for name in GKG_FEATURE_COLUMNS},
}
GDELT_SOURCE_LOCK = "brain:sasha_gdelt_news:model100-snapshot-v1"
GDELT_SOURCE_LOCK_TIMEOUT_SECONDS = 300
RECENT_MAX_EXECUTION_TIME_MS = 1000
RECENT_BUDGET_SECONDS = 600
DEFAULT_RECENT_HOURS = 2
DEFAULT_STREAMS = "export,mentions,gkg"

DB_COLUMNS = ("record_key", "provider", "record_type", "publication_id", "event_id", "story_id",
           "headline", "full_text", "source", "source_url", "published_at", "observed_at",
           "updated_at", "event_date", "date_iso", "entities", "themes", "relationships", "raw_payload",
           *EXTENDED_COLUMNS)
JSON_COLUMNS = {"entities", "themes", "relationships", "raw_payload", *GKG_FEATURE_COLUMNS}


def db_phase_error(phase, started, exc):
    elapsed_ms = int((time.monotonic() - started) * 1000)
    errno = getattr(exc, "errno", None)
    return RuntimeError(f"GDELT_DB_PHASE={phase} elapsed_ms={elapsed_ms} "
                        f"cause={type(exc).__name__} mysql_errno={errno}")


def recent_budget_remaining(args):
    if getattr(args, "recent_deadline", None) is None:
        return GDELT_SOURCE_LOCK_TIMEOUT_SECONDS
    remaining = args.recent_deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("GDELT recent stage budget exceeded; partial state retained")
    return remaining


class NewsSink:
    """Коммит по пакетам; checkpoint только после успешного чтения всего блока.

    После сбоя блок читается заново: уникальный hash делает повтор безопасным.
    В JSONL намеренно нет checkpoint: повторный запуск добавляет строки ещё раз.
    """
    payload_column = "raw_payload"  # Legacy callers without ensure_table.
    gcam_compressed = False

    def __init__(self, args):
        self.args = args
        self.conn = None
        self.out = None
        self.table = args.table_name
        self.state = self.table + "_state"
        self.active = True

    def __enter__(self):
        if self.args.jsonl:
            self.args.jsonl.parent.mkdir(parents=True, exist_ok=True)
            self.out = self.args.jsonl.open("a", encoding="utf-8")
        else:
            if not all([self.args.host, self.args.user, self.args.database]) or self.args.password is None:
                raise ValueError("Задайте DB_HOST/DB_USER/DB_PASSWORD/DB_NAME или --jsonl")
            import mysql.connector
            self.conn = mysql.connector.connect(host=self.args.host, port=int(self.args.port),
                user=self.args.user, password=self.args.password, database=self.args.database,
                charset="utf8mb4", time_zone="+00:00", use_pure=True, autocommit=False,
                connection_timeout=20)
            try:
                if getattr(self.args, "recent_hours", 0):
                    self.active = self.acquire_recent_lock()
                    if self.active:
                        configure_recent_session(self.conn)
                if self.active:
                    self.ensure_table()
            except BaseException:
                self.conn.close()
                raise
        return self

    def __exit__(self, *_):
        if self.conn:
            self.conn.close()
        if self.out:
            self.out.close()

    def acquire_recent_lock(self):
        identity = digest([self.args.database.casefold(), self.table.casefold()])
        lock = f"brain:gdelt:recent:{identity[:44]}"
        # Hold the lock on this connection until the run exits.
        with self.conn.cursor() as cur:
            cur.execute("SELECT GET_LOCK(%s, 0)", (lock,))
            result, = cur.fetchone()
        if result is None:
            raise RuntimeError("GDELT: MySQL не смог установить блокировку свежей выгрузки")
        return result == 1

    def ensure_table(self):
        with self.conn.cursor() as cur:
            cur.execute(f"""CREATE TABLE IF NOT EXISTS `{self.table}` (
                id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
                record_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
                provider VARCHAR(24) NOT NULL, record_type VARCHAR(32) NOT NULL,
                publication_id VARCHAR(512), event_id VARCHAR(512), story_id VARCHAR(512),
                headline LONGTEXT, full_text LONGTEXT, source TEXT, source_url LONGTEXT,
                published_at DATETIME(6), observed_at DATETIME(6), updated_at DATETIME(6),
                event_date DATE, date_iso DATE,
                entities JSON NOT NULL, themes JSON NOT NULL, relationships JSON NOT NULL,
                feature_inputs JSON NOT NULL,
                loaded_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
                UNIQUE KEY uq_record (record_key), INDEX idx_date (date_iso),
                INDEX idx_published (published_at), INDEX idx_observed (observed_at),
                INDEX idx_event (event_id(128)), INDEX idx_story (story_id(128)),
                INDEX idx_publication (publication_id(128))
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMPRESSION='lz4'""")
            self.ensure_extended_columns(cur)
            cur.execute(f"""CREATE TABLE IF NOT EXISTS `{self.state}` (
                unit_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
                unit_name TEXT NOT NULL, rows_read BIGINT NOT NULL,
                completed_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""")
        self.conn.commit()

    def ensure_extended_columns(self, cur):
        """Additive migration for tables created by earlier parser versions."""
        # A durable admission fence protects a partially switched cluster even
        # if the operator's process/temporary writer lease disappears.
        cur.execute("SELECT TABLE_COMMENT FROM information_schema.TABLES "
                    "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s", (self.table,))
        marker = cur.fetchone()
        if marker is None:
            raise RuntimeError("GDELT_TABLE_METADATA_UNAVAILABLE")
        if str(marker[0] or "").startswith(GCAM_MIGRATION_COMMENT_PREFIX):
            raise RuntimeError("GDELT_STORAGE_MIGRATION_IN_PROGRESS")
        cur.execute("SELECT COLUMN_NAME FROM information_schema.COLUMNS "
                    "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s", (self.table,))
        existing = {item[0] for item in cur.fetchall()}
        payload_columns = existing & {"raw_payload", "feature_inputs"}
        if len(payload_columns) != 1:
            raise RuntimeError("GDELT_FEATURE_INPUT_SCHEMA_AMBIGUOUS")
        self.payload_column = payload_columns.pop()
        if "gcam" in existing:
            cur.execute("SELECT DATA_TYPE,COLUMN_COMMENT FROM information_schema.COLUMNS "
                        "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND COLUMN_NAME='gcam'",
                        (self.table,))
            self.gcam_compressed = compressed_column(*cur.fetchone())
        additions = [f"ADD COLUMN `{name}` {definition}" for name, definition in EXTENDED_COLUMNS.items()
                     if name not in existing]
        cur.execute("SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS "
                    "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s", (self.table,))
        indexes = {item[0] for item in cur.fetchall()}
        for name, columns in {
            "idx_available": "available_at",
            "idx_observation": "observation_id",
            "idx_publication_available": "publication_id(128), available_at",
        }.items():
            if name not in indexes:
                additions.append(f"ADD INDEX `{name}` ({columns})")
        if additions:
            cur.execute(f"ALTER TABLE `{self.table}` " + ", ".join(additions))

    def completed(self, unit):
        if not self.conn or self.args.replay:
            return False
        with self.conn.cursor() as cur:
            cur.execute(f"SELECT 1 FROM `{self.state}` WHERE unit_key=%s", (digest(unit),))
            return cur.fetchone() is not None

    def row_values(self, row):
        values = []
        for column in DB_COLUMNS:
            value = row.get(column)
            if column == "raw_payload":
                # The legacy column name can remain during an online physical
                # swap, so already loaded readers keep their SQL contract.
                # Storage policy must not depend on that physical column name.
                # Typed fields and feature_parse_errors stay unchanged.
                value = storage_inputs(row)
            if column in JSON_COLUMNS and value is not None:
                value = json_text(value)
                if column == "gcam" and self.gcam_compressed:
                    value = encode_gcam(value)
            values.append(value)
        return tuple(values)

    def save_rows(self, rows):
        remaining = recent_budget_remaining(self.args)
        if self.out:
            for row in rows:
                self.out.write(json_text(dict(row, raw_payload=storage_inputs(row),
                                              loaded_at=utc_now())) + "\n")
            self.out.flush()
            return
        if getattr(getattr(self, "args", None), "recent_hours", 0):
            rows = self.append_recent_rows(rows)
            if not rows:
                return
        columns = [self.payload_column if c == "raw_payload" else c for c in DB_COLUMNS]
        sql = (f"INSERT INTO `{self.table}` ({','.join('`'+c+'`' for c in columns)}) "
               f"VALUES ({','.join(['%s'] * len(DB_COLUMNS))}) "
               "ON DUPLICATE KEY UPDATE " + ",".join(
                   f"`{c}`=VALUES(`{c}`)" for c in DB_COLUMNS if c not in {"record_key", "raw_payload"}))
        # Replays refresh derived fields; original loaded_at and raw identity are unchanged.
        values = [self.row_values(row) for row in rows]
        acquired = False
        lock_started = time.monotonic()
        with self.conn.cursor() as cur:
            try:
                if getattr(getattr(self, "args", None), "recent_hours", 0):
                    # Preserve the 1s guard for normal SELECTs. The advisory
                    # lock's existing bounded wait governs only GET_LOCK.
                    cur.execute("SET SESSION MAX_EXECUTION_TIME=0")
                    try:
                        cur.execute("SELECT GET_LOCK(%s, %s)",
                                    (GDELT_SOURCE_LOCK, min(GDELT_SOURCE_LOCK_TIMEOUT_SECONDS, int(remaining))))
                        result = cur.fetchone()
                    finally:
                        try:
                            cur.execute(f"SET SESSION MAX_EXECUTION_TIME={RECENT_MAX_EXECUTION_TIME_MS}")
                        except Exception:
                            # Closing the connection also releases a GET_LOCK if
                            # the reset failed after the lock had been acquired.
                            self.conn.close()
                            self.conn = None
                            raise
                else:
                    cur.execute("SELECT GET_LOCK(%s, %s)",
                                (GDELT_SOURCE_LOCK, GDELT_SOURCE_LOCK_TIMEOUT_SECONDS))
                    result = cur.fetchone()
            except Exception as exc:
                raise db_phase_error("lock_acquire", lock_started, exc) from exc
            acquired = bool(result and result[0] == 1)
        if not acquired:
            raise RuntimeError("GDELT_SOURCE_SNAPSHOT_LOCK_TIMEOUT")
        try:
            upsert_started = time.monotonic()
            with self.conn.cursor() as cur:
                cur.executemany(sql, values)
            self.conn.commit()
        except Exception as exc:
            self.conn.rollback()
            raise db_phase_error("upsert", upsert_started, exc) from exc
        except BaseException:
            self.conn.rollback()
            raise
        finally:
            try:
                with self.conn.cursor() as cur:
                    cur.execute("SELECT RELEASE_LOCK(%s)", (GDELT_SOURCE_LOCK,))
                    cur.fetchone()
            except Exception:
                # A broken connection releases its server-side advisory lock.
                self.conn.close()
                self.conn = None
                raise

    def append_recent_rows(self, rows):
        """Append new identities; only revisions need the reader's snapshot lock.

        Model100 fixes MAX(id) before paging and excludes later IDs. New rows
        cannot revise that snapshot. Existing identities must still be compared:
        schema backfills and derived-field corrections use the locked upsert.
        The ordinary per-table writer fence remains owned by parser.php.
        """
        rows = list({row["record_key"]: row for row in rows}.values())
        if not rows:
            return []
        started = time.monotonic()
        try:
            with self.conn.cursor() as cur:
                columns = tuple(c for c in DB_COLUMNS if c != "raw_payload")
                cur.execute(
                    f"SELECT {','.join('`'+c+'`' for c in columns)} FROM `{self.table}` "
                    f"WHERE record_key IN ({','.join(['%s'] * len(rows))})",
                    tuple(row["record_key"] for row in rows),
                )
                existing = {item[0]: dict(zip(columns, item)) for item in cur.fetchall()}
                new, revisions = [], []
                for row in rows:
                    old = existing.get(row["record_key"])
                    if old is None:
                        new.append(row)
                        continue
                    for column in DB_COLUMNS:
                        # The locked upsert also deliberately preserves raw_payload.
                        if column in {"record_key", "raw_payload"}:
                            continue
                        value = old[column]
                        if column == "gcam" and self.gcam_compressed:
                            value = decode_gcam(value)
                        if column in JSON_COLUMNS and isinstance(value, (str, bytes)):
                            value = json.loads(value)
                        if value != row.get(column):
                            revisions.append(row)
                            break
                if new:
                    insert_columns = [self.payload_column if c == "raw_payload" else c for c in DB_COLUMNS]
                    sql = (f"INSERT INTO `{self.table}` ({','.join('`'+c+'`' for c in insert_columns)}) "
                           f"VALUES ({','.join(['%s'] * len(DB_COLUMNS))})")
                    values = [self.row_values(row) for row in new]
                    # Plain INSERT: duplicate races and invalid data fail visibly.
                    cur.executemany(sql, values)
            self.conn.commit()
            return revisions
        except BaseException as exc:
            self.conn.rollback()
            if isinstance(exc, Exception):
                raise db_phase_error("append", started, exc) from exc
            raise

    def consume(self, unit, rows):
        count, batch = 0, []
        for row in rows:
            if row["provider"] == "gdelt":
                # Never backdate GDELT training buckets to a publication/event date.
                dt = row.get("available_at")
                if dt is None:
                    raise ValueError("GDELT: available_at обязателен для записи наблюдения")
                row["date_iso"] = dt.date()
            else:
                dt = row.get("published_at") or row.get("observed_at")
                row["date_iso"] = dt.date() if dt else row.get("event_date")
            batch.append(row)
            count += 1
            if len(batch) >= self.args.batch_size:
                self.save_rows(batch)
                batch = []
        if batch:
            self.save_rows(batch)
        recent_budget_remaining(self.args)
        if self.conn:
            with self.conn.cursor() as cur:
                cur.execute(f"INSERT INTO `{self.state}` (unit_key,unit_name,rows_read) VALUES (%s,%s,%s) "
                            "ON DUPLICATE KEY UPDATE rows_read=VALUES(rows_read), completed_at=UTC_TIMESTAMP(6)",
                            (digest(unit), json_text(unit), count))
            self.conn.commit()
        print(f"Завершён блок: прочитано {count} строк (повторы в MySQL обновлены без дублирования)")
        return count


def run(main):
    try:
        main()
    except KeyboardInterrupt:
        print("Прервано. Незавершённый блок будет прочитан повторно.", file=sys.stderr)
        sys.exit(130)
    except Exception as exc:
        message = traceback.format_exc()
        for name, value in os.environ.items():
            if value and any(part in name.upper() for part in ("PASSWORD", "SECRET", "TOKEN", "API_KEY")):
                message = message.replace(value, "[REDACTED]")
        print(message, file=sys.stderr, end="")
        sys.exit(1)

MANIFEST = "https://data.gdeltproject.org/gdeltv2/masterfilelist.txt"
EVENT_COLUMNS = """GLOBALEVENTID SQLDATE MonthYear Year FractionDate
Actor1Code Actor1Name Actor1CountryCode Actor1KnownGroupCode Actor1EthnicCode Actor1Religion1Code Actor1Religion2Code Actor1Type1Code Actor1Type2Code Actor1Type3Code
Actor2Code Actor2Name Actor2CountryCode Actor2KnownGroupCode Actor2EthnicCode Actor2Religion1Code Actor2Religion2Code Actor2Type1Code Actor2Type2Code Actor2Type3Code
IsRootEvent EventCode EventBaseCode EventRootCode QuadClass GoldsteinScale NumMentions NumSources NumArticles AvgTone
Actor1Geo_Type Actor1Geo_FullName Actor1Geo_CountryCode Actor1Geo_ADM1Code Actor1Geo_ADM2Code Actor1Geo_Lat Actor1Geo_Long Actor1Geo_FeatureID
Actor2Geo_Type Actor2Geo_FullName Actor2Geo_CountryCode Actor2Geo_ADM1Code Actor2Geo_ADM2Code Actor2Geo_Lat Actor2Geo_Long Actor2Geo_FeatureID
ActionGeo_Type ActionGeo_FullName ActionGeo_CountryCode ActionGeo_ADM1Code ActionGeo_ADM2Code ActionGeo_Lat ActionGeo_Long ActionGeo_FeatureID DATEADDED SOURCEURL""".split()
MENTION_COLUMNS = """GLOBALEVENTID EventTimeDate MentionTimeDate MentionType MentionSourceName MentionIdentifier SentenceID Actor1CharOffset Actor2CharOffset ActionCharOffset InRawText Confidence MentionDocLen MentionDocTone MentionDocTranslationInfo Extras""".split()
GKG_COLUMNS = """GKGRECORDID DATE SourceCollectionIdentifier SourceCommonName DocumentIdentifier Counts V2Counts Themes V2Themes Locations V2Locations Persons V2Persons Organizations V2Organizations V2Tone Dates GCAM SharingImage RelatedImages SocialImageEmbeds SocialVideoEmbeds Quotations AllNames Amounts TranslationInfo Extras""".split()
COLUMNS = {"export": EVENT_COLUMNS, "mentions": MENTION_COLUMNS, "gkg": GKG_COLUMNS}
CHECKPOINT_VERSION = "gdelt-v2"
TONE_FIELDS = ("tone", "positive_score", "negative_score", "polarity",
               "activity_reference_density", "self_group_reference_density", "word_count")


def publication_id(url):
    return "url:" + digest(url) if url else None


def observation_id(url, available_at):
    # Structured input avoids ambiguous concatenation; publication identity stays unchanged.
    return digest([url, available_at.isoformat(timespec="seconds")]) if url and available_at else None


def availability(value):
    if not re.fullmatch(r"\d{14}", value or ""):
        raise ValueError("GDELT: отсутствует корректное время доступности (YYYYMMDDHHMMSS)")
    return timestamp(value)


def gkg_batch_time(record_id):
    match = re.fullmatch(r"(\d{14})-T?\d+", record_id)
    if not match:
        raise ValueError("GDELT: некорректный GKGRECORDID; нельзя определить available_at")
    return availability(match.group(1))


def number(value):
    if value == "":
        return None
    if re.fullmatch(r"[+-]?\d+", value):
        return int(value)
    result = float(value)
    if not math.isfinite(result):
        raise ValueError("число должно быть конечным")
    return result


def name_offset(value, key="name"):
    name, offset = value.rsplit(",", 1)
    return {key: name, "offset": int(offset)}


def location(value):
    kind, name, country, adm1, adm2, lat, lon, feature_id, offset = value.split("#")
    return {"type": int(kind), "name": name, "country_code": country,
            "adm1_code": adm1, "adm2_code": adm2, "latitude": number(lat),
            "longitude": number(lon), "feature_id": feature_id, "offset": int(offset)}


def amount(value):
    numeric, rest = value.split(",", 1)
    obj, offset = rest.rsplit(",", 1)
    return {"amount": number(numeric), "object": obj, "offset": int(offset)}


def date_reference(value):
    # Live archives use '#'; the 2.1 codebook also describes a comma form.
    resolution, month, day, year, offset = value.split("#" if "#" in value else ",")
    # A zero denotes an unknown date component; never infer a year from the batch.
    return dict(zip(("resolution", "month", "day", "year", "offset"),
                    map(int, (resolution, month, day, year, offset))))


def gkg_features(raw):
    """Typed GKG 2.1 features, retaining repeats and character offsets."""
    errors = []

    def parse_items(column, parse, separator=";"):
        result = []
        for index, value in enumerate(raw[column].split(separator)):
            if not value:
                continue
            try:
                result.append(parse(value))
            except (ValueError, OverflowError) as exc:
                errors.append({"column": column, "index": index, "value": value, "error": str(exc)})
        return result

    features = {
        "v2_themes": parse_items("V2Themes", lambda value: name_offset(value, "theme")),
        "v2_locations": parse_items("V2Locations", location),
        "v2_persons": parse_items("V2Persons", name_offset),
        "v2_organizations": parse_items("V2Organizations", name_offset),
        "amounts": parse_items("Amounts", amount),
        "dates": parse_items("Dates", date_reference),
        "all_names": parse_items("AllNames", name_offset),
    }

    def tone(value):
        values = value.split(",")
        if len(values) != len(TONE_FIELDS):
            raise ValueError("V2Tone: ожидается 7 чисел")
        return dict(zip(TONE_FIELDS, [number(v) for v in values[:6]] + [int(values[6])]))

    features["v2_tone"] = None
    if raw["V2Tone"]:
        try:
            features["v2_tone"] = tone(raw["V2Tone"])
        except (ValueError, OverflowError) as exc:
            errors.append({"column": "V2Tone", "index": 0, "value": raw["V2Tone"], "error": str(exc)})
    gcam = {}

    def dimension(value):
        key, score = value.split(":", 1)
        if not key or key in gcam:
            raise ValueError("GCAM: пустой или повторный ключ")
        gcam[key] = number(score)

    parse_items("GCAM", dimension, ",")
    features["gcam"] = gcam
    features["feature_parse_errors"] = errors
    return features


def normalize(kind, fields, encoding_errors=None):
    columns = COLUMNS[kind]
    if len(fields) != len(columns):
        raise ValueError(f"GDELT {kind}: ожидается {len(columns)} столбцов, получено {len(fields)}")
    raw = dict(zip(columns, fields))
    if encoding_errors:
        raw["_encoding_errors"] = encoding_errors
    if kind == "export":
        url = raw["SOURCEURL"] or None
        available_at = availability(raw["DATEADDED"])
        entities = [{"role": f"actor{n}", "name": raw[f"Actor{n}Name"],
                     "code": raw[f"Actor{n}Code"], "country": raw[f"Actor{n}CountryCode"]}
                    for n in (1, 2) if raw[f"Actor{n}Name"] or raw[f"Actor{n}Code"]]
        return record("gdelt", "event", raw, event_id=raw["GLOBALEVENTID"],
            publication_id=publication_id(url), source_url=url,
            source=urlsplit(url).hostname if url else None,
            available_at=available_at, observed_at=available_at,
            observation_id=observation_id(url, available_at), event_date=timestamp(raw["SQLDATE"]).date(),
            entities=entities, themes=[{"taxonomy": "CAMEO", "code": raw["EventCode"]}])
    if kind == "mentions":
        url = raw["MentionIdentifier"]
        available_at = availability(raw["MentionTimeDate"])
        return record("gdelt", "mention", raw, event_id=raw["GLOBALEVENTID"],
            publication_id=publication_id(url), source=raw["MentionSourceName"],
            source_url=url if url.startswith(("https://", "http://")) else None,
            available_at=available_at, observed_at=available_at,
            observation_id=observation_id(url, available_at),
            relationships=[{"type": "mentions_event", "event_id": raw["GLOBALEVENTID"]}])
    url = raw["DocumentIdentifier"]
    available_at = gkg_batch_time(raw["GKGRECORDID"])
    entities = [{"type": kind_, "name": name} for column, kind_ in
                [("Persons", "person"), ("Organizations", "organization")]
                for name in raw[column].split(";") if name]
    return record("gdelt", "article_metadata", raw, publication_id=publication_id(url),
        source=raw["SourceCommonName"], source_url=url if url.startswith(("https://", "http://")) else None,
        published_at=timestamp(raw["DATE"]) if raw["DATE"] not in ("", "0") else None,
        available_at=available_at, observed_at=available_at,
        observation_id=observation_id(url, available_at), entities=entities,
        themes=[t for t in raw["Themes"].split(";") if t], **gkg_features(raw))


def gkg_fields(text):
    # GKG is unquoted TSV. Some publishers embed literal newlines inside
    # PAGE_LINKS in the final Extras column. Keep the original separators.
    for line in text:
        if line in ("\n", "\r\n", "\r"):
            continue
        fields = line.split("\t")
        if len(fields) == len(GKG_COLUMNS) and re.fullmatch(r"\d{14}-\d+", fields[0]):
            extras = fields[-1]
            if extras.rfind("<PAGE_LINKS>") > extras.rfind("</PAGE_LINKS>"):
                parts = [extras]
                size = len(extras)
                for tail in text:
                    size += len(tail)
                    if "\t" in tail or size > csv.field_size_limit():
                        raise ValueError("GDELT_INVALID_PAGE_LINKS_CONTINUATION")
                    parts.append(tail)
                    if "</PAGE_LINKS>" in tail:
                        break
                else:
                    raise ValueError("GDELT_UNTERMINATED_PAGE_LINKS")
                fields[-1] = "".join(parts)
        fields[-1] = fields[-1].rstrip("\r\n")
        if any(len(value) > csv.field_size_limit() for value in fields):
            raise ValueError("GDELT_FIELD_TOO_LARGE")
        yield fields


def archive_rows(path, kind):
    # GDELT CSV — TSV без quoting; кавычки внутри полей являются обычным текстом.
    csv.field_size_limit(16 * 1024 * 1024)
    with zipfile.ZipFile(path) as archive:
        members = [item for item in archive.infolist() if not item.is_dir()]
        if len(members) != 1:
            raise ValueError("GDELT: ZIP должен содержать ровно один TSV")
        with archive.open(members[0]) as data:
            damaged_rows, feature_errors = 0, 0
            with io.TextIOWrapper(data, encoding="utf-8-sig", errors="surrogateescape", newline="") as text:
                rows = gkg_fields(text) if kind == "gkg" else csv.reader(text, delimiter="\t", quoting=csv.QUOTE_NONE)
                for fields in rows:
                    if fields:
                        encoding_errors = {}
                        for index, value in enumerate(fields):
                            if re.search(r"[\udc80-\udcff]", value):
                                original = value.encode("utf-8", errors="surrogateescape")
                                encoding_errors[str(index)] = base64.b64encode(original).decode("ascii")
                                fields[index] = original.decode("utf-8", errors="replace")
                        row = normalize(kind, fields, encoding_errors)
                        damaged_rows += bool(encoding_errors)
                        feature_errors += len(row.get("feature_parse_errors") or [])
                        yield row
            if damaged_rows or feature_errors:
                print(f"GDELT: строк с повреждённым UTF-8: {damaged_rows}; "
                      f"ошибок формата признаков: {feature_errors}; исходные значения сохранены", flush=True)


def manifest_entries(lines, start, end, streams):
    placeholders = 0
    for line in lines:
        parts = line.strip().split()
        if not parts:
            continue
        if parts in (["http://data.gdeltproject.org/gdeltv2/"], ["https://data.gdeltproject.org/gdeltv2/"]):
            # В реальном masterfilelist встречаются пустые записи без имени файла.
            placeholders += 1
            if placeholders == 1:
                print("GDELT: в индексе есть пустые записи поставщика; пропускаем только строки без имени файла", flush=True)
            continue
        if len(parts) != 3:
            raise ValueError("Некорректная строка GDELT masterfilelist")
        size, checksum, url = parts
        match = re.fullmatch(r"https?://data\.gdeltproject\.org/gdeltv2/(\d{14})\.(export|mentions|gkg)\.(?:CSV|csv)\.zip", url)
        if not match:
            raise ValueError("Неожиданное имя файла в GDELT masterfilelist")
        stamp, kind = match.groups()
        if kind in streams and start <= timestamp(stamp) < end:
            yield {"size": int(size), "md5": checksum, "url": url.replace("http://", "https://", 1),
                   "stamp": stamp, "kind": kind}
    if placeholders:
        print(f"GDELT: пустых записей в индексе {placeholders}", flush=True)


def verify_file(path, entry):
    md5 = hashlib.md5()  # Контрольная сумма поставщика, не криптографическая подпись.
    with path.open("rb") as data:
        for block in iter(lambda: data.read(1024 * 1024), b""):
            md5.update(block)
    if path.stat().st_size != entry["size"] or md5.hexdigest() != entry["md5"]:
        raise ValueError("GDELT: размер или MD5 скачанного архива не совпадает с манифестом")


def download_recent_index(session, target, start):
    range_size = 512 * 1024
    expected_range = f"bytes=-{range_size}"
    with session.get(MANIFEST, headers={"Range": expected_range, "Accept-Encoding": "identity"},
                     stream=True, timeout=(20, 60)) as response:
        if response.status_code != 206:
            return False
        bounds = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", response.headers.get("Content-Range", ""))
        if not bounds:
            return False
        first_byte, last_byte, length = map(int, bounds.groups())
        received_size = last_byte - first_byte + 1
        if last_byte != length - 1 or not 0 < received_size <= range_size:
            return False
        content = response.content
        if len(content) != received_size:
            return False
        lines = content.splitlines()
    if first_byte:
        # A suffix range can start in the middle of a line.
        lines = lines[1:]
    first = next(manifest_entries((line.decode("utf-8") for line in lines), datetime.min, datetime.max, COLUMNS), None)
    if first is None or timestamp(first["stamp"]) > start:
        return False
    target.write_bytes(b"\n".join(lines) + b"\n")
    return True


def process(args, sink):
    from requests.exceptions import HTTPError
    selected = 0
    processed = 0
    attempted = 0
    unavailable = []
    with http_session() as session, tempfile.TemporaryDirectory(prefix="brain_gdelt_") as temp:
        # Храним индекс на диске: HTTP-соединение не остаётся открытым во время долгого backfill.
        index = args.manifest_file
        if index is None and args.manifest_cache:
            index = args.manifest_cache
            fresh = index.is_file() and (time.time() - index.stat().st_mtime) < args.manifest_cache_max_age
            if fresh:
                print(f"GDELT: используем кэш masterfilelist.txt ({index.stat().st_size:,} байт)", flush=True)
            else:
                index.parent.mkdir(parents=True, exist_ok=True)
                partial = index.with_suffix(index.suffix + ".part")
                partial.unlink(missing_ok=True)
                print("GDELT: обновляем кэш masterfilelist.txt", flush=True)
                if not (args.recent_hours and download_recent_index(session, partial, args.start)):
                    download(session, MANIFEST, partial)
                partial.replace(index)
                print(f"GDELT: кэш обновлён ({index.stat().st_size:,} байт)", flush=True)
        if index is None:
            index = Path(temp) / "masterfilelist.txt"
            if not (args.recent_hours and download_recent_index(session, index, args.start)):
                print("GDELT: скачивание индекса архивов masterfilelist.txt", flush=True)
                download(session, MANIFEST, index)
            print(f"GDELT: индекс скачан ({index.stat().st_size:,} байт)", flush=True)
        with index.open(encoding="utf-8") as lines:
            entries = manifest_entries(lines, args.start, args.end, args.streams.split(","))
            if getattr(args, "recent_hours", 0):
                recent_entries = []
                for entry in entries:
                    recent_entries.append(entry)
                    if len(recent_entries) > 576:
                        raise ValueError("GDELT recent manifest exceeds bounded window")
                # Reserve the newest hour for freshness, then repair the oldest
                # missing archives before they age out of the rolling window.
                # Newest-only processing can permanently lose an outage's tail.
                ordered = sorted(recent_entries, key=lambda item: item["stamp"])
                entries = ordered[-4:][::-1] + ordered[:-4]
            for entry in entries:
                recent_budget_remaining(args)
                selected += 1
                # Re-read v1 checkpoints once to backfill the new derived fields in place.
                unit = [CHECKPOINT_VERSION, entry["url"], entry["md5"]]
                if sink.completed(unit):
                    continue
                if args.max_units and attempted >= args.max_units:
                    print("Достигнут --max-units; оставшиеся блоки доступны при следующем запуске")
                    break
                attempted += 1
                print(f"GDELT {entry['stamp']} {entry['kind']}")
                path = Path(temp) / "archive.zip"
                if args.archive_dir:
                    path = args.archive_dir / entry["url"].rsplit("/", 1)[1]
                else:
                    try:
                        download(session, entry["url"], path)
                    except HTTPError as error:
                        if error.response is None or error.response.status_code != 404:
                            raise
                        # A manifest entry is not proof the object is published.
                        # Retain this gap, repair other archives, and fail visibly
                        # after the bounded pass. Never checkpoint an absent file.
                        unavailable.append(entry["url"])
                        print(f"GDELT ARCHIVE_PENDING: {entry['url']}", flush=True)
                        continue
                verify_file(path, entry)
                sink.consume(unit, archive_rows(path, entry["kind"]))
                processed += 1
                if args.max_units and processed >= args.max_units:
                    print("Достигнут --max-units; оставшиеся блоки доступны при следующем запуске")
                    break
    if not selected:
        raise ValueError("В манифесте нет архивов для выбранного периода")
    print(f"GDELT: обработано блоков {processed}")
    if unavailable:
        raise RuntimeError("GDELT_ARCHIVES_UNAVAILABLE:" + ",".join(unavailable))


def expand_registered_argument(argv):
    """Unpack parser.php's single quoted registry argument, if present."""
    if (len(argv) == 8 and argv[7].lstrip().startswith("--")
            and any(char.isspace() for char in argv[7])):
        return argv[:7] + shlex.split(argv[7], posix=True)
    return argv


def configure_recent_session(connection):
    """Bound ordinary SELECTs and metadata waits for the recent lane."""
    with connection.cursor() as cur:
        cur.execute(f"SET SESSION MAX_EXECUTION_TIME={RECENT_MAX_EXECUTION_TIME_MS},"
                    "lock_wait_timeout=2,innodb_lock_wait_timeout=2")


@contextmanager
def recent_time_budget(args):
    if not args.recent_hours:
        yield
        return
    args.recent_deadline = time.monotonic() + RECENT_BUDGET_SECONDS
    # Unix can also interrupt a blocking operation at the deadline.
    import signal
    if not hasattr(signal, "SIGALRM"):
        yield
        return

    def budget_expired(*_):
        raise TimeoutError("GDELT recent stage budget exceeded; partial state retained")

    handler = signal.signal(signal.SIGALRM, budget_expired)
    signal.alarm(RECENT_BUDGET_SECONDS)
    try:
        yield
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, handler)


def main():
    parser = argument_parser("GDELT 2.0 архив → MySQL")
    parser.add_argument("--streams", default=DEFAULT_STREAMS, help="export,mentions,gkg или их подмножество")
    parser.add_argument("--manifest-file", type=Path, help="Локальный masterfilelist вместо загрузки индекса")
    parser.add_argument("--manifest-cache", type=Path, help="Кэш masterfilelist для коротких повторных запусков")
    parser.add_argument("--manifest-cache-max-age", type=int, default=10800,
                        help="Максимальный возраст кэша в секундах")
    parser.add_argument("--archive-dir", type=Path, help="Локальные ZIP вместо HTTP (для повторного импорта)")
    parser.add_argument("--recent-hours", type=int,
                        help="Свежие пакеты GKG в окне UTC. Для sasha_gdelt_news без дат по умолчанию 2 часа")
    # parser.php shell-quotes the whole registry `argument` value as one argv
    # item. Expand only that exact launcher shape; ordinary CLI calls already
    # arrive as individual argv entries and remain untouched.
    args = parser.parse_args(expand_registered_argument(sys.argv)[1:])
    if args.recent_hours is None:
        historical = any((args.start, args.end, args.replay, args.jsonl, args.manifest_file, args.archive_dir))
        use_recent = args.table_name == "sasha_gdelt_news" and not historical and args.streams == DEFAULT_STREAMS
        args.recent_hours = DEFAULT_RECENT_HOURS if use_recent else 0
    if args.recent_hours:
        if not 1 <= args.recent_hours <= 48 or args.replay or args.jsonl or args.manifest_file or args.archive_dir:
            parser.error("recent mode requires 1..48 hours and no replay/alternate input")
        if args.manifest_cache_max_age < 0 or args.manifest_cache_max_age > 86400:
            parser.error("manifest cache age must be 0..86400 seconds")
        # GDELT posts 15-minute batches a few minutes after each interval.
        # Keep a 30-minute publication buffer so the live lane never requests
        # a manifest-listed file before it is available; the rolling window
        # and checkpoint preserve complete coverage.
        end = utc_now() - timedelta(minutes=30)
        args.start = (end - timedelta(hours=args.recent_hours)).isoformat()
        args.end = end.isoformat()
        args.streams = "gkg"
        args.max_units = min(args.max_units or 8, 8)
        args.batch_size = min(args.batch_size, 128)
    validate_args(args)
    if args.start < timestamp("2015-02-19"):
        parser.error("GDELT 2.0 поддерживается с 2015-02-19")
    if not set(args.streams.split(",")) <= COLUMNS.keys():
        parser.error("Допустимые streams: export,mentions,gkg")
    with recent_time_budget(args), NewsSink(args) as sink:
        if not sink.active:
            print("GDELT: свежая выгрузка уже запущена для этой таблицы", flush=True)
            return
        print(f"GDELT: таблица {args.table_name}; период {args.start} — {args.end} UTC", flush=True)
        process(args, sink)


if __name__ == "__main__":
    run(main)
