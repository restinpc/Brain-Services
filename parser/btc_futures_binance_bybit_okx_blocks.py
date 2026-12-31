"""Lossless blocks for BTC futures. Format 1 is a MySQL COMPRESS-compatible JSON array."""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import struct
import zlib


TABLE = "sasha_btc_futures_binance_bybit_okx"
STAGE = TABLE + "_blocks_v1"
BACKUP = TABLE + "_rows_v1"
# Tables_analyzer enumerates all sasha_* names, including views. Avoid a full
# decompression of every event in its routine scan of the compact table.
VIEW = "v_" + TABLE + "_events"
BLOCK_SIZE = 4096

# capture_id is shared by every event in the block. Column order is part of format 1.
FIELDS = (
    ("event_no", "BIGINT UNSIGNED"), ("venue", "VARCHAR(8)"), ("kind", "VARCHAR(8)"),
    ("symbol", "VARCHAR(16)"), ("event_id", "VARCHAR(64)"), ("event_time", "DATETIME(3)"),
    ("event_ms", "BIGINT UNSIGNED"), ("pub_ms", "BIGINT UNSIGNED"),
    ("recv_ns", "BIGINT UNSIGNED"), ("mono_ns", "BIGINT UNSIGNED"),
    ("connection_no", "INT UNSIGNED"), ("bid", "DECIMAL(24,10)"),
    ("bid_size", "DECIMAL(24,10)"), ("ask", "DECIMAL(24,10)"),
    ("ask_size", "DECIMAL(24,10)"), ("price", "DECIMAL(24,10)"),
    ("size", "DECIMAL(24,10)"), ("side", "VARCHAR(4)"), ("details", "JSON"),
    ("loaded_at", "DATETIME(3)"),
)
FIELD_NAMES = tuple(k for k, _ in FIELDS)
BLOCK_FIELDS = "capture_id,first_no,event_count,event_time,last_time,format_version,raw_sha256,payload"


def connect_local_mysql():
    from dotenv import load_dotenv
    import mysql.connector

    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    host = os.environ["DB_HOST"]
    if host not in ("127.0.0.1", "localhost", "::1"):
        raise ValueError("Local MySQL only")
    return mysql.connector.connect(
        host=host, port=int(os.getenv("DB_PORT", 3306)), user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"], database=os.environ["DB_NAME"],
        connection_timeout=10, autocommit=True, time_zone="+00:00",
    )


def create_sql(table=TABLE):
    if table not in (TABLE, STAGE):
        raise ValueError(table)
    return f"""CREATE TABLE IF NOT EXISTS `{table}` (
        capture_id BIGINT UNSIGNED NOT NULL,
        first_no BIGINT UNSIGNED NOT NULL,
        event_count INT UNSIGNED NOT NULL,
        event_time DATETIME(3) NOT NULL COMMENT 'Earliest exchange time in block, UTC',
        last_time DATETIME(3) NOT NULL COMMENT 'Latest exchange time in block, UTC',
        format_version TINYINT UNSIGNED NOT NULL,
        raw_sha256 BINARY(32) NOT NULL,
        payload MEDIUMBLOB NOT NULL,
        PRIMARY KEY (capture_id,first_no),
        INDEX idx_time (event_time,last_time)
    ) ENGINE=InnoDB ROW_FORMAT=DYNAMIC COMMENT='BTC futures lossless event blocks v1'"""


def insert_sql(table=TABLE):
    if table not in (TABLE, STAGE):
        raise ValueError(table)
    return f"INSERT INTO `{table}` ({BLOCK_FIELDS}) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)"


def timestamp(dt):
    return dt.isoformat(sep=" ", timespec="milliseconds")


def pack(capture_id, first_no, count, earliest, latest, raw):
    if not 0 < count <= BLOCK_SIZE:
        raise ValueError("Invalid block length")
    # UNCOMPRESS() reads a little-endian size prefix. MySQL pads a trailing space.
    data = struct.pack("<I", len(raw)) + zlib.compress(raw, 4)
    if data.endswith(b" "):
        data += b"."
    return (capture_id, first_no, count, earliest, latest, 1, hashlib.sha256(raw).digest(), data)


def unpack_raw(block):
    capture_id, first_no, _, _, _, version, digest, data = block
    if version != 1:
        raise ValueError(f"Unknown BTC block version {version}")
    raw = zlib.decompress(data[4:])
    if len(raw) != struct.unpack_from("<I", data)[0] or hashlib.sha256(raw).digest() != digest:
        raise ValueError(f"Corrupt block {capture_id}/{first_no}")
    return raw


def unpack(block):
    rows = json.loads(unpack_raw(block))
    if len(rows) != block[2]:
        raise ValueError("Event count mismatch")
    for no, row in enumerate(rows, block[1]):
        if len(row) != len(FIELDS) or row[0] != no:
            raise ValueError(f"Invalid event at {block[0]}/{no}")
        yield row


def live_block(rows):
    """Convert the parser's market_row tuples without converting prices to floats."""
    loaded = timestamp(datetime.now(timezone.utc).replace(tzinfo=None))
    capture_id, first_no = rows[0][:2]
    events = []
    for no, row in enumerate(rows, first_no):
        if row[:2] != (capture_id, no):
            raise ValueError("Unordered input or mixed sessions")
        values = list(row[1:])
        values[5] = timestamp(values[5])
        if values[18] is not None:
            values[18] = json.loads(values[18])
        events.append([*values, loaded])
    times = [r[5] for r in events]
    raw = json.dumps(events, separators=(",", ":"), allow_nan=False).encode()
    return pack(capture_id, first_no, len(events), min(times), max(times), raw)


# The legacy reader uses a raw MySQL cursor to preserve all decimal digits and JSON.
# All text except event_id is a fixed symbol/enum, decimal or UTC timestamp.
_safe = re.compile(rb"[A-Za-z0-9_.:-]+\Z")


def legacy_json(r):
    if not _safe.fullmatch(r[4]) or not _safe.fullmatch(r[3]):
        raise ValueError("Unexpected symbol or event ID")
    return (b'[%s,"%s","%s","%s","%s","%s",%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,"%s"]'
            % (*r[:7], r[7] or b"null", *r[8:11],
               *(b'"' + v + b'"' if v is not None else b'null' for v in r[11:18]),
               r[18] or b"null", r[19]))


def legacy_block(capture_id, first_no, rows):
    if int(rows[0][0]) != first_no or int(rows[-1][0]) != first_no + len(rows) - 1:
        raise ValueError(f"Non-contiguous event_no at {capture_id}/{first_no}")
    times = [r[5] for r in rows]
    raw = b"[" + b",".join(map(legacy_json, rows)) + b"]"
    return pack(capture_id, first_no, len(rows), min(times).decode(), max(times).decode(), raw)


def events_sql(table=TABLE):
    if table not in (TABLE, STAGE):
        raise ValueError(table)
    columns = ", ".join(f"`{name}` {kind} PATH '$[{i}]' ERROR ON EMPTY ERROR ON ERROR"
                        for i, (name, kind) in enumerate(FIELDS))
    return f"""SELECT b.capture_id, e.*, b.first_no AS block_first_no,
        b.event_time AS block_start, b.last_time AS block_end FROM `{table}` b
        JOIN JSON_TABLE(CONVERT(UNCOMPRESS(b.payload) USING utf8mb4),
        '$[*]' COLUMNS ({columns})) AS e ON TRUE"""


def create_view_sql():
    return f"CREATE SQL SECURITY INVOKER VIEW `{VIEW}` AS " + events_sql()


def normalized_event(values):
    """Return the parser's original (kind, event) shape for streaming analysis."""
    (_, venue, kind, _, uid, _, event_ms, pub_ms, recv_ns, mono_ns, connection,
     bid, bid_size, ask, ask_size, price, size, side, details, _) = values
    if kind != "trade" or venue == "binance":
        uid = int(uid)
    event = dict(venue=venue, id=uid, event_ms=event_ms, recv_ns=recv_ns,
                 mono_ns=mono_ns, connection=connection)
    if pub_ms is not None:
        event["pub_ms"] = pub_ms
    if kind == "bbo":
        event.update(bid=bid, bid_size=bid_size, ask=ask, ask_size=ask_size)
    elif kind == "trade":
        event.update(price=price, size=size, side=side)
    if details:
        event.update(details)
    return kind, event


def read_capture(conn, capture_id, through):
    """Keyset paging limits RAM and avoids holding an open result during analysis."""
    expected = 1
    with conn.cursor() as cur:
        while expected <= through:
            cur.execute(f"SELECT {BLOCK_FIELDS} FROM `{TABLE}` "
                        "WHERE capture_id=%s AND first_no BETWEEN %s AND %s "
                        "ORDER BY first_no LIMIT 16", (capture_id, expected, through))
            batch = cur.fetchall()
            if not batch:
                raise ValueError(f"Missing block at {capture_id}/{expected}")
            for block in batch:
                if block[1] != expected:
                    raise ValueError(f"Gap at {capture_id}/{expected}")
                for row in unpack(block):
                    yield normalized_event(row)
                expected += block[2]
        if expected != through + 1:
            raise ValueError("Capture total mismatch")
