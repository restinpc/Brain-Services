"""Binance, Bybit and OKX BTC/USDT perpetual quotes, 5-level books and trades to MySQL."""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
import gzip
import json
import math
import os
from pathlib import Path
import random
import time

from dotenv import load_dotenv
import mysql.connector
from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

if __package__:
    from . import btc_futures_binance_bybit_okx_blocks as blocks
else:
    import btc_futures_binance_bybit_okx_blocks as blocks


@dataclass(frozen=True)
class Feed:
    venue: str
    url: str
    kinds: tuple[str, ...]
    subscribe: dict | None = None


TABLE_NAME = blocks.TABLE
SYMBOLS = {"binance": "BTCUSDT", "bybit": "BTCUSDT", "okx": "BTC-USDT-SWAP"}
KINDS = ("bbo", "depth5", "trade")
VENUES = ("binance", "bybit", "okx")
FEEDS = (
    Feed("binance", "wss://fstream.binance.com/public/ws/btcusdt@bookTicker", ("bbo",)),
    Feed("binance", "wss://fstream.binance.com/public/ws/btcusdt@depth5@100ms", ("depth5",)),
    Feed("binance", "wss://fstream.binance.com/market/ws/btcusdt@aggTrade", ("trade",)),
    Feed("bybit", "wss://stream.bybit.com/v5/public/linear", KINDS, {
        "op": "subscribe",
        "args": ["orderbook.1.BTCUSDT", "orderbook.50.BTCUSDT", "publicTrade.BTCUSDT"],
    }),
    Feed("okx", "wss://ws.okx.com/ws/v5/public", KINDS, {
        "op": "subscribe",
        "args": [{"channel": c, "instId": "BTC-USDT-SWAP"}
                 for c in ("bbo-tbt", "books5", "trades")],
    }),
)
CHUNK_NS = 300 * 10**9


class BybitBook:
    """Bybit publishes level 50 as snapshot + absolute quantity changes."""

    def __init__(self):
        self.sides = ({}, {})
        self.last = None

    def update(self, action, data):
        uid = int(data["u"])
        if action == "snapshot":
            self.sides = ({}, {})
        elif action != "delta" or self.last is None or uid == 1 or uid != self.last + 1:
            raise ValueError("Bybit depth requires a new snapshot")
        self.last = uid
        top = []
        for side, key in zip(self.sides, ("b", "a")):
            for price, size in data[key]:
                p = float(price)
                if float(size) == 0:
                    side.pop(p, None)
                else:
                    side[p] = [price, size]
            prices = sorted(side, reverse=key == "b")
            for p in prices[50:]:
                del side[p]
            top.append([side[p] for p in prices[:5]])
        return top


def book(kind, ts, uid, bids, asks, **fields):
    if not bids or not asks or not 0 < float(bids[0][0]) < float(asks[0][0]):
        raise ValueError("empty or crossed order book")
    row = dict(event_ms=int(ts), id=uid, **fields)
    if kind == "bbo":
        row.update(bid=bids[0][0], bid_size=bids[0][1], ask=asks[0][0], ask_size=asks[0][1])
    else:
        row.update(bids=[x[:2] for x in bids[:5]], asks=[x[:2] for x in asks[:5]])
    return kind, row


def trade(ts, uid, price, size, side, **fields):
    if side not in ("buy", "sell") or not float(price) > 0 or not float(size) > 0:
        raise ValueError("invalid trade")
    return "trade", dict(event_ms=int(ts), id=uid, price=price, size=size, side=side, **fields)


def normalize(venue, message, depth):
    """Yield every trade in a batch. Prices and sizes retain exchange precision."""
    if message.get("event") == "error" or message.get("success") is False or "code" in message:
        raise ValueError(f"subscription failed: {str(message)[:200]}")
    if venue == "binance":
        d = message.get("data", message)
        if d.get("s") != "BTCUSDT" or int(d.get("st", 1)) != 1:
            raise ValueError("unexpected Binance instrument or event")
        ts, pub = d["T"], d["E"]
        if d["e"] == "bookTicker":
            yield book("bbo", ts, d["u"], [[d["b"], d["B"]]], [[d["a"], d["A"]]], pub_ms=pub)
        elif d["e"] == "depthUpdate":
            yield book("depth5", ts, d["u"], d["b"], d["a"], pub_ms=pub, prev_id=d["pu"])
        elif d["e"] == "aggTrade":
            yield trade(ts, d["a"], d["p"], d["q"], "sell" if d["m"] else "buy",
                        pub_ms=pub, first_id=d["f"], last_id=d["l"])
        else:
            raise ValueError(f"unexpected Binance event: {d['e']}")
    elif venue == "bybit":
        if "topic" not in message:  # subscription and heartbeat acknowledgements
            return
        topic, d, pub = message["topic"], message["data"], message["ts"]
        if topic == "publicTrade.BTCUSDT":
            for x in d:
                yield trade(x["T"], x["i"], x["p"], x["v"], x["S"].lower(),
                            pub_ms=pub, seq=x.get("seq"), block=x.get("BT", False))
        elif topic in ("orderbook.1.BTCUSDT", "orderbook.50.BTCUSDT"):
            if topic == "orderbook.1.BTCUSDT":
                if message["type"] != "snapshot":
                    raise ValueError("expected Bybit L1 snapshot")
                kind, bids, asks = "bbo", d["b"], d["a"]
            else:
                kind = "depth5"
                bids, asks = depth.update(message["type"], d)
            yield book(kind, message["cts"], d["u"], bids, asks, pub_ms=pub, seq=d["seq"])
        else:
            raise ValueError(f"unexpected Bybit topic: {topic}")
    elif venue == "okx":
        if "event" in message:
            return
        arg = message["arg"]
        if arg["instId"] != "BTC-USDT-SWAP":
            raise ValueError("unexpected OKX instrument")
        for x in message["data"]:
            if arg["channel"] == "trades":
                yield trade(x["ts"], x["tradeId"], x["px"], x["sz"], x["side"],
                            count=int(x.get("count", 1)), seq=x.get("seqId"))
            else:
                kind = {"bbo-tbt": "bbo", "books5": "depth5"}[arg["channel"]]
                yield book(kind, x["ts"], x["seqId"], x["bids"], x["asks"])
    else:
        raise ValueError(venue)


async def receive(feed, connection, queue):
    depth = BybitBook()  # never carry deltas over a reconnect
    async with connect(feed.url, open_timeout=10, close_timeout=2, ping_interval=20,
                       ping_timeout=15, max_queue=256) as ws:
        if feed.subscribe:
            await ws.send(json.dumps(feed.subscribe))
        last = dict.fromkeys(feed.kinds, time.monotonic())
        heartbeat = time.monotonic() + 15
        while True:
            async with asyncio.timeout(60 if feed.kinds == ("trade",) else 20):
                frame = await ws.recv()
            mono_ns, recv_ns = time.monotonic_ns(), time.time_ns()
            now = mono_ns / 1e9
            if frame != "pong":
                for kind, row in normalize(feed.venue, json.loads(frame), depth):
                    if kind not in feed.kinds:
                        raise ValueError(f"unexpected {kind} on {feed.kinds}")
                    last[kind] = now
                    row.update(venue=feed.venue, connection=connection,
                               recv_ns=recv_ns, mono_ns=mono_ns)
                    queue.put_nowait((kind, row))
            for kind, seen in last.items():
                if now - seen > (60 if kind == "trade" else 20):
                    raise TimeoutError(f"stale {kind}")
            if feed.subscribe and now >= heartbeat:
                await ws.send('{"op":"ping"}' if feed.venue == "bybit" else "ping")
                heartbeat = now + 15


async def subscribe(feed, queue):
    attempt, delay = 0, 1
    while True:
        attempt += 1
        start = time.monotonic()
        try:
            await receive(feed, attempt, queue)
        except (OSError, WebSocketException, ValueError, KeyError, IndexError, TypeError) as exc:
            error = f"{type(exc).__name__}: {exc}"[:240]
            print(f"{feed.venue} {feed.kinds} reconnect: {error}", flush=True)
            queue.put_nowait(("errors", dict(venue=feed.venue, kinds=feed.kinds,
                                             connection=attempt, error=error,
                                             mono_ns=time.monotonic_ns(), recv_ns=time.time_ns())))
            if time.monotonic() - start > 60:
                delay = 1
            await asyncio.sleep(delay + random.random())
            delay = min(delay * 2, 30)


def ensure_table(conn):
    with conn.cursor() as cursor:
        cursor.execute(blocks.create_sql())
        cursor.execute(f"SELECT * FROM `{TABLE_NAME}` LIMIT 0")
        names = tuple(cursor.column_names)
        cursor.fetchall()
        if names == tuple(blocks.BLOCK_FIELDS.split(",")):
            return "blocks"
        if names == ("capture_id", *blocks.FIELD_NAMES):
            return "legacy"
        raise RuntimeError(f"Unexpected schema for {TABLE_NAME}")


LEGACY_INSERT_SQL = f"""
    INSERT INTO `{TABLE_NAME}`
        (capture_id, event_no, venue, kind, symbol, event_id, event_time, event_ms, pub_ms,
         recv_ns, mono_ns, connection_no, bid, bid_size, ask, ask_size, price, size, side, details)
    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
    ON DUPLICATE KEY UPDATE event_no = event_no
"""


def market_row(capture_id, number, kind, row):
    venue = row["venue"]
    event_time = datetime.fromtimestamp(row["event_ms"] / 1000, timezone.utc).replace(tzinfo=None)
    details = {k: row[k] for k in ("bids", "asks", "prev_id", "first_id", "last_id",
                                   "seq", "count", "block") if k in row}
    if kind == "depth5":
        bid, bid_size = row["bids"][0]
        ask, ask_size = row["asks"][0]
    else:
        bid, bid_size = row.get("bid"), row.get("bid_size")
        ask, ask_size = row.get("ask"), row.get("ask_size")
    return (capture_id, number, venue, kind, SYMBOLS[venue], str(row["id"]), event_time,
            row["event_ms"], row.get("pub_ms"), row["recv_ns"], row["mono_ns"], row["connection"],
            bid, bid_size, ask, ask_size, row.get("price"), row.get("size"), row.get("side"),
            json.dumps(details, separators=(",", ":")) if details else None)


class MySQLStorage:
    """One thread owns the connection for the whole recording."""

    def __init__(self, config):
        self.config = config
        self.conn = None
        self.saved = 0
        self.layout = None
        self.block_count = 0

    def open(self):
        self.conn = mysql.connector.connect(**self.config)
        layout = ensure_table(self.conn)
        if self.layout and self.layout != layout:
            raise RuntimeError("Table format changed during capture")
        self.layout = layout

    def close(self):
        if self.conn is not None:
            self.conn.close()

    def save(self, capture_id, batch):
        events = ((kind, row) for kind, row in batch if kind != "errors")
        rows = [market_row(capture_id, number, kind, row)
                for number, (kind, row) in enumerate(events, self.saved + 1)]
        if not rows:
            return
        # Construct once so a retry repeats the same timestamp and payload.
        block = blocks.live_block(rows) if self.layout == "blocks" else None
        for attempt in range(2):
            try:
                if block is not None:
                    with self.conn.cursor(prepared=True) as cursor:
                        cursor.execute(blocks.insert_sql(), block)
                else:
                    with self.conn.cursor() as cursor:
                        cursor.executemany(LEGACY_INSERT_SQL, rows)
                self.conn.commit()
                break
            except mysql.connector.Error as exc:
                if block is not None and attempt and exc.errno == 1062:
                    self.conn.rollback()
                    with self.conn.cursor() as cursor:
                        cursor.execute(f"SELECT raw_sha256 FROM `{TABLE_NAME}` "
                                       "WHERE capture_id=%s AND first_no=%s", block[:2])
                        if cursor.fetchone() == (block[6],):
                            break
                if exc.errno in (2006, 2013, 2055) and not attempt:
                    # A lost COMMIT response can mean the data already reached MySQL.
                    # Replay exactly the same capture_id and event_no values.
                    self.close()
                    self.open()
                    continue
                self.conn.rollback()
                raise
        self.saved += len(rows)
        self.block_count += int(block is not None)


def save_batch(directory, start_ns, batch):
    files = defaultdict(bytearray)
    for kind, row in batch:
        part = (row["mono_ns"] - start_ns) // CHUNK_NS
        path = directory / f"{part:06d}.{kind}.jsonl.gz"
        files[path].extend((json.dumps(row, separators=(",", ":")) + "\n").encode())
    for path, data in files.items():
        # A closed gzip member per batch keeps earlier batches readable on interruption.
        with gzip.open(path, "ab", compresslevel=1) as fp:
            fp.write(data)


async def writer(queue, finished, flush):
    counts = Counter()
    while not (finished.is_set() and queue.empty()):
        batch = []
        try:
            async with asyncio.timeout(1):
                while len(batch) < blocks.BLOCK_SIZE:
                    batch.append(await queue.get())
        except TimeoutError:
            pass
        if batch:
            await flush(batch)
            counts.update(f"{row['venue']}.{kind}" for kind, row in batch)
    return counts


async def stream(seconds, flush):
    queue = asyncio.Queue(maxsize=50_000)
    finished = asyncio.Event()
    sink = asyncio.create_task(writer(queue, finished, flush))
    producers = [asyncio.create_task(subscribe(feed, queue)) for feed in FEEDS]
    try:
        done, _ = await asyncio.wait([sink, *producers], timeout=seconds or None,
                                     return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()  # disk errors and queue overflow must stop the capture
    except asyncio.CancelledError:
        print("Stopping capture...", flush=True)
    finally:
        for task in producers:
            task.cancel()
        await asyncio.gather(*producers, return_exceptions=True)
        finished.set()
        counts = await sink
    return counts


async def collect(directory, seconds, db_config=None):
    if directory is None and db_config is None:
        raise ValueError("No output selected")
    storage = MySQLStorage(db_config) if db_config is not None else None
    loop = asyncio.get_running_loop()
    with ThreadPoolExecutor(max_workers=1) as worker:
        try:
            if storage:
                await loop.run_in_executor(worker, storage.open)
            if directory is not None:
                directory.mkdir(parents=True, exist_ok=False)
            start_ns, capture_id = time.monotonic_ns(), time.time_ns()
            metadata = dict(start_mono_ns=start_ns, start_utc_ns=capture_id,
                            symbols=SYMBOLS, mysql_table=TABLE_NAME if storage else None,
                            size_units={"binance": "BTC", "bybit": "BTC", "okx": "contracts"},
                            feeds=[vars(feed) for feed in FEEDS], requested_seconds=seconds)
            if storage:
                metadata["mysql_layout"] = storage.layout
                print(f"MySQL: {TABLE_NAME}, capture_id={capture_id}, layout={storage.layout}", flush=True)
            if directory is not None:
                manifest = directory / "capture.json"
                manifest.write_text(json.dumps(metadata, indent=2), encoding="utf-8")
                print(f"Recording to {directory.resolve()}", flush=True)

            def persist(batch):
                if directory is not None:
                    save_batch(directory, start_ns, batch)
                if storage:
                    storage.save(capture_id, batch)

            counts = await stream(seconds, lambda batch: loop.run_in_executor(worker, persist, batch))
        finally:
            if storage:
                await loop.run_in_executor(worker, storage.close)
    if storage:
        metadata["mysql_events"] = storage.saved
        metadata["mysql_rows"] = storage.block_count if storage.layout == "blocks" else storage.saved
        print(f"MySQL: {storage.saved} events in {metadata['mysql_rows']} rows of {TABLE_NAME}", flush=True)
    if directory is not None:
        metadata.update(end_utc_ns=time.time_ns(), counts=counts)
        manifest.write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    print(json.dumps(counts, sort_keys=True), flush=True)
    missing = [f"{v}.{k}" for v in VENUES for k in KINDS if not counts[f"{v}.{k}"]]
    if missing:
        print("Missing streams: " + ", ".join(missing))
    return 2 if missing else 0


def parse_args(argv=None):
    load_dotenv(Path(__file__).resolve().parent.parent / ".env")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("table_name", nargs="?", choices=[TABLE_NAME], default=TABLE_NAME)
    parser.add_argument("host", nargs="?", default=os.getenv("DB_HOST"))
    parser.add_argument("port", nargs="?", type=int, default=os.getenv("DB_PORT", "3306"))
    parser.add_argument("user", nargs="?", default=os.getenv("DB_USER"))
    parser.add_argument("password", nargs="?", default=os.getenv("DB_PASSWORD"))
    parser.add_argument("database", nargs="?", default=os.getenv("DB_NAME"))
    parser.add_argument("--seconds", type=float, default=300, help="0 = until Ctrl+C")
    parser.add_argument("--output", type=Path, help="also write JSONL archives to a new directory")
    parser.add_argument("--analyze", action="store_true", help="write lead/lag reports after capture")
    parser.add_argument("--dry-run", action="store_true", help="only write local files, skip MySQL")
    args = parser.parse_args(argv)
    if not math.isfinite(args.seconds) or args.seconds < 0:
        parser.error("--seconds must be finite and nonnegative")
    if not args.dry_run:
        if not all((args.host, args.user, args.database)) or args.password is None:
            parser.error("Provide MySQL connection parameters or configure DB_* in .env")
        if not 1 <= args.port <= 65535:
            parser.error("Invalid MySQL port")
    if args.output is None and (args.analyze or args.dry_run):
        args.output = Path("reports") / datetime.now(timezone.utc).strftime("btc-%Y%m%dT%H%M%SZ")
    if args.output is not None and args.output.exists():
        parser.error(f"{args.output} already exists, use a new directory")
    return args


def main(argv=None):
    args = parse_args(argv)
    db_config = None
    if not args.dry_run:
        db_config = dict(host=args.host, port=args.port, user=args.user,
                         password=args.password, database=args.database,
                         connection_timeout=10, autocommit=False)
    try:
        code = asyncio.run(collect(args.output, args.seconds, db_config))
    except mysql.connector.Error as exc:
        print(f"[ERROR] MySQL {TABLE_NAME}: {exc}")
        return 1
    if args.analyze:
        if __package__:
            from .btc_futures_binance_bybit_okx_lead_lag import Settings, write_report
        else:
            from btc_futures_binance_bybit_okx_lead_lag import Settings, write_report
        analysis_code = write_report(args.output, Settings())
        return code or analysis_code
    if not code:
        print("DONE")
    return code


if __name__ == "__main__":
    raise SystemExit(main())
