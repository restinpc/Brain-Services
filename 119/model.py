"""Brain 119. Spot depth contexts and historical outcomes for BTC and ETH."""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta, timezone
import json
import math
import re
from statistics import fmean

import numpy as np
from sqlalchemy import text

from brain_framework import ensure_weights_table, get_service_config


# No synthetic signal for EUR/USD, uncovered periods or insufficient history.
PRETEST_ALLOW_EMPTY = True
SYMBOLS = {"brain_rates_btc_usd": "btcusdt", "brain_rates_eth_usd": "ethusdt"}
METRICS = ("depth", "near", "agreement", "wall")
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)
SECOND = timedelta(seconds=1)


def _side(raw, *, bid):
    levels = json.loads(raw) if isinstance(raw, (bytes, str, bytearray)) else raw
    if not isinstance(levels, list) or len(levels) < 50:
        raise ValueError("Need 50 levels on each side")
    prices, sizes = [], []
    for level in levels[:50]:
        if not isinstance(level, (list, tuple)) or len(level) != 2:
            raise ValueError("Invalid level")
        price, size = map(float, level)
        if not (math.isfinite(price) and math.isfinite(size) and price > 0 and size > 0):
            raise ValueError("Invalid price or size")
        if prices and (price >= prices[-1] if bid else price <= prices[-1]):
            raise ValueError("Unsorted or duplicate price")
        prices.append(price)
        sizes.append(size)
    return prices[0], sizes


def _imbalance(bid, ask):
    total = bid + ask
    if not math.isfinite(total) or total <= 0:
        raise ValueError("Invalid total size")
    return (bid - ask) / total


def snapshot_features(row, max_spread_bps):
    """Accept both the streaming parser's numeric arrays and REST string arrays."""
    try:
        bid, buys = _side(row["bids_json"], bid=True)
        ask, sells = _side(row["asks_json"], bid=False)
        spread = (ask - bid) / (bid / 2 + ask / 2) * 10_000
        if not 0 < spread <= max_spread_bps:
            return None
        return {
            "depth": _imbalance(sum(buys), sum(sells)),
            "near": _imbalance(sum(buys[:5]), sum(sells[:5])),
            "wall": _imbalance(max(buys), max(sells)),
            "spread_bps": spread,
        }
    except (ValueError, KeyError, TypeError, ArithmeticError):
        return None


def _events(symbol, start, unit, samples, threshold):
    """One observation per hour. On D1 each represented hour has equal weight."""
    frame = "h1" if unit == HOUR else "d1"
    values = {key: fmean(item[key] for _, item in samples) for key in samples[0][1]}
    spread = values.pop("spread_bps")
    depth, near = values["depth"], values["near"]
    if depth * near > 0 and min(abs(depth), abs(near)) >= threshold:
        values["agreement"] = math.copysign(min(abs(depth), abs(near)), depth)
    for metric, score in values.items():
        state = "bid" if score >= threshold else "ask" if score <= -threshold else "balanced"
        yield {
            "date_dt": start + unit - SECOND,
            "event_type": f"{symbol}_{frame}_{metric}_{state}",
            "value": score,
            "pct_change": score * 100,
            "source_time": samples[-1][0],
            "sample_count": len(samples),
            "spread_bps": spread,
        }


async def build_events(symbol, rows, cutoff, cfg):
    """Reduce the final snapshot of each completed UTC hour into H1 and D1 contexts."""
    threshold = float(cfg["imbalance_threshold"])
    min_hours = int(cfg["min_day_hours"])
    max_spread = float(cfg["max_spread_bps"])
    if not (0 < threshold < 1 and 1 <= min_hours <= 24 and 0 < max_spread < math.inf):
        raise ValueError("Invalid order book settings")
    latest = {}
    async for row in rows:
        stamp = row["timestamp"]
        if not isinstance(stamp, datetime):
            continue
        hour = stamp.replace(minute=0, second=0, microsecond=0)
        if hour + HOUR > cutoff:
            continue
        key = stamp, row["id"]
        if hour not in latest or key > latest[hour][0]:
            # Keep only compact features, never a history of 500-level JSON.
            latest[hour] = key, row["last_update_id"], snapshot_features(row, max_spread)

    days = defaultdict(list)
    events = []
    last_id = -1
    for hour, ((stamp, _), uid, features) in sorted(latest.items()):
        if uid is None or uid <= last_id or features is None:
            continue
        last_id = uid
        sample = stamp, features
        events.extend(_events(symbol, hour, HOUR, [sample], threshold))
        days[hour.replace(hour=0)].append(sample)
    for day, samples in days.items():
        if day + DAY <= cutoff and len(samples) >= min_hours:
            events.extend(_events(symbol, day, DAY, samples, threshold))
    return events


def _table(name):
    if not re.fullmatch(r"[a-zA-Z0-9_]+", name):
        raise ValueError("Invalid table name")
    return f"`{name}`"


def _hourly_query(table):
    # The timestamp index covers the inner scan. Transfer only hourly JSON
    # payloads, even when the parser is writing a snapshot every five seconds.
    source = _table(table)
    return text(f"""
        SELECT s.id, s.`timestamp`, s.last_update_id, s.bids_json, s.asks_json
        FROM {source} AS s
        JOIN (
            SELECT MAX(`timestamp`) AS stamp
            FROM {source} WHERE `timestamp` < :cutoff
            GROUP BY DATE(`timestamp`), HOUR(`timestamp`)
        ) AS latest ON s.`timestamp` = latest.stamp
        ORDER BY s.`timestamp`, s.id
    """)


async def enrich_dataset(engine_vlad, engine_brain):
    cfg = get_service_config()
    dataset = cfg["dataset"]
    engine = {"vlad": engine_vlad, "brain": engine_brain}[dataset["source_engine"]]
    name = dataset["enriched_table"]
    destination = _table(name)
    contexts = _table(name + "_indexes")
    weights = _table(name + "_weights")
    cutoff = datetime.now(timezone.utc).replace(tzinfo=None, minute=0, second=0, microsecond=0)
    events, counts = [], {}
    async with engine.connect() as conn:
        for symbol, table in dataset["sources"].items():
            if symbol not in SYMBOLS.values() or _table(table).lower() in (
                destination.lower(), contexts.lower(), weights.lower()
            ):
                raise ValueError(f"Invalid source for {symbol}")
            async with conn.stream(_hourly_query(table), {"cutoff": cutoff}) as result:
                rows = await build_events(symbol, result.mappings(), cutoff, cfg["model"])
            if not rows:
                raise ValueError(f"No usable complete hours for {symbol}. Previous data preserved.")
            counts[symbol] = sum(row["event_type"].startswith(f"{symbol}_h1_depth_") for row in rows)
            events.extend(rows)
    if not events:
        raise ValueError("No configured order book sources")

    # The source tables are read-only. Replace only the derived rows in one
    # InnoDB transaction. Preserve context IDs referenced by the values cache.
    events.sort(key=lambda row: (row["date_dt"], row["event_type"]))
    await ensure_weights_table(engine_vlad, name + "_weights")
    async with engine_vlad.begin() as conn:
        await conn.execute(text(f"""
            CREATE TABLE IF NOT EXISTS {destination} (
                id BIGINT AUTO_INCREMENT PRIMARY KEY,
                date_dt DATETIME NOT NULL,
                event_type VARCHAR(64) NOT NULL,
                value DOUBLE NOT NULL,
                pct_change DOUBLE NOT NULL,
                source_time DATETIME(6) NOT NULL,
                sample_count INT NOT NULL,
                spread_bps DOUBLE NOT NULL,
                UNIQUE KEY uq_event (date_dt, event_type),
                INDEX idx_type (event_type)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """))
        await conn.execute(text(f"""
            CREATE TABLE IF NOT EXISTS {contexts} (
                id INT AUTO_INCREMENT PRIMARY KEY,
                event_type VARCHAR(64) NOT NULL UNIQUE,
                date_added DATETIME NOT NULL
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """))
        await conn.execute(text(f"DELETE FROM {destination}"))
        insert = text(f"""
            INSERT INTO {destination}
                (date_dt, event_type, value, pct_change, source_time, sample_count, spread_bps)
            VALUES
                (:date_dt, :event_type, :value, :pct_change, :source_time, :sample_count, :spread_bps)
        """)
        for pos in range(0, len(events), 1000):
            await conn.execute(insert, events[pos:pos + 1000])
        # Different metrics often have exactly the same first timestamp.
        # A TRUNCATE + re-number by date would change the meaning of cached codes.
        await conn.execute(text(f"""
            INSERT INTO {contexts} (event_type, date_added)
            SELECT event_type, MIN(date_dt) FROM {destination}
            GROUP BY event_type ORDER BY event_type
            ON DUPLICATE KEY UPDATE date_added = VALUES(date_added)
        """))
        await conn.execute(text(f"""
            INSERT IGNORE INTO {weights} (weight_code, ctx_id, mode, shift)
            SELECT CONCAT(i.id, '_', m.kind, '_0'), i.id, m.kind, 0
            FROM {contexts} i CROSS JOIN (SELECT 0 AS kind UNION ALL SELECT 1) m
        """))
    return {"complete_hours": counts, "enriched_rows": len(events), "cutoff_utc": cutoff.isoformat()}


def _frame(date, daily):
    if date.tzinfo is not None:
        date = date.astimezone(timezone.utc).replace(tzinfo=None)
    return date.replace(hour=0 if daily else date.hour, minute=0, second=0, microsecond=0)


def _key_dates(dataset, index):
    if index.get("key_field") == "event_type" and index.get("key_dates") is not None:
        return index["key_dates"]
    grouped = defaultdict(list)
    for row in index.get("full_dataset", dataset) or ():
        stamp = row.get("date_dt") or row.get("date")
        if isinstance(stamp, datetime):
            grouped[row["event_type"]].append(stamp)
    return grouped


def _outcomes(starts, times, t1, seconds):
    """Exact event candle followed immediately by the next candle, without gaps."""
    pos = np.searchsorted(times, starts)
    exists = pos + 1 < len(times)
    pos, starts = pos[exists], starts[exists]
    valid = ((times[pos] == starts) & (times[pos + 1] == starts + seconds)
             & np.isfinite(t1[pos]))
    return pos[valid]


def _prefix(values):
    return np.concatenate(([0.0], np.cumsum(values, dtype=float)))


def batch_model(rates, dataset, dates, *, type=0, var=0, param="", dataset_index=None):
    """Score each active context against strictly completed historical analogs."""
    result = {date: {} for date in dates}
    index = dataset_index or {}
    candles = index.get("np_rates") or {}
    contexts = index.get("ctx_index") or {}
    if not result or not contexts or type not in (0, 1, 2) or var not in range(len(METRICS)):
        return result
    cfg = get_service_config()
    table = index.get("rates_table") or cfg["rates"]["table"]
    symbol = SYMBOLS.get(table.removesuffix("_day"))
    daily = index.get("is_daily", table.endswith("_day"))
    if not symbol or "dates_ns" not in candles or "t1" not in candles:
        return result
    times = np.asarray(candles["dates_ns"])
    t1 = np.asarray(candles["t1"], dtype=float)
    if len(times) < 2 or t1.shape != times.shape:
        return result

    unit = DAY if daily else HOUR
    seconds = int(unit.total_seconds())
    settings = cfg["model"]
    minimum = max(2, int(settings["min_analogs"]))
    lookback = timedelta(days=int(settings["history_days"]))
    prior = float(settings["extremum_prior"])
    prefix = f"{symbol}_{'d1' if daily else 'h1'}_{METRICS[var]}_"
    grouped = _key_dates(dataset, index)
    targets = {date: _frame(date, daily) for date in result if isinstance(date, datetime)}
    for context in contexts.values():
        name = context.get("event_type", "")
        if not name.startswith(prefix) or not context.get("id"):
            continue
        # The derived timestamp is the final second of its H1 / D1 frame.
        ends = set(grouped.get(name, ()))
        active = [(date, target) for date, target in targets.items() if target - SECOND in ends]
        if not active:
            continue
        starts = np.array([int((end + SECOND - unit).timestamp()) for end in sorted(ends)])
        pos = _outcomes(starts, times, t1, seconds)
        if len(pos) < minimum:
            continue
        # Brain T1[i] and extrema[i] are known only when candle i+1 closes.
        analog_starts = times[pos]
        available = times[pos + 1] + seconds
        sums = _prefix(t1[pos])
        hits = {}
        if type in (0, 2):
            for key in ("ext_max", "ext_min"):
                if key in candles and np.shape(candles[key]) == times.shape:
                    hits[key] = _prefix(np.asarray(candles[key], dtype=bool)[pos])
        ctx = context["id"]
        for date, target in active:
            ts = int(target.timestamp())
            lo = int(np.searchsorted(analog_starts, int((target - lookback).timestamp())))
            hi = int(np.searchsorted(available, ts, side="right"))
            count = hi - lo
            if count < minimum:
                continue
            if type in (0, 1):
                result[date][f"{ctx}_0_0"] = round(float(sums[hi] - sums[lo]), 6)
            if not hits or "open" not in candles or "close" not in candles:
                continue
            previous = int(np.searchsorted(times, ts - seconds))
            if previous >= len(times) or times[previous] != ts - seconds:
                continue
            opened, closed = candles["open"][previous], candles["close"][previous]
            if not (math.isfinite(opened) and math.isfinite(closed)):
                continue
            rising = closed > opened
            cumulative = hits.get("ext_max" if rising else "ext_min")
            if cumulative is not None:
                matched = float(cumulative[hi] - cumulative[lo])
                score = (2 * matched - count) / (count + prior)
                result[date][f"{ctx}_1_0"] = round(-score if rising else score, 6)
    return result


def model(rates, dataset, date, *, type=0, var=0, param="", dataset_index=None):
    return batch_model(rates, dataset, [date], type=type, var=var, param=param,
                       dataset_index=dataset_index)[date]
