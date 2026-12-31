"""Brain 120. Report recent, fully observed BTC perpetual arbitrage simulations."""
from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import re

from sqlalchemy import text

from brain_framework import ensure_weights_table, get_service_config
from replay import ROUTE_NAMES, load_settings


PRETEST_ALLOW_EMPTY = True
HERE = Path(__file__).resolve().parent
TABLE = "sasha_btc_futures_arbitrage_s120"
RATES_TABLE = "brain_rates_btc_usd"
COUNT_FIELDS = (
    "closed_cycles", "filled_cycles", "one_leg_attempts", "unclosed_pairs", "late_exits", "carried_in",
)


def load_report():
    filename = get_service_config()["model"]["report"]
    report = json.loads((HERE / filename).read_text(encoding="utf-8"))
    if report["model"] != 120 or report["settings"] != asdict(load_settings()):
        raise ValueError("Regenerate the Model 120 report with the current replay settings")
    return report


def _utc_naive(stamp):
    return stamp.astimezone(timezone.utc).replace(tzinfo=None) if stamp.tzinfo else stamp


def _report_rows(report):
    rows = {}
    for session in report["captures"]:
        for item in session["hourly"]:
            date = _utc_naive(datetime.fromisoformat(item["date_dt"]))
            route = item["event_type"]
            if route not in ROUTE_NAMES or date != date.replace(minute=0, second=0, microsecond=0):
                raise ValueError("Invalid Model 120 route or hour")
            seq = (date, route)
            if seq in rows:
                # Do not silently sum results across simultaneous observations of the same market.
                raise ValueError(f"Overlapping capture windows for {route} at {date.isoformat()}")
            counts = {field: item[field] for field in COUNT_FIELDS}
            pnl = float(item["net_bps"])
            if any(type(n) is not int or n < 0 for n in counts.values()) or not math.isfinite(pnl):
                raise ValueError("Invalid Model 120 replay metrics")
            rows[seq] = dict(date_dt=date, event_type=route, net_bps=pnl, **counts)
    if not report["captures"]:
        raise ValueError("The Model 120 report has no captures")
    return list(rows.values())


async def enrich_dataset(engine_vlad, engine_brain):
    # Read the precomputed replay; a normal service rebuild does not scan raw market data.
    report = load_report()
    rows = _report_rows(report)
    name = get_service_config()["dataset"]["enriched_table"]
    if name != TABLE or not re.fullmatch(r"[a-zA-Z0-9_]+", name):
        raise ValueError("Unexpected Model 120 destination")
    contexts = name + "_indexes"
    weights = name + "_weights"
    await ensure_weights_table(engine_vlad, weights)
    async with engine_vlad.begin() as conn:
        await conn.execute(text(f"""
            CREATE TABLE IF NOT EXISTS `{name}` (
                id BIGINT AUTO_INCREMENT PRIMARY KEY,
                date_dt DATETIME NOT NULL,
                event_type VARCHAR(64) NOT NULL,
                net_bps DOUBLE NOT NULL,
                closed_cycles INT UNSIGNED NOT NULL,
                filled_cycles INT UNSIGNED NOT NULL,
                one_leg_attempts INT UNSIGNED NOT NULL,
                unclosed_pairs INT UNSIGNED NOT NULL,
                late_exits INT UNSIGNED NOT NULL,
                carried_in INT UNSIGNED NOT NULL,
                UNIQUE KEY uq_hour_route (date_dt, event_type)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """))
        await conn.execute(text(f"""
            CREATE TABLE IF NOT EXISTS `{contexts}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                event_type VARCHAR(64) NOT NULL UNIQUE,
                date_added DATETIME NOT NULL
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """))
        earliest = min(_utc_naive(datetime.fromisoformat(session["start_utc"]))
                       for session in report["captures"])
        await conn.execute(text(f"""
            INSERT IGNORE INTO `{contexts}` (event_type, date_added)
            VALUES (:event_type, :date_added)
        """), [{"event_type": route, "date_added": earliest.replace(microsecond=0)} for route in ROUTE_NAMES])
        await conn.execute(text(f"""
            INSERT IGNORE INTO `{weights}` (weight_code, ctx_id, mode, shift)
            SELECT CONCAT(id, '_0_0'), id, 0, 0 FROM `{contexts}`
        """))
        await conn.execute(text(f"DELETE FROM `{name}`"))
        if rows:
            await conn.execute(text(f"""
                INSERT INTO `{name}` (date_dt, event_type, net_bps, {', '.join(COUNT_FIELDS)})
                VALUES (:date_dt, :event_type, :net_bps, {', '.join(':' + f for f in COUNT_FIELDS)})
            """), rows)
    return {"captures": len(report["captures"]), "hourly_rows": len(rows), "routes": len(ROUTE_NAMES)}


def batch_model(rates, dataset, dates, *, type=0, var=0, param="", dataset_index=None):
    """Values describe the immediately preceding UTC hour; six independent route codes."""
    outputs = {date: {} for date in dates}
    index = dataset_index or {}
    if (type != 0 or var != 0 or param or index.get("is_daily")
            or index.get("rates_table", RATES_TABLE) != RATES_TABLE):
        return outputs
    contexts = {
        row["event_type"]: row["id"] for row in (index.get("ctx_index") or {}).values()
        if row.get("event_type") in ROUTE_NAMES and row.get("id")
    }
    if not contexts:
        return outputs

    cfg = get_service_config()
    minimum = max(1, int(cfg["model"]["min_cycles"]))
    floor = float(cfg["replay"]["buffer_bps"])
    by_hour = {}
    for row in dataset:
        count = row["closed_cycles"]
        ctx = contexts.get(row["event_type"])
        if (ctx is None or count < minimum or row["filled_cycles"] != count
                or any(row[field] for field in ("one_leg_attempts", "unclosed_pairs", "late_exits", "carried_in"))):
            continue
        mean = float(row["net_bps"]) / count
        if math.isfinite(mean) and mean >= floor:
            by_hour.setdefault(_utc_naive(row["date_dt"]), {})[f"{ctx}_0_0"] = round(mean, 6)
    for date in outputs:
        if isinstance(date, datetime):
            hour = _utc_naive(date).replace(minute=0, second=0, microsecond=0)
            outputs[date] = by_hour.get(hour, {}).copy()
    return outputs


def model(rates, dataset, date, *, type=0, var=0, param="", dataset_index=None):
    return batch_model(rates, dataset, [date], type=type, var=var, param=param,
                       dataset_index=dataset_index)[date]
