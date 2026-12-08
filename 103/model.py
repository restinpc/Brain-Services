"""VIX context weights from FRED daily closes and their first load times."""
from __future__ import annotations

from bisect import bisect_left, bisect_right, insort
from datetime import date, datetime, timezone
from itertools import groupby, pairwise
from math import isfinite

from brain_framework import get_service_config, run_standard_model


_AVAILABILITY_COLUMNS = {
    "date_iso": "DATE",
    "available_at": "DATETIME",
    "relative_pct_change": "DOUBLE",
    "level_percentile": "DOUBLE",
}


async def enrich_dataset(engine_vlad, engine_brain) -> dict:
    from sqlalchemy import text
    from sqlalchemy.exc import DBAPIError

    cfg = get_service_config()
    parser_table = cfg["dataset"]["parser_table"]
    enriched_table = cfg["dataset"]["enriched_table"]
    model_cfg = cfg.get("model", {})
    history_window = int(model_cfg.get("history_window", 252))
    min_history = int(model_cfg.get("min_history", 30))

    async with engine_brain.connect() as conn:
        res = await conn.execute(text(f"""
            SELECT date_iso, value, UNIX_TIMESTAMP(loaded_at) AS loaded_epoch
            FROM `{parser_table}`
            WHERE value IS NOT NULL
              AND date_iso IS NOT NULL
              AND date_iso >= '1971-01-01'
        """))
        source = res.fetchall()

    rows = _build_rows(source, history_window=history_window, min_history=min_history)

    new_columns = ",\n".join(
        f"                {name} {sql_type} NULL"
        for name, sql_type in _AVAILABILITY_COLUMNS.items()
    )
    async with engine_vlad.begin() as conn:
        await conn.execute(text(f"""
            CREATE TABLE IF NOT EXISTS `{enriched_table}` (
                `id`         BIGINT      NOT NULL AUTO_INCREMENT,
                `date_dt`    DATETIME    NOT NULL,
                `value`      DOUBLE      NOT NULL,
                `pct_change` DOUBLE      NOT NULL DEFAULT 0.0,
                `event_type` VARCHAR(32) NOT NULL,
{new_columns},
                PRIMARY KEY (`id`),
                INDEX `idx_date_dt` (`date_dt`),
                INDEX `idx_event_type` (`event_type`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """))
        existing = await conn.execute(text(f"SHOW COLUMNS FROM `{enriched_table}`"))
        column_names = {row[0] for row in existing.fetchall()}
        for name, sql_type in _AVAILABILITY_COLUMNS.items():
            if name not in column_names:
                try:
                    await conn.execute(text(
                        f"ALTER TABLE `{enriched_table}` ADD COLUMN {name} {sql_type} NULL"
                    ))
                except DBAPIError as exc:
                    # Another rebuild may have migrated the same column.
                    if not exc.orig.args or exc.orig.args[0] != 1060:
                        raise

    async with engine_vlad.begin() as conn:
        await conn.execute(text(f"DELETE FROM `{enriched_table}`"))
        for i in range(0, len(rows), 500):
            await conn.execute(text(f"""
                INSERT INTO `{enriched_table}`
                    (date_dt, date_iso, available_at, value, pct_change,
                     relative_pct_change, level_percentile, event_type)
                VALUES
                    (:available_at, :date_iso, :available_at, :value, :pct_change,
                     :relative_pct_change, :level_percentile, :event_type)
            """), rows[i: i + 500])

    return {
        "source_rows": len(source),
        "enriched_rows": len(rows),
        "history_window": history_window,
        "min_history": min_history,
    }


def _build_rows(source, *, history_window: int, min_history: int) -> list[dict]:
    if not 1 <= min_history <= history_window:
        raise ValueError("VIX requires 1 <= min_history <= history_window")

    observations = []
    for day, raw_value, loaded_epoch in source:
        if not loaded_epoch:
            continue
        value = float(raw_value)
        if not isfinite(value) or value <= 0:
            continue
        available_at = datetime.fromtimestamp(float(loaded_epoch), timezone.utc).replace(tzinfo=None)
        if available_at.date() < day:
            continue
        observations.append((available_at, day, value))
    observations.sort()

    rows = []
    known_dates: list[date] = []
    known_values: dict[date, float] = {}
    for available_at, batch in groupby(observations, key=lambda item: item[0]):
        prior_dates = known_dates[-(history_window + 1):]
        for _, day, value in batch:
            if day not in known_values:
                insort(known_dates, day)
                known_values[day] = value

        # A backfill can train later events. It cannot create one event per old day.
        current_day = known_dates[-1]
        if len(prior_dates) <= min_history or current_day == prior_dates[-1]:
            continue

        # Calibrate against closes available strictly before this batch.
        prior_values = [known_values[day] for day in prior_dates]
        prior_changes = [_pct_change(previous, value) for previous, value in pairwise(prior_values)]
        thresholds = _build_thresholds(prior_changes)
        value = known_values[current_day]
        pct = _pct_change(known_values[known_dates[-2]], value)
        event_type = _classify(pct, thresholds)
        comparable_changes = [
            abs(change) for change in prior_changes if _classify(change, thresholds) == event_type
        ]
        scale_samples = comparable_changes or [abs(change) for change in prior_changes]
        scale = sum(scale_samples) / len(scale_samples) or abs(pct)

        levels = sorted(prior_values[-history_window:])
        rank = (bisect_left(levels, value) + bisect_right(levels, value)) / 2
        rows.append({
            "date_iso": current_day,
            "available_at": available_at,
            "value": value,
            "pct_change": pct,
            "relative_pct_change": pct / scale if scale else 0.0,
            "level_percentile": 100 * rank / len(levels),
            "event_type": event_type,
        })

    return rows


def _pct_change(previous: float, current: float) -> float:
    return 100 * (current - previous) / previous


def _percentile(sorted_values: list[float], p: float) -> float:
    if not sorted_values:
        return 0.0
    idx = (len(sorted_values) - 1) * p
    lo = int(idx)
    hi = min(lo + 1, len(sorted_values) - 1)
    frac = idx - lo
    return sorted_values[lo] * (1.0 - frac) + sorted_values[hi] * frac


def _build_thresholds(pcts: list[float]) -> dict:
    pos_vals = sorted(x for x in pcts if x > 0.0)
    neg_abs_vals = sorted(-x for x in pcts if x < 0.0)
    return {
        "up": _percentile(pos_vals or neg_abs_vals, 0.60),
        "spike_up": _percentile(pos_vals or neg_abs_vals, 0.90),
        "down": -_percentile(neg_abs_vals or pos_vals, 0.60),
        "spike_down": -_percentile(neg_abs_vals or pos_vals, 0.90),
    }


def _classify(pct: float, thresholds: dict) -> str:
    if pct == 0:
        return "vix_flat"
    if pct >= thresholds["spike_up"]:
        return "vix_spike_up"
    if pct >= thresholds["up"]:
        return "vix_up"
    if pct <= thresholds["spike_down"]:
        return "vix_spike_down"
    if pct <= thresholds["down"]:
        return "vix_down"
    return "vix_flat"


def _apply_var(signed_t1: float, relative_pct: float, var: int, _ctx_info: dict) -> float:
    # The dataset query supplies pct_change already scaled as of each event.
    magnitude = abs(relative_pct)
    if var == 0:
        return signed_t1
    if var == 1:
        return signed_t1 if magnitude >= 1.0 else 0.0
    if var == 2:
        return signed_t1 * min(magnitude, 3.0)
    if var == 3:
        return signed_t1 if relative_pct > 0 else 0.0
    return 0.0


def model(rates, dataset, date, *, type=0, var=0, param="", dataset_index=None):
    cfg = get_service_config()
    return run_standard_model(
        rates,
        dataset,
        date,
        type=type,
        var=var,
        dataset_index=dataset_index,
        shift_window=cfg["cache"]["shift_window"],
        apply_var_fn=_apply_var,
    )
