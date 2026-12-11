"""Service 100: hourly GDELT observations, causal news contexts and Brain ML.

Provider categories describe news, never the direction of a traded instrument.
Only available_at determines historical availability; missing timestamps are
excluded. Completed hours use the same end-minus-one-second contract as 99.
The database path streams raw rows and stages bounded batches before replacing
the enriched table in one transaction. Source tables are read-only.
"""
from __future__ import annotations

from collections import Counter, deque
from datetime import datetime, timedelta, timezone
import json
import math
import re

from brain_framework import get_service_config
from news_history import history_for, invalidate

HOUR = timedelta(hours=1)
DEFAULT_FAMILIES = {
    "monetary": ("ECON_INTEREST_RATES", "ECON_CENTRALBANK", "EPU_CATS_MONETARY_POLICY",
                 "EPU_POLICY_MONETARY_POLICY", "EPU_POLICY_CENTRAL_BANK", "WB_444", "WB_1235"),
    "inflation": ("ECON_INFLATION", "WB_442"),
    "labor": ("ECON_UNEMPLOYMENT", "ECON_UNIONS", "WB_697", "WB_855", "WB_2745"),
    "growth": ("EPU_ECONOMY", "WB_471", "WB_439"),
    "trade": ("ECON_TRADE", "WB_698", "WB_775", "EPU_CATS_TRADE_POLICY"),
    "energy": ("ECON_OILPRICE", "ECON_GASOLINEPRICE", "ECON_HEATINGOIL", "WB_507", "WB_525"),
    "fiscal": ("ECON_TAXATION", "ECON_DEBT", "WB_445", "WB_1104", "EPU_CATS_FISCAL_POLICY"),
    "finance": ("ECON_STOCKMARKET", "ECON_WORLDCURRENCIES", "ECON_CURRENCY_EXCHANGE_RATE",
                "WB_318", "WB_1234"),
}
DEFAULTS = {
    "availability_mode": "provider_time", "publication_lag_minutes": 0,
    "neutral_tone": 1.0, "strong_tone": 5.0, "min_mention_confidence": 40.0,
    "baseline_days": 30, "baseline_min_hours": 24,
    "volume_elevated": 2.0, "volume_extreme": 4.0,
    "min_analogs": 8, "history_days": 730, "extremum_prior": 4.0,
}
STREAMS = {"event": "event", "mention": "mention", "article_metadata": "gkg"}

# _features() consumes only these raw GDELT fields. Projecting the JSON paths
# server-side avoids sending the full multi-kilobyte provider payload per row.
RAW_PAYLOAD_PROJECTION_SQL = """CASE record_type
    WHEN 'event' THEN JSON_OBJECT(
        'EventRootCode', JSON_EXTRACT(raw_payload, '$.EventRootCode'),
        'GoldsteinScale', JSON_EXTRACT(raw_payload, '$.GoldsteinScale'),
        'QuadClass', JSON_EXTRACT(raw_payload, '$.QuadClass'),
        'AvgTone', JSON_EXTRACT(raw_payload, '$.AvgTone')
    )
    WHEN 'mention' THEN JSON_OBJECT(
        'Confidence', JSON_EXTRACT(raw_payload, '$.Confidence'),
        'MentionDocTone', JSON_EXTRACT(raw_payload, '$.MentionDocTone')
    )
    WHEN 'article_metadata' THEN JSON_OBJECT(
        'V2Tone', JSON_EXTRACT(raw_payload, '$.V2Tone'),
        'Themes', JSON_EXTRACT(raw_payload, '$.Themes'),
        'V2Themes', JSON_EXTRACT(raw_payload, '$.V2Themes')
    )
    ELSE JSON_OBJECT()
END AS raw_payload"""


def _number(value):
    try:
        result = float(value)
        return result if math.isfinite(result) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _datetime(value):
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    if not isinstance(value, datetime):
        return None
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def _json(value, kind):
    if isinstance(value, (str, bytes, bytearray)):
        try:
            value = json.loads(value)
        except (ValueError, TypeError, UnicodeError):
            return kind()
    return value if isinstance(value, kind) else kind()


def _settings(cfg=None):
    settings = {**DEFAULTS, **(cfg or {})}
    if settings["availability_mode"] not in ("provider_time", "first_seen"):
        raise ValueError("availability_mode must be provider_time or first_seen")
    for key in ("neutral_tone", "strong_tone", "min_mention_confidence", "baseline_days",
                "baseline_min_hours", "volume_elevated", "volume_extreme", "min_analogs",
                "history_days", "extremum_prior", "publication_lag_minutes"):
        value = _number(settings[key])
        if value is None or value < 0:
            raise ValueError(f"{key} must be nonnegative and finite")
        settings[key] = value
    if not 0 <= settings["neutral_tone"] < settings["strong_tone"] <= 100:
        raise ValueError("tone thresholds must satisfy 0 <= neutral < strong <= 100")
    if settings["min_mention_confidence"] > 100:
        raise ValueError("min_mention_confidence must be <= 100")
    if not 1 < settings["volume_elevated"] < settings["volume_extreme"]:
        raise ValueError("volume thresholds must satisfy 1 < elevated < extreme")
    if (settings["baseline_days"] <= 0 or settings["history_days"] <= 0
            or settings["min_analogs"] < 2 or settings["baseline_min_hours"] < 1
            or settings["baseline_min_hours"] > settings["baseline_days"] * 24):
        raise ValueError("invalid history/baseline size")
    for key in ("min_analogs", "baseline_min_hours"):
        if not settings[key].is_integer():
            raise ValueError(f"{key} must be an integer")
        settings[key] = int(settings[key])
    families = {**DEFAULT_FAMILIES, **settings.get("theme_families", {})}
    for name, prefixes in families.items():
        if not re.fullmatch(r"[a-z][a-z0-9_]{0,23}", name):
            raise ValueError("invalid theme family name")
        if (not isinstance(prefixes, (list, tuple))
                or any(not isinstance(p, str) or not re.fullmatch(r"[A-Z0-9_]+", p) for p in prefixes)):
            raise ValueError("theme prefixes must be lists of uppercase category codes")
    settings["theme_families"] = families
    return settings


def _effective_time(row, cfg):
    available = _datetime(row.get("available_at"))
    if available is None:
        return None
    available += timedelta(minutes=cfg["publication_lag_minutes"])
    if cfg["availability_mode"] == "first_seen":
        loaded = _datetime(row.get("loaded_at"))
        if loaded is None:
            return None
        available = max(available, loaded)
    return available


def _observation(row, cfg, stats):
    stats["source_rows"] += 1
    if row.get("provider") != "gdelt" or row.get("record_type") not in STREAMS:
        stats["other_rows"] += 1
        return None
    available = _effective_time(row, cfg)
    if available is None:
        stats["missing_availability"] += 1
        return None
    stream = STREAMS[row["record_type"]]
    identity = row.get("event_id") if stream == "event" else row.get("publication_id")
    if not identity:
        stats["missing_identity"] += 1
        return None
    raw = _json(row.get("raw_payload"), dict)
    if stream == "mention":
        confidence = _number(raw.get("Confidence"))
        if confidence is None or not cfg["min_mention_confidence"] <= confidence <= 100:
            stats["low_confidence_mentions"] += 1
            return None
    # Ties have a deterministic rule, independent of SQL/input iteration order.
    key = str(row.get("record_key") or json.dumps(raw, sort_keys=True, default=str))
    observation = {"available": available, "stream": stream, "identity": str(identity),
                   "key": key, "raw": raw, "row": row}
    observation["features"] = tuple(_features(observation, cfg))
    # GCAM, full raw GKG fields and character offsets can be very large. Keep
    # only the finite feature list while choosing hourly publication snapshots.
    del observation["raw"], observation["row"]
    return observation


def _tone_state(value, cfg):
    value = _number(value)
    if value is None or abs(value) > 100:
        return "unknown", 1.0
    strength = min(6.0, 1.0 + abs(value) / cfg["strong_tone"])
    if abs(value) <= cfg["neutral_tone"]:
        return "neutral", strength
    sign = "positive" if value > 0 else "negative"
    return ("strong_" + sign if abs(value) >= cfg["strong_tone"] else sign), strength


def _features(observation, cfg):
    stream, raw, row = observation["stream"], observation["raw"], observation["row"]
    if stream == "event":
        root = str(raw.get("EventRootCode") or "").strip()
        if root.isdigit() and 1 <= int(root) <= 20:
            severity = _number(raw.get("GoldsteinScale"))
            score = 1.0 + min(abs(severity), 10.0) / 5.0 if severity is not None else 1.0
            yield f"gdelt_event_root_{int(root):02d}", score
        quad = str(raw.get("QuadClass") or "").strip()
        if quad in ("1", "2", "3", "4"):
            yield f"gdelt_event_quad_{quad}", 1.0
        state, score = _tone_state(raw.get("AvgTone"), cfg)
        yield f"gdelt_event_tone_{state}", score
        return
    if stream == "mention":
        state, score = _tone_state(raw.get("MentionDocTone"), cfg)
        yield f"gdelt_mention_tone_{state}", score
        return
    typed = _json(row.get("v2_tone"), dict)
    tone = typed.get("tone")
    if tone is None:
        tone = str(raw.get("V2Tone") or "").split(",")[0]
    state, score = _tone_state(tone, cfg)
    yield f"gdelt_gkg_tone_{state}", score
    themes = {t.upper() for t in _json(row.get("themes"), list) if isinstance(t, str)}
    themes.update(t["theme"].upper() for t in _json(row.get("v2_themes"), list)
                  if isinstance(t, dict) and isinstance(t.get("theme"), str))
    themes.update(t.upper() for t in str(raw.get("Themes") or "").split(";") if t)
    themes.update(t.split(",")[0].upper() for t in str(raw.get("V2Themes") or "").split(";") if t)
    for family, prefixes in sorted(cfg["theme_families"].items()):
        if any(t == p or t.startswith(p + "_") for p in prefixes for t in themes):
            yield f"gdelt_gkg_theme_{family}_{state}", score


class NewsEnricher:
    """One hour of raw observations plus past volume counts; bounded memory."""

    def __init__(self, cfg=None):
        self.cfg = _settings(cfg)
        self.stats = Counter()
        self.bucket = None
        self.latest = {}
        self.last_time = None
        self.first_time = None
        self.baselines = {s: deque() for s in STREAMS.values()}
        self.contexts = set()
        self.context_hours = Counter()
        self.context_days = Counter()
        self.context_last_day = {}
        self.last_finished_day = None

    def add(self, row):
        observation = _observation(row, self.cfg, self.stats)
        return self.push(observation) if observation is not None else []

    def push(self, observation):
        available = observation["available"]
        if self.last_time is not None and available < self.last_time:
            raise ValueError("GDELT observations must be ordered by effective availability")
        if self.first_time is None:
            self.first_time = available
        self.last_time = available
        bucket = available.replace(minute=0, second=0, microsecond=0)
        output = self.finish() if self.bucket is not None and bucket != self.bucket else []
        self.bucket = bucket
        key = (observation["stream"], observation["identity"])
        previous = self.latest.get(key)
        if previous is not None:
            self.stats["duplicate_observations"] += 1
        if previous is None or (available, observation["key"]) > (previous["available"], previous["key"]):
            self.latest[key] = observation
        return output

    def finish(self):
        if not self.latest:
            return []
        features, counts, times = {}, Counter(), {}
        end = self.bucket + HOUR

        def emit(name, score, source_time, count=1):
            old = features.get(name)
            features[name] = {
                "date_dt": end - timedelta(seconds=1), "event_type": name,
                "value": max(score, old["value"]) if old else score,
                "pct_change": max(score, old["pct_change"]) if old else score,
                "source_time": max(source_time, old["source_time"]) if old else source_time,
                "observation_count": count + (old["observation_count"] if old else 0),
            }

        for observation in self.latest.values():
            stream, available = observation["stream"], observation["available"]
            counts[stream] += 1
            times[stream] = max(available, times.get(stream, available))
            for name, score in observation["features"]:
                emit(name, score, available)
        for stream, count in counts.items():
            baseline = self.baselines[stream]
            cutoff = self.bucket - timedelta(days=self.cfg["baseline_days"])
            while baseline and baseline[0][0] < cutoff:
                baseline.popleft()
            if len(baseline) >= self.cfg["baseline_min_hours"]:
                # Missing hours are unknown coverage, never assumed zero news.
                mean = sum(n for _, n in baseline) / len(baseline)
                ratio = count / mean
                state = ("extreme" if ratio >= self.cfg["volume_extreme"] else
                         "elevated" if ratio >= self.cfg["volume_elevated"] else
                         "quiet" if ratio < 0.5 else "normal")
                emit(f"gdelt_{stream}_volume_{state}", min(6.0, max(0.25, ratio)), times[stream], count)
            baseline.append((self.bucket, count))
        rows = [features[key] for key in sorted(features)]
        self.contexts.update(features)
        self.context_hours.update(features.keys())
        day = self.bucket.date()
        for name in features:
            if self.context_last_day.get(name) != day:
                self.context_days[name] += 1
                self.context_last_day[name] = day
        if self.last_finished_day != day:
            self.stats["observed_days"] += 1
            self.last_finished_day = day
        self.stats.update(enriched_rows=len(rows), observed_hours=1,
                          unique_observations=sum(counts.values()))
        self.latest.clear()
        return rows

    def summary(self):
        minimum = self.cfg["min_analogs"]
        required = minimum + 1  # Prior analogs plus a distinct current observation.
        coverage, warnings = {}, []
        for frame, counts, observed in (
            ("hour", self.context_hours, self.stats["observed_hours"]),
            ("day", self.context_days, self.stats["observed_days"]),
        ):
            repeated = sum(count >= required for count in counts.values())
            coverage[frame] = {
                "observed_frames": observed,
                "max_context_observations": max(counts.values(), default=0),
                "contexts_with_min_observations": repeated,
            }
            if not repeated:
                warnings.append(
                    f"Insufficient {frame} history: no context has {required} distinct {frame} observations "
                    f"({minimum} prior analogs + current)."
                )
        return {**self.stats, "contexts": len(self.contexts),
                "availability_mode": self.cfg["availability_mode"],
                "source_time_from": self.first_time.isoformat(sep=" ") if self.first_time else None,
                "source_time_to": self.last_time.isoformat(sep=" ") if self.last_time else None,
                "history_coverage": {"min_prior_analogs": minimum,
                                     "required_context_observations": required, **coverage},
                "warnings": warnings}


def build_enriched_rows(source, *, cfg=None):
    """Pure offline path: sort an iterable, then use the production aggregator."""
    builder = NewsEnricher(cfg)
    observations = [o for row in source if (o := _observation(row, builder.cfg, builder.stats)) is not None]
    observations.sort(key=lambda o: (o["available"], o["key"]))
    output = []
    for observation in observations:
        output.extend(builder.push(observation))
    output.extend(builder.finish())
    return output, builder.summary()


def _identifier(name):
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,51}", name):
        raise ValueError("SQL table names must be safe identifiers of at most 52 characters")
    return name


SOURCE_PAGE_SIZE = 5000
GDELT_SOURCE_LOCK = "brain:sasha_gdelt_news:model100-snapshot-v1"
GDELT_SOURCE_LOCK_TIMEOUT_SECONDS = 300


async def _acquire_gdelt_snapshot_lock(conn):
    from sqlalchemy import text
    result = await conn.execute(text("SELECT GET_LOCK(:name, :timeout)"), {
        "name": GDELT_SOURCE_LOCK,
        "timeout": GDELT_SOURCE_LOCK_TIMEOUT_SECONDS,
    })
    if result.scalar_one() != 1:
        raise RuntimeError("GDELT_SOURCE_SNAPSHOT_LOCK_TIMEOUT")


async def _release_gdelt_snapshot_lock(conn):
    from sqlalchemy import text
    result = await conn.execute(text("SELECT RELEASE_LOCK(:name)"), {
        "name": GDELT_SOURCE_LOCK,
    })
    if result.scalar_one() != 1:
        raise RuntimeError("GDELT_SOURCE_SNAPSHOT_LOCK_RELEASE_FAILED")


def _build_source_page_sql(source, conditions, order_expression, *, has_cursor,
                           payload_column="raw_payload"):
    if payload_column not in ("raw_payload", "feature_inputs"):
        raise ValueError("Invalid GDELT feature input column")
    projection = RAW_PAYLOAD_PROJECTION_SQL.replace(
        "JSON_EXTRACT(raw_payload,", "JSON_EXTRACT(" + payload_column + ",")
    cursor = ""
    if has_cursor:
        cursor = (
            f" AND ({order_expression} > :cursor_time OR "
            f"({order_expression} = :cursor_time AND id > :cursor_id))"
        )
    tick = chr(96)
    # The parser maintains this index. Keep provider-time pages in index order:
    # a PRIMARY range plan can otherwise filesort the selected JSON payloads.
    index_hint = " FORCE INDEX (idx_available)" if order_expression == "available_at" else ""
    return f"""
        SELECT id, record_key, provider, record_type, publication_id, event_id,
               available_at, loaded_at, themes, v2_themes, v2_tone,
               {projection}, {order_expression} AS _sort_at
        FROM {tick}{source}{tick}{index_hint}
        WHERE {conditions} AND id <= :max_id{cursor}
        ORDER BY _sort_at, id
        LIMIT :batch_size
    """


async def enrich_dataset(engine_vlad, engine_brain):
    from sqlalchemy import text

    cfg = get_service_config()
    ds = cfg["dataset"]
    source, enriched = _identifier(ds["parser_table"]), _identifier(ds["enriched_table"])
    if source == enriched:
        raise ValueError("Source and enriched tables must differ")
    source_engine = ds.get("source_engine", "vlad")
    if source_engine not in ("brain", "vlad"):
        raise ValueError("source_engine must be brain or vlad")
    engine = engine_brain if source_engine == "brain" else engine_vlad
    builder = NewsEnricher(cfg.get("model"))
    settings = builder.cfg
    order = "available_at"
    conditions = "provider='gdelt' AND available_at IS NOT NULL"
    if settings["availability_mode"] == "first_seen":
        conditions += " AND loaded_at IS NOT NULL"
        order = "GREATEST(TIMESTAMPADD(MICROSECOND, :lag_microseconds, available_at), loaded_at)"
    async with engine_vlad.begin() as conn:
        await conn.execute(text(f"""
            CREATE TABLE IF NOT EXISTS `{enriched}` (
                id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
                date_dt DATETIME NOT NULL, event_type VARCHAR(96) NOT NULL,
                value DOUBLE NOT NULL, pct_change DOUBLE NOT NULL,
                source_time DATETIME(6) NOT NULL, observation_count INT NOT NULL,
                UNIQUE KEY uq_event (date_dt, event_type), INDEX idx_event (event_type)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """))
    stage = enriched + "_stage"
    async with engine_vlad.connect() as dest:
        insert = text(f"""
            INSERT INTO `{stage}`
                (date_dt, event_type, value, pct_change, source_time, observation_count)
            VALUES (:date_dt, :event_type, :value, :pct_change, :source_time, :observation_count)
        """)

        async def reject_warnings(context):
            warning_result = await dest.execute(text("SHOW WARNINGS"))
            warnings = warning_result.fetchall()
            if warnings:
                raise RuntimeError(
                    f"GDELT {context} produced {len(warnings)} SQL warning(s)"
                )

        async def insert_stage_rows(rows):
            if not rows:
                return
            for offset in range(0, len(rows), 500):
                batch = rows[offset:offset + 500]
                await dest.execute(insert, batch)
                await reject_warnings("staging insert")
                await dest.commit()

        try:
            await dest.execute(text(f"DROP TEMPORARY TABLE IF EXISTS `{stage}`"))
            await dest.execute(text(f"CREATE TEMPORARY TABLE `{stage}` LIKE `{enriched}`"))
            await reject_warnings("staging table setup")
            # Keep this session for the temporary stage table, but do not keep one
            # REPEATABLE READ transaction open across source streaming and CPU work.
            await dest.commit()
            pending = []
            async with engine.connect() as conn:
                await _acquire_gdelt_snapshot_lock(conn)
                try:
                    await conn.commit()
                    tick = chr(96)
                    high_water_result = await conn.execute(
                        text(f"SELECT COALESCE(MAX(id), 0) FROM {tick}{source}{tick}")
                    )
                    max_id = int(high_water_result.scalar_one())
                    columns = await conn.execute(text(
                        "SELECT COLUMN_NAME FROM information_schema.COLUMNS "
                        "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=:source "
                        "AND COLUMN_NAME IN ('feature_inputs','raw_payload')"
                    ), {"source": source})
                    payload_columns = {r[0] for r in columns.fetchall()}
                    if len(payload_columns) != 1:
                        raise RuntimeError("GDELT_FEATURE_INPUT_SCHEMA_AMBIGUOUS")
                    payload_column = payload_columns.pop()
                    await conn.commit()
                    cursor_time = None
                    cursor_id = None
                    lag_microseconds = round(settings["publication_lag_minutes"] * 60_000_000)
                    while True:
                        has_cursor = cursor_time is not None
                        query = text(_build_source_page_sql(
                            source, conditions, order, has_cursor=has_cursor,
                            payload_column=payload_column
                        ))
                        params = {
                            "max_id": max_id,
                            "batch_size": SOURCE_PAGE_SIZE,
                            "lag_microseconds": lag_microseconds,
                        }
                        if has_cursor:
                            params.update(cursor_time=cursor_time, cursor_id=cursor_id)
                        page_count = 0
                        result = await conn.stream(query, params)
                        try:
                            async for row in result.mappings():
                                row = dict(row)
                                next_cursor = (row["_sort_at"], int(row["id"]))
                                if cursor_time is not None and next_cursor <= (cursor_time, cursor_id):
                                    raise RuntimeError("GDELT source page cursor did not advance")
                                cursor_time, cursor_id = next_cursor
                                page_count += 1
                                pending.extend(builder.add(row))
                                # Keep aiomysql/PyMySQL's optimized executemany
                                # INSERT below its 1,024,000-byte multi-statement
                                # split threshold, so SHOW WARNINGS checks the
                                # complete staging batch, not only its last chunk.
                                if len(pending) >= 500:
                                    await insert_stage_rows(pending)
                                    pending.clear()
                        finally:
                            await result.close()
                        # Each source statement is bounded; the shared advisory
                        # lock keeps GDELT replays from revising rows until all pages finish.
                        await conn.commit()
                        if page_count == 0:
                            break
                finally:
                    if conn.in_transaction():
                        await conn.rollback()
                    await _release_gdelt_snapshot_lock(conn)
                    await conn.commit()
            pending.extend(builder.finish())
            if pending:
                await insert_stage_rows(pending)
            if not builder.stats["enriched_rows"]:
                raise ValueError("No usable GDELT observations; existing enriched data was preserved")
            # Both DML statements roll back together. Context and weight tables
            # are owned by Brain and retain their IDs across rebuilds.
            await dest.begin()
            await dest.execute(text(f"DELETE FROM `{enriched}`"))
            await dest.execute(text(f"""
                INSERT INTO `{enriched}`
                    (date_dt, event_type, value, pct_change, source_time, observation_count)
                SELECT date_dt, event_type, value, pct_change, source_time, observation_count
                FROM `{stage}` ORDER BY date_dt, event_type
            """))
            await reject_warnings("publication")
            await dest.commit()
        finally:
            if dest.in_transaction():
                await dest.rollback()
            await dest.execute(text(f"DROP TEMPORARY TABLE IF EXISTS `{stage}`"))
            await dest.commit()
    invalidate()
    return {**builder.summary(), "source_table": source, "source_engine": source_engine}


def _runtime(dataset, dataset_index):
    index = dataset_index or {}
    source = index.get("full_dataset")
    if source is None:
        source = dataset
    daily = bool(index.get("is_daily", str(index.get("rates_table", "")).endswith("_day")))
    return history_for(source, daily=daily), index


def model(rates, dataset, date, *, type=0, var=0, param="", dataset_index=None):
    del rates, param
    cfg = get_service_config() or {}
    settings = _settings(cfg.get("model"))
    history, index = _runtime(dataset, dataset_index)
    ml = bool((cfg.get("ml") or {}).get("enabled", False))
    return history.values_at(date, index, settings, calc_type=0 if ml else type, var=0 if ml else var)


def batch_model(rates, dataset, dates, *, type=0, var=0, param="", dataset_index=None):
    del rates, param
    cfg = get_service_config() or {}
    settings = _settings(cfg.get("model"))
    history, index = _runtime(dataset, dataset_index)
    ml = bool((cfg.get("ml") or {}).get("enabled", False))
    return {date: history.values_at(date, index, settings,
                                  calc_type=0 if ml else type, var=0 if ml else var)
            for date in dates}
