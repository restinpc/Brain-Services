"""Replay all six directed BTC perpetual routes on recorded best quotes."""
from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from itertools import permutations
import json
import math
from pathlib import Path
import tomllib

import numpy as np

from history import ASK, ASK_SIZE, BID, BID_SIZE, Grid, NS_MS, SECOND_NS, VENUES


HERE = Path(__file__).resolve().parent
HOUR_NS = 3600 * SECOND_NS
ROUTES = tuple(permutations(range(len(VENUES)), 2))
ROUTE_NAMES = tuple(f"{VENUES[buy]}_long_{VENUES[sell]}_short" for buy, sell in ROUTES)


@dataclass(frozen=True)
class Settings:
    size_btc: float
    max_quote_age_ms: int
    max_local_spread_bps: float
    execution_delay_ms: int
    max_hold_ms: int
    buffer_bps: float
    reserve_per_leg_bps: float
    taker_bps: dict
    btc_per_size_unit: dict

    def __post_init__(self):
        positive = (self.size_btc, self.max_quote_age_ms, self.max_local_spread_bps, self.max_hold_ms)
        nonnegative = (self.execution_delay_ms, self.buffer_bps, self.reserve_per_leg_bps)
        if (any(not math.isfinite(x) or x <= 0 for x in positive)
                or any(not math.isfinite(x) or x < 0 for x in nonnegative)):
            raise ValueError("Invalid replay thresholds")
        if (set(self.taker_bps) != set(VENUES) or set(self.btc_per_size_unit) != set(VENUES)
                or any(not math.isfinite(x) or not 0 <= x < 10_000 for x in self.taker_bps.values())
                or any(not math.isfinite(x) or x <= 0 for x in self.btc_per_size_unit.values())):
            raise ValueError("Invalid venue fees or units")


def load_settings():
    with (HERE / "config.toml").open("rb") as f:
        return Settings(**tomllib.load(f)["replay"])


def utc_text(ns):
    seconds, rem = divmod(int(ns), SECOND_NS)
    return datetime.fromtimestamp(seconds, timezone.utc).replace(microsecond=rem // 1000).isoformat()


def quality_mask(grid, cfg):
    tick_ns = np.arange(grid.prices.shape[1], dtype=np.int64) * grid.step_ms * NS_MS
    age = tick_ns - grid.quote_ns
    ok = (grid.quote_ns >= 0) & (age >= 0) & (age <= cfg.max_quote_age_ms * NS_MS)
    prices = grid.prices
    ok &= np.isfinite(prices).all(axis=2) & (prices > 0).all(axis=2)
    bid, ask = prices[:, :, BID], prices[:, :, ASK]
    return ok & (ask >= bid) & ((ask - bid) * 20_000 <= (ask + bid) * cfg.max_local_spread_bps)


def _route_arrays(grid, cfg, ok, buy, sell):
    # BBO size is in BTC on Binance/Bybit and in contracts on OKX.
    b, s = grid.prices[buy].T, grid.prices[sell].T
    buy_fee, sell_fee = (cfg.taker_bps[VENUES[i]] / 10_000 for i in (buy, sell))
    buy_size, sell_size = (cfg.btc_per_size_unit[VENUES[i]] for i in (buy, sell))
    entry_buy = ok[buy] & (b[ASK_SIZE] * buy_size >= cfg.size_btc)
    entry_sell = ok[sell] & (s[BID_SIZE] * sell_size >= cfg.size_btc)
    close_long = ok[buy] & (b[BID_SIZE] * buy_size >= cfg.size_btc)
    close_short = ok[sell] & (s[ASK_SIZE] * sell_size >= cfg.size_btc)
    mid = (s[BID] + s[ASK] + b[BID] + b[ASK]) / 4
    gross = (s[BID] - b[ASK]) * 10_000 / mid
    entry_flow = s[BID] * (1 - sell_fee) - b[ASK] * (1 + buy_fee)
    exit_flow = b[BID] * (1 - buy_fee) - s[ASK] * (1 + sell_fee)
    # Expected exit at equal venue mid prices and the currently observed local spreads.
    exit_bid = mid - (b[ASK] - b[BID]) / 2
    exit_ask = mid + (s[ASK] - s[BID]) / 2
    projected = (
        (entry_flow + exit_bid * (1 - buy_fee) - exit_ask * (1 + sell_fee)) * 10_000 / mid
        - 4 * cfg.reserve_per_leg_bps
    )
    return b, s, entry_buy, entry_sell, close_long, close_short, mid, gross, entry_flow, exit_flow, projected


def simulation(grid, cfg, ok, buy, sell, lo, hi):
    """Compare opportunity observations and sequential round trips for one route."""
    b, s, buy_ok, sell_ok, long_exit, short_exit, mid, gross, entry, close, projected = _route_arrays(
        grid, cfg, ok, buy, sell,
    )
    close_ok = long_exit & short_exit
    coverage = (ok[buy] & ok[sell])[lo:hi]
    eligible = (buy_ok & sell_ok)[lo:hi]
    score = projected[lo:hi]
    delay = math.ceil(cfg.execution_delay_ms / grid.step_ms)
    max_hold = math.ceil(cfg.max_hold_ms / grid.step_ms)
    covered_gross = gross[lo:hi][eligible]
    candidates = np.flatnonzero(eligible & (score >= cfg.buffer_bps)) + lo
    assessable = candidates[candidates + delay < hi]
    arrivals = assessable + delay
    b_ok = (
        buy_ok[arrivals] & (b[ASK, arrivals] <= b[ASK, assessable])
        & (grid.connections[buy, arrivals] == grid.connections[buy, assessable])
    )
    s_ok = (
        sell_ok[arrivals] & (s[BID, arrivals] >= s[BID, assessable])
        & (grid.connections[sell, arrivals] == grid.connections[sell, assessable])
    )
    executable = b_ok & s_ok
    stats = {
        "ticks": hi - lo, "fresh_pair_ticks": int(coverage.sum()),
        "entry_size_ticks": int(eligible.sum()),
        "positive_gross_ticks": int(np.count_nonzero(covered_gross > 0)),
        "above_entry_fees_ticks": int(np.count_nonzero(eligible & (entry[lo:hi] > 0))),
        "gross_p99_bps": float(np.quantile(covered_gross, 0.99)) if covered_gross.size else None,
        "max_gross_bps": float(covered_gross.max()) if covered_gross.size else None,
        "max_projected_bps": float(score[eligible].max()) if covered_gross.size else None,
        "candidate_ticks": int(candidates.size), "checkable_at_arrival": int(assessable.size),
        "two_leg_ticks": int(executable.sum()),
        "one_leg_ticks": int(np.count_nonzero(b_ok ^ s_ok)),
        "simulated_attempts": 0, "one_leg_attempts": 0, "filled_cycles": 0,
        "unclosed_pairs": 0, "late_exits": 0, "closed_cycles": 0, "net_usdt": 0.0,
        "positive_cycles": 0, "mean_net_bps": None,
        "unwound_single_legs": 0, "unclosed_single_legs": 0,
        "single_leg_net_usdt": 0.0, "total_closed_net_usdt": 0.0,
    }
    if not assessable.size:
        return stats, []

    exits = np.flatnonzero(close_ok[lo:hi]) + lo
    long_exits = np.flatnonzero(long_exit[lo:hi]) + lo
    short_exits = np.flatnonzero(short_exit[lo:hi]) + lo
    buy_fee, sell_fee = (cfg.taker_bps[VENUES[i]] / 10_000 for i in (buy, sell))
    next_entry = lo
    cycles = []
    hourly_events = []
    for k, signal in enumerate(assessable):
        if signal < next_entry:
            continue
        arrived = arrivals[k]
        next_entry = arrived + 1
        stats["simulated_attempts"] += 1
        if not executable[k]:
            if b_ok[k] or s_ok[k]:
                stats["one_leg_attempts"] += 1
                hourly_events.append((arrived, "one_leg_attempts", 1))
                choices = long_exits if b_ok[k] else short_exits
                position = np.searchsorted(choices, arrived + max(delay, 1))
                if position == len(choices):
                    stats["unclosed_single_legs"] += 1
                    break
                exited = choices[position]
                if b_ok[k]:
                    pnl = b[BID, exited] * (1 - buy_fee) - b[ASK, arrived] * (1 + buy_fee)
                else:
                    pnl = s[BID, arrived] * (1 - sell_fee) - s[ASK, exited] * (1 + sell_fee)
                reserve = 2 * cfg.reserve_per_leg_bps * mid[arrived] / 10_000
                stats["unwound_single_legs"] += 1
                stats["single_leg_net_usdt"] += float((pnl - reserve) * cfg.size_btc)
                next_entry = exited + 1
            continue
        stats["filled_cycles"] += 1
        hourly_events.append((arrived, "filled_cycles", 1))
        deadline = arrived + max_hold
        possible = slice(arrived + 1, min(hi, deadline + 1))
        mark = (entry[arrived] + close[possible]) * 10_000 / mid[arrived] - 4 * cfg.reserve_per_leg_bps
        profit = np.flatnonzero(close_ok[possible] & (mark >= cfg.buffer_bps))
        exit_signal = arrived + 1 + profit[0] if profit.size else deadline
        start = np.searchsorted(exits, exit_signal + delay)
        if start == len(exits):
            stats["unclosed_pairs"] += 1
            hourly_events.append((arrived, "unclosed_pairs", 1))
            break
        exited = exits[start]
        if exited > deadline + delay:
            stats["late_exits"] += 1
            hourly_events.append((exited, "late_exits", 1))
        next_entry = exited + 1
        pnl_bps = (entry[arrived] + close[exited]) * 10_000 / mid[arrived] - 4 * cfg.reserve_per_leg_bps
        pnl = pnl_bps * mid[arrived] * cfg.size_btc / 10_000
        cycles.append((pnl_bps, pnl))
        hourly_events.extend(((exited, "closed_cycles", 1), (exited, "net_bps", float(pnl_bps))))
        step_ns = grid.step_ms * NS_MS
        if (grid.start_ns + arrived * step_ns) // HOUR_NS != (grid.start_ns + exited * step_ns) // HOUR_NS:
            hourly_events.append((exited, "carried_in", 1))

    if cycles:
        stats["closed_cycles"] = len(cycles)
        stats["positive_cycles"] = sum(1 for bps, _ in cycles if bps > 0)
        stats["net_usdt"] = float(math.fsum(pnl for _, pnl in cycles))
        stats["mean_net_bps"] = float(math.fsum(bps for bps, _ in cycles) / len(cycles))
    stats["total_closed_net_usdt"] = stats["net_usdt"] + stats["single_leg_net_usdt"]
    return stats, hourly_events


def _hourly_rows(grid, route, events, cutoff):
    buckets = {}
    step = grid.step_ms * NS_MS
    for slot, metric, value in events:
        end = ((grid.start_ns + slot * step) // HOUR_NS + 1) * HOUR_NS
        if end - HOUR_NS < grid.start_ns or end > cutoff:
            continue
        key = utc_text(end)
        row = buckets.setdefault(key, {
            "date_dt": key, "event_type": route, "closed_cycles": 0,
            "filled_cycles": 0, "one_leg_attempts": 0, "unclosed_pairs": 0,
            "late_exits": 0, "carried_in": 0, "net_bps": 0.0,
        })
        row[metric] += value
    return list(buckets.values())


def research(grid, cfg, *, baseline=True):
    ok = quality_mask(grid, cfg)
    count = grid.prices.shape[1]
    step = grid.step_ms * NS_MS
    end = grid.start_ns + (count - 1) * step
    # Anchor the test split at a UTC hour near the midpoint of the capture.
    split = (grid.start_ns + (end - grid.start_ns) // 2) // HOUR_NS * HOUR_NS
    cut = (split - grid.start_ns + step - 1) // step
    variants = [("base", cfg, 0, count)]
    if baseline:
        variants.extend(
            (f"delay_{ms}ms", replace(cfg, execution_delay_ms=ms), 0, count)
            for ms in (0, 250, 500)
        )
        variants.extend(
            (label, replace(cfg, taker_bps={k: v * fraction for k, v in cfg.taker_bps.items()}), 0, count)
            for label, fraction in (("half_fees", 0.5), ("zero_fees", 0.0))
        )
        variants.append(("max_age_100ms", replace(cfg, max_quote_age_ms=100), 0, count))
        if 0 < cut < count:
            variants.extend((("first_period", cfg, 0, cut), ("second_period", cfg, cut, count)))
    scenarios, hourly = {}, []
    for label, config, lo, hi in variants:
        mask = ok if config.max_quote_age_ms == cfg.max_quote_age_ms else quality_mask(grid, config)
        routes = {}
        for (buy, sell), route in zip(ROUTES, ROUTE_NAMES):
            stats, events = simulation(grid, config, mask, buy, sell, lo, hi)
            routes[route] = stats
            if label == "base":
                hourly.extend(_hourly_rows(grid, route, events, end))
        scenarios[label] = {
            "start_utc": utc_text(grid.start_ns + lo * step),
            "end_utc": utc_text(grid.start_ns + (hi - 1) * step),
            "requested_delay_ms": config.execution_delay_ms,
            "effective_delay_ms": math.ceil(config.execution_delay_ms / grid.step_ms) * grid.step_ms,
            "max_quote_age_ms": config.max_quote_age_ms,
            "taker_bps": config.taker_bps,
            "routes": routes,
        }
    return {
        "capture_id": grid.capture_id,
        "start_utc": utc_text(grid.start_ns), "end_utc": utc_text(end),
        "grid_step_ms": grid.step_ms, "ticks": count,
        "rows_scanned": grid.rows_scanned,
        "end_clock_drift_ms": grid.clock_end_drift_ns / NS_MS,
        "bbo_counts": {venue: int(n) for venue, n in zip(VENUES, grid.bbo_counts)},
        "fresh_ticks": {venue: int(n) for venue, n in zip(VENUES, ok.sum(axis=1))},
        "scenarios": scenarios, "hourly": hourly,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("grids", nargs="+", type=Path)
    parser.add_argument("--output", type=Path, default=HERE / "research.json")
    args = parser.parse_args()
    settings = load_settings()
    captures = [research(Grid.load(path), settings) for path in args.grids]
    out = {"model": 120, "settings": asdict(settings), "captures": captures}
    tmp = args.output.with_suffix(".tmp")
    tmp.write_text(json.dumps(out, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    tmp.replace(args.output)
    print(args.output, [c["rows_scanned"] for c in captures])
