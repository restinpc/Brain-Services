"""Read BTC futures blocks and build a causal grid of best bid and ask quotes."""
from __future__ import annotations

import argparse
from concurrent.futures import ProcessPoolExecutor
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
import sys

import numpy as np

sys.path.insert(1, str(Path(__file__).resolve().parents[1] / "parser"))
import btc_futures_binance_bybit_okx_blocks as blocks


VENUES = ("binance", "bybit", "okx")
VENUE_INDEX = {venue: i for i, venue in enumerate(VENUES)}
NS_MS = 1_000_000
SECOND_NS = 1000 * NS_MS
BID, ASK, BID_SIZE, ASK_SIZE = range(4)
PAGES_PER_JOB = 16
BLOCKS_PER_PAGE = 16


@dataclass
class Grid:
    capture_id: int
    start_ns: int
    step_ms: int
    rows_scanned: int
    bbo_counts: np.ndarray
    prices: np.ndarray
    quote_ns: np.ndarray
    connections: np.ndarray
    clock_end_drift_ns: int = 0

    def save(self, path):
        np.savez_compressed(path, **vars(self))

    @classmethod
    def load(cls, path):
        with np.load(path, allow_pickle=False) as data:
            return cls(**{k: data[k].item() if data[k].ndim == 0 else data[k] for k in data.files})


def _read_job(job):
    capture_id, low, high, origin, step, end_slot = job
    counts = np.zeros(len(VENUES), dtype=np.int64)
    latest = [{} for _ in VENUES]
    with closing(blocks.connect_local_mysql()) as db, db.cursor() as cur:
        expected = low
        while expected <= high:
            cur.execute(
                f"SELECT {blocks.BLOCK_FIELDS} FROM `{blocks.TABLE}` "
                "WHERE capture_id=%s AND first_no BETWEEN %s AND %s "
                "ORDER BY first_no LIMIT %s",
                (capture_id, expected, high, BLOCKS_PER_PAGE),
            )
            page = cur.fetchall()
            if not page:
                raise ValueError(f"Missing block {capture_id}/{expected}")
            for block in page:
                if block[1] != expected:
                    raise ValueError(f"Out-of-order block {capture_id}/{expected}")
                for row in blocks.unpack(block):
                    if row[2] != "bbo":
                        continue
                    venue = VENUE_INDEX[row[1]]
                    counts[venue] += 1
                    mono = row[9]
                    slot = (mono - origin + step - 1) // step
                    if slot < 0:
                        raise ValueError(f"Quote before capture start at {row[0]}")
                    if slot <= end_slot:
                        # Keep original sizes here. The execution model normalizes units.
                        previous = latest[venue].get(slot)
                        if previous is None or mono >= previous[0]:
                            latest[venue][slot] = (
                                mono, row[10], row[11], row[13], row[12], row[14]
                            )
                expected += block[2]
    return expected - low, counts, latest


def capture_ids():
    with closing(blocks.connect_local_mysql()) as db, db.cursor() as cur:
        cur.execute(f"SELECT DISTINCT capture_id FROM `{blocks.TABLE}` ORDER BY capture_id")
        return [r[0] for r in cur]


def read_grid(capture_id: int, step_ms: int, workers: int = 1) -> Grid:
    if not 10 <= step_ms <= 1000 or 1000 % step_ms:
        raise ValueError("Grid step must divide 1000 ms and be in [10, 1000]")
    step = step_ms * NS_MS
    with closing(blocks.connect_local_mysql()) as db, db.cursor() as cur:
        ends = []
        for order in ("ASC", "DESC"):
            cur.execute(
                f"SELECT {blocks.BLOCK_FIELDS} FROM `{blocks.TABLE}` WHERE capture_id=%s "
                f"ORDER BY first_no {order} LIMIT 1", (capture_id,),
            )
            block = cur.fetchone()
            if block is None:
                raise ValueError(f"Unknown capture {capture_id}")
            ends.append(list(blocks.unpack(block))[0 if order == "ASC" else -1])
        first, last = ends
        if first[0] != 1:
            raise ValueError(f"Capture {capture_id} does not start at event 1")
        cur.execute(f"SELECT first_no FROM `{blocks.TABLE}` "
                    "WHERE capture_id=%s AND first_no<=%s ORDER BY first_no", (capture_id, last[0]))
        starts = [r[0] for r in cur]

    start_utc = first[8] // step * step
    origin = first[9] - (first[8] - start_utc)
    end_slot = (last[9] - origin) // step
    if not 0 <= end_slot < 50_000_000:
        raise ValueError("Invalid grid duration. Use a larger grid step for a long capture.")
    shape = (len(VENUES), end_slot + 1)
    grid = Grid(
        capture_id, start_utc, step_ms, 0, np.zeros(len(VENUES), dtype=np.int64),
        np.full((*shape, 4), np.nan), np.full(shape, -1, dtype=np.int64),
        np.zeros(shape, dtype=np.int32),
        clock_end_drift_ns=(last[8] - first[8]) - (last[9] - first[9]),
    )
    # Historical and live blocks can have different lengths.
    stride = PAGES_PER_JOB * BLOCKS_PER_PAGE
    jobs = []
    for i in range(0, len(starts), stride):
        end = starts[i + stride] - 1 if i + stride < len(starts) else last[0]
        jobs.append((capture_id, starts[i], end, origin, step, end_slot))

    def merge(results):
        for job, (total, counts, quotes) in zip(jobs, results, strict=True):
            if total != job[2] - job[1] + 1:
                raise ValueError(f"Incomplete capture {capture_id} at {job[1]}")
            grid.rows_scanned += total
            grid.bbo_counts += counts
            for venue, states in enumerate(quotes):
                if not states:
                    continue
                slots = np.fromiter(states, dtype=np.int64)
                stamps = np.fromiter((r[0] - origin for r in states.values()), dtype=np.int64)
                use = stamps >= grid.quote_ns[venue, slots]
                chosen = slots[use]
                grid.quote_ns[venue, chosen] = stamps[use]
                grid.connections[venue, chosen] = np.fromiter(
                    (r[1] for r in states.values()), dtype=np.int32,
                )[use]
                grid.prices[venue, chosen] = np.asarray([r[2:] for r in states.values()], float)[use]
            if workers > 1:
                print(f"{capture_id}: {grid.rows_scanned:,}/{last[0]:,} events scanned", flush=True)

    if workers == 1:
        merge(map(_read_job, jobs))
    else:
        with ProcessPoolExecutor(max_workers=workers) as pool:
            merge(pool.map(_read_job, jobs))

    for venue in range(len(VENUES)):
        seen = grid.quote_ns[venue] >= 0
        prior = np.maximum.accumulate(np.where(seen, np.arange(end_slot + 1), 0))
        grid.quote_ns[venue] = grid.quote_ns[venue, prior]
        grid.prices[venue] = grid.prices[venue, prior]
        grid.connections[venue] = grid.connections[venue, prior]
    return grid


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    cli.add_argument("--capture-id", type=int, action="append")
    cli.add_argument("--step-ms", type=int, default=100)
    cli.add_argument("--workers", type=int, choices=range(1, 13), default=4)
    args = cli.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    for capture_id in args.capture_id or capture_ids():
        grid = read_grid(capture_id, args.step_ms, args.workers)
        path = args.output / f"{capture_id}-{args.step_ms}ms.npz"
        grid.save(path)
        print(path, grid.rows_scanned, dict(zip(VENUES, grid.bbo_counts)), flush=True)
