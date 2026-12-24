"""Synthetic market preparation plus nine real local HTTP probes; no DB access."""
import asyncio
import hashlib
import json
import math
from pathlib import Path
import statistics
import sys
import time
from types import ModuleType
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_model94_enrichment_eventloop import Model94Engine, binary, model


async def sample(candidate, rows):
    m, engine = model(candidate), Model94Engine()
    loop = asyncio.get_running_loop()
    ready = asyncio.Event()
    accepted = 0
    async def handler(reader, writer):
        nonlocal accepted
        try:
            await reader.readuntil(b'\r\n\r\n')
            accepted += 1
            await ready.wait()
            writer.write(b'HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK')
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()
    server = await asyncio.start_server(handler, '127.0.0.1', 0)
    port = server.sockets[0].getsockname()[1]
    async def client():
        start = time.perf_counter()
        reader, writer = await asyncio.open_connection('127.0.0.1', port)
        try:
            writer.write(b'GET /health-probe HTTP/1.1\r\nHost: localhost\r\n\r\n')
            await writer.drain()
            response = await reader.read()
            assert response.endswith(b'\r\n\r\nOK')
            return time.perf_counter() - start
        finally:
            writer.close()
            await writer.wait_closed()
    clients = [asyncio.create_task(client()) for _ in range(9)]
    called = False
    original = m.classify_market
    def classify(*args, **kwargs):
        nonlocal called
        if not called:
            called = True
            loop.call_soon_threadsafe(ready.set)
        return original(*args, **kwargs)
    m.classify_market = classify
    sql = ModuleType('sqlalchemy')
    sql.text = lambda s: s
    try:
        until = time.monotonic() + 5
        while accepted != 9:
            assert time.monotonic() < until, 'LOCAL_HTTP_PROBES_NOT_READY'
            await asyncio.sleep(.001)
        start = time.perf_counter()
        with patch.dict(sys.modules, {'sqlalchemy': sql}):
            stats = await m._prepare_map_table(engine, 'map94', rows)
        preparation = time.perf_counter() - start
        latencies = await asyncio.gather(*clients)
        digest = hashlib.sha256(json.dumps(binary((stats, engine.payloads)),
            default=str, separators=(',', ':')).encode()).hexdigest()
        return dict(preparation_seconds=preparation, http_seconds=latencies,
                    result_sha256=digest, selected=stats['markets_selected'])
    finally:
        ready.set()
        await asyncio.gather(*clients, return_exceptions=True)
        server.close()
        await server.wait_closed()


def p95(values):
    return sorted(values)[math.ceil(len(values) * .95) - 1]


def main():
    # Fixed public-style synthetic rows, identical order and object contents.
    questions = ['Will Ethereum be above $4000?', 'NBA match score?',
                 'Tomorrow weather temperature?', 'NFL touchdown score?', 'Tennis match result?']
    templates = [dict(condition_id=str(i), question=q, tags='', end_date='2026-03-20')
                 for i, q in enumerate(questions)]
    rows = [templates[i % len(templates)] for i in range(50000)]
    results = {}
    for candidate in (False, True):
        runs = [asyncio.run(sample(candidate, rows), debug=False) for _ in range(5)]
        results['candidate' if candidate else 'baseline'] = dict(
            repetitions=5, markets=50000, http_clients_per_run=9,
            preparation_p50=statistics.median(r['preparation_seconds'] for r in runs),
            preparation_p95=p95([r['preparation_seconds'] for r in runs]),
            http_p50=statistics.median(v for r in runs for v in r['http_seconds']),
            http_p95=p95([v for r in runs for v in r['http_seconds']]), runs=runs)
    digests = {r['result_sha256'] for x in results.values() for r in x['runs']}
    assert len(digests) == 1, 'ORDERED_SQL_PAYLOAD_OR_FP64_MISMATCH'
    results['contract'] = 'synthetic preparation and local HTTP, not production values/training benchmark'
    results['parity'] = 'PASS'
    print(json.dumps(results))


if __name__ == '__main__':
    main()
