"""Synthetic source, real Model99 feature builder; SQL is explicitly a stub."""
import asyncio
import hashlib
import json
import resource
import statistics
import sys
import threading
import time

from test_model89_enrichment_eventloop import binary
from test_model99_enrichment_eventloop import Model99Engine, Model99Enrichment, corpus, model


async def sample(candidate, source):
    loop = asyncio.get_running_loop()
    gate = asyncio.Event()
    handlers, writers = set(), set()
    prepared = {}
    async def handler(reader, writer):
        task = asyncio.current_task(); handlers.add(task); writers.add(writer)
        try:
            await reader.readuntil(b'\r\n\r\n')
            await gate.wait()
            writer.write(b'HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK')
            await writer.drain()
        finally:
            writer.close(); await writer.wait_closed(); handlers.discard(task)
    server = await asyncio.start_server(handler, '127.0.0.1', 0)
    port = server.sockets[0].getsockname()[1]
    async def request():
        start = time.perf_counter()
        reader, writer = await asyncio.open_connection('127.0.0.1', port)
        writers.add(writer)
        try:
            writer.write(b'GET / HTTP/1.1\r\nHost: localhost\r\n\r\n'); await writer.drain()
            data = await reader.read(); assert b'200 OK' in data
            return time.perf_counter() - start
        finally:
            writer.close(); await writer.wait_closed()
    def prepare(original, *args, **kwargs):
        prepared['thread'] = threading.get_ident()
        loop.call_soon_threadsafe(gate.set)
        start = time.perf_counter()
        result = original(*args, **kwargs)
        prepared['seconds'] = time.perf_counter() - start
        return result
    ns = model(candidate, prepare=prepare)
    engine = Model99Engine(source)
    clients = [asyncio.create_task(request()) for _ in range(9)]
    try:
        for _ in range(1000):
            if len(handlers) == 9: break
            await asyncio.sleep(.001)
        assert len(handlers) == 9
        result = await Model99Enrichment().run_enrich(ns, engine)
        latencies = await asyncio.wait_for(asyncio.gather(*clients), 10)
        digest = hashlib.sha256(json.dumps(binary((result, engine.staged, engine.payloads)),
            ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()
        return dict(candidate=candidate, prepare_seconds=prepared['seconds'],
                    worker_thread=prepared['thread'] != threading.get_ident(),
                    http_seconds=latencies, output_rows=len(engine.staged), sha256=digest,
                    max_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    finally:
        gate.set()
        for c in clients:
            if not c.done(): c.cancel()
        await asyncio.gather(*clients, return_exceptions=True)
        server.close(); await server.wait_closed()
        for w in writers: w.close()
        if handlers: await asyncio.gather(*handlers, return_exceptions=True)


async def main():
    source = corpus(int(sys.argv[1]) if len(sys.argv) > 1 else 6000)
    rows = []
    for repeat in range(5):
        pair = []
        for candidate in (False, True):
            r = await sample(candidate, source); r['repeat'] = repeat
            rows.append(r); pair.append(r); print(json.dumps(r), flush=True)
        assert pair[0]['sha256'] == pair[1]['sha256']
    def stats(values):
        return dict(p50=statistics.median(values), p95=sorted(values)[max(0, int(len(values)*.95+.999)-1)])
    summary = {str(c): dict(prepare=stats([r['prepare_seconds'] for r in rows if r['candidate']==c]),
                           http=stats([s for r in rows if r['candidate']==c for s in r['http_seconds']]))
               for c in (False, True)}
    print(json.dumps(dict(stage='PASS', summary=summary, repeats=5, concurrent_http=9,
                         bitwise_equal=True, synthetic_source=True, sql_stub=True,
                         production_db_connections=0)), flush=True)


if __name__ == '__main__':
    asyncio.run(main(), debug=False)
