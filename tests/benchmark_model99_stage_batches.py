"""Real offline MySQL bulk insertion and event-loop lag; synthetic data only."""
import asyncio
from datetime import datetime, timedelta
import hashlib
import json
import os
import resource
import statistics
import time

import pymysql
from sqlalchemy import text
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import create_async_engine
from mysql_model99_enrichment_worker import SOCKET, UUID, DATADIR, load_real
from test_model89_enrichment_eventloop import binary


async def sample(db, candidate):
    engine = create_async_engine(URL.create('mysql+aiomysql', username='root',
        database=db, query={'unix_socket': SOCKET, 'charset': 'utf8mb4'}),
        pool_size=1, max_overflow=0)
    ns = load_real(candidate, db)
    rows = [dict(date_dt=datetime(2026, 1, 1)+timedelta(seconds=i),
                 event_type='probe_'+str(i), value=1.0000000000000002,
                 pct_change=-100.00000000000001, source_time=datetime(2025, 1, 1),
                 event_count=i+1) for i in range(500)]
    lag = []; done = False
    async def pulse():
        while not done:
            start = time.perf_counter(); await asyncio.sleep(.002)
            lag.append(time.perf_counter()-start)
    try:
        async with engine.connect() as conn:
            await conn.exec_driver_sql('''CREATE TEMPORARY TABLE bulk_stage (
                id BIGINT PRIMARY KEY AUTO_INCREMENT, date_dt DATETIME NOT NULL,
                event_type VARCHAR(96) NOT NULL, value DOUBLE NOT NULL,
                pct_change DOUBLE NOT NULL, source_time DATETIME NOT NULL,
                event_count INT NOT NULL) ENGINE=InnoDB''')
            await conn.commit()
            watcher = asyncio.create_task(pulse()); await asyncio.sleep(0)
            start = time.perf_counter(); cpu = time.process_time()
            try:
                for batch in range(25):
                    async with conn.begin():
                        await conn.exec_driver_sql('DELETE FROM bulk_stage')
                        await ns['_model99_insert_stage_batch'](conn, 'bulk_stage', rows, 500*batch)
            finally:
                elapsed = time.perf_counter()-start; cpu = time.process_time()-cpu
                done = True; await watcher
            data = (await conn.execute(text('SELECT * FROM bulk_stage ORDER BY id'))).all()
            digest = hashlib.sha256(json.dumps(binary([list(r) for r in data]),
                separators=(',', ':')).encode()).hexdigest()
            return dict(candidate=candidate, seconds=elapsed, cpu_seconds=cpu,
                        batches=25, rows_per_batch=500, rows_per_second=12500/elapsed,
                        lag_p50=statistics.median(lag),
                        lag_p95=sorted(lag)[int(len(lag)*.95+.999)-1], lag_max=max(lag),
                        sha256=digest, peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    finally:
        await engine.dispose()


def main():
    assert os.getenv('BRAIN_FLOAT_TEST_SOCKET') == SOCKET
    c = pymysql.connect(user='root', unix_socket=SOCKET, autocommit=True)
    name = 'm99_bulk_bench_20261216_'+str(os.getpid()); created = False
    try:
        with c.cursor() as q:
            q.execute('SELECT @@server_uuid,@@skip_networking,@@log_bin,@@datadir')
            assert q.fetchone() == (UUID, 1, 0, DATADIR)
            q.execute('SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name=%s', (name,))
            assert q.fetchone()[0] == 0
            q.execute('CREATE DATABASE `'+name+'`'); created = True
        results = []
        for repeat in range(5):
            pair = []
            for candidate in (False, True):
                row = asyncio.run(sample(name, candidate)); row['repeat'] = repeat
                pair.append(row); results.append(row); print(json.dumps(row), flush=True)
            assert pair[0]['sha256'] == pair[1]['sha256']
        summary = {str(candidate): {key: statistics.median([r[key] for r in results
            if r['candidate']==candidate]) for key in ['seconds','cpu_seconds','lag_p50','lag_p95','rows_per_second']}
            for candidate in (False, True)}
        print(json.dumps(dict(stage='PASS', summary=summary, repeats=5,
            bitwise_equal=True, offline_mysql=True, production_db_connections=0)), flush=True)
    finally:
        if created:
            with c.cursor() as q:
                q.execute('SELECT @@server_uuid,@@skip_networking,@@log_bin,@@datadir')
                assert q.fetchone() == (UUID, 1, 0, DATADIR)
                assert name.startswith('m99_bulk_bench_20261216_'+str(os.getpid()))
                q.execute('DROP DATABASE `'+name+'`')
        c.close()


if __name__ == '__main__':
    main()
