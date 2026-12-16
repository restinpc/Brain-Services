"""Bounded actual-reader benchmark on the accepted cutover lab, no DDL."""
import cProfile
import json
from pathlib import Path
import pstats
import resource
import statistics
import time
from tests.storage_model100_cutover_mysql_lab import connect,exact
from shared.storage_payloads import encode
from shared.model100_h1_features import digest
import brain_reader


def main():
    db=connect('storage_prod_lab_model100_cutover_v2')
    with db.cursor() as c:
        c.execute('SELECT dataset_version,mode,cutoff_utc FROM vlad_model100_h1_features ORDER BY dataset_version,mode,cutoff_utc')
        keys=c.fetchall()
    db.rollback();brain_reader._connect=lambda:db;brain_reader._tls.conn=db
    original=brain_reader._select;variant=['inline'];results={};cpu={};expected={}
    def select(sql,*args,**kwargs):
        if variant[0]=='inline':sql=sql.replace('vlad_model100_h1_features','legacy_inline')
        return original(sql,*args,**kwargs)
    brain_reader._select=select
    direct={};stage=['cold']
    def read(items):
        measured=[];used_cpu=[]
        for v,m,t in items:
            started=time.perf_counter();cpu_start=time.process_time()
            value=brain_reader.get_context(t,m,v)
            measured.append((time.perf_counter()-started)*1000)
            used_cpu.append((time.process_time()-cpu_start)*1000)
            actual=encode(exact(value))
            if variant[0]=='inline':expected[v,m,t]=actual
            else:assert actual==expected[v,m,t],'ACTUAL_READER_PARITY'
        direct.setdefault(stage[0],{}).setdefault(variant[0],[]).append(dict(wall_ms=sum(measured),cpu_ms=sum(used_cpu)))
    for kind in ('inline','factored'):
        variant[0]=kind;brain_reader._tls.rich_reader=None
        started=time.perf_counter();cpu_start=time.process_time();read(keys)
        results[kind]=(time.perf_counter()-started)*1000;cpu[kind]=(time.process_time()-cpu_start)*1000
    warm={'inline':[],'factored':[]}
    stage[0]='warm'
    for i in range(5):
        for kind in (('inline','factored') if i%2==0 else ('factored','inline')):
            variant[0]=kind;start=time.perf_counter();read(keys[-24:]);warm[kind].append((time.perf_counter()-start)*1000)
    variant[0]='factored';stage[0]='profile';prof=cProfile.Profile();prof.enable();read(keys[-24:]);prof.disable()
    stats=pstats.Stats(prof)
    top=sorted(stats.stats.items(),key=lambda x:x[1][3],reverse=True)[:12]
    cache=brain_reader._tls.rich_reader
    report=dict(records=len(keys),all_actual_reader_values_types_float_bits_equal=True,
                cold_full_wall_ms=results,cold_full_cpu_ms=cpu,
                direct_reader_timings_excluding_validation=direct,
                cold_definition='Empty application blob cache, existing warm isolated MySQL; not cold OS/disk',
                warm_24_wall_samples_ms=warm,warm_24_median_ms={k:statistics.median(v) for k,v in warm.items()},
                blob_cache_bytes=cache.cache_size,blob_cache_limit=cache.cache_limit,
                client_peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                profile_top=[dict(module=Path(k[0]).name,line=k[1],function=k[2],calls=v[1],total_seconds=v[3]) for k,v in top],
                production_changes=False)
    db.rollback();db.close()
    Path('/home/brain-td08-lab/transfer/storage_prod_lab_model100_reader_benchmark_v3.json').write_text(json.dumps(report))
    print(json.dumps(report))


if __name__=='__main__':main()
