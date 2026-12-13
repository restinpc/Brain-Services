"""Bounded physical-node synthetic transport workload. No production endpoints."""
import asyncio
from collections import Counter
import json
import math
import os
from pathlib import Path
import socket
import time
import urllib.parse
import urllib.request

ROOT=Path('/tmp/brain-stability-network-20261214-v1')
PHP=ROOT/'server/tests/PythonServiceTransportProbe.php'
TOKEN=(ROOT/'fixture-token').read_text().strip()


def metrics():
    with urllib.request.urlopen('http://127.0.0.1:38943/'+TOKEN+'/metrics',timeout=2)as r:return json.load(r)


async def one(key):
    url='http://127.0.0.1:38943/values?'+urllib.parse.urlencode(dict(pair=1,day=0,date='2026-01-01 00:00:00',param=key))
    started=time.monotonic()
    p=await asyncio.create_subprocess_exec('php',str(PHP),stdin=asyncio.subprocess.PIPE,stdout=asyncio.subprocess.PIPE,stderr=asyncio.subprocess.PIPE)
    try:
        out,err=await asyncio.wait_for(p.communicate(url.encode()),5)
        if p.returncode:raise AssertionError('PHP fixture failed rc='+str(p.returncode))
        result=json.loads(out)
        if result['admissions']!=1 or result['releases']!=1:raise AssertionError('PHP admission accounting mismatch')
        result['wall_seconds']=time.monotonic()-started
        return result
    finally:
        if p.returncode is None:
            p.terminate();await p.wait()


async def stage(name,keys,concurrency):
    sem=asyncio.Semaphore(concurrency)
    async def limited(key):
        async with sem:return await one(key)
    results=await asyncio.gather(*(limited(key)for key in keys),return_exceptions=True)
    timings=sorted(r['wall_seconds']for r in results if isinstance(r,dict))
    def percentile(p):return timings[min(len(timings)-1,math.ceil(p*len(timings))-1)]if timings else None
    errors=Counter()
    for r in results:
        if not isinstance(r,dict):errors[type(r).__name__]+=1
        elif r['response'].get('status')!='ok':
            message=r['response'].get('error','UNKNOWN')
            # Keep stable categories, never URLs, fixture token or payloads.
            errors[next((code for code in ['SERVICE_BUSY','CACHE_UPSTREAM_ADMISSION_TIMEOUT','CACHE_UPSTREAM_CIRCUIT_OPEN','CACHE_UPSTREAM_HTTP_ERROR','SERVICE_REQUEST_DEADLINE','CACHE_UPSTREAM_REQUEST_TIMEOUT']if code in message),'OTHER')]+=1
    await asyncio.sleep(.2)
    snap=await asyncio.to_thread(metrics)
    report=dict(stage=name,n=len(keys),concurrency=concurrency,ok=len(keys)-sum(errors.values()),errors=errors,
                p50=percentile(.5),p95=percentile(.95),p99=percentile(.99),max_seconds=max(timings,default=None),
                hung=sum(isinstance(r,TimeoutError)for r in results),snapshot=snap)
    successful=sorted(r['wall_seconds']for r in results if isinstance(r,dict)and r['response'].get('status')=='ok')
    report['success_percentiles']={str(p):successful[min(len(successful)-1,math.ceil(p*len(successful))-1)]if successful else None for p in [.5,.95,.99]}
    print(json.dumps(report),flush=True)
    if report['hung']:raise AssertionError('unbounded transport request')
    if snap['coordinator']['proxy_active'] or snap['coordinator']['proxy_waiting'] or snap['cache_flights']['keys']:
        raise AssertionError('transport resources did not drain')
    return report


async def main():
    mode=os.getenv('BRAIN_LAB_STAGE','load')
    node=socket.gethostname();prefix='physical-'+mode+'-'+node
    if mode=='load':
        await stage('cold_same_key_burst',['physical-shared-cold-v1']*16,16)
        await stage('warm_same_key',['physical-shared-cold-v1']*100,8)
        await stage('cold_different_keys',[prefix+'-'+str(i)for i in range(100)],8)
        await stage('after_overload',['physical-shared-cold-v1']*100,8)
    elif mode=='fault':
        await stage('upstream_unavailable',[prefix+'-'+str(i)for i in range(40)],8)
    elif mode=='recover':
        report=await stage('recovery_after_circuit_cooldown',[prefix]*100,8)
        if report['ok']!=100:raise AssertionError('transport did not recover')
    elif mode=='cancel':
        calls=[asyncio.create_task(one(prefix+'-'+str(i)))for i in range(8)]
        await asyncio.sleep(.2)
        for task in calls:task.cancel()
        await asyncio.gather(*calls,return_exceptions=True)
        await asyncio.sleep(.6)
        snap=await asyncio.to_thread(metrics)
        print(json.dumps(dict(stage='cancel_php_clients',n=8,snapshot=snap)),flush=True)
        if snap['coordinator']['proxy_active'] or snap['coordinator']['proxy_waiting'] or snap['cache_flights']['keys']:
            raise AssertionError('client cancellation leaked resources')
    else:raise ValueError('unknown isolated stage')

if __name__=='__main__':asyncio.run(main())
