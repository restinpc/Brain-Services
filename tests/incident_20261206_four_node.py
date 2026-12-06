"""Four physical-node cold/warm acceptance derived from the supplied smoke test."""
import argparse
import concurrent.futures
import json
import math
from pathlib import Path
import time
import urllib.parse
import urllib.request

def get(url):
    with urllib.request.urlopen(url,timeout=540) as r:return json.load(r)

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('fixture',type=Path);p.add_argument('--output',type=Path,required=True);a=p.parse_args()
    fixture=json.loads(a.fixture.read_text());urls=fixture['urls'];keys=fixture['keys'];expected=fixture['expected']
    assert set(urls)=={'B1','B2','B3','B4'}and len(keys)>=4 and len(keys)==len(expected)and all(expected)
    assert len({json.dumps(k,sort_keys=True)for k in keys})==len(keys)
    report={}
    for wave in ('cold','warm'):
        before={node:get(url+'/fixture_status')for node,url in urls.items()}
        started=time.monotonic();timings=[]
        def request(node,index):
            t=time.monotonic();body=get(urls[node]+'/values?'+urllib.parse.urlencode(keys[index]));elapsed=time.monotonic()-t
            assert body.get('status')=='ok',(node,index,body)
            assert body.get('payLoad')==expected[index],(node,index,'control payload mismatch')
            return dict(node=node,key=index,elapsed_s=elapsed)
        with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
            futures=[pool.submit(request,node,i)for i in range(len(keys))for node in urls]
            for f in concurrent.futures.as_completed(futures):timings.append(f.result())
        after={node:get(url+'/fixture_status')for node,url in urls.items()}
        delta={key:after['B1']['metrics'][key]-before['B1']['metrics'][key]for key in ('model_calls','eml_fits','cache_writes')}
        assert all(x['runtime']['model_active']==x['runtime']['model_waiting']==x['runtime']['proxy_active']==x['runtime']['proxy_waiting']==0 for x in after.values()),'slots leaked'
        assert all(x['metrics']['model_calls']==x['metrics']['eml_fits']==x['metrics']['cache_writes']==0 for node,x in after.items()if node!='B1'),'child computed or wrote cache'
        assert all(not x['metrics']['errors']for x in after.values()),after
        if wave=='cold':
            assert delta=={'model_calls':4,'eml_fits':4,'cache_writes':3},delta
        else:
            # Fresh values deliberately bypass durable cache. Once a very fast
            # prediction finishes, a later arrival starts a new flight normally.
            assert 1<=delta['model_calls']<=4 and delta['eml_fits']==delta['cache_writes']==0,delta
        elapsed=time.monotonic()-started;assert elapsed<540
        p95=sorted(x['elapsed_s']for x in timings)[math.ceil(.95*len(timings))-1]
        report[wave]=dict(result='PASS',requests=timings,p95_s=p95,wall_s=elapsed,owner_delta=delta,after=after)
        a.output.write_text(json.dumps(report,indent=2,sort_keys=True))
        print(json.dumps(dict(wave=wave,result='PASS',requests=len(timings),p95_s=p95,wall_s=elapsed,owner_delta=delta)),flush=True)
    a.output.write_text(json.dumps(report,indent=2,sort_keys=True))

if __name__=='__main__':main()
