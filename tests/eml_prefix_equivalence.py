import sys,pathlib
root=pathlib.Path(__file__).resolve().parents[1];sys.path.insert(0,str(root/'shared'))
import numpy as np
from brain_eml.engine import train,transform
from brain_eml.prefix_fit import prepare,fit_prefixes,iter_prefixes
from brain_eml.b1_pool import admission,B1Pool

def data(seed,n=320,d=80):
    rng=np.random.default_rng(seed); rows=[]
    for i in range(n):
        k=max(2,min(d,2+i//3)); keys=rng.choice(k,size=min(3,k),replace=False)
        rows.append({f'k{j:05}':float(rng.choice([1.,-1.,.5,2.])) for j in keys} if i%7 else {})
    y=rng.normal(size=n);y[::9]=0.
    return rows,y

def state_equal(a,b,rows):
    assert a.keys==b.keys and a.stats==b.stats,(a.stats,b.stats)
    assert a.M.tobytes()==b.M.tobytes()
    if a.keys:
        for name in ('indptr','indices','values'):
            assert getattr(a.W,name).tobytes()==getattr(b.W,name).tobytes(),name
    for row in rows:
        x=transform(a,row);z=transform(b,row)
        assert list(x)==list(z)
        assert np.array(list(x.values())).tobytes()==np.array(list(z.values())).tobytes()

def main():
    count=0
    for seed in range(5):
        rows,y=data(seed); stops=[0,1,17,64,127,240,320]
        for mode in (0,1):
            prep=prepare(rows,y,mode)
            for param in (0,1,2):
                opts=dict(param=param,max_active=256,max_memory_mib=128,iterations=3,backend='sparse_numba')
                actual=dict(iter_prefixes(prep,stops,**opts))
                for stop in stops:
                    expect=train(rows[:stop],y[:stop],mode=mode,**opts)
                    state_equal(actual[stop],expect,prep.rows[:stop]);count+=1
    print('forward exact comparisons',count,flush=True)
    rows,y=data(8);prep=prepare(rows,y)
    for p in (0,1,2):
        for reverse in (False,True):
            opts=dict(param=p,backend='sparse_numba',iterations=2,max_active=256)
            result=fit_prefixes(prep,[17,110,320],reverse=reverse,snapshot_mib=0,**opts)
            for stop,a in result.items():state_equal(a,train(rows[:stop],y[:stop],reverse=reverse,**opts),prep.rows[:stop]);count+=1
    for p in (0,1,2):
        opts=dict(param=p,backend='sparse_numba',iterations=2,max_active=256)
        for stop,a in iter_prefixes(prep,[17,110,320],snapshot_mib=0,**opts):
            state_equal(a,train(rows[:stop],y[:stop],**opts),prep.rows[:stop]);count+=1
    print('including reverse and streaming resource fallback',count,flush=True)
    changed=rows[:110]+[{'aaa_future':-8.} for _ in rows[110:]]; yc=y.copy();yc[110:]*=-999.
    for p in range(3):
        a=dict(iter_prefixes(prep,[110,320],param=p))[110];b=dict(iter_prefixes(prepare(changed,yc),[110,320],param=p))[110]
        state_equal(a,b,rows[:110]);count+=1
    args=dict(cache_writer=True,max_workers=32,per_fit_mib=2048,memory_budget_mib=100000,reserve_mib=8192,cpu_limit=112,available=360000)
    assert admission(**args)==32
    try:admission(**{**args,'cache_writer':False});raise AssertionError('child permitted')
    except PermissionError:pass
    assert admission(**{**args,'available':14000})==2
    pool=B1Pool(cache_writer=True,max_workers=32,per_fit_mib=200,memory_budget_mib=1000,reserve_mib=0,cpu_limit=4,available=2000)
    assert pool.workers==4 and dict(pool.run(range(40),lambda x:x*x))=={x:x*x for x in range(40)}
    print('PASS total exact state comparisons',count,'pool checks PASS',flush=True)
if __name__=='__main__':main()
