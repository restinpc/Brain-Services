import sys,pathlib,tempfile,types,threading,os
from datetime import datetime, timedelta, timezone
root=pathlib.Path(__file__).resolve().parents[1];sys.path[:0]=[str(root/'shared'),str(root/'102')]
import numpy as np
from brain_eml.engine import train
from brain_eml.checkpoints import StateCheckpoints,CausalFingerprint
from brain_eml.init_batch import capture,batches,checkpoint_key,still_current
from brain_eml.b1_pool import B1Pool
from mql_features import FeatureIndex
from eml_prefix_equivalence import state_equal

def main():
    start=datetime(2025,1,1,tzinfo=timezone.utc);unit=3600;n=300
    dates=[start+timedelta(hours=i) for i in range(n)]
    ts=np.array([int(t.timestamp()) for t in dates],np.int64)
    rng=np.random.default_rng(42);op=np.ones(n)*1.12;cl=op*(1+rng.normal(0,.0001,n))
    dataset=[dict(event_id=i%9,currency_code='EUR',importance='high',forecast_value=1.,previous_value=1.,old_previous_value=1.,actual_value=1.+(i%3)*.03,event_time=dates[i],date=dates[i]) for i in range(0,n,3)]
    source=types.SimpleNamespace(cache_writer=True,compute_worker=True,dataset=dataset,snapshot_cache_revision=1,np_rates={'r':{'dates_ns':ts,'open':op,'close':cl}})
    tasks=[dict(pair=1,day=0,date=dates[i].isoformat(),type=0,var=v,param=str(p)) for i in (0,100,124,148,172,196,220,244,268,292) for v in (0,1) for p in (0,1,2)]
    with tempfile.TemporaryDirectory() as temp:
        settings=dict(backend='sparse_numba',training_bars=0,state_cache_directory=temp+'/cp',state_cache_min_free_mib=0,state_cache_mib=128,availability='full_date_assumed',event_lag_seconds=0,min_repeats=2,retrain_every_d1_bars=1,retrain_every_h1_bars=24,max_active=512,max_memory_mib=128,max_iterations=4,step=.125,target_precision=.95,init_workers=4,init_snapshot_mib=4,init_per_worker_mib=256,init_pool_memory_mib=2048,init_host_reserve_mib=128)
        model=types.SimpleNamespace(USE_EML_VALUES=True,SETTINGS=settings,MODEL_CACHE_VERSION='test',SHIFT_WINDOW=12,FeatureIndex=FeatureIndex,CausalFingerprint=CausalFingerprint,StateCheckpoints=StateCheckpoints,parse_params=lambda t,v,p:(int(t),int(v),int(p)),_rate_arrays=lambda d:tuple(d['np_rates'][k] for k in ('dates_ns','open','close')))
        snapshot=capture(model,source,tasks,lambda *a:'r');out=[t for group in batches(model,snapshot) for t in group];assert len(out)==len(tasks) and {str(t) for t in out}=={str(t) for t in tasks}
        f=FeatureIndex(dataset);f.fingerprint=CausalFingerprint(f.events);cp=StateCheckpoints.from_settings(settings);count=0
        for t in tasks:
            time=int(datetime.fromisoformat(t['date']).timestamp());raw=f.features(time,unit)
            if not raw:continue
            anchor=time//(24*unit)*(24*unit);stop=int(np.searchsorted(ts,anchor-unit,side='right'));m,v,p=model.parse_params(t['type'],t['var'],t['param']);key=checkpoint_key(snapshot,f,anchor,unit,ts,op,cl,stop,m,v,p)
            # This exact expression is the production _state_at identity.
            import hashlib
            digest=hashlib.sha256(ts[:stop].tobytes()+op[:stop].tobytes()+cl[:stop].tobytes()).hexdigest()
            assert key==('test',anchor,unit,digest,f.fingerprint.before(int(ts[stop-1]) if stop else anchor-unit),m,v,p)
            def missed():raise AssertionError('prewarm missing checkpoint')
            a=cp.get_or_build(key,missed);rows=[f.features(int(t),unit) for t in ts[:stop]];b=train(rows,(cl[:stop]-op[:stop])/op[:stop]*100.,mode=m,reverse=bool(v),param=p,max_active=512,max_memory_mib=128,iterations=4,step=.125,target=.95,backend='sparse_numba');state_equal(a,b,rows);count+=1
        files=list(pathlib.Path(temp+'/cp').glob('*.npz'));before={p.name:p.stat().st_mtime_ns for p in files}
        # Second run loads the same checked files; no fit or overwrites.
        import brain_eml.init_batch as mod
        old=mod.train_prepared;old2=mod.iter_prefixes;mod.train_prepared=missed;mod.iter_prefixes=missed
        try:assert len([t for group in batches(model,snapshot) for t in group])==len(tasks)
        finally:mod.train_prepared=old;mod.iter_prefixes=old2
        assert before=={p.name:p.stat().st_mtime_ns for p in files}
        assert still_current(snapshot,source);source.snapshot_cache_revision=2;assert not still_current(snapshot,source);source.cache_writer=False
        try:capture(model,source,tasks,lambda *a:'r');raise AssertionError('child computed')
        except PermissionError:pass
        print('MQL provider / exact key / durable checkpoint comparisons:',count,'files:',len(files),'reused without refit: PASS',flush=True)
    # Exercise actual 32 worker dispatch without claiming 32 physical cores.
    pool=B1Pool(cache_writer=True,max_workers=32,per_fit_mib=1,memory_budget_mib=64,reserve_mib=0,cpu_limit=112,available=1000)
    barrier=threading.Barrier(32,timeout=10)
    def work(i):barrier.wait();return threading.get_ident()
    ids={v for _,v in pool.run(range(32),work)};assert len(ids)==32
    print('32 concurrent worker dispatch (scheduler test, not performance): PASS',flush=True)
if __name__=='__main__':main()
