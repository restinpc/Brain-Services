"""Opt-in B1 prewarm for Model102's current causal checkpoint contract.

Exact fit checkpoints are retained. The existing SQL filler can consume each
ready group immediately, without a second publication pass over the whole plan.
"""
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
import hashlib
import threading
from queue import Queue
from pathlib import Path
import tomllib
import numpy as np
from .prefix_fit import prepare, iter_prefixes, train_prepared, prepare_reverse
from .b1_pool import B1Pool

@dataclass(frozen=True)
class Snapshot:
    source: object
    revision: object
    dataset: tuple
    rates: dict
    tasks: tuple
    settings: dict
    version: str
    asof: datetime | None = None


RUNTIME_KEYS=frozenset(('init_optimized','values_prepared','init_workers','init_snapshot_mib','init_per_worker_mib','init_pool_memory_mib','init_host_reserve_mib'))

def runtime_settings(model):
    # Separate operational TOML preserves the old MODEL_CACHE_VERSION, which
    # hashes config.toml and model.py byte-for-byte. Existing valid checkpoints
    # remain usable without aliasing or re-keying them.
    if not getattr(model,'USE_EML_VALUES',False):return {}
    path=Path(model.__file__).with_name('eml_init.toml')
    if not path.is_file():return {}
    document=tomllib.loads(path.read_text(encoding='utf-8'))
    cfg=document.get('eml',{})
    # Do not add a new key to [eml]: the previous live Init reader rejects it.
    if not isinstance(cfg,dict) or set(cfg)-(RUNTIME_KEYS-{'values_prepared'}) or type(cfg.get('init_optimized',False)) is not bool:
        raise ValueError('invalid EML Init runtime configuration')
    for key,value in cfg.items():
        if key!='init_optimized' and (type(value) is not int or value<1):raise ValueError('invalid EML Init option '+key)
    values=document.get('values',{})
    if not isinstance(values,dict) or set(values)-{'prepared'} or type(values.get('prepared',False)) is not bool:
        raise ValueError('invalid EML values runtime configuration')
    if values:cfg={**cfg,'values_prepared':values.get('prepared',False)}
    return cfg

def capture(model, state, tasks, rates_table, runtime=None):
    """Called under Framework gate.read; copy inputs, release gate before fit."""
    if state.cache_writer is not True or not state.compute_worker:
        raise PermissionError('EML init prewarm requires B1 writer/compute role')
    cfg=dict(model.SETTINGS)
    if runtime:
        if set(runtime)-RUNTIME_KEYS:raise ValueError('runtime options cannot change EML mathematics')
        cfg.update(runtime)
    if not model.USE_EML_VALUES or cfg['backend']!='sparse_numba' or int(cfg['training_bars'])!=0:
        raise ValueError('EML prefix prewarm requires sparse_numba, enabled EML, full-history')
    if not cfg.get('state_cache_directory'):
        raise ValueError('EML prewarm requires durable checkpoint directory')
    copied={}
    for t in tasks:
        scope=(t['pair'],t['day'])
        if scope in copied:continue
        table=rates_table(*scope)
        arrays=model._rate_arrays({'np_rates':state.np_rates.get(table)})
        vals=tuple(np.array(a,copy=True) for a in arrays)
        for a in vals:a.flags.writeable=False
        copied[scope]=vals
    causal_prefix=getattr(state,'DATASET_SNAPSHOT_IDENTITY','strict')=='causal_prefix'
    asof=max((datetime.fromisoformat(t['date']) for t in tasks),default=None) if causal_prefix else None
    revision=(state.snapshot_revision_for_asof(asof) if asof is not None else state.snapshot_cache_revision)
    return Snapshot(state.dataset,revision,tuple(dict(r) for r in state.dataset),copied,tuple(dict(t) for t in tasks),cfg,model.MODEL_CACHE_VERSION,asof)


def still_current(snapshot,state):
    # Source revision guard. Rate-prefix revisions are independently covered by
    # the existing model's OHLC hash on every /values; old fits cannot match.
    if snapshot.asof is not None:
        return (not state.dynamic_cache_stale
                and state.snapshot_revision_for_asof(snapshot.asof)==snapshot.revision)
    return state.dataset is snapshot.source and state.snapshot_cache_revision==snapshot.revision


def checkpoint_key(snapshot,features,anchor,unit,ts,op,cl,stop,mode,direction,p):
    dates=ts[:stop]; opens=op[:stop]; closes=cl[:stop]
    digest=hashlib.sha256(dates.tobytes()+opens.tobytes()+closes.tobytes()).hexdigest()
    feature_revision=features.fingerprint.before(int(dates[-1]) if len(dates) else anchor-unit)
    return (snapshot.version,anchor,unit,digest,feature_revision,mode,direction,p)


class _Absent(Exception):pass

def _miss():raise _Absent()

def _has(cp,key):
    try:cp.get_or_build(key,_miss);return True
    except _Absent:return False


def batches(model,snapshot,progress=None):
    """Yield task groups after their exact checkpoint has been validated/saved.

    Pool lives only on B1 (capture enforces role). No worker touches MySQL, the
    model's mutable LRU, FeatureIndex.cache, or the asyncio event loop. Sources
    and prepared sparse indexes are frozen before launching workers.
    """
    cfg=snapshot.settings
    checkpoint=model.StateCheckpoints.from_settings(cfg)
    if checkpoint is None:raise RuntimeError('durable EML checkpoint storage required')
    features=model.FeatureIndex(snapshot.dataset,availability=cfg['availability'],lag_seconds=int(cfg['event_lag_seconds']),shift_window=model.SHIFT_WINDOW,min_repeats=int(cfg['min_repeats']))
    features.fingerprint=model.CausalFingerprint(features.events)
    scopes=defaultdict(list)
    for task in snapshot.tasks:scopes[(task['pair'],task['day'])].append(task)
    max_workers=int(cfg.get('init_workers',32))
    snap_mib=int(cfg.get('init_snapshot_mib',128))
    if snap_mib<1:raise ValueError('init_snapshot_mib must be positive')
    opts=dict(max_active=int(cfg['max_active']),max_memory_mib=int(cfg['max_memory_mib']),iterations=int(cfg['max_iterations']),step=float(cfg['step']),target=float(cfg['target_precision']),backend=str(cfg['backend']))
    # Reserve solver ceiling + snapshots + explicit per-worker overhead. These
    # are admission estimates, not hard guarantees for Python allocator/RSS.
    per_fit=max(int(cfg.get('init_per_worker_mib',10240)),opts['max_memory_mib']+snap_mib+1024)
    for scope,tasks in scopes.items():
        unit=86400 if scope[1] else 3600
        stride=int(cfg['retrain_every_d1_bars' if unit==86400 else 'retrain_every_h1_bars'])
        if stride<1:raise ValueError('invalid EML stride')
        ts,op,cl=snapshot.rates[scope]
        if not len(ts) or np.any(ts[1:]<=ts[:-1]):raise ValueError('invalid EML history')
        by_key=defaultdict(list); empty=[]; stops={}
        for task in tasks:
            date=datetime.fromisoformat(task['date']); t=int(date.timestamp())
            if t!=date.timestamp():raise ValueError('nonintegral EML timestamp')
            if not features.features(t,unit):
                empty.append(task);continue
            mode,direction,p=model.parse_params(task['type'],task['var'],task['param'])
            anchor=t//(unit*stride)*(unit*stride)
            by_key[(mode,direction,p,anchor)].append(task)
            stops[anchor]=int(np.searchsorted(ts,anchor-unit,side='right'))
        # Empty raw factors have no fit in original _predict_many either.
        for i in range(0,len(empty),256):yield empty[i:i+256]
        if not by_key:continue
        maxstop=max(stops.values())
        if not np.isfinite(op[:maxstop]).all() or not np.isfinite(cl[:maxstop]).all() or np.any(op[:maxstop]<=0) or np.any(cl[:maxstop]<=0):raise ValueError('EML_BAD_OHLC')
        keys={}; missing=[]
        for spec,group in by_key.items():
            mode,direction,p,anchor=spec
            key=checkpoint_key(snapshot,features,anchor,unit,ts,op,cl,stops[anchor],mode,direction,p)
            keys[spec]=key
            if _has(checkpoint,key):yield group
            else:missing.append(spec)
        if not missing:continue
        # Build feature vectors only once for this pair/timeframe, not per anchor
        # and combination; FeatureIndex is never used concurrently.
        maxstop=max(stops[a] for _,_,_,a in missing)
        rows=[features.features(int(t),unit) for t in ts[:maxstop]]
        moves=(cl[:maxstop]-op[:maxstop])/op[:maxstop]*100.
        prepared={mode:prepare(rows,moves,mode=mode) for mode in sorted({s[0] for s in missing})}
        del rows,moves
        forwards=defaultdict(list); backwards=defaultdict(list)
        for spec in missing:
            mode,direction,p,anchor=spec
            if direction:backwards[(mode,anchor)].append(spec)
            else:forwards[(mode,p)].append(spec)
        jobs=[]
        for group in forwards.values():
            group.sort(key=lambda s:s[3])
            jobs.append(('forward',tuple(group)))
        for group in backwards.values():jobs.append(('reverse',tuple(group)))
        save_lock=threading.Lock()
        ready_groups=Queue()
        def save(spec,state):
            # Original checkpoint class checks identity, checksum, disk reserve,
            # atomic write, readback; existing files are never overwritten.
            with save_lock:
                checkpoint.get_or_build(keys[spec],lambda:state)
                if progress is not None:progress['checkpoints_done']+=1
            ready_groups.put(by_key[spec])
        def work(job):
            kind,specs=job; mode=specs[0][0]; prep=prepared[mode]
            if kind=='forward':
                p=specs[0][2]; by_stop=defaultdict(list)
                for spec in specs:by_stop[stops[spec[3]]].append(spec)
                # Keep the mutable solver state alive across every historical
                # boundary; only the immutable current snapshot is serialized.
                for stop,state in iter_prefixes(prep,sorted(by_stop),param=p,snapshot_mib=snap_mib,**opts):
                    for spec in by_stop[stop]:save(spec,state)
                    del state
            else:
                # Identical ordered reverse CSR/CSC shared across the three Param slots.
                pp=prepare_reverse(prep,stops[specs[0][3]])
                for spec in specs:save(spec,train_prepared(pp,param=spec[2],**opts))
            return None
        pool=B1Pool(cache_writer=True,max_workers=max_workers,per_fit_mib=per_fit,memory_budget_mib=int(cfg.get('init_pool_memory_mib',327680)),reserve_mib=int(cfg.get('init_host_reserve_mib',32768)))
        if progress is not None:progress['workers']=pool.workers;progress['jobs']=len(jobs)
        for _,ready in pool.run(jobs,work,events=ready_groups):
            if ready is not None:yield ready


async def prewarm(model, state, tasks, rates_table, gate, publish=None):
    """Optional B1-only checkpoint preparation before the existing SQL filler.

    Disabled services keep their existing behavior. Own no training state or
    SQL publisher, and wait for an in-flight native fit before cancellation.
    """
    import asyncio
    runtime=runtime_settings(model)
    if not runtime.get('init_optimized',False):return False
    async with gate.read():snapshot=capture(model,state,tasks,rates_table,runtime)
    progress={'state':'running','done':0,'total':len(tasks),'max_workers':runtime.get('init_workers',32),'checkpoints_done':0,'workers':0,'jobs':0}
    state.fill_status['eml_prewarm']=progress
    stream=batches(model,snapshot,progress)
    try:
        while True:
            job=asyncio.create_task(asyncio.to_thread(next,stream,None))
            try:ready=await asyncio.shield(job)
            except asyncio.CancelledError:
                await asyncio.gather(job,return_exceptions=True)
                raise
            if not still_current(snapshot,state):
                raise RuntimeError('EML_INIT_SNAPSHOT_CHANGED: resume against fresh source')
            if ready is None:break
            if publish is not None:
                for scope in {(t['pair'],t['day']) for t in ready}:
                    live=model._rate_arrays({'np_rates':state.np_rates.get(rates_table(*scope))})
                    cutoff=max(datetime.fromisoformat(t['date']).timestamp() for t in ready if (t['pair'],t['day'])==scope)
                    unit=86400 if scope[1] else 3600
                    stop=int(np.searchsorted(snapshot.rates[scope][0],cutoff-unit,side='right'))
                    if any(not np.array_equal(old[:stop],now[:stop],equal_nan=True) for old,now in zip(snapshot.rates[scope],live)):
                        raise RuntimeError('EML_INIT_RATES_CHANGED: retained checkpoints require fresh source')
                # The filler loads these exact checkpoints, predicts and commits
                # the ready tasks. It never has to fit an unfinished group.
                await publish(ready)
                if not still_current(snapshot,state):
                    raise RuntimeError('EML_INIT_SNAPSHOT_CHANGED: resume against fresh source')
            progress['done']+=len(ready)
            state.fill_status.update(eml_prewarm=progress)
        if progress['done']!=len(tasks):raise RuntimeError('EML_INIT_PREWARM_INCOMPLETE')
        progress['state']='done'
        return True
    except BaseException:
        progress['state']='interrupted'
        raise
    finally:await asyncio.to_thread(stream.close)
