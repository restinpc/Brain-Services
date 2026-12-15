"""Exact multi-anchor fitting on a pinned full-history snapshot; never warm-start reverse."""
from dataclasses import dataclass
from types import MappingProxyType
import numpy as np
from numba import types, njit
from numba.typed import List
from .engine import train, transform, normalize, precision, State
from .storage import sparse_zeros, diagonal, SparseWeights
from .prefix_solver import _prefix_impl

@dataclass(frozen=True)
class Prepared:
    rows: tuple
    y: np.ndarray
    keys: tuple
    arrays: tuple
    universe: np.ndarray

def prepare(rows,moves,mode=0):
    y=np.array(moves,dtype=np.float64,copy=True)
    if y.shape!=(len(rows),) or not np.isfinite(y).all():raise ValueError('invalid target history')
    clean=tuple(MappingProxyType(normalize(r,mode)) for r in rows)
    keys=tuple(sorted({k for row in clean for k in row}))
    index={k:i for i,k in enumerate(keys)}
    cols=[[] for _ in keys]; seen=set(); universe=[0]; rp=[0]; ri=[]; rv=[]
    for r,row in enumerate(clean):
        for k,v in sorted(row.items()):
            j=index[k]; ri.append(j); rv.append(v); cols[j].append((r,v)); seen.add(j)
        rp.append(len(ri)); universe.append(len(seen))
    cp=[0]; ci=[]; cv=[]
    for col in cols:
        for r,v in col:ci.append(r);cv.append(v)
        cp.append(len(ci))
    arrays=tuple(np.array(v,dtype=d) for v,d in [(rp,np.int64),(ri,np.int64),(rv,np.float64),(cp,np.int64),(ci,np.int64),(cv,np.float64)])
    u=np.array(universe,np.int64)
    for a in (*arrays,y,u):a.flags.writeable=False
    return Prepared(clean,y,keys,arrays,u)

def _state(prepared,stop,ptr,idx,val,M,ids,attempts,accepted,growth,param,max_memory_mib):
    d=int(prepared.universe[stop]); n=len(ids)
    if not d:return State((),np.zeros((0,0)),np.zeros(0),{'rows':stop,'universe':0,'active':0,'precision':None,'growth':0})
    keys=tuple(prepared.keys[i] for i in ids)
    diag=diagonal(ptr,idx,val)
    if not np.isfinite(val).all() or not np.isfinite(M).all():raise ArithmeticError('nonfinite weights')
    if (param==0 and np.any(diag<=0)) or (param<2 and np.any(M<=0)):raise ArithmeticError('invalid weight signs')
    for a in (ptr,idx,val,M):a.flags.writeable=False
    w=SparseWeights(ptr,idx,val,{k:i for i,k in enumerate(keys)},int(max_memory_mib*1024**2))
    state=State(keys,w,M,{'rows':stop,'universe':d,'active':n,'attempts':int(attempts),'accepted':int(accepted),'growth':int(growth),'precision':None})
    rows=prepared.rows[:stop]; y=prepared.y[:stop]
    import sys,platform
    if sys.version_info[:2]==(3,12) and platform.python_implementation()=='CPython':
        from .prepared_prediction import predictions
        pred=predictions(state,prepared,stop)
    else:
        pred=_prepared_predictions(state,rows)
    state.stats['precision']=precision(pred,y)
    return state

def _prepared_predictions(state,rows):
    """The established output formula on factory-validated immutable rows.

    prepare() has already performed normalize/finite validation. Keep column
    order, the same NumPy BLAS expression, float conversion and Python sum;
    avoid validating/copying each row and constructing throwaway output dicts.
    This only computes reporting precision, never updates training weights.
    """
    out=np.empty(len(rows),np.float64)
    positions=state.W.positions
    for r,row in enumerate(rows):
        pos=sorted(positions[k] for k in row if k in positions)
        if not pos:
            out[r]=0.;continue
        vec=np.asarray([row[state.keys[i]] for i in pos],np.float64)
        values=(state.W.columns(pos) @ vec)*state.M
        if not np.isfinite(values).all():raise ArithmeticError('nonfinite EML output')
        out[r]=sum(float(values[i]) for i in np.flatnonzero(values))
    return out

def _fallback(prepared,stops,reverse,settings):
    return {i:train(prepared.rows[:i],prepared.y[:i],mode=0,reverse=reverse,**settings) for i in stops}

def fit_prefixes(prepared, stops, *, reverse=False, param=0,max_active=512,max_memory_mib=512,iterations=4,step=.125,target=.95,backend='sparse_numba',snapshot_mib=128,fallback=True):
    """Return exact prefix states; discard speculative captures on resource-limit fallback."""
    if param not in (0,1,2) or not 1<=iterations<=100 or not 0<step<=1 or not 0<=target<=1 or max_active<1:raise ValueError('invalid EML settings')
    stops=sorted(set(stops))
    if not stops:return {}
    if not all(type(i) is int and 0<=i<=len(prepared.y) for i in stops):raise ValueError('invalid prefix boundaries')
    settings=dict(param=param,max_active=max_active,max_memory_mib=max_memory_mib,iterations=iterations,step=step,target=target,backend=backend)
    if reverse or backend!='sparse_numba' or len(stops)==1:return _fallback(prepared,stops,reverse,settings)
    if stops[-1]!=len(prepared.y):prepared=slice_prepared(prepared,stops[-1])
    t=len(prepared.y); d=len(prepared.keys)
    if not d:return _fallback(prepared,stops,False,settings)
    cap=min(d,max_active); initial=min(cap,16); base=8*(3*t+5*d+4*len(prepared.arrays[1])); budget=int(max_memory_mib*1024**2-base)
    if budget<1024*initial+8*t:
        if not fallback:raise PrefixResourceLimit('largest prefix exceeds initial guard')
        return _fallback(prepared,stops,False,settings)
    a=types.int64[::1]; f=types.float64[::1]
    captures=List.empty_list(types.Tuple((types.int64,a,a,f,f,a,types.int64,types.int64,types.int64)))
    W=sparse_zeros(initial); Z=sparse_zeros(initial); M=np.zeros(initial,np.float64); ids=np.full(initial,-1,np.int64)
    result=_prefix_impl(*prepared.arrays,prepared.y,d,cap,budget,param,iterations,float(step),float(target),False,W,M,Z,ids,initial,np.asarray(stops,np.int64),captures,int(snapshot_mib*1024**2))
    if result[-1] or len(captures)!=len(stops):
        del result,captures,W,Z,M,ids
        if not fallback:raise PrefixResourceLimit('prefix capture or solver resource guard')
        return _fallback(prepared,stops,False,settings)
    del result,W,Z,M,ids
    out={}
    for stop,ptr,idx,val,M,ids,attempts,accepted,growth in captures:
        out[stop]=_state(prepared,stop,ptr,idx,val,M,ids,attempts,accepted,growth,param,max_memory_mib)
    return out

def train_prepared(prepared, *, param=0,max_active=512,max_memory_mib=512,iterations=4,step=.125,target=.95,backend='sparse_numba'):
    """One exact fit on a prepared traversal (already in desired row order)."""
    from .engine import _sparse_kernel
    if param not in (0,1,2) or not 1<=iterations<=100 or not 0<step<=1 or not 0<=target<=1 or max_active<1:raise ValueError('invalid EML settings')
    if backend!='sparse_numba':return train(prepared.rows,prepared.y,param=param,max_active=max_active,max_memory_mib=max_memory_mib,iterations=iterations,step=step,target=target,backend=backend)
    t=len(prepared.y);d=len(prepared.keys)
    if not d:return State((),np.zeros((0,0)),np.zeros(0),{'rows':t,'universe':0,'active':0,'precision':None,'growth':0})
    cap=min(d,max_active);base=8*(3*t+5*d+4*len(prepared.arrays[1]));budget=int(max_memory_mib*1024**2-base);estimated=1024*min(cap,16)+8*t
    if budget<estimated:raise MemoryError(f'EML resource guard: initial arrays require {base+estimated} bytes')
    W,M,ids,n,attempts,accepted,growth,limit=_sparse_kernel(*prepared.arrays,prepared.y,d,cap,budget,param,iterations,float(step),float(target))
    if limit==1:raise RuntimeError(f'EML max_active={max_active} exceeded by neurogenesis; no silently pruned result')
    if limit==2:raise MemoryError(f'EML max_memory_mib={max_memory_mib} exceeded during neurogenesis; no silently pruned result')
    from .storage import freeze_columns
    ptr,idx,val=freeze_columns(W,n)
    return _state(prepared,t,ptr,idx,val,M[:n].copy(),ids[:n].copy(),attempts,accepted,growth,param,max_memory_mib)


def prepare_reverse(prepared,stop):
    """One index build per reverse boundary, shared by all param slots."""
    if not 0<=stop<=len(prepared.y):raise ValueError('invalid prefix')
    return slice_prepared(prepared,stop,reverse=True)


class PrefixResourceLimit(MemoryError):
    """Use individual fits, saving each immediately rather than accumulating states."""

@njit(cache=True,nogil=True,fastmath=False)
def _slice_arrays(rp,ri,rv,cp,ci,cv,stop,reverse):
    d=len(cp)-1; nnz=rp[stop]; present=np.zeros(d,np.uint8)
    for i in range(nnz):present[ri[i]]=1
    selected=np.flatnonzero(present); mapping=np.full(d,-1,np.int64)
    for j in range(len(selected)):mapping[selected[j]]=j
    nrp=np.zeros(stop+1,np.int64); nri=np.empty(nnz,np.int64); nrv=np.empty(nnz,np.float64)
    ncp=np.zeros(len(selected)+1,np.int64); nci=np.empty(nnz,np.int64); ncv=np.empty(nnz,np.float64)
    seen=np.zeros(len(selected),np.uint8); universe=np.zeros(stop+1,np.int64); count=0; pos=0
    for r in range(stop):
        rr=stop-1-r if reverse else r
        for q in range(rp[rr],rp[rr+1]):
            j=mapping[ri[q]]; nri[pos]=j;nrv[pos]=rv[q];pos+=1
            if seen[j]==0:seen[j]=1;count+=1
        nrp[r+1]=pos;universe[r+1]=count
    pos=0
    for j in range(len(selected)):
        k=selected[j];lo=cp[k];hi=lo+np.searchsorted(ci[lo:cp[k+1]],stop)
        for q0 in range(lo,hi):
            q=hi-1-(q0-lo) if reverse else q0
            nci[pos]=stop-1-ci[q] if reverse else ci[q];ncv[pos]=cv[q];pos+=1
        ncp[j+1]=pos
    return selected,nrp,nri,nrv,ncp,nci,ncv,universe

def slice_prepared(prepared,stop,reverse=False):
    if not 0<=stop<=len(prepared.y):raise ValueError('invalid prefix')
    if stop==len(prepared.y) and not reverse:return prepared
    selected,*arrays,universe=_slice_arrays(*prepared.arrays,stop,reverse)
    keys=tuple(prepared.keys[i] for i in selected)
    rows=prepared.rows[:stop];y=prepared.y[:stop]
    if reverse:rows=rows[::-1];y=y[::-1].copy()
    for a in (*arrays,y,universe):a.flags.writeable=False
    return Prepared(rows,y,keys,tuple(arrays),universe)

def iter_prefixes(prepared,stops,*,param=0,max_active=512,max_memory_mib=512,iterations=4,step=.125,target=.95,backend='sparse_numba',snapshot_mib=128):
    """Forward-only streaming continuation: one chronological solver pass for
    all anchors, one snapshot retained by the consumer at a time. On a resource
    limit, keep already verified states and full-fit only the remaining anchors.
    """
    from .prefix_solver import _prefix_stream
    if param not in (0,1,2) or not 1<=iterations<=100 or not 0<step<=1 or not 0<=target<=1 or max_active<1:raise ValueError('invalid EML settings')
    stops=sorted(set(stops))
    if not stops:return
    if not all(type(i) is int and 0<=i<=len(prepared.y) for i in stops):raise ValueError('invalid prefix boundaries')
    opts=dict(param=param,max_active=max_active,max_memory_mib=max_memory_mib,iterations=iterations,step=step,target=target,backend=backend)
    prep=slice_prepared(prepared,stops[-1]);t=len(prep.y);d=len(prep.keys);cap=min(d,max_active);initial=min(cap,16);base=8*(3*t+5*d+4*len(prep.arrays[1]));budget=int(max_memory_mib*1024**2-base)
    finished=set()
    if backend=='sparse_numba' and d and len(stops)>1 and budget>=1024*initial+8*t:
        native=_prefix_stream(*prep.arrays,prep.y,d,cap,budget,param,iterations,float(step),float(target),False,sparse_zeros(initial),np.zeros(initial,np.float64),sparse_zeros(initial),np.full(initial,-1,np.int64),initial,np.asarray(stops,np.int64),int(snapshot_mib*1024**2))
        try:
            for stop,ptr,idx,val,M,ids,attempts,accepted,growth in native:
                state=_state(prep,stop,ptr,idx,val,M,ids,attempts,accepted,growth,param,max_memory_mib)
                finished.add(stop)
                yield stop,state
                del state
        except RuntimeError as e:
            if str(e)!='EML_PREFIX_RESOURCE_LIMIT':raise
        finally:del native
    for stop in stops:
        if stop not in finished:yield stop,train_prepared(slice_prepared(prep,stop),**opts)
