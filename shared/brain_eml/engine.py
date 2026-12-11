"""Full K/L/M topology for selected factors. Sparse candidate universe; f64.
Coordinate search is experimental, deterministic, not an asserted copy of legacy ML.
Storage is selectable; the solver and all K/L/M connections remain the same.
"""
from dataclasses import dataclass
import numpy as np
from numba import njit
from .storage import (matrix_get, matrix_set, row_indices, growth_peak,
                      grow_matrices, sparse_zeros, freeze_columns, diagonal,
                      SparseWeights)

EPS = 1e-12

@njit(cache=True, nogil=True, fastmath=False)
def reward(s, y):
    return y if s > 1e-12 else (-y if s < -1e-12 else 0.)

@njit(cache=True, nogil=True, fastmath=False)
def _kernel(rptr, rid, rval, cptr, cid, cval, y, d, maxcap, memory_budget, param, iterations, step, target, reference):
    t = len(y)
    cap=min(maxcap,16)
    W = np.zeros((cap, cap), np.float64)
    M = np.zeros(cap, np.float64)
    Z = np.zeros((cap, t), np.float64)
    ids = np.full(cap, -1, np.int64)
    return _kernel_impl(rptr,rid,rval,cptr,cid,cval,y,d,maxcap,memory_budget,param,iterations,step,target,reference,W,M,Z,ids,cap)

@njit(cache=True, nogil=True, fastmath=False)
def _sparse_kernel(rptr, rid, rval, cptr, cid, cval, y, d, maxcap, memory_budget, param, iterations, step, target):
    cap=min(maxcap,16)
    W=sparse_zeros(cap); Z=sparse_zeros(cap)
    M=np.zeros(cap,np.float64); ids=np.full(cap,-1,np.int64)
    return _kernel_impl(rptr,rid,rval,cptr,cid,cval,y,d,maxcap,memory_budget,param,iterations,step,target,False,W,M,Z,ids,cap)

@njit(cache=True, nogil=True, fastmath=False)
def _kernel_impl(rptr, rid, rval, cptr, cid, cval, y, d, maxcap, memory_budget, param, iterations, step, target, reference, W, M, Z, ids, cap):
    t = len(y)
    S = np.zeros(t, np.float64)
    slots = np.full(d, -1, np.int64)
    entries = 0
    n = 0
    accepted = 0
    attempts = 0
    g = 0.
    den = 0.
    growth = 0
    # Per-candle order is already chronological or reversed by the caller.
    for r in range(t):
        # Seed at most two factors from the first nonempty row, never from future rows.
        if n == 0 and rptr[r] < rptr[r+1]:
            for k in range(rptr[r], min(rptr[r+1], rptr[r]+2)):
                if n == cap:
                    return W, M, ids, n, attempts, accepted, growth, 1
                j = rid[k]; ids[n] = j; slots[j] = n
                entries,limit=matrix_set(W,n,n,1.,entries,memory_budget,cap,t)
                if limit:return W,M,ids,n,attempts,accepted,growth,limit
                M[n] = 1.
                for q in range(cptr[j],cptr[j+1]):
                    rr = cid[q]
                    entries,limit=matrix_set(Z,n,rr,cval[q],entries,memory_budget,cap,t)
                    if limit:return W,M,ids,n,attempts,accepted,growth,limit
                    S[rr] += cval[q]
                n += 1
            # Previous rows all had no input; their reward remains zero.
        den += abs(y[r]); g += reward(S[r],y[r])
        if n == 0 or rptr[r] == rptr[r+1]:
            continue
        tol = EPS * max(den, 1e-12)
        # Coordinates relevant to the current row. A deterministic rotation visits
        # K, off-diagonal L and M; all connections are retained.
        for it in range(iterations):
            if den > 0 and g >= target*den-tol and reward(S[r],y[r]) >= 0:
                break
            changed = False
            for kind in range(3):
                inp = -1
                nr = rptr[r+1] - rptr[r]
                offset = (r*17 + it*13 + kind*7) % nr
                input_value=0.
                for u in range(nr):
                    qi=rptr[r]+(offset+u)%nr
                    j0=rid[qi]
                    if slots[j0]>=0:
                        inp=slots[j0]; input_value=rval[qi]; break
                if inp < 0: continue
                if kind == 0:
                    i = inp; j = inp
                elif kind == 1:
                    if n < 2: continue
                    j = inp
                    i = (j+1+(r*31+it*11)%(n-1)) % n
                else:
                    # Cycle all output slots, starting at an active input.
                    i = (inp+it+r)%n; j = i
                is_m = kind == 2
                old = M[i] if is_m else matrix_get(W,i,j)
                positive = (param < 2 if is_m else (i == j and param == 0))
                best = g; best_delta = 0.
                # The objective is discontinuous in sign(S). Small steps alone
                # cannot escape a plateau. Also try a jump over the current
                # candle's zero crossing, using only its already known label.
                coef=matrix_get(Z,i,r) if is_m else input_value*M[i]
                for c in range(4):
                    if c==0: delta=step
                    elif c==1: delta=-step
                    elif c==2:
                        if positive or abs(old)<=step: continue
                        delta=-2*old
                    else:
                        if coef==0. or y[r]==0.: continue
                        margin=max(1e-8,step*abs(coef))
                        desired=margin if y[r]>0 else -margin
                        delta=(desired-S[r])/coef
                    if not np.isfinite(delta) or not np.isfinite(old+delta) or delta==0.: continue
                    if positive and old+delta<=0: continue
                    attempts += 1
                    gg = g
                    if reference:
                        # Independent full evaluation of proposed weights on the prefix.
                        gg = 0.
                        for rr in range(r+1):
                            pred = 0.
                            for ii in range(n):
                                zz = 0.
                                for q in range(rptr[rr],rptr[rr+1]):
                                    jj = slots[rid[q]]
                                    if jj >= 0:
                                        ww = matrix_get(W,ii,jj)
                                        if not is_m and ii==i and jj==j: ww += delta
                                        zz += ww*rval[q]
                                mm = M[ii] + (delta if is_m and ii==i else 0.)
                                pred += zz*mm
                            gg += reward(pred,y[rr])
                    elif is_m:
                        for rr in row_indices(Z,i,r+1):
                            gg += reward(S[rr]+matrix_get(Z,i,rr)*delta,y[rr])-reward(S[rr],y[rr])
                    else:
                        fid = ids[j]
                        for q in range(cptr[fid],cptr[fid+1]):
                            rr = cid[q]
                            if rr > r: break
                            gg += reward(S[rr]+cval[q]*delta*M[i],y[rr])-reward(S[rr],y[rr])
                    if gg > best+tol:
                        best=gg; best_delta=delta
                if best_delta != 0.:
                    accepted += 1; changed = True; g = best
                    if is_m:
                        M[i] += best_delta
                        for rr in row_indices(Z,i,t): S[rr] += matrix_get(Z,i,rr)*best_delta
                    else:
                        entries,limit=matrix_set(W,i,j,matrix_get(W,i,j)+best_delta,entries,memory_budget,cap,t)
                        if limit:return W,M,ids,n,attempts,accepted,growth,limit
                        fid = ids[j]
                        for q in range(cptr[fid],cptr[fid+1]):
                            rr = cid[q]; dz=cval[q]*best_delta
                            entries,limit=matrix_set(Z,i,rr,matrix_get(Z,i,rr)+dz,entries,memory_budget,cap,t)
                            if limit:return W,M,ids,n,attempts,accepted,growth,limit
                            S[rr]+=dz*M[i]
            # Even if this coordinate triple did not improve, other triples
            # within the explicit iteration budget may still improve.
        # Neurogenesis: search *all* currently active, unselected codes. A new
        # factor adds two logical nodes, K/M and the row+column of L, initially 0.
        # Accept the best non-degrading candidate, not an arbitrary next column.
        if reward(S[r],y[r]) <= 0. and y[r]!=0.:
            best_f = -1; best_k = 1.; best_g = g; best_cross=0.; best_out=-1
            # With param=0 a new factor can still inhibit via an L connection
            # to an existing output; K and M stay strictly positive.
            outslot=0
            for i0 in range(1,n):
                if abs(M[i0])>abs(M[outslot]): outslot=i0
            for k in range(rptr[r],rptr[r+1]):
                fid = rid[k]
                if slots[fid] >= 0: continue
                for sign_idx in range(2):
                    kk=1. if sign_idx==0 else -1.
                    cross=0.; out=-1; effective=kk
                    if sign_idx==1 and param==0:
                        if n==0 or M[outslot]==0.: continue
                        kk=1.;out=outslot;cross=-2./M[out]
                        if not np.isfinite(cross): continue
                        effective=kk+cross*M[out]
                    gg = g
                    if reference:
                        gg=0.
                        for rr in range(r+1):
                            pred=0.
                            newval=0.
                            for ii in range(n):
                                zz=0.
                                for q in range(rptr[rr],rptr[rr+1]):
                                    jj=slots[rid[q]]
                                    if jj>=0: zz+=matrix_get(W,ii,jj)*rval[q]
                                pred+=zz*M[ii]
                            for q in range(rptr[rr],rptr[rr+1]):
                                if rid[q]==fid: newval=rval[q]*effective; break
                            gg+=reward(pred+newval,y[rr])
                    else:
                        for q in range(cptr[fid],cptr[fid+1]):
                            rr = cid[q]
                            if rr > r: break
                            gg += reward(S[rr]+effective*cval[q],y[rr])-reward(S[rr],y[rr])
                    if gg > best_g+tol or (best_f<0 and gg>=g-tol):
                        best_f=fid; best_k=kk; best_g=gg; best_cross=cross; best_out=out
            if best_f>=0:
                if n == cap:
                    if cap>=maxcap:
                        return W,M,ids,n,attempts,accepted,growth,1
                    newcap=min(maxcap,2*cap)
                    peak=growth_peak(W,cap,newcap,t,entries)
                    if peak>memory_budget:
                        return W,M,ids,n,attempts,accepted,growth,2
                    W,M,Z,ids=grow_matrices(W,M,Z,ids,n,newcap,t)
                    cap=newcap
                ids[n]=best_f; slots[best_f]=n
                entries,limit=matrix_set(W,n,n,best_k,entries,memory_budget,cap,t)
                if limit:return W,M,ids,n,attempts,accepted,growth,limit
                M[n]=1.
                if best_out>=0:
                    entries,limit=matrix_set(W,best_out,n,best_cross,entries,memory_budget,cap,t)
                    if limit:return W,M,ids,n,attempts,accepted,growth,limit
                for q in range(cptr[best_f],cptr[best_f+1]):
                    rr=cid[q]
                    entries,limit=matrix_set(Z,n,rr,best_k*cval[q],entries,memory_budget,cap,t)
                    if limit:return W,M,ids,n,attempts,accepted,growth,limit
                    S[rr]+=matrix_get(Z,n,rr)
                    if best_out>=0:
                        dz=best_cross*cval[q]
                        entries,limit=matrix_set(Z,best_out,rr,matrix_get(Z,best_out,rr)+dz,entries,memory_budget,cap,t)
                        if limit:return W,M,ids,n,attempts,accepted,growth,limit
                        S[rr]+=dz*M[best_out]
                n+=1; growth+=1; g=best_g
        # Re-evaluate the exact running reward after every row to limit drift.
        # For long prefixes this loop is O(T^2), but only on nonempty rows.
        if reference or r%64==0:
            g=0.
            for rr in range(r+1): g+=reward(S[rr],y[rr])
    return W,M,ids,n,attempts,accepted,growth,0

@dataclass(frozen=True)
class State:
    keys: tuple
    W: np.ndarray
    M: np.ndarray
    stats: dict

def normalize(values, mode):
    if mode not in (0,1): raise ValueError('EML type must be 0 (raw) or 1 (sign)')
    out={}
    for k,v in values.items():
        v=float(v)
        if not isinstance(k,str) or not k or not np.isfinite(v): raise ValueError('invalid feature')
        if v: out[k]=v if mode==0 else float(np.sign(v))
    return out

def precision(pred, y):
    pred=np.asarray(pred,np.float64); y=np.asarray(y,np.float64)
    den=float(np.abs(y).sum())
    return float(np.sum(np.where(pred>EPS,y,np.where(pred<-EPS,-y,0.)))/den) if den else None

def train(rows, moves, *, mode=0, reverse=False, param=0, max_active=512, max_memory_mib=512, iterations=4, step=.125, target=.95, backend='numba'):
    if param not in (0,1,2) or mode not in (0,1) or iterations<1 or iterations>100 or not 0<step<=1 or not 0<=target<=1 or max_active<1: raise ValueError('invalid EML settings')
    y=np.asarray(moves,np.float64)
    if y.shape!=(len(rows),) or not np.isfinite(y).all(): raise ValueError('invalid target history')
    if reverse: rows=rows[::-1]; y=y[::-1].copy()
    clean=[normalize(r,mode) for r in rows]
    keys=sorted({k for row in clean for k in row}); d=len(keys); t=len(y)
    if not d: return State((),np.zeros((0,0)),np.zeros(0),{'rows':t,'universe':0,'active':0,'precision':None,'growth':0})
    cap=min(d,max_active)
    nnz=sum(map(len,clean)); base=8*(3*t+5*d+4*nnz)
    budget=int(max_memory_mib*1024**2-base)
    initial=min(cap,16)
    estimated=(1024*initial+8*t) if backend=='sparse_numba' else 8*(initial*initial+initial*t+initial*3)
    if budget<estimated: raise MemoryError(f'EML resource guard: initial arrays require {base+estimated} bytes; increase max_memory_mib or use explicit research horizon')
    # Sparse row/column indexes; no dense array for the entire candidate universe.
    index={k:i for i,k in enumerate(keys)}; cols=[[] for _ in keys]
    rp=[0]; ri=[]; rv=[]
    for r,row in enumerate(clean):
        for k,v in sorted(row.items()):
            j=index[k]; ri.append(j); rv.append(v); cols[j].append((r,v))
        rp.append(len(ri))
    cp=[0]; ci=[]; cv=[]
    for col in cols:
        for r,v in col: ci.append(r); cv.append(v)
        cp.append(len(ci))
    arr=lambda x:np.asarray(x,dtype=np.int64)
    args=(arr(rp),arr(ri),np.asarray(rv,np.float64),arr(cp),arr(ci),np.asarray(cv,np.float64),np.ascontiguousarray(y),d,cap,budget,param,iterations,float(step),float(target))
    if backend=='numba': res=_kernel(*args,False)
    elif backend=='reference': res=_kernel(*args,True)
    elif backend=='sparse_numba': res=_sparse_kernel(*args)
    else: raise ValueError('backend must be numba, reference or sparse_numba')
    W,M,ids,n,attempts,accepted,growth,limit=res
    if limit==1: raise RuntimeError(f'EML max_active={max_active} exceeded by neurogenesis; no silently pruned result')
    if limit==2: raise MemoryError(f'EML max_memory_mib={max_memory_mib} exceeded during neurogenesis; no silently pruned result')
    active=tuple(keys[i] for i in ids[:n]); M=M[:n].copy()
    if backend=='sparse_numba':
        ptr,index,values=freeze_columns(W,n)
        diag=diagonal(ptr,index,values)
        for arr0 in (ptr,index,values):arr0.flags.writeable=False
        W=SparseWeights(ptr,index,values,{k:i for i,k in enumerate(active)},int(max_memory_mib*1024**2))
        finite=np.isfinite(values).all()
    else:
        W=W[:n,:n].copy();diag=np.diag(W);finite=np.isfinite(W).all()
        W.flags.writeable=False
    if not finite or not np.isfinite(M).all(): raise ArithmeticError('nonfinite weights')
    if (param==0 and np.any(diag<=0)) or (param<2 and np.any(M<=0)): raise ArithmeticError('invalid weight signs')
    M.flags.writeable=False
    state=State(active,W,M,{'rows':t,'universe':d,'active':n,'attempts':int(attempts),'accepted':int(accepted),'growth':int(growth),'precision':None})
    # Independent full formula, no cached incremental result used for reporting.
    pred=np.array([sum(transform(state,row,mode=0).values()) for row in clean])
    state.stats['precision']=precision(pred,y)
    return state

def transform(state, values, *, mode=0):
    x=normalize(values,mode)
    if not state.keys or not x: return {}
    if isinstance(state.W,SparseWeights):
        pos=sorted(state.W.positions[k] for k in x if k in state.W.positions)
    else:
        pos=[i for i,k in enumerate(state.keys) if k in x]
    if not pos: return {}
    vec=np.asarray([x[state.keys[i]] for i in pos],np.float64)
    # Every active intermediate node is evaluated, even if its own input is zero.
    columns=state.W.columns(pos) if isinstance(state.W,SparseWeights) else state.W[:,pos]
    v=(columns @ vec)*state.M
    if not np.isfinite(v).all(): raise ArithmeticError('nonfinite EML output')
    if isinstance(state.W,SparseWeights):
        return {state.keys[int(i)]:float(v[i]) for i in np.flatnonzero(v)}
    return {k:float(a) for k,a in zip(state.keys,v) if a!=0.0}
