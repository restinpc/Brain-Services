"""Generated from Brain-Services 0c686c2; only prefix capture added."""
import numpy as np
from numba import njit
from .engine import reward, EPS
from .storage import matrix_get, matrix_set, row_indices, growth_peak, grow_matrices, freeze_columns

@njit(cache=True, nogil=True, fastmath=False)
def _prefix_impl(rptr, rid, rval, cptr, cid, cval, y, d, maxcap, memory_budget, param, iterations, step, target, reference, W, M, Z, ids, cap, stops, captures, snapshot_budget):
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
    capture_i=0
    used=0
    for r in range(t+1):
        if capture_i<len(stops) and r==stops[capture_i]:
            ptr,idx,val=freeze_columns(W,n)
            used += ptr.nbytes+idx.nbytes+val.nbytes+16*n+256
            if used>snapshot_budget:
                return W,M,ids,n,attempts,accepted,growth,3
            captures.append((r,ptr,idx,val,M[:n].copy(),ids[:n].copy(),attempts,accepted,growth))
            capture_i+=1
        if r==t:break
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

@njit(cache=True, nogil=True, fastmath=False)
def _prefix_stream(rptr, rid, rval, cptr, cid, cval, y, d, maxcap, memory_budget, param, iterations, step, target, reference, W, M, Z, ids, cap, stops, snapshot_budget):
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
    capture_i=0
    for r in range(t+1):
        if capture_i<len(stops) and r==stops[capture_i]:
            ptr,idx,val=freeze_columns(W,n)
            if ptr.nbytes+idx.nbytes+val.nbytes+16*n+256>snapshot_budget:
                raise RuntimeError("EML_PREFIX_RESOURCE_LIMIT")
            yield (r,ptr,idx,val,M[:n].copy(),ids[:n].copy(),attempts,accepted,growth)
            capture_i+=1
        if r==t:break
        # Seed at most two factors from the first nonempty row, never from future rows.
        if n == 0 and rptr[r] < rptr[r+1]:
            for k in range(rptr[r], min(rptr[r+1], rptr[r]+2)):
                if n == cap:
                    raise RuntimeError("EML_PREFIX_RESOURCE_LIMIT")
                j = rid[k]; ids[n] = j; slots[j] = n
                entries,limit=matrix_set(W,n,n,1.,entries,memory_budget,cap,t)
                if limit:raise RuntimeError("EML_PREFIX_RESOURCE_LIMIT")
                M[n] = 1.
                for q in range(cptr[j],cptr[j+1]):
                    rr = cid[q]
                    entries,limit=matrix_set(Z,n,rr,cval[q],entries,memory_budget,cap,t)
                    if limit:raise RuntimeError("EML_PREFIX_RESOURCE_LIMIT")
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
                        if limit:raise RuntimeError("EML_PREFIX_RESOURCE_LIMIT")
                        fid = ids[j]
                        for q in range(cptr[fid],cptr[fid+1]):
                            rr = cid[q]; dz=cval[q]*best_delta
                            entries,limit=matrix_set(Z,i,rr,matrix_get(Z,i,rr)+dz,entries,memory_budget,cap,t)
                            if limit:raise RuntimeError("EML_PREFIX_RESOURCE_LIMIT")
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
                        raise RuntimeError("EML_PREFIX_RESOURCE_LIMIT")
                    newcap=min(maxcap,2*cap)
                    peak=growth_peak(W,cap,newcap,t,entries)
                    if peak>memory_budget:
                        raise RuntimeError("EML_PREFIX_RESOURCE_LIMIT")
                    W,M,Z,ids=grow_matrices(W,M,Z,ids,n,newcap,t)
                    cap=newcap
                ids[n]=best_f; slots[best_f]=n
                entries,limit=matrix_set(W,n,n,best_k,entries,memory_budget,cap,t)
                if limit:raise RuntimeError("EML_PREFIX_RESOURCE_LIMIT")
                M[n]=1.
                if best_out>=0:
                    entries,limit=matrix_set(W,best_out,n,best_cross,entries,memory_budget,cap,t)
                    if limit:raise RuntimeError("EML_PREFIX_RESOURCE_LIMIT")
                for q in range(cptr[best_f],cptr[best_f+1]):
                    rr=cid[q]
                    entries,limit=matrix_set(Z,n,rr,best_k*cval[q],entries,memory_budget,cap,t)
                    if limit:raise RuntimeError("EML_PREFIX_RESOURCE_LIMIT")
                    S[rr]+=matrix_get(Z,n,rr)
                    if best_out>=0:
                        dz=best_cross*cval[q]
                        entries,limit=matrix_set(Z,best_out,rr,matrix_get(Z,best_out,rr)+dz,entries,memory_budget,cap,t)
                        if limit:raise RuntimeError("EML_PREFIX_RESOURCE_LIMIT")
                        S[rr]+=dz*M[best_out]
                n+=1; growth+=1; g=best_g
        # Re-evaluate the exact running reward after every row to limit drift.
        # For long prefixes this loop is O(T^2), but only on nonempty rows.
        if reference or r%64==0:
            g=0.
            for rr in range(r+1): g+=reward(S[rr],y[rr])
    return
