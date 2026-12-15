"""Experimental reporting-only native traversal; no solver or checkpoint changes.

CPython 3.12 float sum follows its existing Neumaier path, not np.sum or fsum.
Reference: CPython v3.12.12/Python/bltinmodule.c, builtin_sum_impl.
Never enable another interpreter's summation contract by assuming equivalence.
"""
import sys
import platform
import numpy as np
from numba import njit
from .storage import dense_columns

@njit(cache=True,nogil=True,fastmath=False)
def _sum312(values):
    total=0.;correction=0.;first=True
    for value in values:
        # The established transform dict contains only nonzero outputs.
        if value==0.:continue
        if first:
            total=value;first=False;continue
        updated=total+value
        if abs(total)>=abs(value):correction+=(total-updated)+value
        else:correction+=(value-updated)+total
        total=updated
    if correction!=0. and np.isfinite(correction):total+=correction
    return total

@njit(cache=True,nogil=True,fastmath=False)
def _predict(rp,ri,rv,active_positions,ptr,indices,weights,multipliers,max_memory):
    n=len(multipliers);out=np.empty(len(rp)-1,np.float64)
    weights_bytes=ptr.nbytes+indices.nbytes+weights.nbytes
    for row in range(len(out)):
        count=0
        for offset in range(rp[row],rp[row+1]):
            if active_positions[ri[offset]]>=0:count+=1
        if count==0:
            out[row]=0.;continue
        pos=np.empty(count,np.int64);vec=np.empty(count,np.float64);at=0
        for offset in range(rp[row],rp[row+1]):
            position=active_positions[ri[offset]]
            if position>=0:
                pos[at]=position;vec[at]=rv[offset];at+=1
        order=np.argsort(pos);pos=pos[order];vec=vec[order]
        if 8*n*count+weights_bytes>max_memory:
            raise MemoryError('EML output columns exceed configured memory budget')
        columns=dense_columns(ptr,indices,weights,pos,n)
        values=(columns @ vec)*multipliers
        if not np.isfinite(values).all():raise ArithmeticError('nonfinite EML output')
        out[row]=_sum312(values)
    return out

def predictions(state,prepared,stop):
    if sys.version_info[:2]!=(3,12) or platform.python_implementation()!='CPython':
        raise RuntimeError('Native reporting requires the verified CPython 3.12 sum contract')
    positions=np.array([state.W.positions.get(k,-1) for k in prepared.keys],np.int64)
    rp,ri,rv=prepared.arrays[:3]
    return _predict(rp[:stop+1],ri,rv,positions,state.W.indptr,state.W.indices,
                    state.W.values,state.M,state.W.max_memory_bytes)
