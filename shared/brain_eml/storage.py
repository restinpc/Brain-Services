"""Storage policies for the single EML solver; implicit entries are exact f64 zero.

No factor, edge or history pruning. Sparse containers are private to one training
call; frozen CSC arrays are read-only and share the existing NumPy output formula.
"""
from dataclasses import dataclass
import numpy as np
from numba import njit, types
from numba.extending import overload
from numba.typed import Dict, List

ROW_TYPE = types.DictType(types.int64, types.float64)
# Includes hash-table slack and transient resizing, not just payload bytes.
ENTRY_BYTES = 256
ROW_BYTES = 1024


@njit(cache=True, nogil=True, fastmath=False)
def sparse_zeros(rows):
    result = List.empty_list(ROW_TYPE)
    for _ in range(rows):
        result.append(Dict.empty(types.int64, types.float64))
    return result


def matrix_get(matrix, i, j):
    raise NotImplementedError


@overload(matrix_get, inline='always')
def _matrix_get(matrix, i, j):
    if isinstance(matrix, types.Array):
        def impl(matrix, i, j):
            return matrix[i, j]
    else:
        def impl(matrix, i, j):
            return matrix[i].get(j, 0.)
    return impl


def matrix_set(matrix, i, j, value, entries, budget, cap, t):
    raise NotImplementedError


@overload(matrix_set)
def _matrix_set(matrix, i, j, value, entries, budget, cap, t):
    if isinstance(matrix, types.Array):
        def impl(matrix, i, j, value, entries, budget, cap, t):
            matrix[i, j] = value
            return entries, 0
    else:
        def impl(matrix, i, j, value, entries, budget, cap, t):
            row = matrix[i]
            added = 0 if j in row else 1
            if ENTRY_BYTES * (entries + added) + ROW_BYTES * cap + 8*t > budget:
                return entries, 2
            row[j] = value
            return entries + added, 0
    return impl


def row_indices(matrix, i, stop):
    raise NotImplementedError


@overload(row_indices)
def _row_indices(matrix, i, stop):
    if isinstance(matrix, types.Array):
        def impl(matrix, i, stop):
            return range(stop)
    else:
        def impl(matrix, i, stop):
            row = matrix[i]
            indices = np.empty(len(row), np.int64)
            n = 0
            for j in row:
                if j < stop and row[j] != 0.:
                    indices[n] = j
                    n += 1
            result = indices[:n]
            result.sort()
            return result
    return impl


def growth_peak(matrix, cap, newcap, t, entries):
    raise NotImplementedError


@overload(growth_peak, inline='always')
def _growth_peak(matrix, cap, newcap, t, entries):
    if isinstance(matrix, types.Array):
        def impl(matrix, cap, newcap, t, entries):
            return 8*(cap*cap+newcap*newcap+(cap+newcap)*t+2*(cap+newcap))
    else:
        def impl(matrix, cap, newcap, t, entries):
            return ENTRY_BYTES*entries + ROW_BYTES*newcap + 8*t
    return impl


def grow_matrices(W, M, Z, ids, n, newcap, t):
    raise NotImplementedError


@overload(grow_matrices)
def _grow_matrices(W, M, Z, ids, n, newcap, t):
    if isinstance(W, types.Array):
        def impl(W, M, Z, ids, n, newcap, t):
            nw=np.zeros((newcap,newcap),np.float64)
            nm=np.zeros(newcap,np.float64)
            nz=np.zeros((newcap,t),np.float64)
            ni=np.full(newcap,-1,np.int64)
            nw[:n,:n]=W[:n,:n]; nm[:n]=M[:n]; nz[:n,:]=Z[:n,:]; ni[:n]=ids[:n]
            return nw,nm,nz,ni
    else:
        def impl(W, M, Z, ids, n, newcap, t):
            for _ in range(len(W), newcap):
                W.append(Dict.empty(types.int64, types.float64))
                Z.append(Dict.empty(types.int64, types.float64))
            nm=np.zeros(newcap,np.float64)
            ni=np.full(newcap,-1,np.int64)
            nm[:n]=M[:n]; ni[:n]=ids[:n]
            return W,nm,Z,ni
    return impl


@njit(cache=True, nogil=True, fastmath=False)
def freeze_columns(rows, n):
    ptr = np.zeros(n+1, np.int64)
    for i in range(n):
        for j in rows[i]:
            ptr[j+1] += 1
    for j in range(n):
        ptr[j+1] += ptr[j]
    indices = np.empty(ptr[-1], np.int64)
    values = np.empty(ptr[-1], np.float64)
    next_slot = ptr[:-1].copy()
    for i in range(n):
        for j in rows[i]:
            p = next_slot[j]
            indices[p] = i
            values[p] = rows[i][j]
            next_slot[j] += 1
    return ptr, indices, values


@njit(cache=True, nogil=True, fastmath=False)
def dense_columns(ptr, indices, values, pos, n):
    # W[:,pos] is F-contiguous in the established NumPy implementation.
    result = np.zeros((len(pos), n), np.float64)
    for p in range(len(pos)):
        j = pos[p]
        for q in range(ptr[j], ptr[j+1]):
            result[p, indices[q]] = values[q]
    return result.T


@njit(cache=True, nogil=True, fastmath=False)
def diagonal(ptr, indices, values):
    result = np.zeros(len(ptr)-1, np.float64)
    for j in range(len(result)):
        for p in range(ptr[j], ptr[j+1]):
            if indices[p] == j:
                result[j] = values[p]
                break
    return result


@dataclass(frozen=True)
class SparseWeights:
    indptr: np.ndarray
    indices: np.ndarray
    values: np.ndarray
    positions: dict
    max_memory_bytes: int

    @property
    def nbytes(self):
        return self.indptr.nbytes + self.indices.nbytes + self.values.nbytes

    @property
    def shape(self):
        n = len(self.indptr)-1
        return (n,n)

    def columns(self, pos):
        # Preserve the exact existing BLAS expression and column order.
        needed = 8*self.shape[0]*len(pos) + self.nbytes
        if needed > self.max_memory_bytes:
            raise MemoryError('EML output columns exceed configured memory budget')
        return dense_columns(self.indptr,self.indices,self.values,np.asarray(pos,np.int64),self.shape[0])

    def to_dense(self, max_elements=1_000_000):
        if self.shape[0]**2 > max_elements:
            raise MemoryError('Explicit dense inspection exceeds its element limit')
        return self.columns(range(self.shape[0]))
