"""Frozen rc2 oracle, dense policy and sparse policy must have identical results."""
import importlib.util
import os
import pathlib
import sys
import tempfile
import unittest

_cache = tempfile.TemporaryDirectory(prefix='brain-eml-parity-numba-')
os.environ['NUMBA_CACHE_DIR'] = _cache.name
for _key in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS','NUMBA_NUM_THREADS'):
    os.environ[_key] = '1'
ROOT=pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'shared'))
import numpy as np
from brain_eml import train, transform
from brain_eml.storage import SparseWeights

spec=importlib.util.spec_from_file_location('brain_eml_frozen_dense_rc2',ROOT/'tests/fixtures/eml_dense_rc2.py')
oracle=importlib.util.module_from_spec(spec)
sys.modules[spec.name]=oracle
spec.loader.exec_module(oracle)


class SparseParity(unittest.TestCase):
    def compare(self,rows,y,**kwargs):
        cfg=dict(max_active=512,max_memory_mib=256,iterations=4,step=.125,target=.95,**kwargs)
        baseline=oracle.train(rows,y,backend='numba',**cfg)
        for backend in ('numba','sparse_numba'):
            state=train(rows,y,backend=backend,**cfg)
            self.assertEqual(state.keys,baseline.keys)
            self.assertEqual(state.stats,baseline.stats)
            w=state.W.to_dense() if isinstance(state.W,SparseWeights) else state.W
            self.assertEqual(w.tobytes(order='C'),baseline.W.tobytes(order='C'))
            self.assertEqual(state.M.tobytes(),baseline.M.tobytes())
            for row in rows+[{}, {'not-selected':1.}]:
                self.assertEqual(list(transform(state,row).items()),list(oracle.transform(baseline,row).items()))
            if isinstance(state.W,SparseWeights):
                self.assertFalse(state.W.values.flags.writeable)
                self.assertFalse(state.M.flags.writeable)
        return state

    def test_all_modes_directions_and_parameter_constraints(self):
        rng=np.random.default_rng(20261202)
        rows=[]
        for i in range(90):
            js=rng.choice(28,size=int(rng.integers(0,8)),replace=False)
            rows.append({f'f{j:03}':float(rng.choice([-2.,-.5,1.,3.])) for j in js})
        y=rng.choice([-.3,-.1,0.,.05,.2],size=len(rows))
        for mode in (0,1):
            for reverse in (False,True):
                for param in (0,1,2):
                    with self.subTest(mode=mode,reverse=reverse,param=param):
                        self.compare(rows,y,mode=mode,reverse=reverse,param=param)

    def test_growth_and_zero_plateaus(self):
        rows=[{f'f{i:03}':1.,'common':1.} for i in range(180)]
        for param in (0,1,2):
            state=self.compare(rows,[-.1 if i%2 else .2 for i in range(len(rows))],param=param)
            self.assertGreater(state.stats['active'],16)

    def test_empty_and_zero_targets(self):
        self.compare([{},{}],[0.,0.])
        self.compare([{'a':0.},{'b':1.}],[0.,0.])

    def test_nonintegral_inputs_preserve_float64_operation_results(self):
        rng=np.random.default_rng(815)
        rows=[{f'f{j:03}':float(rng.normal()) for j in rng.choice(40,8,replace=False)} for _ in range(160)]
        y=rng.normal(size=len(rows))*.003
        for mode in (0,1):
            for reverse in (False,True):
                for param in (0,1,2):
                    with self.subTest(mode=mode,reverse=reverse,param=param):
                        self.compare(rows,y,mode=mode,reverse=reverse,param=param)

    def test_large_selected_universe_is_not_pruned(self):
        rows=[{f'f{i:05}':1.} for i in range(4200)]
        state=train(rows,-np.ones(len(rows)),backend='sparse_numba',max_active=8192,max_memory_mib=64)
        self.assertEqual(len(state.keys),4200)
        # The original positive K/M seed cannot fit the first negative sample.
        self.assertEqual(state.stats['precision'],(len(rows)-2)/len(rows))
        self.assertLess(state.W.nbytes,1_000_000)
        self.assertEqual(sum(transform(state,rows[-1]).values()),-1.)

    def test_guards_fail_without_partial_result(self):
        rows=[{f'k{i}':1.} for i in range(40)]
        with self.assertRaises(MemoryError):
            train(rows,np.ones(40),backend='sparse_numba',max_memory_mib=0)
        with self.assertRaisesRegex(RuntimeError,'max_active=1'):
            train([{'a':1.,'b':1.}],[-1.],backend='sparse_numba',max_active=1)

    def test_output_budget_is_not_bypassed(self):
        ptr=np.array([0,1,2],np.int64);index=np.array([0,1],np.int64);v=np.ones(2)
        w=SparseWeights(ptr,index,v,{'a':0,'b':1},1)
        with self.assertRaises(MemoryError):w.columns([0,1])


if __name__=='__main__':unittest.main()
