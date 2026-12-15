"""Reporting-only acceleration keeps the established per-row BLAS/sum ABI."""
import unittest
from unittest.mock import patch
import numpy as np
from brain_eml.engine import transform,train
from brain_eml.prefix_fit import prepare,train_prepared,prepare_reverse,_prepared_predictions

class PreparedPredictionTests(unittest.TestCase):
    def test_operational_opt_in_is_accepted_by_exact_previous_init_reader(self):
        from pathlib import Path
        from types import SimpleNamespace
        from brain_eml.init_batch import runtime_settings
        fixture=Path(__file__).with_name('fixtures')/'eml_init_runtime_settings_ceef.py'
        previous={}
        exec(compile(fixture.read_text(),str(fixture),'exec'),previous)
        model=SimpleNamespace(USE_EML_VALUES=True,__file__=str(Path(__file__).resolve().parents[1]/'102/model.py'))
        old=previous['runtime_settings'](model);new=runtime_settings(model)
        self.assertNotIn('values_prepared',old)
        self.assertIs(new.pop('values_prepared'),True)
        self.assertEqual(old,new)

    def test_operational_values_section_rejects_bad_types_and_unknown_options(self):
        import tempfile
        from pathlib import Path
        from types import SimpleNamespace
        from brain_eml.init_batch import runtime_settings
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'eml_init.toml'
            model=SimpleNamespace(USE_EML_VALUES=True,__file__=str(Path(directory)/'model.py'))
            self.assertEqual(runtime_settings(model),{})
            for content in ('[values]\nprepared=1\n','[values]\nprepared="true"\n',
                            '[values]\nworkers=999\n','values=true\n',
                            '[eml]\nvalues_prepared=true\n'):
                path.write_text(content)
                with self.assertRaises(ValueError):runtime_settings(model)
            path.write_text('[eml]\ninit_optimized=true\n[values]\nprepared=false\n')
            self.assertEqual(runtime_settings(model),dict(init_optimized=True,values_prepared=False))

    def test_native_intermediate_overflow_and_memory_guard_match_transform(self):
        from brain_eml.engine import State
        from brain_eml.storage import SparseWeights
        from brain_eml.prepared_prediction import predictions
        prepared=prepare([{'a':1e308}],[1.])
        weights=SparseWeights(np.array([0,1],np.int64),np.array([0],np.int64),
            np.array([1e308]),{'a':0},1024**2)
        state=State(('a',),weights,np.ones(1),{})
        with np.errstate(over='ignore',invalid='ignore'):
            with self.assertRaisesRegex(ArithmeticError,'nonfinite EML output'):
                transform(state,prepared.rows[0])
            with self.assertRaisesRegex(ArithmeticError,'nonfinite EML output'):
                predictions(state,prepared,1)
        from dataclasses import replace
        weights=replace(weights,max_memory_bytes=0)
        state=State(('a',),weights,np.ones(1),{})
        with self.assertRaises(MemoryError):transform(state,{'a':1.})
        with self.assertRaises(MemoryError):predictions(state,prepared,1)

    def test_opt_in_runtime_preserves_version_and_original_other_backends(self):
        from types import SimpleNamespace
        from brain_eml import engine,prepared_runtime
        model=SimpleNamespace(USE_EML_VALUES=True,train=engine.train,MODEL_CACHE_VERSION='frozen-existing-generation')
        with patch.object(prepared_runtime,'runtime_settings',return_value={}):
            self.assertIsNone(prepared_runtime.install(model));self.assertIs(model.train,engine.train)
        with patch.object(prepared_runtime,'runtime_settings',return_value={'values_prepared':True}):
            metadata=prepared_runtime.install(model);same=prepared_runtime.install(model)
        self.assertIs(metadata,same);self.assertEqual(metadata()['checkpoint_version'],'frozen-existing-generation')
        rows=[{'a':1.,'b':-1.},{'b':1.,'c':1.}]*8;y=np.array([1.,-1.]*8)
        for backend in ('sparse_numba','reference'):
            opts=dict(backend=backend,max_active=128,max_memory_mib=64,iterations=2)
            a=engine.train(rows,y,**opts);b=model.train(rows,y,**opts)
            self.assertEqual(a.stats,b.stats);self.assertEqual(a.M.tobytes(),b.M.tobytes())
            if backend=='sparse_numba':self.assertEqual(a.W.values.tobytes(),b.W.values.tobytes())
            else:self.assertEqual(a.W.tobytes(),b.W.tobytes())
        self.assertEqual(model.MODEL_CACHE_VERSION,'frozen-existing-generation')
        self.assertGreaterEqual(metadata()['native_prediction_signatures'],1)

    def test_native_sum_matches_cpython312_over_wide_finite_exponents(self):
        from brain_eml.prepared_prediction import _sum312
        rng=np.random.default_rng(312)
        cases=[np.array(x,np.float64) for x in [[],[1e100,1.,-1e100],[-1e100,-1.,1e100],[1e308,1e308],[-1e308,-1e308],[0.,-0.]]]
        for width in (1,2,7,31,128,512):
            for _ in range(50):
                cases.append(np.ldexp(rng.uniform(-1.,1.,width),rng.integers(-1000,1000,width)))
        for values in cases:
            expected=float(sum(float(v) for v in values if v!=0.))
            actual=float(_sum312(values))
            self.assertEqual(np.float64(expected).tobytes(),np.float64(actual).tobytes())

    def test_native_blas_and_column_order_match_wide_synthetic_states(self):
        from brain_eml.prepared_prediction import predictions
        from brain_eml.engine import State
        from brain_eml.storage import SparseWeights
        rng=np.random.default_rng(102)
        for n in (1,2,7,31,64,127,256):
            keys=tuple('k'+str(i) for i in rng.permutation(n))
            weights=rng.normal(size=(n,n));weights[rng.random((n,n))<.8]=0.
            ptr=[0];idx=[];vals=[]
            for column in range(n):
                selected=np.flatnonzero(weights[:,column]);idx.extend(selected);vals.extend(weights[selected,column]);ptr.append(len(idx))
            w=SparseWeights(np.array(ptr,np.int64),np.array(idx,np.int64),np.array(vals,np.float64),{k:i for i,k in enumerate(keys)},64*1024**2)
            state=State(keys,w,rng.normal(size=n),{})
            rows=[{k:float(rng.normal()) for k in keys if rng.random()<.5} for _ in range(35)]
            prepared=prepare(rows,np.ones(len(rows)))
            expected=np.array([sum(transform(state,row).values()) for row in prepared.rows],np.float64)
            self.assertEqual(expected.tobytes(),predictions(state,prepared,len(rows)).tobytes(),str(n))

    def test_exact_predictions_states_and_statistics_all_policies(self):
        rng=np.random.default_rng(1082)
        rows=[{str(j):float(rng.normal()) for j in range(7) if rng.random()<.65} for _ in range(75)]
        rows[0]={};rows[3]['outside']=0.
        y=rng.normal(size=len(rows))
        for mode in (0,1):
            p=prepare(rows,y,mode)
            for reverse in (False,True):
                prepared=prepare_reverse(p,len(y)) if reverse else p
                for param in (0,1,2):
                    with self.subTest(mode=mode,reverse=reverse,param=param):
                        options=dict(param=param,backend='sparse_numba',max_active=128,max_memory_mib=64,iterations=2)
                        expected=train(rows,y,mode=mode,reverse=reverse,**options)
                        actual=train_prepared(prepared,**options)
                        self.assertEqual(expected.keys,actual.keys);self.assertEqual(expected.stats,actual.stats)
                        for a,b in [(expected.M,actual.M),(expected.W.indptr,actual.W.indptr),(expected.W.indices,actual.W.indices),(expected.W.values,actual.W.values)]:
                            self.assertEqual(a.dtype,b.dtype);self.assertEqual(a.tobytes(),b.tobytes())
                        slow=np.array([sum(transform(actual,row,mode=0).values()) for row in prepared.rows],np.float64)
                        fast=_prepared_predictions(actual,prepared.rows)
                        self.assertEqual(slow.tobytes(),fast.tobytes())
                        from brain_eml.prepared_prediction import predictions
                        native=predictions(actual,prepared,len(prepared.y))
                        self.assertEqual(slow.tobytes(),native.tobytes())

    def test_invalid_inputs_rejected_before_prepared_rows_exist(self):
        for value in (float('nan'),float('inf'),float('-inf')):
            with self.subTest(value=value),self.assertRaises(ValueError):prepare([{'a':value}],[1.])

    def test_large_finite_and_cancellation_keep_original_float_sum(self):
        from brain_eml.engine import State
        from brain_eml.storage import SparseWeights
        w=SparseWeights(np.array([0,1,2,3],np.int64),np.array([0,1,2],np.int64),np.array([1.,1.,1.]),{'a':0,'b':1,'c':2},1024**2)
        state=State(('a','b','c'),w,np.ones(3),{})
        rows=prepare([{'a':1e100,'b':1.,'c':-1e100},{},{'a':-0.},{'outside':1e200}],[1.]*4).rows
        expected=np.array([sum(transform(state,row).values()) for row in rows],np.float64)
        self.assertEqual(expected.tobytes(),_prepared_predictions(state,rows).tobytes())
        with patch.object(w.__class__,'columns',return_value=np.full((3,3),float('inf'))):
            with self.assertRaisesRegex(ArithmeticError,'nonfinite EML output'):_prepared_predictions(state,rows[:1])

if __name__=='__main__':unittest.main()
