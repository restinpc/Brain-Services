import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
_numba_cache=tempfile.TemporaryDirectory(prefix='brain-eml-checkpoint-numba-')
os.environ['NUMBA_CACHE_DIR']=_numba_cache.name
import numpy as np

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'shared'))
from brain_eml import State, transform
from brain_eml.storage import SparseWeights
from brain_eml.checkpoints import CausalFingerprint, StateCheckpoints


def sample():
    ptr=np.array([0,2,3],np.int64);idx=np.array([0,1,1],np.int64)
    values=np.array([1.,-.125,2.],np.float64);M=np.array([1.,.5],np.float64)
    for array in (ptr,idx,values,M):array.flags.writeable=False
    return State(('a','b'),SparseWeights(ptr,idx,values,{'a':0,'b':1},128*1024**2),M,
                 {'active':2,'rows':7,'precision':.375})


class PrefixTests(unittest.TestCase):
    def test_append_order_and_revision(self):
        rows=[(10.,11.,('x',1)),(20.,21.,('y',2))]
        original=CausalFingerprint(rows).before(15.)
        self.assertEqual(original,CausalFingerprint(rows[::-1]+[(30.,31.,('z',3))]).before(15.))
        self.assertNotEqual(original,CausalFingerprint([(10.,11.,('x',2)),rows[1]]).before(15.))
        self.assertNotEqual(original,CausalFingerprint(rows[1:]).before(15.))
        self.assertNotEqual(original,CausalFingerprint([(10.,16.,('x',1)),rows[1]]).before(15.))

    def test_availability_boundary(self):
        index=CausalFingerprint([(10.,20.,('x',1))])
        self.assertEqual(index.before(19.),CausalFingerprint([]).before(19.))
        self.assertNotEqual(index.before(19.),index.before(20.))


@unittest.skipUnless(os.name=='posix','Production checkpoint locks use POSIX flock')
class CheckpointTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.root=Path(self.tmp.name)
        self.cache=StateCheckpoints(self.root,min_free_bytes=0)
        self.state=sample();self.key=['code-v1',12,'prices-v1','causal-source-v1']

    def tearDown(self):self.tmp.cleanup()

    def test_exact_restore_and_no_duplicate_fit(self):
        count=[]
        first=self.cache.get_or_build(self.key,lambda:(count.append(1) or self.state))
        restored=StateCheckpoints(self.root,min_free_bytes=0).get_or_build(self.key,lambda:self.fail('Unexpected training'))
        self.assertEqual(len(count),1)
        for value in (first,restored):
            self.assertEqual(value.keys,self.state.keys);self.assertEqual(value.stats,self.state.stats)
            for name in ('indptr','indices','values'):
                self.assertEqual(getattr(value.W,name).tobytes(),getattr(self.state.W,name).tobytes())
            self.assertEqual(value.M.tobytes(),self.state.M.tobytes())
            self.assertEqual(list(transform(value,{'a':.3,'b':1.2}).items()),list(transform(self.state,{'a':.3,'b':1.2}).items()))
            self.assertFalse(value.W.values.flags.writeable);self.assertFalse(value.M.flags.writeable)

    def test_new_process_reuses_checkpoint(self):
        self.cache.get_or_build(self.key,lambda:self.state)
        code="import sys,json;sys.path.insert(0,"+repr(str(ROOT/'shared'))+");from brain_eml.checkpoints import StateCheckpoints;c=StateCheckpoints("+repr(str(self.root))+",min_free_bytes=0);s=c.get_or_build("+repr(self.key)+",lambda:(_ for _ in ()).throw(RuntimeError('must not refit')));print(json.dumps(s.stats))"
        result=subprocess.run([sys.executable,'-c',code],capture_output=True,text=True,timeout=30)
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(json.loads(result.stdout),self.state.stats)

    def test_revision_keeps_previous_checkpoint(self):
        self.cache.get_or_build(self.key,lambda:self.state)
        self.cache.get_or_build(self.key+['new-price-or-feature-revision'],lambda:self.state)
        self.assertEqual(len(list(self.root.glob('*.npz'))),2)

    def test_parallel_builders_only_train_once(self):
        counter=self.root/'build-count.txt'
        code="""import sys,time,numpy as np
sys.path.insert(0,SHARED)
from brain_eml import State
from brain_eml.checkpoints import StateCheckpoints
def build():
 with open(COUNTER,'a') as f:f.write('fit\\n')
 time.sleep(.5)
 return State(('a',),np.array([[.25]]),np.array([.5]),{'active':1,'precision':None})
StateCheckpoints(DIRECTORY,min_free_bytes=0).get_or_build(['parallel'],build)
""".replace('SHARED',repr(str(ROOT/'shared'))).replace('COUNTER',repr(str(counter))).replace('DIRECTORY',repr(str(self.root)))
        children=[subprocess.Popen([sys.executable,'-c',code],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) for _ in range(2)]
        for child in children:
            stdout,stderr=child.communicate(timeout=30)
            self.assertEqual(child.returncode,0,stdout+stderr)
        self.assertEqual(counter.read_text().splitlines(),['fit'])

    def test_corruption_fails_without_refit_or_removal(self):
        self.cache.get_or_build(self.key,lambda:self.state)
        path=next(self.root.glob('*.npz'))
        with np.load(path,allow_pickle=False) as archive:data={k:archive[k] for k in archive.files}
        data['M'][0]=3.
        with open(path,'wb') as stream:np.savez_compressed(stream,**data)
        before=path.read_bytes()
        with self.assertRaisesRegex(RuntimeError,'EML_CHECKPOINT_INVALID'):
            self.cache.get_or_build(self.key,lambda:self.fail('Must not refit corrupt checkpoint'))
        self.assertEqual(path.read_bytes(),before)

    def test_storage_and_memory_guards(self):
        with self.assertRaises(OSError):
            StateCheckpoints(self.root,min_free_bytes=10**30).get_or_build(self.key,lambda:self.state)
        with self.assertRaises(MemoryError):
            StateCheckpoints(self.root,max_bytes=32,min_free_bytes=0).get_or_build(self.key,lambda:self.state)
        self.assertFalse(list(self.root.glob('*.npz')))

    def test_dense_and_empty_roundtrip(self):
        for i,state in enumerate([State(('x',),np.array([[.25]]),np.array([.5]),{'active':1,'precision':None}),State((),np.zeros((0,0)),np.zeros(0),{'active':0,'precision':None})]):
            restored=self.cache.get_or_build([i],lambda:state)
            self.assertEqual(restored.W.tobytes(),state.W.tobytes())
            self.assertEqual(restored.M.tobytes(),state.M.tobytes())

    def test_unsafe_directory_rejected(self):
        unsafe=self.root/'unsafe';unsafe.mkdir(mode=0o755)
        unsafe.chmod(0o755)  # The test must also exercise unsafe mode under umask 077.
        with self.assertRaisesRegex(RuntimeError,'Unsafe EML checkpoint directory'):
            StateCheckpoints(unsafe,min_free_bytes=0).get_or_build(self.key,lambda:self.state)

    def test_model_reuses_causal_state_and_invalidates_real_revisions(self):
        import importlib.util
        from datetime import datetime,timedelta
        from unittest.mock import patch
        sys.path.insert(0,str(ROOT/'102'))
        spec=importlib.util.spec_from_file_location('brain102_checkpoint_test',ROOT/'102/model.py')
        model=importlib.util.module_from_spec(spec);spec.loader.exec_module(model)
        model.SETTINGS['state_cache_min_free_mib']=0
        date=datetime(2025,1,1)
        data=[dict(event_id=1,currency_code='USD',importance='high',actual_value=1.,forecast_value=.5,previous_value=.3,event_time=date+timedelta(hours=i)) for i in range(2)]
        ts=np.array([int((date+timedelta(hours=i)).timestamp()) for i in range(3)],np.int64)
        op=np.array([1.,1.1,1.2]);cl=np.array([1.01,1.09,1.21]);anchor=int(ts[-1])+3600
        with patch.dict(os.environ,{'BRAIN_EML_STATE_DIR':str(self.root)}),patch.object(model,'train',return_value=self.state) as train:
            features=model._get_index(data)
            first=model._state_at(anchor,3600,ts,op,cl,features,0,0,0)
            same=model._get_index(list(data))
            self.assertIs(first,model._state_at(anchor,3600,ts,op,cl,same,0,0,0))
            future=dict(data[-1],event_time=date+timedelta(days=2))
            appended=model._get_index(data+[future])
            self.assertIs(first,model._state_at(anchor,3600,np.append(ts,ts[-1]+3600),np.append(op,1.3),np.append(cl,1.31),appended,0,0,0))
            self.assertEqual(train.call_count,1)
            model._STATES.clear()
            restored=model._state_at(anchor,3600,ts,op,cl,appended,0,0,0)
            self.assertEqual(train.call_count,1)
            self.assertEqual(restored.M.tobytes(),first.M.tobytes())
            revised=model._get_index([dict(data[0],actual_value=.1),data[1]])
            model._state_at(anchor,3600,ts,op,cl,revised,0,0,0)
            self.assertEqual(train.call_count,2)
            changed=cl.copy();changed[0]+=.01
            model._state_at(anchor,3600,ts,op,changed,revised,0,0,0)
            self.assertEqual(train.call_count,3)
            self.assertEqual(len(list(self.root.glob('*.npz'))),3)


if __name__=='__main__':unittest.main()
