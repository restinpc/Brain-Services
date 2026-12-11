"""Opt-in exact EML checkpoints and causal source identity; no solver changes."""
from bisect import bisect_right
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import tempfile
import zipfile
import numpy as np
from .engine import State
from .storage import SparseWeights


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(',', ':'), allow_nan=False)


class CausalFingerprint:
    """Fingerprint normalized records available no later than a cutoff.

    Full record contents are hashed. Later appends cannot change an earlier
    prefix; historical edits/removals/availability changes invalidate it.
    """
    def __init__(self, records, available=lambda row: row[1]):
        ordered=sorted((float(available(row)), canonical(row)) for row in records)
        self.times=[];self.digests=[hashlib.sha256(b'brain-causal-prefix-v1').digest()]
        for at, record in ordered:
            if not np.isfinite(at):raise ValueError('Nonfinite availability timestamp')
            self.times.append(at)
            self.digests.append(hashlib.sha256(self.digests[-1]+record.encode()).digest())

    def before(self, cutoff):
        return self.digests[bisect_right(self.times,cutoff)].hex()


class StateCheckpoints:
    """Atomic, checked NPZ files; no pickle, automatic pruning or partial states.

    The caller supplies complete code/config/causal-data identity. A corrupt
    checkpoint fails closed and is retained for investigation, never reset.
    """
    def __init__(self, directory, *, max_bytes=128*1024**2, min_free_bytes=8192*1024**2):
        self.root=Path(directory);self.max_bytes=int(max_bytes)
        self.min_free_bytes=int(min_free_bytes)
        if self.max_bytes<=0 or self.min_free_bytes<0:raise ValueError('Invalid checkpoint storage limits')

    @classmethod
    def from_settings(cls, settings):
        template=settings.get('state_cache_directory')
        if not template:return None
        mode=os.getenv('MODE','prod')
        if not mode or any(c not in 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-' for c in mode):
            raise ValueError('Invalid EML cache environment')
        directory=os.getenv('BRAIN_EML_STATE_DIR') or template.format(mode=mode)
        return cls(directory,max_bytes=int(settings.get('state_cache_mib',128))*1024**2,
                   min_free_bytes=int(settings.get('state_cache_min_free_mib',8192))*1024**2)

    def _directory(self):
        self.root.mkdir(mode=0o700,parents=True,exist_ok=True)
        s=self.root.lstat()
        if not stat.S_ISDIR(s.st_mode) or s.st_uid!=os.geteuid() or s.st_mode&0o077:
            raise RuntimeError('Unsafe EML checkpoint directory')

    @staticmethod
    def _identity(key):
        text=canonical(key)
        return text,hashlib.sha256(text.encode()).hexdigest()

    @staticmethod
    def _checksum(meta, arrays):
        h=hashlib.sha256(canonical(meta).encode())
        for name,value in sorted(arrays.items()):
            h.update(canonical([name,value.dtype.str,list(value.shape)]).encode())
            h.update(value.tobytes(order='C'))
        return h.hexdigest()

    def _load(self,path,key_text):
        s=path.lstat()
        if not stat.S_ISREG(s.st_mode) or s.st_uid!=os.geteuid() or s.st_mode&0o077:
            raise RuntimeError('Unsafe EML checkpoint file')
        try:
            with zipfile.ZipFile(path) as archive:
                if sum(z.file_size for z in archive.infolist())>self.max_bytes:
                    raise ValueError('Checkpoint exceeds memory limit')
            with np.load(path,allow_pickle=False) as archive:
                meta=json.loads(str(archive['metadata']))
                arrays={k:archive[k] for k in archive.files if k!='metadata'}
            checksum=meta.pop('checksum')
            if meta.get('format')!=1 or meta.get('key')!=key_text or checksum!=self._checksum(meta,arrays):
                raise ValueError('Checkpoint identity/checksum mismatch')
            encoded_keys=arrays.pop('keys')
            if encoded_keys.ndim!=1 or encoded_keys.dtype.kind!='U':raise ValueError('Invalid checkpoint feature codes')
            keys=tuple(map(str,encoded_keys));M=arrays.pop('M');n=len(keys)
            if len(set(keys))!=n or M.shape!=(n,) or M.dtype!=np.float64 or not np.isfinite(M).all():
                raise ValueError('Invalid checkpoint neurons')
            if meta['kind']=='sparse_csc':
                ptr=arrays['indptr'];idx=arrays['indices'];val=arrays['values']
                if ptr.dtype!=np.int64 or idx.dtype!=np.int64 or val.dtype!=np.float64 or ptr.shape!=(n+1,) or idx.ndim!=1 or val.shape!=idx.shape:
                    raise ValueError('Invalid checkpoint sparse structure')
                if ptr[0]!=0 or ptr[-1]!=len(idx) or np.any(ptr[1:]<ptr[:-1]) or np.any(idx<0) or np.any(idx>=n) or not np.isfinite(val).all():
                    raise ValueError('Invalid checkpoint sparse values')
                W=SparseWeights(ptr,idx,val,{k:i for i,k in enumerate(keys)},int(meta['output_memory_bytes']))
            elif meta['kind']=='dense':
                W=arrays['W']
                if W.shape!=(n,n) or W.dtype!=np.float64 or not np.isfinite(W).all():raise ValueError('Invalid checkpoint dense weights')
            else:raise ValueError('Unknown checkpoint storage')
            if not isinstance(meta['stats'],dict) or meta['stats'].get('active')!=n:raise ValueError('Invalid checkpoint statistics')
            for array in [M,*arrays.values()]:array.flags.writeable=False
            return State(keys,W,M,meta['stats'])
        except Exception as e:
            raise RuntimeError('EML_CHECKPOINT_INVALID: '+path.name+'; original retained') from e

    def _save(self,path,key_text,state):
        if any(not isinstance(k,str) for k in state.keys):raise ValueError('Invalid EML feature codes')
        arrays={'keys':np.asarray(state.keys,dtype=str),'M':state.M}
        meta={'format':1,'key':key_text,'stats':state.stats}
        if isinstance(state.W,SparseWeights):
            arrays.update(indptr=state.W.indptr,indices=state.W.indices,values=state.W.values)
            meta.update(kind='sparse_csc',output_memory_bytes=state.W.max_memory_bytes)
        else:arrays['W']=state.W;meta['kind']='dense'
        total=sum(v.nbytes for v in arrays.values())+len(canonical(meta).encode())+8192
        if total>self.max_bytes:raise MemoryError('EML checkpoint exceeds configured cache budget')
        if shutil.disk_usage(self.root).free<self.min_free_bytes+2*total:
            raise OSError('EML checkpoint free-space reserve would be violated')
        meta['checksum']=self._checksum(meta,arrays)
        fd,name=tempfile.mkstemp(prefix='.pending-',suffix='.npz',dir=self.root)
        try:
            with os.fdopen(fd,'wb') as stream:
                np.savez_compressed(stream,metadata=np.asarray(canonical(meta)),**arrays)
                stream.flush();os.fsync(stream.fileno())
            os.replace(name,path)
            dfd=os.open(self.root,os.O_RDONLY)
            try:os.fsync(dfd)
            finally:os.close(dfd)
        finally:
            if os.path.exists(name):os.unlink(name)

    def get_or_build(self,key,builder):
        import fcntl
        self._directory();key_text,identity=self._identity(key)
        path=self.root/(identity+'.npz');lock=self.root/(identity+'.lock')
        fd=os.open(lock,os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW,0o600)
        with os.fdopen(fd,'rb') as stream:
            s=os.fstat(stream.fileno())
            if not stat.S_ISREG(s.st_mode) or s.st_uid!=os.geteuid() or s.st_mode&0o077:
                raise RuntimeError('Unsafe EML checkpoint lock')
            fcntl.flock(stream,fcntl.LOCK_EX)
            if path.is_symlink():raise RuntimeError('Unsafe EML checkpoint file')
            if path.exists():return self._load(path,key_text)
            state=builder();self._save(path,key_text,state)
            return self._load(path,key_text) # Read back durable bytes before publishing.
