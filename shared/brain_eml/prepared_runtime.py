"""Opt-in equivalent /values fit without changing the model checkpoint ABI."""
from functools import wraps
from pathlib import Path
import hashlib
from . import engine
from .init_batch import runtime_settings
from .prefix_fit import prepare,prepare_reverse,train_prepared
from . import prepared_prediction

def install(model):
    if not getattr(model,'USE_EML_VALUES',False):return None
    if not runtime_settings(model).get('values_prepared',False):return None
    original=model.train
    if getattr(original,'_brain_prepared_values',False):return original._brain_runtime_metadata
    if original is not engine.train:
        raise RuntimeError('EML prepared runtime requires the original training contract')
    @wraps(original)
    def train(rows,moves,*,mode=0,reverse=False,param=0,max_active=512,max_memory_mib=512,
              iterations=4,step=.125,target=.95,backend='numba'):
        options=dict(param=param,max_active=max_active,max_memory_mib=max_memory_mib,
                     iterations=iterations,step=step,target=target,backend=backend)
        if backend!='sparse_numba':return original(rows,moves,mode=mode,reverse=reverse,**options)
        # Match the original validation before preparation or any solver work.
        if param not in (0,1,2) or mode not in (0,1) or iterations<1 or iterations>100 or not 0<step<=1 or not 0<=target<=1 or max_active<1:
            raise ValueError('invalid EML settings')
        prepared=prepare(rows,moves,mode)
        if reverse:prepared=prepare_reverse(prepared,len(prepared.y))
        return train_prepared(prepared,**options)
    source_sha=hashlib.sha256(Path(__file__).read_bytes()+Path(prepared_prediction.__file__).read_bytes()).hexdigest()
    def metadata():
        return dict(contract='eml-prepared-values-v1',source_sha256=source_sha,
                    native_prediction_signatures=len(prepared_prediction._predict.nopython_signatures),
                    checkpoint_version=model.MODEL_CACHE_VERSION)
    train._brain_prepared_values=True;train._brain_runtime_metadata=metadata
    model.train=train
    return metadata
