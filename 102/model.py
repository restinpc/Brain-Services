"""Model102: causal MQL Extended ML first stage. Brain NeuralNet stays unchanged."""
from __future__ import annotations
from collections import OrderedDict
from concurrent.futures import Future
from contextlib import contextmanager
from datetime import datetime
import hashlib
from pathlib import Path
import threading
from types import SimpleNamespace
try:
    import tomllib
except ImportError:
    import tomli as tomllib
import numpy as np
from brain_eml import train, transform, eml_enabled
from brain_eml.checkpoints import CausalFingerprint, StateCheckpoints
from brain_eml.b1_pool import admission
from brain_eml.init_batch import runtime_settings
from mql_features import FeatureIndex

SERVICE_ID=102
PORT=8965
NODE_NAME='brain-mql-calendar-eml-s102'
SERVICE_TEXT='Экономический календарь MQL — Extended Machine Learning'
RATES_TABLE='brain_rates_eur_usd'
DATASET_ENGINE='brain'
DATASET_KEY='event_id'
# Source identity is configured as-of publication; never replace it with row Id.
DATASET_QUERY=None
WEIGHTS_TABLE='brain_calendar_weights'
WEIGHTS_CODE_COLUMN='weight_code'
CTX_QUERY='SELECT weight_code FROM brain_calendar_weights'
CTX_KEY_COLUMNS=['weight_code']
FILTER_DATASET_BY_DATE=True
MODEL_CAN_FILTER_DATASET_BY_DATE=True
MODEL_USES_RATE_HISTORY=False  # actual OHLC prefix is in dataset_index['np_rates']
USE_ML_VALUES=False
TYPES_RANGE=[0]
VAR_RANGE=[0,1]
PARAM_RANGE=['0','1','2']
CACHE_DATE_FROM='2025-01-15'
CFG_PATH=Path(__file__).with_name('config.toml')
CFG=tomllib.loads(CFG_PATH.read_text(encoding='utf-8'))
DATASET_QUERY=CFG['dataset']['query']
DATASET_ENGINE=CFG['dataset']['engine']
USE_EML_VALUES=eml_enabled(CFG)
# Model102 reserves type/var/param for EML; old ML requires its own configuration.
if CFG.get('ml', {}).get('enabled', False):
    raise ValueError('EML_CONFIG: Model102 does not support legacy ML; use Model42')
SETTINGS={**CFG['model'], **CFG.get('eml', {})}
SHIFT_WINDOW=int(CFG['cache']['shift_window'])
# Includes actual source code and configuration, not just a human release name.
_shared=Path(__file__).parent.parent/'shared'/'brain_eml'
_version_files=[CFG_PATH,Path(__file__),Path(__file__).with_name('mql_features.py'),_shared/'engine.py',_shared/'storage.py',_shared/'checkpoints.py',_shared/'config.py',_shared/'__init__.py']
MODEL_CACHE_VERSION='mql-eml-102-rc2-'+hashlib.sha256(b''.join(p.read_bytes() for p in _version_files)).hexdigest()[:20]
_LOCK=threading.RLock()
_TRAIN_CONDITION=threading.Condition(_LOCK)
_TRAIN_ACTIVE=0
_TRAIN_ADMISSION=None
_FEATURES=None
_STATES=OrderedDict()
_STATE_FLIGHTS={}

def parse_params(type,var,param):
    mode=int(type); direction=int(var); p=0 if str(param)=='' else int(param)
    if mode not in (0,1) or direction not in (0,1) or p not in (0,1,2): raise ValueError('EML requires type 0/1, var 0/1, param 0/1/2')
    return mode,direction,p

def _get_index(dataset):
    global _FEATURES
    if not dataset: raise RuntimeError('MQL_DATASET_EMPTY: brain_calendar not loaded')
    with _LOCK:
        if _FEATURES is None or _FEATURES.source is not dataset:
            # Framework snapshot updates publish a new list under their write lease.
            _FEATURES=FeatureIndex(dataset,availability=SETTINGS['availability'],lag_seconds=int(SETTINGS['event_lag_seconds']),shift_window=SHIFT_WINDOW,min_repeats=int(SETTINGS['min_repeats']))
            _FEATURES.fingerprint=CausalFingerprint(_FEATURES.events)
            # State keys include causal feature identity; future-only appends and
            # identical source reloads may reuse the same completed checkpoint.
        return _FEATURES

def _rate_arrays(di):
    r=di.get('np_rates')
    if r is None: raise RuntimeError('EML_RATES_NOT_READY: no framework OHLC arrays')
    ts=np.asarray(r['dates_ns'],np.int64); op=np.asarray(r['open'],np.float64); cl=np.asarray(r['close'],np.float64)
    if ts.ndim!=1 or op.shape!=ts.shape or cl.shape!=ts.shape or not len(ts): raise RuntimeError('EML_RATES_NOT_READY: invalid OHLC arrays')
    if len(ts)>1 and np.any(ts[1:]<=ts[:-1]): raise ValueError('OHLC dates must be unique and ascending')
    return ts,op,cl

@contextmanager
def _cold_build_slot():
    global _TRAIN_ACTIVE, _TRAIN_ADMISSION
    with _TRAIN_CONDITION:
        if _TRAIN_ADMISSION is None:
            runtime=runtime_settings(SimpleNamespace(__file__=__file__,USE_EML_VALUES=USE_EML_VALUES))
            # Same per-fit estimate, node pool budget and host reserve as Init.
            per_fit=max(int(runtime.get('init_per_worker_mib',10240)),int(SETTINGS['max_memory_mib'])+int(runtime.get('init_snapshot_mib',128))+1024)
            options=dict(cache_writer=True,max_workers=int(runtime.get('init_workers',32)),per_fit_mib=per_fit,memory_budget_mib=int(runtime.get('init_pool_memory_mib',327680)),reserve_mib=int(runtime.get('init_host_reserve_mib',32768)))
            _TRAIN_ADMISSION=options
        while True:
            try:capacity=admission(**_TRAIN_ADMISSION)
            except MemoryError:
                if not _TRAIN_ACTIVE:raise
                capacity=0
            if _TRAIN_ACTIVE<capacity:
                _TRAIN_ACTIVE+=1
                break
            _TRAIN_CONDITION.wait(.1)
    try:yield
    finally:
        with _TRAIN_CONDITION:
            _TRAIN_ACTIVE-=1
            _TRAIN_CONDITION.notify_all()


def _state_at(anchor,unit,ts,op,cl,features,mode,direction,p):
    # The forecast date labels the opening of its candle. Only candles whose
    # closing instant <= control anchor are admitted to first-stage training.
    stop=int(np.searchsorted(ts,anchor-unit,side='right'))
    horizon=int(SETTINGS['training_bars'])
    if horizon<0: raise ValueError('training_bars must be >=0')
    start=max(0,stop-horizon) if horizon else 0
    dates=ts[start:stop]; opens=op[start:stop]; closes=cl[start:stop]
    if len(dates) and (not np.isfinite(opens).all() or not np.isfinite(closes).all() or np.any(opens<=0) or np.any(closes<=0)):
        raise ValueError('EML_BAD_OHLC: nonpositive/nonfinite historical price')
    # Never key a state by only its date: revisions of a training candle matter.
    digest=hashlib.sha256(dates.tobytes()+opens.tobytes()+closes.tobytes()).digest()
    feature_revision=features.fingerprint.before(int(dates[-1]) if len(dates) else anchor-unit)
    key=(MODEL_CACHE_VERSION,anchor,unit,digest.hex(),feature_revision,mode,direction,p)
    with _LOCK:
        state=_STATES.get(key)
        if state is not None:
            _STATES.move_to_end(key); return state
        flight=_STATE_FLIGHTS.get(key)
        owner=flight is None
        if owner:flight=_STATE_FLIGHTS[key]=Future()
    if not owner:return flight.result()
    def build():
        with _cold_build_slot():
            raw=[features.features(int(t),unit) for t in dates]
            # Percentage-point price movement, not PnL or count of correct candles.
            y=(closes-opens)/opens*100.
            return train(raw,y,mode=mode,reverse=bool(direction),param=p,max_active=int(SETTINGS['max_active']),max_memory_mib=int(SETTINGS['max_memory_mib']),iterations=int(SETTINGS['max_iterations']),step=float(SETTINGS['step']),target=float(SETTINGS['target_precision']),backend=str(SETTINGS['backend']))
    try:
        checkpoints=StateCheckpoints.from_settings(SETTINGS)
        state=checkpoints.get_or_build(key,build) if checkpoints is not None else build()
        budget=int(SETTINGS.get('state_cache_mib',128))*1024**2
        with _LOCK:
            if state.W.nbytes+state.M.nbytes<=budget:
                _STATES[key]=state
                while len(_STATES)>max(1,int(SETTINGS['state_cache_size'])) or sum(x.W.nbytes+x.M.nbytes for x in _STATES.values())>budget:
                    _STATES.popitem(last=False)
        flight.set_result(state)
        return state
    except BaseException as error:
        flight.set_exception(error)
        raise
    finally:
        with _LOCK:_STATE_FLIGHTS.pop(key,None)

def _predict_many(dataset,dates,di,mode,direction,p):
    unit=86400 if bool(di.get('is_daily',str(di.get('rates_table','')).endswith('_day'))) else 3600
    if USE_EML_VALUES:
        stride=int(SETTINGS['retrain_every_d1_bars' if unit==86400 else 'retrain_every_h1_bars'])
        if stride<1: raise ValueError('EML retraining stride must be >=1')
        ts,op,cl=_rate_arrays(di)
    ctx=di.get('ctx_index') or {}
    if not ctx: raise RuntimeError('EML_REGISTRY_EMPTY: brain_calendar_weights not loaded')
    results={}
    # No shared training cursor. Exact-key flights deduplicate cold states;
    # immutable completed states and per-call date/cutoff remain independent.
    feature_index=_get_index(di.get('full_dataset') if di.get('full_dataset') is not None else dataset)
    for date in sorted(set(dates)):
        if not isinstance(date,datetime): raise ValueError('EML requires datetime')
        t=int(date.timestamp())
        # For batch, always recompute cutoff for EACH date, never max(batch).
        if date.timestamp()!=t: raise ValueError('EML expects whole-second candle timestamp')
        raw=feature_index.features(t,unit)
        if not raw:
            results[date]={}; continue
        if not USE_EML_VALUES:
            missing=[k for k in raw if (k,) not in ctx]
            if missing: raise RuntimeError('EML_REGISTRY_MISMATCH: raw code absent from /weights; first='+missing[0])
            results[date]=dict(raw)
            continue
        anchor=(t//(unit*stride))*(unit*stride)
        state=_state_at(anchor,unit,ts,op,cl,feature_index,mode,direction,p)
        missing=[k for k in state.keys if (k,) not in ctx]
        if missing: raise RuntimeError('EML_REGISTRY_MISMATCH: '+str(len(missing))+' trained codes absent from /weights; first='+missing[0])
        results[date]=transform(state,raw,mode=mode)
    return results

def model(rates,dataset,date,*,type=0,var=0,param='0',dataset_index=None):
    mode,direction,p=parse_params(type,var,param)
    return _predict_many(dataset,[date],dataset_index or {},mode,direction,p)[date]

def batch_model(rates,dataset,dates,*,type=0,var=0,param='0',dataset_index=None):
    mode,direction,p=parse_params(type,var,param)
    return _predict_many(dataset,dates,dataset_index or {},mode,direction,p)


def MODEL_INIT_READINESS(state,init_config=None):
    """Source-specific coverage. Existing FeatureIndex excludes rows without identity."""
    from collections import Counter
    if not state.dataset:
        return {'ready':False,'reason':'MQL_DATASET_EMPTY'}
    quality=Counter(r.get('event_identity_status','UNSPECIFIED') for r in state.dataset)
    resolved=sum(r.get('event_id') is not None for r in state.dataset)
    if not resolved:
        return {'ready':False,'reason':'MQL_CANONICAL_EVENT_IDENTITIES_UNAVAILABLE'}
    return {'ready':True,'source_rows':len(state.dataset),'resolved_event_identity_rows':resolved,
            'unresolved_event_identity_rows':len(state.dataset)-resolved,
            'identity_quality':dict(sorted(quality.items())),
            'identity_policy':'UNIQUE_CANONICAL_URL_KNOWN_NO_LATER_THAN_RELEASE',
            'unresolved_policy':'RETAIN_SOURCE_ROW_EXCLUDE_FROM_FEATURES_NO_SYNTHETIC_ID'}
