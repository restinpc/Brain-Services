"""Model100 — bounded, hypothesis-driven feature codes for Brain Framework.

This is a real Framework model() / batch_model() entry point, NOT a finished
trained model. Native reverse-learning is ENABLED (the same extrema objective as Model80),
not a new next-H1 loss. NO Model80 weights/signals are imported.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any
from functools import lru_cache
from pathlib import Path
import os

from model100_core import Encoder, ContractError, PROFILES, EXPERIMENTS, utc
from model100_store import read_context
from model100_analogs import load_index
from event_layers import Supplement
from threading import RLock

_supplement = None
_supplement_lock = RLock()
def install_supplement(supplement):
    """Set verified, immutable supplementary snapshot; atomically replace, never train."""
    global _supplement
    with _supplement_lock: _supplement = supplement


# Init prepares only this service's declared EURUSD H1 scope.
INIT_PAIRS = (1,)
INIT_DAYS = (0,)

PRETEST_ALLOW_EMPTY = True
RATES_TABLE = 'brain_rates_eur_usd'
FILTER_DATASET_BY_DATE = True
MODEL_USES_RATE_HISTORY = False
SHIFT_WINDOW = 1
VAR_RANGE = [3, 5, 7]
TYPES_RANGE = list(range(5))
PARAM_RANGE = list(PROFILES)
USE_ML_VALUES = True  # Model80-compatible native ML; target is extrema, not next-H1.


@lru_cache(maxsize=2)
def _analog_index(path: str, mode: str, version: str):
    return load_index(Path(path),mode=mode,dataset_version=version)


def model(rates: list[dict], dataset: list[dict], date: datetime, *,
          type: int = 0, var: int = 3, param: str = 'P0',
          dataset_index: dict | None = None) -> dict[str, float]:
    """Return {stable_code: bounded_value}; never return a trading decision.

    dataset is an *index only* query in config.toml. V2 payload is fetched
    lazily via the canonical verified get_context reader, not a 7.46GB preload.
    """
    if date is None:
        raise ContractError('MISSING_CUTOFF')
    at = utc(date)
    if not param:
        raise ContractError('EMPTY_PARAM_NOT_ALLOWED')
    if type not in TYPES_RANGE or var not in VAR_RANGE or param not in PARAM_RANGE:
        raise ContractError("UNKNOWN_MODEL_CONFIG")
    from brain_framework import model_input_cutoff
    at = model_input_cutoff(at,RATES_TABLE)
    return encode_profile(read_context(at),param)

def encode_profile(row,param,encoder_type=4,news_policy=0,include_analogs=True):
    # Native Type/Var never change the input vector.
    type,var=encoder_type,news_policy
    index=None
    if (int(type)==1 or include_analogs) and 'news' in PROFILES.get(param, ()):
        path=os.environ.get('MODEL100_ANALOG_INDEX_FILE','')
        if not path:
            raise ContractError('TYPE1_CAUSAL_ANALOG_INDEX_NOT_CONNECTED')
        index=_analog_index(path,row.mode,os.getenv('MODEL100_ANALOG_DATASET_VERSION',row.dataset_version))
    base = Encoder(row,analog_index=index).encode(param, int(type), int(var))
    # P0-P6 retain their original source isolation. P7 adds the new sources.
    # Separate namespace: never reuse old learned weights with changed feature semantics.
    prefix=f'EH1V4.{param}.'
    old_prefix=f'M100.{param}.t{int(type)}.v{int(var)}.'
    out={prefix+k[len(old_prefix):]:v for k,v in base.items()}
    if include_analogs and type!=1 and index is not None:
        analog={}
        Encoder(row,analog_index=index)._analog_news(analog,var)
        out.update({prefix+k:v for k,v in analog.items()})
    if param=='P7':
        with _supplement_lock: bank=_supplement
        if bank is None:
            spec=os.getenv('EURUSD_NATIVE_SUPPLEMENT_PROVIDER','').strip()
            if spec:
                from importlib import import_module
                module,sep,name=spec.partition(':')
                if not sep:raise ContractError('INVALID_SUPPLEMENT_PROVIDER')
                bank=getattr(import_module(module),name)(row.mode,row.dataset_version)
                if not isinstance(bank,Supplement):raise ContractError('INVALID_SUPPLEMENT_SNAPSHOT')
        if bank is None:
            raise ContractError('SUPPLEMENT_REQUIRED_FOR_P7')
        else:
            extra=bank.codes(row,int(type),int(var))
            # Keep deterministic per-layer coverage within original 96 active-key cap.
            # Reserve a deterministic supplemental quota; otherwise full base vectors can starve all four layers.
            if extra and len(out)>72:
                base_groups={}
                for key in out:base_groups.setdefault(key[len(prefix):].split('.')[0],[]).append(key)
                kept={}
                while len(kept)<72 and any(base_groups.values()):
                    for group in sorted(base_groups):
                        if len(kept)<72 and base_groups[group]:
                            key=base_groups[group].pop(0);kept[key]=out[key]
                out=kept
            budget=96-len(out)
            groups={tag: sorted(k for k in extra if k.startswith(tag+'.')) for tag in ('J','S','R','E','O','A')}
            while budget>0 and any(groups.values()):
                for tag,keys in groups.items():
                    if budget and keys:
                        k=keys.pop(0);out[prefix+k]=extra[k];budget-=1
    if len(out)>96:
        groups={}
        for k in sorted(out):groups.setdefault(k[len(prefix):].split(".")[0],[]).append(k)
        kept={}
        while len(kept)<96 and any(groups.values()):
            for g in sorted(groups):
                if len(kept)<96 and groups[g]:
                    k=groups[g].pop(0);kept[k]=out[k]
        out=kept
    if len(out)>96 or any(len(k)>50 for k in out):raise ContractError('NATIVE_CODE_LIMIT')
    try:
        from brain_explanations.provenance import active, aliases
        if active():
            aliases({old_prefix+k[len(prefix):]:k for k in out if k.startswith(prefix)}, at=row.cutoff)
    except ImportError:
        pass
    return out


def batch_model(rates: list[dict], dataset: list[dict], dates: list[datetime], *,
                type: int = 0, var: int = 3, param: str = 'P0',
                dataset_index: dict | None = None) -> dict[datetime,dict[str,float]]:
    """Exact same logic as model(), 1:1 parity, deterministic order."""
    if not dates:
        return {}
    out={}
    for dt in dates:
        out[dt] = model(rates,dataset,dt,type=type,var=var,param=param,
                        dataset_index=dataset_index)
    return out


def MODEL_INIT_READINESS(state, init_config=None):
    # Data coverage is a deployment contract; the encoder and learner are unchanged.
    from brain_reader import readiness
    return readiness(state, init_config)


_context_namespace={'context_contract':None}
_context_metrics={}

def dataset_snapshot_factory(gate):
    # Reuse Framework's existing custom-loader adapter. Immutable context inserts
    # cannot revise an already computed historical result; a contract/code change
    # receives a different namespace. No feature or training calculation changes.
    from brain_framework import NamespaceSnapshot
    def load():
        from brain_reader import snapshot_contract
        contract,metrics=snapshot_contract()
        _context_metrics.clear();_context_metrics.update(metrics)
        return {'context_contract':contract}
    return NamespaceSnapshot(_context_namespace,('context_contract',),gate=gate,
                             loader=load,describe=lambda:dict(_context_metrics))
