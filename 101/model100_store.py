"""Read-only V2-Full bridge. Production must supply the B1 canonical SHA reader.

This bridge intentionally does NOT fake knowledge of the V2b SHA canonicalization
or assume a local column name inside rich JSON. The installed B1 get_context()
reader remains the authority for cryptographic proof and decoding.
"""
from __future__ import annotations

from datetime import datetime
from collections import OrderedDict
from importlib import import_module
import json
import os
from pathlib import Path
from threading import RLock
from typing import Callable, Mapping

from model100_core import Context, ContractError, utc, num

_lock = RLock()
_provider: Callable[[datetime, str, str], Mapping] | None = None
_cached_provider: Callable | None = None
_schema_cache = {}
_schema_hash_cache = {}
_context_cache = OrderedDict()
_CONTEXT_CACHE_MAX = 128  # bounded; rich rows can be ~0.5MiB each


def install_provider(provider: Callable[[datetime, str, str], Mapping] | None) -> None:
    """Inject the verified B1 read adapter; useful for tests and production hook."""
    global _provider
    with _lock:
        _provider = provider
        _context_cache.clear()


def invalidate_context_cache():
    """Historical revision changes invalidate decoded AUTO contexts, never datasets."""
    with _lock:
        _context_cache.clear()


def _get_provider():
    global _cached_provider
    with _lock:
        if _provider is not None:
            return _provider
        if _cached_provider is not None:
            return _cached_provider
        spec = os.getenv('MODEL100_CANONICAL_READER', '').strip()
        if not spec or ':' not in spec:
            raise ContractError('MISSING_CANONICAL_V2_READER:configure_MODEL100_CANONICAL_READER')
        module, _, name = spec.partition(':')
        callback = getattr(import_module(module), name)
        if not callable(callback):
            raise ContractError('CANONICAL_READER_NOT_CALLABLE')
        _cached_provider = callback
        return callback


def _feature_order():
    p = os.getenv('MODEL100_SCHEMA_FILE','').strip()
    if not p:
        raise ContractError('MISSING_FEATURE_SCHEMA_FILE')
    if p not in _schema_cache:
        raw = json.loads(Path(p).read_text(encoding='utf8'))
        names = raw.get('feature_order') or (raw.get('schema') or {}).get('feature_order')
        if not isinstance(names,list) or len(names)!=489 or not all(isinstance(n,str) for n in names):
            raise ContractError('INVALID_PINNED_FEATURE_SCHEMA')
        _schema_cache[p] = tuple(names)
    return _schema_cache[p]


def _obj(value):
    if isinstance(value,str):
        return json.loads(value)
    return value


def read_context(cutoff: datetime, *, mode: str | None = None,
                 version: str | None = None, feature_order=None) -> Context:
    """B1 canonical reader must return decoded/verified row (no invented SHA)."""
    mode = mode or os.getenv('MODEL100_MODE','RESEARCH')
    version = version or os.getenv('MODEL100_DATASET_VERSION','model100-h1-v2full-20261109b')
    callback = _get_provider()
    at = utc(cutoff)
    key=(at.isoformat(),mode,version)
    with _lock:
        raw=_context_cache.get(key)
        if raw is not None:
            _context_cache.move_to_end(key)
    if raw is None:
        raw = callback(at, mode, version)
        # Immutable table rows may be cached. Do not cache absent/failed/unverified
        # responses; new live cutoffs can appear after a previous miss.
        if isinstance(raw,Mapping) and raw.get('verified') is True:
            with _lock:
                _context_cache[key]=raw
                _context_cache.move_to_end(key)
                while len(_context_cache)>_CONTEXT_CACHE_MAX:
                    _context_cache.popitem(last=False)
    if not isinstance(raw,Mapping):
        raise ContractError('V2_CONTEXT_NOT_FOUND')
    if raw.get('verified') is not True:
        raise ContractError('OFFICIAL_SHA_VALIDATION_REQUIRED')
    values=_obj(raw.get('feature_values'))
    masks=_obj(raw.get('missing_masks'))
    rich=_obj(raw.get('rich_context'))
    if isinstance(rich, Mapping) and 'groups' in rich:
        if utc(rich.get('cutoff_utc')) != at or rich.get('mode') != mode:
            raise ContractError('RICH_IDENTITY_MISMATCH')
        rich=rich['groups']
    if not isinstance(values,list) or not isinstance(masks,list) or not isinstance(rich,Mapping):
        raise ContractError('INVALID_V2_CONTENT_SHAPE')
    if utc(raw.get('cutoff_utc'))!=at or raw.get('mode')!=mode or (version != 'AUTO_COMPATIBLE' and raw.get('dataset_version')!=version):
        raise ContractError('V2_ROW_IDENTITY_MISMATCH')
    if not isinstance(raw.get('schema_hash'),str) or len(raw['schema_hash'])!=64:
        raise ContractError('INVALID_SCHEMA_HASH')
    # The hash of the fixed 489 columns remains V1-compatible, but V2-Full
    # schema_hash differs: only the official reader should assert its validity.
    names=tuple(feature_order) if feature_order is not None else _feature_order()
    # Full pinned schema files must match the verified row, not just length.
    if feature_order is None:
        schema_path=os.getenv('MODEL100_SCHEMA_FILE','').strip()
        if schema_path:
            schema_doc=json.loads(Path(schema_path).read_text(encoding='utf8')) if schema_path not in _schema_hash_cache else None
            if schema_doc is not None:
                from export_contract import digest
                _schema_hash_cache[schema_path]=digest(schema_doc) if 'config' in schema_doc and 'rich_contract' in schema_doc else None
            expected_hash=_schema_hash_cache[schema_path]
            if expected_hash is not None and expected_hash!=raw['schema_hash']:
                from model100_context_versions import compatible_schema
                from export_contract import digest
                actual_schema=raw.get('verified_schema')
                pinned=json.loads(Path(schema_path).read_text(encoding='utf8'))
                if version!='AUTO_COMPATIBLE' or not isinstance(actual_schema,dict) or digest(actual_schema)!=raw['schema_hash'] or not compatible_schema(pinned,actual_schema):
                    raise ContractError('PINNED_SCHEMA_HASH_MISMATCH')
    return Context(cutoff=at,mode=mode,dataset_version=raw['dataset_version'],
                   schema_hash=raw['schema_hash'],
                   values=tuple(num(v) if v is not None else None for v in values),
                   masks=tuple(masks),feature_order=names,rich=rich,verified=True)
