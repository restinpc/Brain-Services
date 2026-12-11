"""Exact archive row verification, faithful to supplied Brain feature-store codec.
No database access. A successfully verified export is not a certified historical live replay.
"""
from __future__ import annotations
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from pathlib import Path
import gzip, hashlib, json, math
from typing import Mapping
HOUR=timedelta(hours=1)
MODES={'RESEARCH','STRICT_ASOF'}
class ContractError(ValueError): pass

def utc(v):
    if v is None or v=='': raise ContractError('MISSING_CLOCK')
    d=v if isinstance(v,datetime) else datetime.fromisoformat(str(v).replace('Z','+00:00'))
    return d.replace(tzinfo=timezone.utc) if d.tzinfo is None else d.astimezone(timezone.utc)

def canonical(v):
    return json.dumps(v,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False,default=str)

def digest(v): return hashlib.sha256(canonical(v).encode()).hexdigest()

def parsed(v): return json.loads(v) if isinstance(v,(str,bytes)) else v

def number(v):
    if v is None or isinstance(v,bool):return None
    if isinstance(v,dict):
        if set(v)=={'$f64'}:v=v['$f64']
        elif set(v)=={'$decimal'}:v=v['$decimal']
        else:return None
    try: x=float.fromhex(v) if isinstance(v,str) and '0x' in v.lower() else float(v)
    except (ValueError,TypeError,OverflowError):return None
    return x if math.isfinite(x) else None

def rows(path):
    opener=gzip.open if str(path).endswith('.gz') else open
    with opener(path,'rt',encoding='utf-8') as f:
        for ln,line in enumerate(f,1):
            if line.strip():
                try: yield json.loads(line)
                except ValueError as e:raise ContractError(f'INVALID_JSONL:{path}:{ln}') from e

@dataclass(frozen=True)
class Context:
    cutoff:datetime
    mode:str
    version:str
    schema_hash:str
    values:Mapping
    groups:Mapping
    provenance:Mapping
    context_sha256:str|None
    @classmethod
    def from_export(cls,r,schema):
        mode=r['mode'];at=utc(r['cutoff_utc']);version=r['dataset_version']
        if mode not in MODES or schema['config']['mode']!=mode:raise ContractError('MODE_MISMATCH')
        if any((at.minute,at.second,at.microsecond)):raise ContractError('NOT_H1_CUTOFF')
        if r['schema_hash']!=digest(schema):raise ContractError('SCHEMA_HASH_MISMATCH')
        names=schema['feature_order']
        if len(names)!=489 or len(set(names))!=489 or any('target_value' in n or 't1' in n for n in names):raise ContractError('FEATURE_ORDER_INVALID')
        if r['value_encoding']!='IEEE754_HEX_V1':raise ContractError('VALUE_ENCODING')
        v,m,p=map(parsed,(r['feature_values'],r['missing_masks'],r['provenance']))
        if len(v)!=len(names) or len(m)!=len(names):raise ContractError('FEATURE_LENGTH')
        if any(x not in (0,1) or x!=int(y is None) for x,y in zip(m,v)):raise ContractError('MASK_MISMATCH')
        if digest(dict(feature_values=v,missing_masks=m,provenance=p))!=r['payload_sha256']:raise ContractError('PAYLOAD_SHA_MISMATCH')
        values={k:float.fromhex(x) if isinstance(x,str) else x for k,x in zip(names,v)}
        if any(x is not None and number(x) is None for x in values.values()):raise ContractError('NONFINITE_FEATURE')
        fixed=dict(timestamp=at.isoformat(),date_dt=at.isoformat(),mode=mode,schema_hash=r['schema_hash'],features=values,missing_masks=dict(zip(names,m)),provenance=p)
        if digest(fixed)!=r['row_hash']:raise ContractError('ROW_HASH_MISMATCH')
        raw=parsed(r['rich_context']); groups={}
        if raw is not None:
            if utc(raw['cutoff_utc'])!=at or raw['mode']!=mode:raise ContractError('RICH_IDENTITY')
            if raw['version']!=schema['rich_contract']['version']:raise ContractError('RICH_VERSION')
            if digest(raw)!=r['rich_sha256']:raise ContractError('RICH_SHA_MISMATCH')
            groups=raw['groups'];expected=set(schema['rich_contract']['groups'])
            if set(groups)!=expected or set(raw['group_sha256'])!=expected:raise ContractError('RICH_GROUPS')
            if any(digest(g)!=raw['group_sha256'][k] for k,g in groups.items()):raise ContractError('RICH_GROUP_SHA')
            if digest({k:r[k] for k in ('row_hash','payload_sha256','rich_sha256')})!=r['context_sha256']:raise ContractError('CONTEXT_SHA')
            # Builder's certified availability clock is authoritative; never use date_dt as fallback.
            for k,fields in {'news':['events'],'macro':['releases','known_revisions'],'gdelt':['events'],'price':['h1_sequence'],'binance':['h1_sequence']}.items():
                for field in fields:
                    for entry in groups.get(k,{}).get(field,[]):
                        if entry.get('available_at') and utc(entry['available_at'])>at:raise ContractError('FUTURE_AVAILABLE_AT:'+k)
        elif 'v2full' in version:raise ContractError('RICH_CONTEXT_MISSING')
        return cls(at,mode,version,r['schema_hash'],values,groups,p,r.get('context_sha256'))

def load_contexts(path,schema_dir,version,mode):
    if mode not in MODES:raise ContractError('MODE_INVALID')
    s=parsed(Path(schema_dir,f'{version}_{mode}.json').read_text(encoding='utf8'))
    prev=None
    for r in rows(path):
        if r['dataset_version']!=version or r['mode']!=mode:continue
        c=Context.from_export(r,s)
        if prev is not None and c.cutoff<=prev:raise ContractError('DUPLICATE_OR_UNSORTED_CUTOFF')
        prev=c.cutoff
        yield c
