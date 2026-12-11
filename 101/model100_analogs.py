"""Immutable causal Model100 news analogue index, independent of Model80.

Builds next-H1 outcomes from successive *verified* V2 contexts. The same
T->T+1 label can never be queried before its outcome_known_at.  Research replay
is explicitly not certified historical live availability.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from bisect import bisect_right
import gzip
import hashlib
import json
import math
from typing import Iterable

from model100_core import Context, ContractError, _event_date, _event_quality, _float, utc

VERSION='model100-causal-analogs-v1'


def identity(event: dict) -> str | None:
    key=event.get('event_type')
    return str(key) if key else None


def document_id(event: dict) -> str | None:
    for key in ('event_id','news_id','document_id','id'):
        val=event.get(key)
        if val is not None and str(val).strip():
            return str(val)
    return None


@dataclass(frozen=True)
class Analog:
    event_code: str
    source_cutoff: datetime
    outcome_known_at: datetime
    outcome_pips: float
    quality: float
    document: str
    mode: str

    def json(self):
        return {'event_code':self.event_code,'source_cutoff':self.source_cutoff.isoformat(),
                'outcome_known_at':self.outcome_known_at.isoformat(),
                'outcome_pips':self.outcome_pips,'quality':self.quality,
                'document':self.document,'mode':self.mode}


class AnalogIndex:
    def __init__(self, records: Iterable[Analog], *, mode: str, dataset_version: str):
        if mode not in ('RESEARCH','STRICT_ASOF'):
            raise ContractError('ANALOG_MODE_INVALID')
        self.mode=mode
        self.dataset_version=dataset_version
        by_code=defaultdict(list)
        for a in records:
            if a.mode!=mode or a.outcome_known_at<=a.source_cutoff or not math.isfinite(a.outcome_pips):
                raise ContractError('ANALOG_RECORD_INVALID')
            by_code[a.event_code].append(a)
        self.records={}
        self.times={}
        for code,arr in by_code.items():
            arr.sort(key=lambda e:(e.outcome_known_at,e.source_cutoff,e.document))
            self.records[code]=tuple(arr)
            self.times[code]=tuple(e.outcome_known_at for e in arr)

    def past(self, event_code: str, cutoff: datetime, *, lookback_days: int=365) -> tuple[Analog,...]:
        if event_code not in self.records:return ()
        now=utc(cutoff)
        hi=bisect_right(self.times[event_code],now)
        lo=now-timedelta(days=lookback_days)
        return tuple(a for a in self.records[event_code][:hi] if a.source_cutoff>=lo)

    def signal(self,event_code: str,cutoff: datetime,*,min_samples: int=3):
        rows=self.past(event_code,cutoff)
        if len(rows)<min_samples:return None
        # Soft weights not identical to Model80 / Signal38.
        weights=[max(0.1,min(1.,a.quality)) for a in rows]
        denom=sum(weights)
        direction=sum((1 if r.outcome_pips>0 else -1 if r.outcome_pips<0 else 0)*w
                      for r,w in zip(rows,weights))/denom
        magnitude=sum(math.tanh(r.outcome_pips/12)*w for r,w in zip(rows,weights))/denom
        return {'direction':direction,'magnitude':magnitude,'sample_count':len(rows)}


def build_from_contexts(contexts: Iterable[Context]) -> AnalogIndex:
    """True next physical H1 only, not next available bar across a weekend."""
    previous=None
    seen=set()
    pending=[]
    items=[]
    mode=None;version=None
    for ctx in contexts:
        if not isinstance(ctx,Context) or not ctx.verified:
            raise ContractError('UNVERIFIED_ANALOG_SOURCE')
        if mode is None:mode=ctx.mode;version=ctx.dataset_version
        elif mode!=ctx.mode or version!=ctx.dataset_version:
            raise ContractError('ANALOG_CROSS_MODE_VERSION_FORBIDDEN')
        if previous is not None and not ctx.cutoff>previous.cutoff:
            raise ContractError('ANALOG_CONTEXTS_NOT_MONOTONIC')
        # Finalize prior window only if exact neighbouring cutoff and both prices
        # are available; this excludes weekend gaps and STRICT holes.
        if previous is not None and ctx.cutoff-previous.cutoff==timedelta(hours=1):
            pc=previous.feature('price.close'); cc=ctx.feature('price.close')
            if (pc is not None and cc is not None and pc>0 and cc>0 and
                    previous.feature('price.stale')==0 and ctx.feature('price.stale')==0):
                outcome=(cc-pc)*10000.0
                for code,doc,quality in pending:
                    items.append(Analog(code,previous.cutoff,ctx.cutoff,outcome,quality,doc,mode))
        pending=[]
        news=ctx.rich.get('news') or {}
        if not isinstance(news,dict) or not isinstance(news.get('events',[]),list):
            raise ContractError('ANALOG_NEWS_SHAPE_INVALID')
        for e in news.get('events',[]):
            if not isinstance(e,dict):continue
            key=identity(e);doc=document_id(e);when=_event_date(e)
            if not key or not doc or when is None:continue
            if when>ctx.cutoff:raise ContractError('ANALOG_FUTURE_NEWS')
            if (mode,doc) in seen:continue
            seen.add((mode,doc))
            pending.append((key,doc,_event_quality(e)))
        previous=ctx
    return AnalogIndex(items,mode=mode or 'RESEARCH',dataset_version=version or '')


def save_index(idx:AnalogIndex,path:Path):
    """Compact immutable JSONL.gz plus independent SHA manifest, no DB writes."""
    path=Path(path)
    payload=[]
    for rows in idx.records.values():payload.extend(a.json() for a in rows)
    payload.sort(key=lambda r:(r['outcome_known_at'],r['event_code'],r['document']))
    lines=''.join(json.dumps(r,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n'
                  for r in payload).encode()
    digest=hashlib.sha256(lines).hexdigest()
    with gzip.open(path,'wb') as f:f.write(lines)
    manifest={'version':VERSION,'mode':idx.mode,'dataset_version':idx.dataset_version,
              'sha256_uncompressed_jsonl':digest,'records':len(payload)}
    with open(str(path)+'.manifest.json','w',encoding='utf8') as f:
        json.dump(manifest,f,sort_keys=True,indent=2)
    return manifest


def load_index(path:Path,*,mode:str,dataset_version:str)->AnalogIndex:
    path=Path(path)
    manifest=json.loads(Path(str(path)+'.manifest.json').read_text(encoding='utf8'))
    with gzip.open(path,'rb') as f: b=f.read()
    if (manifest.get('version')!=VERSION or manifest.get('mode')!=mode or
            manifest.get('dataset_version')!=dataset_version or
            manifest.get('sha256_uncompressed_jsonl')!=hashlib.sha256(b).hexdigest()):
        raise ContractError('ANALOG_MANIFEST_OR_SHA_MISMATCH')
    records=[]
    for line in b.splitlines():
        r=json.loads(line)
        records.append(Analog(r['event_code'],utc(r['source_cutoff']),utc(r['outcome_known_at']),
                              float(r['outcome_pips']),float(r['quality']),r['document'],r['mode']))
    if len(records)!=manifest.get('records'):
        raise ContractError('ANALOG_COUNT_MISMATCH')
    return AnalogIndex(records,mode=mode,dataset_version=dataset_version)
