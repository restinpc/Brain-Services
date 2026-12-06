from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import math
import re


class EvidenceError(ValueError):
    pass


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'),
                      allow_nan=False).encode('utf-8')


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def utc(value):
    dt = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    if dt.tzinfo is None:
        raise EvidenceError('explicit UTC offset required')
    return dt.astimezone(timezone.utc)


def number(value):
    if isinstance(value, bool):
        raise EvidenceError('boolean is not a measurement')
    result = float(value)
    if not math.isfinite(result):
        raise EvidenceError('nonfinite measurement')
    return result


def russian_text(value):
    """Only source-owned Russian labels, not arbitrary news instructions or HTML."""
    if not isinstance(value, str) or not re.search('[А-Яа-яЁё]', value):
        return None
    if len(value) > 1600 or re.search(r'[<>\x00-\x08\x0b\x0c\x0e-\x1f]', value):
        return None
    return value.strip()


def informative_source(cells):
    """Reject empty live-update placeholders, never filter by financial topic."""
    if not any(k in cells for k in ('title','text','body')):
        return True  # Numeric/calendar records have their own fields.
    def plain(value):
        return re.sub(r'\s+', ' ', re.sub(r'<[^>]*>', ' ', str(value or ''))).strip()
    title=plain(cells.get('title'))
    body=plain(cells.get('text') or cells.get('body'))
    placeholder=r"(?:.{0,8}here(?:['’]s|s| is)? the latest|the latest|live updates?|breaking news|read more|последние новости|обновления)[.!…\s]*"
    meaningful_body=bool(body and not re.fullmatch(placeholder,body,re.I))
    meaningful_title=bool(title and not re.fullmatch(placeholder,title,re.I))
    return meaningful_body or meaningful_title


@dataclass(frozen=True)
class Config:
    enabled: bool = False
    delivery: str = "runtime"
    capture_mode: str = "final"
    max_factors: int = 15
    max_records: int = 20000
    max_bytes: int = 524288
    max_pending: int = 4
    horizons: tuple = (1, 3, 6, 12, 24)
    strict_availability: bool = True

    @classmethod
    def parse(cls, config):
        raw = config.get('explanations', {})
        if not isinstance(raw, dict):
            raise EvidenceError('explanations must be a TOML table')
        unknown = set(raw)-set(cls.__dataclass_fields__)-{'source', 'catalog', 'store', 'timezone', 'generation','market_context','core_model_id'}
        if unknown:
            raise EvidenceError('unknown explanation options: '+','.join(sorted(unknown)))
        for key in ('source','catalog','store','generation','market_context'):
            if key in raw and not isinstance(raw[key],dict):raise EvidenceError(key+' must be a table')
        if raw.get('delivery','runtime') not in ('runtime','published'):raise EvidenceError('invalid explanation delivery')
        targets=raw.get('generation',{}).get('target_signal_ids')
        if targets is not None and (not isinstance(targets,list) or not targets or any(type(x) is not int or not 1<=x<=2147483647 for x in targets)):
            raise EvidenceError('invalid explanation rollout targets')
        news=raw.get('market_context',{}).get('brain_llm_news',False)
        if type(news) is not bool:raise EvidenceError('brain_llm_news must be boolean')
        kw = {k:v for k,v in raw.items() if k in cls.__dataclass_fields__}
        if kw.get('capture_mode','final') not in ('final','all'):
            raise EvidenceError('capture_mode must be final or all')
        for key in ['enabled','strict_availability']:
            if key in kw and type(kw[key]) is not bool:
                raise EvidenceError(key+' must be boolean')
        if kw.get('strict_availability') is False:raise EvidenceError('availability checks cannot be disabled')
        for key,lo,hi in [('max_factors',1,20),('max_records',1,100000),('max_bytes',4096,2097152),('max_pending',1,16)]:
            if key in kw and (type(kw[key]) is not int or not lo<=kw[key]<=hi):
                raise EvidenceError('invalid '+key)
        # Legacy presentation budgets must never cut the fixed 10+5 evidence.
        kw['max_factors']=15
        if 'horizons' in kw:
            kw['horizons'] = tuple(kw['horizons'])
            if not kw['horizons'] or any(type(h) is not int or h not in (1,3,6,12,24) for h in kw['horizons']):
                raise EvidenceError('invalid horizons')
        return cls(**kw)


def config_identity(value):
    # TOML has typed dates/times as well as strings. Preserve that distinction.
    from datetime import date,time
    if isinstance(value,(datetime,date,time)):return {'__toml_type':type(value).__name__,'value':value.isoformat()}
    if isinstance(value,dict):return {k:config_identity(v) for k,v in value.items()}
    if isinstance(value,(list,tuple)):return [config_identity(v) for v in value]
    return value


def signal_key(signal):
    """Same logical decision on B1-B4; never a node's AUTO_INCREMENT id."""
    published=signal.get('published_history_id')
    if published is not None:
        if type(published) is not int or published<1:raise EvidenceError('invalid published result id')
        return digest(['B1-published-signal-v1',published])
    required = ('pair','day','model','signal_id','bar_date','generation','score')
    if any(k not in signal for k in required):
        raise EvidenceError('incomplete signal identity')
    score = number(signal['score'])
    return digest({**{k:signal[k] for k in required if k!='score'},'score_hex':score.hex(),
                   'decision_fingerprint':signal.get('decision_fingerprint')})


def decision_identity(evidence):
    """Stable across nodes' row ids and wall clocks, distinct actual terms."""
    terms=[]
    for term in evidence.get('components',[]):
        features=term.get('features',{})
        codes=sorted(features.values()) if isinstance(features,dict) else sorted(f.get('code','') for f in features)
        terms.append([term.get('kind'),codes,number(term['contribution']).hex(),term.get('lineage_status'),
                      term.get('key') if not codes else None])
    provider=evidence.get('provider',{})
    return digest([sorted(terms,key=canonical),evidence.get('terms'),evidence.get('trace_reconciled'),evidence.get('cache_transport'),
                   {k:provider.get(k) for k in ('generation','parameters_hash','payload_sha256','request','asof','input_stage','linear_witness','native_witness','training_key')}])


def validate_source(record, cutoff, *, strict=True):
    cutoff = utc(cutoff)
    if utc(record['event_at']) > cutoff:
        raise EvidenceError('future source event')
    available = record.get('available_at')
    if available is None:
        if strict:
            raise EvidenceError('unknown source availability')
    elif utc(available)>cutoff:
        raise EvidenceError('future source receipt')
    if not record.get('source_ref') or not record.get('version'):
        raise EvidenceError('unversioned source')
    return record


def select_components(components,score,limit=None):
    """Fixed 10 absolute + 5 remaining aligned terms, stable for equal magnitudes.

    ``limit`` is accepted for old callers/configs but cannot truncate the
    evidence policy. nlargest keeps bounded heaps instead of sorting n terms.
    Occurrences remain distinct even if two actual neurons share a name.
    """
    from heapq import nlargest
    direction=number(score)
    def candidates():
        for i,x in enumerate(components):
            value=number(x['contribution'])
            if value!=0:yield i,x,value
    order=lambda item:(abs(item[2]),-item[0])
    main=nlargest(10,candidates(),key=order);seen={i for i,_,_ in main}
    extra=nlargest(5,(item for item in candidates() if item[0] not in seen and item[2]*direction>0),key=order)
    return [dict(x,selection_group=group) for group,items in
            [('absolute_top10',main),('directional_extra5',extra)] for _,x,_ in items]
