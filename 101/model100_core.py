"""Model100 deterministic bounded H1 context encoder (no network, no weights).

Inputs are verified V2-Full rows loaded by model100_store.py.  This module never
uses future market outcomes or Model80 signal/weights.  Price values are used
only when known at cutoff.  Names originate from the pinned FeatureBuilder
schema, never from positional guesses.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import math
from typing import Any, Mapping

VERSION = 'eurusd-native-encoder-v4'
HOUR = 3600
PROFILES = {
    'P0': ('price',),
    'P1': ('news',),
    'P2': ('price', 'news'),
    'P3': ('price', 'macro'),
    'P4': ('price', 'news', 'macro'),
    'P5': ('price', 'news', 'macro', 'gdelt'),
    'P6': ('price', 'news', 'macro', 'gdelt', 'proxy'),
    'P7': ('price', 'news', 'macro', 'gdelt', 'proxy'), # supplementary layers; CFTC held out
}
# Matched comparisons remain the evaluation priority; production exposes all slots.
EXPERIMENTS = {f'E{i}': (p, 4, 3) for i,p in enumerate(PROFILES)}
ALLOWED_TYPES = frozenset(range(5))
ALLOWED_VARS = frozenset(range(8))
ALL_GROUPS = frozenset({'price','macro','news','gdelt','proxy','cftc'})

class ContractError(ValueError):
    """Missing/inconsistent input must never become a silent trading signal."""


def utc(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        dt = value
    else:
        dt = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def num(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, Mapping):
        if set(value) == {'$f64'}: value = value['$f64']
        elif set(value) == {'$decimal'}: value = value['$decimal']
        else: return None
    try:
        x = float.fromhex(value) if isinstance(value,str) and '0x' in value.lower() else float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return x if math.isfinite(x) else None


def _clamp(x: float, limit: float = 1.0) -> float:
    return max(-limit, min(limit, x))


def _digest_bucket(text: str, count: int = 32) -> str:
    return str(int.from_bytes(hashlib.sha256(text.encode()).digest()[:8], 'big') % count).zfill(2)


def _score_code(prefix: str, raw: float, scale: float) -> dict[str, float]:
    """Finite stable bins: native ML uses active keys, not numeric amplitudes."""
    if not math.isfinite(raw) or not math.isfinite(scale) or scale <= 0:
        return {}
    x = _clamp(raw / scale, 8.0)
    if abs(x) < 0.15:
        cat = 'flat'
    elif x < -2.0:
        cat = 'neg3'
    elif x < -0.6:
        cat = 'neg2'
    elif x < 0:
        cat = 'neg1'
    elif x < 0.6:
        cat = 'pos1'
    elif x < 2.0:
        cat = 'pos2'
    else:
        cat = 'pos3'
    return {f'{prefix}.{cat}': min(1.0, max(0.05, abs(x))) if cat != 'flat' else 0.1}


def _bool_code(prefix: str, value: bool) -> dict[str,float]:
    return {f'{prefix}.{int(bool(value))}': 1.0}


def _float(value, default: float = 0.) -> float:
    x = num(value)
    return default if x is None else x


def _iter_events(context: Mapping, path: str) -> list[dict]:
    group = context.get(path) or {}
    if not isinstance(group, dict):
        raise ContractError(f'RICH_GROUP_NOT_OBJECT:{path}')
    records = group.get('events', []) if path in ('news','gdelt') else group.get('releases', [])
    if not isinstance(records, list):
        raise ContractError(f'RICH_EVENTS_NOT_LIST:{path}')
    return [x for x in records if isinstance(x,dict)]


def _event_date(event: Mapping) -> datetime | None:
    # Eligibility/visibility timestamps only; never read nlp_updated_at or
    # other audit-version clocks as model features.
    for name in ('available_at','feature_ready_at_utc','observed_at_utc','event_available_at_utc',
                 'source_available_at_utc'):
        if event.get(name):
            return utc(event[name])
    return None


def _event_quality(ev: Mapping) -> float:
    q = _float(ev.get('quality_score',ev.get('quality')), 0.0)
    return _clamp(q, 1.0) if q > 0 else 0.0


def _event_novelty(ev: Mapping) -> float:
    return max(0., min(1., _float(ev.get('novelty'), 0.0)))


def _event_confirm(ev: Mapping) -> int:
    # Only verified independent-source counts may activate confirmation gates.
    # Legacy confirmation_count can include reprints of the same report.
    return max(0, min(20, int(_float(ev.get('independent_source_count', 0)))))


def _passes_var(ev: Mapping, var: int, age_hours: float) -> bool:
    q, n, c = _event_quality(ev), _event_novelty(ev), _event_confirm(ev)
    if var in (0, 7): return True
    if var == 1: return q >= 0.70
    if var == 2: return n >= 0.60
    if var == 3: return c >= 2
    if var == 4: return 0 <= age_hours <= 3
    if var == 5: return 3 < age_hours <= 24
    if var == 6: return n >= 0.50 and c >= 2
    return False


def _weight(ev: Mapping, var: int, age_hours: float) -> float:
    if var != 7: return 1.0
    q,n,c = _event_quality(ev), _event_novelty(ev), _event_confirm(ev)
    # Bounded quality weighting is an independent Model100 hypothesis.
    return _clamp((0.25 + 0.4*q + 0.2*n + 0.15*min(c,3)/3)
                  * math.exp(-max(0,age_hours)/24), 1.0)


@dataclass(frozen=True)
class Context:
    cutoff: datetime
    mode: str
    dataset_version: str
    schema_hash: str
    values: tuple
    masks: tuple
    feature_order: tuple[str, ...]
    rich: Mapping[str,Any]
    verified: bool = True

    def __post_init__(self):
        if self.mode not in ('RESEARCH', 'STRICT_ASOF'):
            raise ContractError('INVALID_MODE')
        if not self.verified:
            raise ContractError('CANONICAL_CONTEXT_SHA_NOT_VERIFIED')
        if len(self.values)!=len(self.masks) or len(self.values)!=len(self.feature_order):
            raise ContractError('FEATURE_SCHEMA_LENGTH_MISMATCH')
        if len(self.values)!=489:
            raise ContractError('UNEXPECTED_V2_NUMERIC_SCHEMA')
        if len(set(self.feature_order)) != len(self.feature_order):
            raise ContractError('DUPLICATE_FEATURE_NAMES')
        object.__setattr__(self,'_feature_map', {n:(None if missing else num(value))
                             for n,value,missing in zip(self.feature_order,self.values,self.masks)})
        if not self.dataset_version.startswith('model100-h1-v2full-'):
            raise ContractError('NOT_V2FULL')
        if self.cutoff.minute or self.cutoff.second or self.cutoff.microsecond:
            raise ContractError('NOT_H1_CUTOFF')
        for val,mask in zip(self.values,self.masks):
            if mask not in (0,1,False,True):
                raise ContractError('INVALID_MISSING_MASK')
            if bool(mask) != (val is None):
                raise ContractError('MASK_VALUE_MISMATCH')

    def feature(self, name: str) -> float | None:
        return self._feature_map.get(name)

    def features(self, prefix: str):
        for name, value,mask in zip(self.feature_order,self.values,self.masks):
            if name.startswith(prefix) and not mask:
                x=num(value)
                if x is not None: yield name, x


class Encoder:
    def __init__(self, context: Context, analog_index=None):
        self.ctx = context
        self.analog_index = analog_index
        self._evidence_prefix = None

    def encode(self, param: str, type: int, var: int) -> dict[str,float]:
        if param not in PROFILES or type not in ALLOWED_TYPES or var not in ALLOWED_VARS:
            raise ContractError('UNKNOWN_MODEL_CONFIG')
        # Without news, var is still an independent native ML extremum interval.
        # The input vectors themselves do not depend on event selection then.
        # Type 1 analog index is derived only from complete, neighbouring H1
        # outcomes already known at the current cutoff. Without it fail closed.
        if type == 1 and 'news' in PROFILES[param] and self.analog_index is None:
            raise ContractError('TYPE1_CAUSAL_ANALOG_INDEX_NOT_CONNECTED')
        try:
            from brain_explanations.provenance import active
            self._evidence_prefix = f'M100.{param}.t{type}.v{var}.' if active() else None
        except ImportError:
            self._evidence_prefix = None
        out: dict[str,float]={}
        groups=PROFILES[param]
        for group in groups:
            if group=='price': self._price(out, type)
            if group=='macro': self._macro(out, type)
            if group=='news':
                (self._analog_news(out,var) if type==1 else self._news(out,type,var))
            if group=='gdelt': self._gdelt(out, type)
            if group=='proxy': self._proxy(out, type)
            if group=='cftc': self._cftc(out, type)
        if type in (3,4):
            self._interactions(out, groups)
        if type == 4:
            self._multi_horizon(out,groups)
        # Finite stable vocabulary, bounded number of active codes and per group.
        if len(out)>96:
            raise ContractError('ACTIVE_CODE_BUDGET_EXCEEDED')
        prefix=f'M100.{param}.t{type}.v{var}.'
        return {prefix+k:v for k,v in sorted(out.items()) if math.isfinite(v) and v>0}

    @staticmethod
    def _put(dst, values):
        dst.update(values)

    def _price(self, out, type):
        base=('price.return_1h','price.return_3h','price.return_6h',
              'price.volatility_6h','price.volatility_24h',
              'price.trend_6h','price.range_pct','price.body_pct')
        for name in base:
            x=self.ctx.feature(name)
            if x is None: continue
            scale=0.003 if 'return_' in name else 0.006 if 'volatility' in name else 0.01
            encoded = _score_code('PRICE.'+name.rsplit('.',1)[-1],x,scale)
            self._put(out,encoded)
            if self._evidence_prefix:
                from brain_explanations.provenance import native_feature
                for code in encoded:
                    native_feature(self._evidence_prefix+code,
                        [{'field_name':name,'value':x,'available_at':self.ctx.cutoff.isoformat()}],
                        at=self.ctx.cutoff.isoformat(),dataset_version=self.ctx.dataset_version,
                        expression={'operation':'native_score_code','scale':scale})
        if type in (1,3,4):
            r1=self.ctx.feature('price.return_1h');r3=self.ctx.feature('price.return_3h')
            if r1 is not None and r3 is not None:
                self._put(out,_score_code('PRICE.accel_1v3', r1-r3/3,0.002))
        stale=self.ctx.feature('price.stale')
        if (stale is None or stale > 0.5
                or self.ctx.feature('price.close') is None
                or self.ctx.feature('price.open') is None):
            raise ContractError('PRICE_MISSING_OR_STALE')

    def _macro(self,out,type):
        # Indicator identity remains bounded; values have incomparable units, so
        # raw GDP, payroll counts and rate levels must NOT be added together.
        items=sorted((n,x) for n,x in self.ctx.features('macro.') if n.endswith('.value'))
        self._put(out,_bool_code('MACRO.coverage',bool(items)))
        # Spread limited feature slots across macro sources, not the first
        # alphabetic provider (which would hide Fed/ECB/BLS behind ALFRED).
        by_source={}
        for name,x in items:
            source=name.split('.')[1] if len(name.split('.'))>2 else 'other'
            by_source.setdefault(source,[]).append((name,x))
        selected=[]
        while len(selected)<12 and any(by_source.values()):
            for src in sorted(by_source):
                if by_source[src] and len(selected)<12:
                    selected.append(by_source[src].pop(0))
        for name,x in selected:
            k=_digest_bucket(name,32)
            # Only series-specific sign is exposed as a provisional baseline.
            # Train-only per-indicator robust scalers are required before
            # meaningful magnitude comparisons and production weight training.
            out[f'MACRO.level_{k}.{"pos" if x>0 else "neg" if x<0 else "flat"}']=1.0
            if self._evidence_prefix:
                from brain_explanations.provenance import native_feature
                code=f'MACRO.level_{k}.{"pos" if x>0 else "neg" if x<0 else "flat"}'
                native_feature(self._evidence_prefix+code,
                    [{'field_name':name,'value':x,'measurement_role':'context_value_not_consensus_surprise',
                      'available_at':self.ctx.cutoff.isoformat()}],
                    at=self.ctx.cutoff.isoformat(),dataset_version=self.ctx.dataset_version,
                    expression='native_series_sign')
        rich=self.ctx.rich.get('macro') or {}
        if not isinstance(rich, dict):raise ContractError('RICH_MACRO_NOT_OBJECT')
        releases=rich.get('releases',[])
        if not isinstance(releases,list):raise ContractError('RICH_MACRO_RELEASES_INVALID')
        recent=[]
        for e in releases:
            if not isinstance(e,dict):continue
            dt=_event_date(e)
            if dt is None:continue
            if dt>self.ctx.cutoff:raise ContractError('FUTURE_MACRO_IN_CONTEXT')
            age=(self.ctx.cutoff-dt).total_seconds()/3600
            if age>168:continue
            indicator=str(e.get('indicator') or e.get('indicator_id') or '')
            if not indicator:continue
            recent.append((age,indicator,e))
        recent.sort(key=lambda t:(t[0],t[1]))
        for age,indicator,e in recent[:8]:
            bucket=_digest_bucket(str(e.get('source') or e.get('source_id') or '')+':'+indicator,24)
            out[f'MACRO.release_{bucket}.recent' if age<=24 else f'MACRO.release_{bucket}.older']=1.0
            actual=num(e.get('first_release_value', e.get('actual_first_release')))
            prior=num(e.get('previous_value',e.get('prior_actual')))
            if actual is not None and prior not in (None,0):
                self._put(out,_score_code('MACRO.release_change_'+bucket,
                                          (actual-prior)/abs(prior),0.10))
            # We do NOT recompute actual-minus-consensus from dubious fields.
            # Future actuals / unknown consensus must remain outside model.py.

    def _analog_news(self,out,var):
        rich=self.ctx.rich.get('news')
        if not isinstance(rich,dict) or not isinstance(rich.get('events'),list):
            raise ContractError('RICH_NEWS_EVENTS_NOT_AVAILABLE')
        seen=set()
        signals=[]
        for e in rich['events']:
            if not isinstance(e,dict):continue
            dt=_event_date(e)
            if dt is None:continue
            if dt>self.ctx.cutoff:raise ContractError('FUTURE_NEWS_IN_CONTEXT')
            age=(self.ctx.cutoff-dt).total_seconds()/3600
            if not 0<=age<=24 or not _passes_var(e,var,age):continue
            event_code=str(e.get('event_type') or '')
            if not event_code or event_code in seen:continue
            seen.add(event_code)
            result=self.analog_index.signal(event_code,self.ctx.cutoff,min_samples=3)
            if result is None:continue
            weight=_weight(e,var,age)
            signals.append((event_code,result['direction'],result['magnitude'],weight,result['sample_count']))
        if not signals:
            self._put(out,_bool_code('ANALOG.enough_history',False))
            return
        self._put(out,_bool_code('ANALOG.enough_history',True))
        den=sum(w for _,_,_,w,_ in signals)
        score=sum(direction*w for _,direction,_,w,_ in signals)/den
        magnitude=sum(mag*w for _,_,mag,w,_ in signals)/den
        self._put(out,_score_code('ANALOG.direction',score,0.40))
        self._put(out,_score_code('ANALOG.magnitude',magnitude,0.40))
        self._put(out,_score_code('ANALOG.known_events',math.log1p(len(signals)),2))
        # Bounded event identities; don't create one neuron per source article.
        for code,_,_,_,_ in sorted(signals)[:6]:
            out['ANALOG.event_'+_digest_bucket(code,16)]=1.0

    def _news(self,out,type,var):
        rich=self.ctx.rich.get('news')
        if not isinstance(rich,dict) or not isinstance(rich.get('events'),list):
            raise ContractError('RICH_NEWS_EVENTS_NOT_AVAILABLE')
        now=self.ctx.cutoff
        eligible=[]
        seen=set()
        for e in rich['events']:
            if not isinstance(e,dict):continue
            dt=_event_date(e)
            if dt is None:continue
            if dt>now:
                raise ContractError('FUTURE_NEWS_IN_CONTEXT')
            age=(now-dt).total_seconds()/3600
            if age>24 or age <0:continue
            ident=str(e.get('event_type') or e.get('cluster_id') or e.get('topic_id') or '')
            if not ident:continue
            # Do not count duplicate copies of the same news/document twice.
            doc=str(e.get('event_id') or e.get('news_id') or e.get('id') or '')
            key=(doc or ident,dt.isoformat())
            if key in seen:continue
            seen.add(key)
            if not _passes_var(e,var,age):continue
            eligible.append((age,ident,e))
        # Keep stable, top 12 events: bounded per-event representation and
        # a tail aggregate; all source events remain in MySQL.
        if var == 7:
            eligible.sort(key=lambda v: (-_weight(v[2],var,v[0]),v[0],v[1]))
        else:
            eligible.sort(key=lambda v: (v[0],v[1]))
        chosen=eligible[:12]
        counts={}
        for age,ident,e in chosen:
            k=_digest_bucket(ident,32)
            counts[k]=counts.get(k,0)+_weight(e,var,age)
        if type in (2,3,4):
            for bucket,val in sorted(counts.items()):
                out[f'NEWS.event_bucket_{bucket}']=min(1.,val/3.0)
                if self._evidence_prefix:
                    from brain_explanations.provenance import native_feature
                    native_feature(self._evidence_prefix+f'NEWS.event_bucket_{bucket}',
                        [e for age,ident,e in chosen if _digest_bucket(ident,32)==bucket],
                        at=self.ctx.cutoff.isoformat(),dataset_version=self.ctx.dataset_version,
                        expression='all_native_bucket_contributors')
        # Encode the quality hypothesis in distinct bounded active codes. This
        # remains meaningful if downstream native ML ignores numeric magnitudes.
        if var == 7 and chosen:
            qual=sum(_weight(ev,7,age) for age,_,ev in chosen)/len(chosen)
            self._put(out,_score_code('NEWS.soft_quality',qual-0.5,0.3))
        n=len(eligible)
        self._put(out,_score_code('NEWS.count',math.log1p(n),3.0))
        self._put(out,_bool_code('NEWS.tail_present',n>len(chosen)))
        self._put(out,_bool_code('NEWS.any',n>0))
        # Existing 147 aggregate features retained to describe all events.
        press_count=sum(x for name,x in self.ctx.features('news.') if name.endswith('count_6h'))
        self._put(out,_score_code('NEWS.volume_6h',math.log1p(max(0,press_count)),3))
        if type in (3,4):
            fresh=sum(1 for age,_,_ in eligible if age<=3)
            self._put(out,_score_code('NEWS.fresh_fraction',fresh/max(n,1),0.5))

    def _gdelt(self,out,type):
        total=sum(x for name,x in self.ctx.features('gdelt.') if name.endswith('count_6h'))
        self._put(out,_score_code('GDELT.events_6h',math.log1p(max(0,total)),5))
        tones=[x for name,x in self.ctx.features('gdelt.') if name.endswith('tone_6h')]
        if tones:self._put(out,_score_code('GDELT.tone',sum(tones)/len(tones),5))
        rich=self.ctx.rich.get('gdelt') or {}
        if not isinstance(rich,dict):raise ContractError('RICH_GDELT_NOT_OBJECT')
        records=rich.get('events',[])
        if not isinstance(records,list):raise ContractError('RICH_GDELT_EVENTS_INVALID')
        # Regional/type detail if explicitly supplied. Never infer missing region.
        buckets=set()
        for e in records:
            if not isinstance(e,dict):continue
            at=_event_date(e)
            if at is None:continue
            if at>self.ctx.cutoff:raise ContractError('FUTURE_GDELT_IN_CONTEXT')
            region=e.get('region') or e.get('country')
            category=e.get('event_type') or e.get('category')
            if region and category:
                buckets.add(_digest_bucket(f'{region}:{category}',16))
        for b in sorted(buckets)[:10]:out['GDELT.event_'+b]=1.0

    def _proxy(self,out,type):
        if self.ctx.feature('proxy.missing') not in (0,0.0):
            self._put(out,_bool_code('FLOW.available',False));return
        self._put(out,_bool_code('FLOW.available',True))
        for name,scale in [('proxy.return',0.01),('proxy.buy_share',0.5),('proxy.delta_eur',1e6)]:
            x=self.ctx.feature(name)
            if x is not None:self._put(out,_score_code('FLOW.'+name.split('.')[1],x,scale))

    def _cftc(self,out,type):
        # Disabled until actual release timestamps are established.
        if self.ctx.feature('cftc.missing') not in (0,0.0):
            self._put(out,_bool_code('CFTC.available',False));return
        self._put(out,_bool_code('CFTC.available',True))

    def _multi_horizon(self,out,groups):
        # Type4 adds slow/fast regime consistency (not merely an alias of type3).
        if 'price' in groups:
            fast=self.ctx.feature('price.return_1h')
            slow=self.ctx.feature('price.return_24h')
            volatility=self.ctx.feature('price.volatility_72h')
            if fast is not None and slow is not None:
                self._put(out,_bool_code('MULTI.price_trend_agree',fast*slow>0))
            if volatility is not None:
                self._put(out,_score_code('MULTI.volatility_72h',volatility,0.007))
        if 'news' in groups:
            n6=sum(x for k,x in self.ctx.features('news.') if k.endswith('count_6h'))
            n24=sum(x for k,x in self.ctx.features('news.') if k.endswith('count_24h'))
            if n24>0:
                self._put(out,_score_code('MULTI.news_recent_share',n6/n24,0.5))
        if 'gdelt' in groups:
            g6=sum(x for k,x in self.ctx.features('gdelt.') if k.endswith('count_6h'))
            g24=sum(x for k,x in self.ctx.features('gdelt.') if k.endswith('count_24h'))
            if g24>0:
                self._put(out,_score_code('MULTI.gdelt_recent_share',g6/g24,0.5))

    def _interactions(self,out,groups):
        if 'news' in groups and 'price' in groups:
            ret=self.ctx.feature('price.return_3h')
            news=sum(x for n,x in self.ctx.features('news.') if n.endswith('count_3h'))
            if ret is not None:
                self._put(out,_score_code('CROSS.news_x_pretrend',ret*math.log1p(news),0.008))
        if 'macro' in groups and 'price' in groups:
            ret=self.ctx.feature('price.return_1h')
            if ret is not None:
                # This interaction uses public past/at-cutoff state only;
                # no future actual-minus-nowcast subtraction in model.py.
                releases = (self.ctx.rich.get('macro') or {}).get('releases', [])
                recent = sum(1 for e in releases if isinstance(e,dict) and _event_date(e) is not None
                             and 0 <= (self.ctx.cutoff-_event_date(e)).total_seconds() <= 24*3600)
                if recent:
                    self._put(out,_score_code('CROSS.macro_x_return',ret*math.log1p(recent),0.003))
        if 'news' in groups and 'gdelt' in groups:
            n=sum(x for k,x in self.ctx.features('news.') if k.endswith('count_6h'))
            g=sum(x for k,x in self.ctx.features('gdelt.') if k.endswith('count_6h'))
            self._put(out,_score_code('CROSS.news_x_gdelt',math.log1p(max(0,n))*math.log1p(max(0,g)),12))
