"""Incremental as-of pattern statistics, owned by B1.

Sources and prices are immutable versions. A new version never overwrites an old
decision's evidence. Source corrections invalidate only dependent pattern states;
price corrections invalidate the instrument's states. Reads never scan datasets.
"""
from bisect import bisect_right, insort
from collections import OrderedDict
from dataclasses import dataclass
from datetime import timedelta
import math
from .contracts import EvidenceError, digest, number, utc


class Prefix:
    def __init__(self):
        self.observations=[]; self.times=[]; self.sums=[0.0]
        self.ups=[0]; self.downs=[0]; self.flats=[0]; self.sorted_values=[]
        self.periods={};self.latest=[];self.unavailable=[0]

    def append(self, row):
        if self.times and row['known_at']<self.times[-1]:
            raise EvidenceError('out-of-order prefix append')
        value=row['change_pct']; self.times.append(row['known_at']);self.observations.append(row)
        self.sums.append(self.sums[-1]+value)
        self.ups.append(self.ups[-1]+int(value>0));self.downs.append(self.downs[-1]+int(value<0));self.flats.append(self.flats[-1]+int(value==0))
        insort(self.sorted_values,value)
        self.latest.append(max(row['outcome_at'],self.latest[-1]) if self.latest else row['outcome_at'])
        self.unavailable.append(self.unavailable[-1]+int(not row['available_at_entry']))
        period=f'{row["at"].year}-H{1 if row["at"].month<=6 else 2}'
        p=self.periods.setdefault(period,{'times':[],'sum':[0.0],'up':[0],'down':[0],'flat':[0]})
        p['times'].append(row['known_at']);p['sum'].append(p['sum'][-1]+value)
        for name,condition in [('up',value>0),('down',value<0),('flat',value==0)]:p[name].append(p[name][-1]+int(condition))

    def read(self, cutoff, outcome_cutoff=None):
        n=bisect_right(self.times,cutoff)
        if n and outcome_cutoff and self.latest[n-1]>outcome_cutoff:
            # Historical backfill only, never the live point-read path. A frozen
            # result is persisted once for the exact two-dimensional cutoff.
            filtered=Prefix()
            for row in self.observations[:n]:
                if row['outcome_at']<=outcome_cutoff:filtered.append(row)
            return filtered.read(cutoff)
        if not n:
            return {'n':0,'up':0,'down':0,'flat':0,'mean_pct':None,'median_pct':None}
        # Current-prefix requests use the maintained median; older prefixes are
        # computed once in precompute, then persisted by exact cutoff key.
        values=self.sorted_values if n==len(self.times) else sorted(x['change_pct'] for x in self.observations[:n])
        mid=n//2;median=values[mid] if n%2 else (values[mid-1]+values[mid])/2
        periods={}
        for key,p in self.periods.items():
            count=bisect_right(p['times'],cutoff)
            if count:periods[key]={'n':count,'up':p['up'][count],'down':p['down'][count],'flat':p['flat'][count],'mean_pct':p['sum'][count]/count}
        return {'n':n,'up':self.ups[n],'down':self.downs[n],'flat':self.flats[n],
                'mean_pct':self.sums[n]/n,'median_pct':median,'periods':periods,
                'latest_outcome_at':self.latest[n-1].isoformat(),
                'unavailable_at_entry':self.unavailable[n],
                'examples':[serial_row(r) for r in self.observations[:min(n,3)]]}


def serial_row(row):
    return {k:(v.isoformat() if hasattr(v,'isoformat') else v) for k,v in row.items()}


@dataclass(frozen=True)
class Price:
    value: float
    available_at: object
    version: str


class HistoricalIndex:
    def __init__(self, namespace, *, horizons=(1,3,6,12,24), owner=True):
        self.namespace=namespace;self.horizons=tuple(horizons);self.owner=owner
        self.postings={};self.prices={};self.source_versions={};self.price_versions={}
        self.patterns=OrderedDict();self.cache=OrderedDict();self.revision=0
        self.max_patterns=128;self.max_cache=256;self.price_accumulators={}
        self.observation_limit=100000
        self.price_blocks={};self.dirty_price_blocks={}
        self.minimum_replay_at=None
        self.feature_versions={}

    def reconcile_feature(self,feature,version,rows,observed_at):
        if self.feature_versions.get(feature)==version:return False
        rows=list(rows);wanted={r['source_ref'] for r in rows}
        removed=[{'feature':feature,'source_ref':ref,'version':'deleted-'+str(version),
                  'deleted':True,'observed_at':observed_at}
                 for code,ref in self.source_versions if code==feature and ref not in wanted]
        self.update_sources(rows+removed);self.feature_versions[feature]=version
        return True

    def update_sources(self, updates):
        if not self.owner:raise EvidenceError('child cannot compute shared evidence')
        updates=list(updates)
        touched=set();corrections=set();new_slots=set()
        # Validate before mutating any live index.
        for update in updates:
            for name in ('feature','source_ref','version'):
                if not isinstance(update.get(name),str) or not update[name]:
                    raise EvidenceError('invalid source '+name)
            utc(update.get('available_at') or update.get('observed_at'))
            if not update.get('deleted') and utc(update['slot'])<utc(update['event_at']):
                raise EvidenceError('source predicate precedes event')
            if not update.get('deleted'):utc(update['available_at'])
        for update in updates:
            code=update['feature']; ref=update['source_ref']; version=update['version']
            ident=(code,ref);old=self.source_versions.get(ident)
            if old and old['version']==version:continue
            if old:
                corrections.add(code)
                boundary=utc(update.get('available_at') or update['observed_at'])
                self.minimum_replay_at=max(self.minimum_replay_at,boundary) if self.minimum_replay_at else boundary
                slot=old['slot'];bucket=self.postings[code][slot];bucket.pop(ref,None)
                if not bucket:del self.postings[code][slot]
            touched.add(code)
            if update.get('deleted'):
                self.source_versions.pop(ident,None);continue
            slot=utc(update['slot']);event=utc(update['event_at']);available=utc(update['available_at'])
            new_slots.add(slot)
            if slot<event:raise EvidenceError('source predicate precedes event')
            row={'slot':slot,'event_at':event,'available_at':available,'version':version,'source_ref':ref}
            self.postings.setdefault(code,{}).setdefault(slot,{})[ref]=row;self.source_versions[ident]=row
        if touched:
            self.revision+=1;self.cache.clear()
            for key,state in list(self.patterns.items()):
                if set(state['features'])&touched:
                    if set(state['features'])&corrections:
                        state['dirty']=True
                    else:
                        state['pending'].update(t for t in new_slots if all(t in self.postings.get(f,{}) for f in state['features']))
        return touched

    def update_prices(self, instrument, updates):
        if not self.owner:raise EvidenceError('child cannot write shared evidence')
        updates=list(updates)
        for update in updates:
            if not isinstance(update.get('version'),str) or not update['version']:
                raise EvidenceError('invalid price version')
            if number(update['value'])<=0 or utc(update['available_at'])<utc(update['at']):
                raise EvidenceError('invalid price availability')
        prices=self.prices.setdefault(instrument,{})
        changed=False;correction=False
        for update in updates:
            at=utc(update['at']);value=number(update['value']);available=utc(update['available_at'])
            if value<=0 or available<at:raise EvidenceError('invalid price availability')
            old=prices.get(at)
            if old and old.version==update['version']:continue
            accumulator=self.price_accumulators.get(instrument,0)
            if old:accumulator^=int(digest([at.isoformat(),old.version]),16)
            accumulator^=int(digest([at.isoformat(),update['version']]),16)
            self.price_accumulators[instrument]=accumulator
            correction|=old is not None
            if old:
                self.minimum_replay_at=max(self.minimum_replay_at,available) if self.minimum_replay_at else available
            prices[at]=Price(value,available,update['version']);changed=True
            block=int(at.timestamp())//(500*3600)
            self.price_blocks.setdefault(instrument,{}).setdefault(block,set()).add(at)
            self.dirty_price_blocks.setdefault(instrument,set()).add(block)
        if changed:
            self.revision+=1;self.price_versions[instrument]=digest(['price-set-v2',len(prices),format(self.price_accumulators[instrument],'064x')]);self.cache.clear()
            for state in self.patterns.values():
                if state['instrument']==instrument and correction:state['dirty']=True

    def precompute(self, features, instrument, cutoff, *, parameters_hash, dataset_version, outcome_cutoff=None):
        if not self.owner:raise EvidenceError('children must read published artifacts')
        features=tuple(sorted(set(features)));cutoff=utc(cutoff);outcome_cutoff=utc(outcome_cutoff) if outcome_cutoff else cutoff
        if not features:raise EvidenceError('empty pattern')
        if self.minimum_replay_at and cutoff<self.minimum_replay_at:
            raise EvidenceError('historical corrections require the original frozen artifact')
        key=digest([self.namespace,features,instrument,parameters_hash,self.horizons])
        cache_key=self.cache_identity(features,instrument,cutoff,parameters_hash=parameters_hash,dataset_version=dataset_version,outcome_cutoff=outcome_cutoff)
        if cache_key in self.cache:
            self.cache.move_to_end(cache_key);return self.cache[cache_key]
        state=self.patterns.get(key)
        if state is None or state['dirty']:
            state={'features':features,'instrument':instrument,'dirty':False,
                   'seen':{h:set() for h in self.horizons},'prefix':{h:Prefix() for h in self.horizons},'pending':None}
            self.patterns[key]=state
            retired=set()
            while len(self.patterns)>self.max_patterns:
                _,removed=self.patterns.popitem(last=False);retired.update(removed['features'])
            retained={f for pattern in self.patterns.values() for f in pattern['features']}
            for feature in retired-retained:
                if feature in self.postings:
                    del self.postings[feature];self.feature_versions.pop(feature,None)
                    for ident in [i for i in self.source_versions if i[0]==feature]:del self.source_versions[ident]
        self.patterns.move_to_end(key)
        groups=[self.postings.get(f,{}) for f in features];groups.sort(key=len)
        if state['pending'] is None:
            state['pending']={t for t in groups[0] if all(t in g for g in groups[1:])}
        slots=sorted(state['pending'])
        prices=self.prices.get(instrument,{})
        # Bound retained historical rows across all combinations, not just the
        # number of keys. Large datasets must not multiply RAM by 128 patterns.
        added=sum(1 for h in self.horizons for start in slots if start not in state['seen'][h]
                  and start+timedelta(hours=h)<=outcome_cutoff and start in prices and start+timedelta(hours=h) in prices)
        count=lambda s:sum(len(p.observations) for p in s['prefix'].values())
        if count(state)+added>self.observation_limit:raise EvidenceError('historical observation memory budget exceeded')
        while sum(count(s) for s in self.patterns.values())+added>self.observation_limit:
            victim=next(k for k in self.patterns if k!=key);removed=self.patterns.pop(victim)
            retained={f for pattern in self.patterns.values() for f in pattern['features']}
            for f in set(removed['features'])-retained:
                self.postings.pop(f,None);self.feature_versions.pop(f,None)
                for ident in [i for i in self.source_versions if i[0]==f]:del self.source_versions[ident]
        for h in self.horizons:
            new=[]
            for start in slots:
                if start in state['seen'][h]:continue
                end=start+timedelta(hours=h);entry=prices.get(start);exit=prices.get(end)
                if end>outcome_cutoff:continue
                if entry is None or exit is None:continue
                # Existence conjunction: one already-known witness per feature.
                # A later duplicate cannot move an old observation into the future.
                refs=[min(g[start].values(),key=lambda r:(r['available_at'],r['source_ref'])) for g in groups]
                # Deduplicated slot includes all contributors. A first-seen after
                # entry is descriptive hindsight, never a tradable ex-ante signal.
                known=max([end,entry.available_at,exit.available_at]+[r['available_at'] for r in refs])
                if known>cutoff:continue
                new.append({'at':start,'outcome_at':end,'known_at':known,
                            'change_pct':(exit.value/entry.value-1)*100,
                            'available_at_entry':all(r['available_at']<=start for r in refs),
                            'source_refs':sorted({r['source_ref'] for r in refs})})
            new.sort(key=lambda r:r['known_at'])
            prefix=state['prefix'][h]
            if new and prefix.times and new[0]['known_at']<prefix.times[-1]:
                # Late arrivals/corrections are reconciled in precompute only.
                rows=prefix.observations+new;rows.sort(key=lambda r:r['known_at']);prefix=Prefix();state['prefix'][h]=prefix
                for row in rows:prefix.append(row)
            else:
                for row in new:prefix.append(row)
            state['seen'][h].update(r['at'] for r in new)
        state['pending'].difference_update(t for t in slots if all(t in state['seen'][h] for h in self.horizons))
        result={'key':cache_key,'namespace':self.namespace,'dataset_version':dataset_version,
                'parameters_hash':parameters_hash,'price_version':self.price_versions.get(instrument),
                'population_ref':digest([features,'exact_shifted_source_intersection']), 'outcome_cutoff':outcome_cutoff.isoformat(),
                'role':'retrospective_replay','fidelity':'exact_source_predicate','cutoff':cutoff.isoformat(),
                'features':features,'instrument':instrument,
                'horizons':{str(h):state['prefix'][h].read(cutoff,outcome_cutoff) for h in self.horizons}}
        self.cache[cache_key]=result
        while len(self.cache)>self.max_cache:self.cache.popitem(last=False)
        return result

    def cache_identity(self,features,instrument,cutoff,*,parameters_hash,dataset_version,outcome_cutoff=None):
        features=tuple(sorted(set(features)))
        key=digest([self.namespace,features,instrument,parameters_hash,self.horizons])
        return digest([key,dataset_version,self.price_versions.get(instrument),utc(cutoff).isoformat(),utc(outcome_cutoff or cutoff).isoformat()])

    def read(self, key):
        # This is the request/child path; no data traversal or model invocation.
        if key not in self.cache:raise EvidenceError('pattern not precomputed')
        return self.cache[key]
