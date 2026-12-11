"""Causal MQL factor provider derived from archived Brain-Services/42/model.py.
Preserves Model42 context classification and code spelling; no trained ML universe.
FullDate is only an assumed release time unless a verified available_at is supplied.
"""
from bisect import bisect_left, bisect_right
from collections import defaultdict, OrderedDict
from datetime import datetime
import math
import threading

FORECAST={'UNKNOWN':'X','BEAT':'B','MISS':'M','INLINE':'I'}
SURPRISE={'UNKNOWN':'X','UP':'U','DOWN':'D','FLAT':'F'}
REVISION={'NONE':'N','FLAT':'T','UP':'U','DOWN':'D','UNKNOWN':'X'}
IMPORTANCE={'high':'H','medium':'M','low':'L','none':'N'}

def number(v):
    try:
        f=float(v)
        return f if math.isfinite(f) else None
    except (TypeError,ValueError,OverflowError): return None

def relative(actual, reference, threshold=.01, up='UP',down='DOWN',flat='FLAT'):
    a,b=number(actual),number(reference)
    if a is None or b is None: return 'UNKNOWN'
    if b==0: return up if a>0 else down if a<0 else flat
    pct=(a-b)/abs(b)
    return up if pct>threshold else down if pct< -threshold else flat

def classify(forecast,previous,old_previous,actual):
    fc=number(forecast)
    forecast_dir='UNKNOWN' if fc is None or fc==0 else relative(actual,fc,up='BEAT',down='MISS',flat='INLINE')
    surprise_dir=relative(actual,previous)
    old,prev=number(old_previous),number(previous)
    revision_dir='NONE' if old is None or old==0 or prev is None else 'FLAT' if prev==old else relative(prev,old)
    return forecast_dir,surprise_dir,revision_dir

def weight_code(key,shift=None):
    eid,c,imp,f,s,r=key
    base=f'E{eid}_{c}_{IMPORTANCE.get(imp,"N")}_{FORECAST.get(f,"X")}_{SURPRISE.get(s,"X")}_{REVISION.get(r,"X")}_0'
    return base if shift is None else f'{base}_{shift}'

def timestamp(dt):
    if not isinstance(dt,datetime): raise ValueError(f'Invalid MQL timestamp: {dt!r}')
    return float(dt.timestamp())

class FeatureIndex:
    def __init__(self, dataset, *, availability='full_date_assumed', lag_seconds=0, shift_window=12, min_repeats=2, cache_rows=50000):
        if availability not in ('full_date_assumed','strict') or lag_seconds<0 or shift_window<0 or min_repeats<2: raise ValueError('invalid MQL availability/window configuration')
        self.source=dataset; self.window=shift_window; self.min_repeats=min_repeats; self.cache_rows=cache_rows
        self.cache=OrderedDict(); self._cache_lock=threading.Lock(); rows=[]; seen={}; occurrences=defaultdict(list)
        for row in dataset:
            if row.get('event_type') in (2,'2'): continue
            eid=row.get('event_id'); currency=row.get('currency_code')
            if eid is None or not currency or number(row.get('actual_value')) is None: continue
            event=timestamp(row.get('event_time') or row.get('date'))
            avail=row.get('available_at')
            if availability=='strict' and avail is None: raise ValueError('EML strict point-in-time mode requires actual available_at for every event')
            available=max(event,timestamp(avail) if avail is not None else event)+lag_seconds
            key=(int(eid),str(currency),str(row.get('importance') or 'none').lower(),*classify(row.get('forecast_value'),row.get('previous_value'),row.get('old_previous_value'),row.get('actual_value')))
            ident=(event,key)
            # Duplicate copies of a publication do not create an extra repeat.
            if ident in seen:
                seen[ident]=min(seen[ident],available)
            else: seen[ident]=available
        for (event,key),available in seen.items():
            rows.append((event,available,key)); occurrences[key].append(available)
        rows.sort(); self.events=rows; self.times=[r[0] for r in rows]
        self.occurrences={k:sorted(v) for k,v in occurrences.items()}

    def features(self, decision, unit):
        key=(decision,unit)
        with self._cache_lock:
            old=self.cache.get(key)
            if old is not None:
                self.cache.move_to_end(key); return old
        lo=bisect_left(self.times,decision-self.window*unit); hi=bisect_right(self.times,decision)
        result={}
        for event,available,ctx in self.events[lo:hi]:
            if available>decision: continue
            # Match default Model42 recurring-context universe, but use only
            # repetitions already available at this decision time.
            if bisect_right(self.occurrences[ctx],decision)<self.min_repeats: continue
            shift=int(round((decision-event)/unit))
            if not 0<=shift<=self.window: continue
            result[weight_code(ctx)]=1.
            result[weight_code(ctx,shift)]=1.
        with self._cache_lock:
            self.cache[key]=result
            if len(self.cache)>self.cache_rows: self.cache.popitem(last=False)
        return result
