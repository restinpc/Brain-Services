"""Four-layer transformation, NOT a learner. All values are causal inputs.
Provider/instrument/window identities stay separate. No historical receipt is backdated.
A calendar title is an indicator identity, not proof of a semantic news mechanism.
"""
from __future__ import annotations
from dataclasses import dataclass
from collections import defaultdict, Counter
from bisect import bisect_right
from datetime import timedelta
import hashlib, json, math, statistics
from model100_core import utc,num,ContractError,_passes_var,_weight,_event_date


def h(s,n=12): return hashlib.sha256(str(s).encode('utf-8')).hexdigest()[:n]
def obj(v): return json.loads(v) if isinstance(v,str) else v
def revision_sha(p,q):
    return hashlib.sha256(json.dumps({'data':p,'quality':q},sort_keys=True,separators=(',',':'),default=str,allow_nan=False).encode()).hexdigest()
def signed(v,edge):
    if v is None or not math.isfinite(v):return None
    if abs(v)<edge[0]:return 'flat'
    i=sum(abs(v)>=e for e in edge)
    return ('p' if v>0 else 'n')+str(i)
def mean(a):
    a=[v for v in a if v is not None];return statistics.fmean(a) if a else None

def before_hour(at):
    at=utc(at);t=at.replace(minute=0,second=0,microsecond=0)
    return t-timedelta(hours=1) if t==at else t

@dataclass(frozen=True)
class Regime:
    trend:str
    volatility:str
    # No post-event candle, no invented missing regime.
    spread:str|None=None
    flow:str|None=None


def regime(ctx):
    if ctx is None or ctx.feature('price.stale')!=0:return None
    w=ctx.rich.get('price',{}).get('windows',{}).get('24',{})
    r=num(w.get('movement_atr_ratio'));v=num(w.get('volatility_ratio_previous_24h'))
    if r is None or v is None:return None
    return Regime(signed(r,(.5,2.,5.)), 'low' if v<.75 else 'high' if v>1.5 else 'normal')

@dataclass(frozen=True)
class EventRow:
    key:tuple
    event:object
    end:object
    receipt:object
    payload:dict
    quality:dict
    valid:bool
    revision:str
    @property
    def known(self):return max(self.end,self.receipt)
    @classmethod
    def from_row(cls,r):
        p,q=obj(r['payload_json']),obj(r['quality_json']);a,b,c=map(utc,(r['event_time'],r['window_end'],r['first_received_at_utc']))
        if a>b:raise ContractError('INVALID_EVENT_WINDOW')
        return cls((r['provider'],r['event_key'],r['window_name']),a,b,c,p,q,revision_sha(p,q)==r['revision_sha256'],r['revision_sha256'])
    def sig(self):
        p=self.payload
        if not p.get('event_title') or not p.get('currency') or not p.get('instrument'):return None
        return (self.key[0],self.key[2],p['instrument'],p['currency'],p['event_title'])

class EventBank:
    """Immutable snapshot. Reload via a new instance. Invalid latest revision masks older rows."""
    def __init__(self,rows,*,research_vintage=False):
        self.research_vintage=research_vintage
        self.by=defaultdict(list);self.by_signature=defaultdict(list)
        self.counts=Counter()
        for raw in rows:
            r=EventRow.from_row(raw);self.counts['verified' if r.valid else 'hash_mismatch']+=1
            self.by[r.key].append(r)
            if r.sig():self.by_signature[r.sig()].append(r)
        for a in self.by.values():a.sort(key=lambda r:(r.known,r.receipt,r.revision))
        for a in self.by_signature.values():a.sort(key=lambda r:(r.event,r.known,r.revision))
        self.timeline=sorted((min(a,key=lambda r:r.event).event,k) for k,a in self.by.items())
        self.times=[a for a,_ in self.timeline]
    def latest(self,key,at):
        # Cannot substitute an older valid version for a new invalid version.
        rows=[r for r in self.by.get(key,()) if (r.end if self.research_vintage else r.known)<=at]
        return max(rows,key=lambda r:(r.receipt,r.revision)) if rows else None
    def recent(self,at,hours):
        at=utc(at);lo=bisect_right(self.times,at-timedelta(hours=hours));hi=bisect_right(self.times,at)
        for _,k in self.timeline[lo:hi]:
            r=self.latest(k,at)
            if r and r.valid and r.event<=at and r.event>at-timedelta(hours=hours):yield r
    def analogs(self,event,at,regime_lookup=None,surprise_lookup=None,*,matched=False,lookback_days=365):
        sig=event.sig();a=self.by_signature.get(sig,()) if sig else ()
        target_reg=regime_lookup(event.event) if matched and regime_lookup else None
        target_sur=surprise_lookup(event.key[1],event.event,at) if matched and surprise_lookup else None
        # All four must be known to claim four-layer matching. No silent fallback.
        if matched and (target_reg is None or target_sur is None):return []
        seen=set();out=[]
        for item in a:
            if item.key in seen or item.key[1]==event.key[1] or item.event>=event.event or item.event<event.event-timedelta(days=lookback_days):continue
            seen.add(item.key)
            r=self.latest(item.key,event.event)
            if r is None or not r.valid or r.sig()!=sig or r.end>=event.event or r.quality.get('closed') is not True:continue
            # For a true pre-event reaction map the historical outcome was available before current event.
            if (r.end if self.research_vintage else r.known)>event.event:continue
            if matched:
                if regime_lookup(r.event)!=target_reg:continue
                if surprise_lookup(r.key[1],r.event,event.event)!=target_sur:continue
            val=num(r.payload.get('metrics',{}).get('return_pips'))
            if val is not None:out.append(val)
        return out

class Supplement:
    """Read-only snapshot. Calendar surprises are accepted only from a separately
    certified vintage feed with exact event key, actual/forecast units and clocks.
    Existing mutable brain_calendar is not such a feed.
    """
    def __init__(self,reaction=(),surprise=(),rates=(),calendar_vintages=(),regime_lookup=None,*,research_vintage=False):
        self.research_vintage=research_vintage
        self.reaction=EventBank(reaction,research_vintage=research_vintage);self.surprise=EventBank(surprise,research_vintage=research_vintage)
        self.rates=sorted(rates,key=lambda r:utc(r['window_end_utc']))
        self.vintages=defaultdict(list);self.regime_lookup=regime_lookup
        for r in calendar_vintages:
            if r.get('certified_asof') is True:self.vintages[r['event_key']].append(r)
    def surprise_bucket(self,key,event,cutoff):
        # Only same-unit actual and pre-event forecast with observed receipt clocks.
        valid=[]
        for r in self.vintages.get(key,()):
            if not r.get('unit') or r['unit']!=r.get('forecast_unit') or utc(r['event_time'])!=event:continue
            if not (utc(r['forecast_known_at'])<event<=utc(r['actual_known_at'])<=cutoff):continue
            a,f=num(r.get('actual')),num(r.get('forecast'))
            if a is not None and f is not None:valid.append((utc(r['actual_known_at']),a-f))
        if not valid:return None
        x=max(valid)[1]
        return 'up' if x>0 else 'down' if x<0 else 'equal'
    @staticmethod
    def policy_factors(r,mode):
        p,q=r.payload,r.quality
        if q.get('early_ois_noisy') or q.get('pre_euro_fx'):return None
        if mode=='STRICT_ASOF' and q.get('clock')!='EXACT_SOURCE_LOCAL_TIME':return None
        if not p.get('fit_end') or utc(p['fit_end']).date()>=r.event.date():return None
        if p.get('fit_rows',0)<30:return None
        allowed={('USMPD','Statements'):'GSS2005_SFFED_PRIOR_EVENTS_ONLY',('EA_MPD','Press Release Window'):'GSS2005_EUR_OIS_PRIOR_EVENTS_ONLY'}
        if allowed.get((r.key[0],r.key[2]))!=p.get('surprise_method'):return None
        fac={'percentage_points':100.,'basis_points':1.}.get(p.get('rates_unit'))
        a,b=num(p.get('target_surprise')),num(p.get('path_surprise'))
        if fac is None or a is None or b is None:return None
        return (signed(a*fac,(1,5,15)),signed(b*fac,(1,5,15)))

    @staticmethod
    def policy_return(r):
        # The source records percentage FX change, not pips. Convert percent to bp.
        if r.payload.get('fx_return_unit')!='percent':return None
        x=num(r.payload.get('observed_changes',{}).get('EURUSD'))
        return x*100 if x is not None else None

    def policy_codes(self,out,r,ctx,t):
        k=h((r.key[0],r.key[2]),10); shock=self.policy_factors(r,ctx.mode)
        if shock is None:return
        out['E.'+k+'.policy']=1.
        reg=self.regime_lookup(r.event) if self.regime_lookup else None
        if reg is not None:out['R.'+k+'.'+reg.trend+'.'+reg.volatility]=1.
        obs=self.policy_return(r)
        if obs is not None and t!=1:
            shape=signed(obs,(1,5,15));out['O.'+k+'.bp.'+shape]=1.
            # Joint CURRENT state, not an outcome forecast; window is already closed.
            if reg is not None and t in (3,4):out['J.state.'+h((r.key[0],r.key[2],shock,reg,shape),16)]=1.
        if t not in (1,3,4) or reg is None:return
        old=[]
        for candidate in self.surprise.recent(r.event,365*24):
            if candidate.key[0]!=r.key[0] or candidate.key[2]!=r.key[2] or candidate.key[1]==r.key[1] or candidate.end>=r.event:continue
            if self.policy_factors(candidate,ctx.mode)!=shock:continue
            if self.regime_lookup(candidate.event)!=reg:continue
            v=self.policy_return(candidate)
            if v is not None:old.append(v)
        if len(old)<3:
            out['A.'+k+'.insufficient']=1.;return
        shape=signed(mean(old),(1,5,15))
        out['A.'+k+'.bp.'+shape]=1.
        out['J.hist.'+h((r.key[0],r.key[2],shock,reg,shape),16)]=1.

    def codes(self,ctx,t,var):
        at=ctx.cutoff;out={};
        if self.research_vintage and ctx.mode!='RESEARCH':raise ContractError('RESEARCH_VINTAGE_IN_STRICT_MODE')
        def put(k,x):
            if x is not None:out[k+'.'+x]=1.
        # Layer 1: indicator identity, explicit provider scope. Layer 2: known surprise.
        # Layer 3: last complete price regime. Layer 4: completed outcomes; activity clocks separate.
        latest={}
        for r in self.surprise.recent(at,30*24):
            key=(r.key[0],r.key[2]);old=latest.get(key)
            if old is None or (r.event,r.end,r.receipt)>(old.event,old.end,old.receipt):latest[key]=r
        for r in latest.values():
            p,q=r.payload,r.quality
            if r.key[0] not in ('USMPD','EA_MPD') or q.get('early_ois_noisy') or q.get('pre_euro_fx'):continue
            if not self.policy_factors(r,ctx.mode):continue
            fac={'percentage_points':100.,'basis_points':1.}.get(p.get('rates_unit'))
            if fac is None:continue
            k=h((r.key[0],r.key[2]),10)
            # Keep latest event per provider/window, no pooling statement + conference.
            for f,tag in [('target_surprise','tg'),('path_surprise','pt')]:
                x=num(p.get(f));put('S.'+k+'.'+tag,signed(x*fac if x is not None else None,(1,5,15)))
            self.policy_codes(out,r,ctx,t)
        # MT5 quote features, only closed, matched and received. Quote imbalance != trade delta.
        rr=[r for r in self.rates if r.get('source_id')=='mt5-eurusd-01' and r.get('symbol')=='EURUSD' and r.get('quality')=='MATCHED' and r.get('invalid_quote_count')==0 and at-timedelta(hours=2)<utc(r['window_end_utc'])<=at and utc(r['received_at_utc'])<=at]
        if rr:
            r=max(rr,key=lambda r:(utc(r['window_end_utc']),utc(r['received_at_utc'])))
            for f,scale,edge in [('spread_mean',1e4,(.5,1.5,3)),('realized_volatility',1.,(.0002,.001,.003)),('tick_count',1.,(500,2000,6000))]:
                x=num(r.get(f));put('R.mt5.'+f,signed(x*scale if x is not None else None,edge))
            n,u,d=map(num,(r.get('tick_count'),r.get('up_ticks'),r.get('down_ticks')))
            if n and u is not None and d is not None:put('R.mt5.qimb',signed((u-d)/n,(.05,.2,.5)))
        r=regime(ctx)
        if r:out['R.price.'+r.trend+'.'+r.volatility]=1.
        recent=sorted(self.reaction.recent(at,24),key=lambda r:(-r.event.timestamp(),r.key))
        groups=defaultdict(list)
        for e in recent:
            p,q=e.payload,e.quality;age=(at-e.event).total_seconds()/3600
            # VAR quality/novelty not available for calendar outcomes: don't invent them.
            if var in (4,5) and not _passes_var({},var,age):continue
            if q.get('closed') is not True or not e.sig():continue
            if ctx.mode=='STRICT_ASOF' and q.get('calendar_clock')=='SOURCE_EPOCH_MS_NOT_INDEPENDENTLY_CERTIFIED':continue
            if not ((e.key[0] in ('BINANCE_TRADES','BINANCE_AGG') and p.get('instrument')=='EURUSDT' and p.get('volume_scope')=='BINANCE_SPOT_ONLY') or ((e.key[0]=='DUKASCOPY' or e.key[0].startswith('MT5')) and p.get('instrument')=='EURUSD' and p.get('source_kind')=='QUOTE')):continue
            groups[(e.key[0],e.key[2],p['instrument'])].append(e)
        # Deliberately cap group counts and keep horizons deterministic, not weighted by future performance.
        for key,events in sorted(groups.items())[:12]:
            e=events[0];k=h(key,10);m=e.payload.get('metrics',{})
            out['E.'+h(e.sig(),10)]=1.
            if t!=1:
                for name,tag,edge in [('return_pips','ret',(1,5,15)),('range_pips','rng',(1,5,15)),('signed_volume_delta','vd',(1000,10000,100000)),('observation_count','n',(10,100,1000)),('spread_ratio','spr',(1,2,4)),('time_to_high_s','th',(60,300,1800)),('time_to_low_s','tl',(60,300,1800)),('max_up_pips','up',(1,5,15)),('max_down_pips','dn',(1,5,15)),('efficiency','eff',(.1,.4,.7)),('direction_changes','ch',(1,5,20))]:
                    if name=='signed_volume_delta' and e.payload.get('volume_scope')!='BINANCE_SPOT_ONLY':continue
                    put('O.'+k+'.'+tag,signed(num(m.get(name)),edge))
                if isinstance(m.get('reversal'),bool):out['O.'+k+'.rev'+str(int(m['reversal']))]=1.
            if t in (3,4):
                reg=self.regime_lookup(e.event) if self.regime_lookup else None
                sur=self.surprise_bucket(e.key[1],e.event,at)
                ret=signed(num(m.get('return_pips')),(1,5,15))
                if reg is not None and sur is not None and ret is not None:
                    out['J.state.'+h((e.sig(),sur,reg,ret),16)]=1.
            if t in (1,3,4):
                # t1 exact mechanism identity; t3/t4 four layers, requires certified surprise + regime.
                a=self.reaction.analogs(e,at,self.regime_lookup,self.surprise_bucket,matched=t in (3,4))
                if len(a)>=3:
                    if t in (3,4):
                        reg=self.regime_lookup(e.event) if self.regime_lookup else None
                        sur=self.surprise_bucket(e.key[1],e.event,at)
                        if reg is not None and sur is not None:
                            shape=signed(mean(a),(1,5,15));out['J.hist.'+h((e.sig(),sur,reg,shape),16)]=1.
                    put('A.'+k+'.ret',signed(mean(a),(1,5,15)))
                    put('A.'+k+'.dir',signed(sum((v>0)-(v<0) for v in a)/len(a),(.15,.4,.7)))
                else:out['A.'+k+'.insufficient']=1.
        # Finite active key universe: hashes of source/window/indicator, never document IDs or time.
        return out
