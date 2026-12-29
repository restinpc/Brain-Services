"""Observed EURUSD bid/ask and Binance EURUSDT trade event outcomes.

Binance is a separate venue/instrument, not global spot FX volume. Quoted sizes
are never traded volume. Missing coverage creates missing labels, never zeros.
"""
from __future__ import annotations
import bisect
import csv
import gzip
import io
import itertools
import json
import math
import os
import subprocess
import tempfile
import urllib.error
import urllib.parse
import zipfile
import xml.etree.ElementTree as ET
from datetime import datetime,timedelta,timezone
from pathlib import Path
from event_dataset_common import now,fetch,save_original,state,get_state,write_rows,cli

TABLE='vlad_reaction_labels'
S3='https://s3-ap-northeast-1.amazonaws.com/data.binance.vision'
FIXED=(1,5,10,30,60,300,900,3600,14400,86400)
ACTIVITY=(('observations',100),('observations',1000),('price_path_pips',10),
          ('price_path_pips',50),('volume',10000),('volume',100000),('notional',10000))

def trade(row):
    # Official individual-trade archive: id,price,qty,quoteQty,time,isBuyerMaker,isBestMatch.
    if not row or not row[0].isdigit():return None
    ident,p,q,quote,stamp,maker=row[:6];stamp=int(stamp)
    divisor=1_000_000 if stamp>=10**14 else 1000
    p,q,quote=float(p),float(q),float(quote)
    if not all(math.isfinite(x) for x in (p,q,quote)) or min(p,q,quote)<=0:raise ValueError('bad trade')
    if maker.lower() not in ('true','false'):raise ValueError('bad aggressor flag')
    return dict(id=int(ident),t=datetime.fromtimestamp(stamp/divisor,timezone.utc).replace(tzinfo=None),
                p=p,q=q,notional=quote,side=-1 if maker.lower()=='true' else 1,n=1,bid=None,ask=None)

def parse_binance_csv(body):
    return [v for r in csv.reader(io.StringIO(body.decode('utf-8-sig'))) if (v:=trade(r)) is not None]

def archive_trades(stream):
    # Publisher archives can contain overlapping, out-of-order export chunks.
    # External sorting bounds RAM; remove only identical complete rows.
    # Conflicting rows with the same ID survive and fail the continuity guard.
    with tempfile.TemporaryFile() as raw:
        import shutil
        shutil.copyfileobj(stream,raw);raw.seek(0)
        proc=subprocess.Popen(['sort','-S','64M','-t,','-k1,1n'],stdin=raw,stdout=subprocess.PIPE,text=True,encoding='utf-8-sig',env=dict(os.environ,LC_ALL='C'))
        try:
            previous=None
            for row in csv.reader(proc.stdout):
                if row==previous:continue
                previous=row
                value=trade(row)
                if value is not None:yield value
            if proc.wait()!=0:raise ValueError('archive sort failed')
        finally:
            proc.stdout.close()
            if proc.poll() is None:proc.terminate()
            proc.wait()

def activity_end(rows,event,kind,threshold):
    total=0.;last=None
    for r in rows:
        if r['t']<event:continue
        if kind=='observations':value=r.get('n',1)
        elif kind=='volume':
            if r.get('q') is None:return None
            value=r['q']
        elif kind=='notional':
            if r.get('notional') is None:return None
            value=r['notional']
        elif kind=='price_path_pips':value=abs(r['p']-last)*10000 if last is not None else 0
        else:raise ValueError('unknown activity clock')
        total+=value;last=r['p']
        if total>=threshold:return r['t']
    return None

def measure(rows,event,end,kind,max_baseline_age=60):
    pre=[r for r in rows if r['t']<event]
    post=[r for r in rows if event<=r['t']<=end]
    baseline=pre[-1] if pre and (event-pre[-1]['t']).total_seconds()<=max_baseline_age else None
    keys=('return_pips','return_log','max_up_pips','max_down_pips','range_pips','realized_variance',
          'absolute_path_pips','efficiency','time_to_high_s','time_to_low_s','spread_mean_pips',
          'spread_max_pips','spread_before_pips','spread_ratio','volume','notional',
          'signed_volume_delta','buy_volume','sell_volume','vwap','observation_count','reversal',
          'direction_changes','return_bps')
    out={k:None for k in keys};out['baseline_age_s']=(event-baseline['t']).total_seconds() if baseline else None
    if not post:return out
    high=max(post,key=lambda r:r['p']);low=min(post,key=lambda r:r['p'])
    out.update(range_pips=(high['p']-low['p'])*10000,
        time_to_high_s=(high['t']-event).total_seconds(),time_to_low_s=(low['t']-event).total_seconds(),
        observation_count=sum(r.get('n',1) for r in post))
    spreads=[(r['ask']-r['bid'])*10000 for r in post if r.get('bid') is not None and r.get('ask') is not None]
    if spreads:
        out.update(spread_mean_pips=sum(spreads)/len(spreads),spread_max_pips=max(spreads))
        if baseline and baseline.get('bid') is not None and baseline.get('ask') is not None:
            before=(baseline['ask']-baseline['bid'])*10000
            out.update(spread_before_pips=before,spread_ratio=max(spreads)/before if before>0 else None)
    if kind=='TRADE' and all(r.get('q') is not None and r.get('side') in (-1,1) for r in post):
        buy=sum(r['q'] for r in post if r['side']==1);sell=sum(r['q'] for r in post if r['side']==-1)
        vol=buy+sell
        out.update(volume=vol,buy_volume=buy,sell_volume=sell,signed_volume_delta=buy-sell,
                   notional=sum(r.get('notional',r['q']*r['p']) for r in post),
                   vwap=sum(r['p']*r['q'] for r in post)/vol if vol else None)
    if not baseline:return out
    p0=baseline['p'];prices=[p0]+[r['p'] for r in post]
    changes=[b-a for a,b in zip(prices,prices[1:])];path=sum(abs(x) for x in changes)*10000
    high=max(post,key=lambda r:r['p']);low=min(post,key=lambda r:r['p']);net=prices[-1]-p0
    out.update(return_pips=net*10000,return_log=math.log(prices[-1]/p0),return_bps=net/p0*10000,
        max_up_pips=max(0.,high['p']-p0)*10000,max_down_pips=min(0.,low['p']-p0)*10000,
        range_pips=(high['p']-low['p'])*10000,absolute_path_pips=path,
        efficiency=abs(net)*10000/path if path else 0.,
        realized_variance=sum(math.log(b/a)**2 for a,b in zip(prices,prices[1:])),
        time_to_high_s=(high['t']-event).total_seconds(),time_to_low_s=(low['t']-event).total_seconds(),
        observation_count=sum(r.get('n',1) for r in post),
        direction_changes=sum(a*b<0 for a,b in zip([x for x in changes if x],[x for x in changes if x][1:])),
        reversal=bool((prices[1]-p0)*net<0))
    return out

def calendar_events(db,start,end):
    # Existing calendar stores epoch MILLISECONDS, not seconds. Retain its
    # original ID and flag historical timestamps/figures as current vintage.
    c=db.cursor();c.execute('''SELECT Id,ReleaseDate,EventName,CurrencyCode,TimeMode
       FROM brain_calendar WHERE FullDate>=%s AND FullDate<%s
       AND CurrencyCode IN ('USD','EUR') AND ReleaseDate IS NOT NULL AND TimeMode=0''',(start,end))
    result=[]
    for ident,stamp,title,currency,mode in c:
        t=datetime.fromtimestamp(stamp/1000,timezone.utc).replace(tzinfo=None)
        if start<=t<end:result.append((str(ident),t,title,currency))
    c.close();return result

def build_labels(db,rows,provider,instrument,kind,start,end,raw_sha,source_identity=None):
    if not rows:return 0
    rows.sort(key=lambda r:(r['t'],r.get('id',0)))
    times=[r['t'] for r in rows];events=calendar_events(db,start,end);out=[]
    for key,event,title,currency in events:
        # Bound source range for each event rather than scanning a month.
        lo=bisect.bisect_left(times,event-timedelta(seconds=60));hi=bisect.bisect_right(times,event+timedelta(days=1))
        span=rows[lo:hi]
        windows=[('time_'+str(s)+'s',event+timedelta(seconds=s)) for s in FIXED]
        for clock,threshold in ACTIVITY:
            if kind=='QUOTE' and clock in ('volume','notional'):continue
            windows.append((clock+'_'+str(threshold),activity_end(span,event,clock,threshold)))
        for name,finish in windows:
            closed=finish is not None and finish<=rows[-1]['t'] and finish<=now()
            window_rows=rows[lo:bisect.bisect_right(times,finish,lo,hi)] if finish is not None else span
            post=[r for r in window_rows if r['t']>=event]
            # Time windows need a quote/trade close enough to the endpoint.
            # Sparse trading must not masquerade as an observed exact return.
            stale=(finish-post[-1]['t']).total_seconds() if finish and post else None
            usable=closed and stale is not None and stale<=60
            coverage_reason=None
            if finish is None:
                coverage_reason='ACTIVITY_THRESHOLD_NOT_REACHED_WITHIN_24H' if rows[-1]['t']>=event+timedelta(days=1) else 'ACTIVITY_HORIZON_NOT_YET_AVAILABLE'
            elif finish>now():coverage_reason='WINDOW_NOT_YET_CLOSED'
            elif finish>rows[-1]['t']:coverage_reason='SOURCE_HORIZON_NOT_YET_AVAILABLE'
            elif not post:coverage_reason='NO_POST_EVENT_OBSERVATIONS'
            elif stale>60:coverage_reason='NO_OBSERVATION_WITHIN_60S_OF_ENDPOINT'
            metrics=measure(window_rows,event,finish,kind) if usable else {k:None for k in measure([],event,event,kind)}
            missing={}
            volume_metrics={'volume','notional','signed_volume_delta','buy_volume','sell_volume','vwap'}
            spread_metrics={'spread_mean_pips','spread_max_pips','spread_before_pips','spread_ratio'}
            for metric,value in metrics.items():
                if value is not None:continue
                if metric in volume_metrics and kind=='QUOTE':reason='QUOTE_FEED_NO_TRADED_VOLUME'
                elif metric in spread_metrics and kind=='TRADE':reason='TRADE_FEED_NO_BID_ASK'
                elif not usable:reason=coverage_reason
                elif metrics['baseline_age_s'] is None:reason='NO_PRE_EVENT_BASELINE_WITHIN_60S'
                elif metric=='spread_ratio':reason='ZERO_OR_MISSING_BASELINE_SPREAD'
                elif metric=='vwap':reason='ZERO_OR_MISSING_TRADED_VOLUME'
                else:reason='SOURCE_FIELD_UNAVAILABLE'
                missing[metric]=reason
            out.append(dict(provider=provider,event_key='brain_calendar:'+key,window=name,event_time=event,
                window_end=finish or event+timedelta(days=1),payload={'instrument':instrument,'source_kind':kind,
                  'event_title':title,'currency':currency,'metrics':metrics,'source_sha256':raw_sha,
                  'source_identity':source_identity,
                  'volume_unit':'EUR' if kind=='TRADE' else None,'notional_unit':'USDT' if kind=='TRADE' else None,
                  'volume_scope':'BINANCE_SPOT_ONLY' if kind=='TRADE' else None},
                quality={'closed':closed,'usable':usable and metrics['baseline_age_s'] is not None,'endpoint_age_s':stale,'historical_vintage':True,
                  'missing_reason':None if usable and metrics['baseline_age_s'] is not None else coverage_reason if not usable else 'NO_PRE_EVENT_BASELINE_WITHIN_60S',
                  'metric_missing_reasons':missing,
                  'trade_direction':'EXCHANGE_AGGRESSOR' if kind=='TRADE' else None,
                  'calendar_clock':'SOURCE_EPOCH_MS_NOT_INDEPENDENTLY_CERTIFIED'}))
    return write_rows(db,TABLE,out)

def listing(prefix):
    names=[];token=None;ns={'s':'http://s3.amazonaws.com/doc/2006-03-01/'}
    while True:
        query={'list-type':'2','prefix':prefix,'max-keys':'1000'}
        if token:query['continuation-token']=token
        body,_=fetch(S3+'?'+urllib.parse.urlencode(query),5_000_000)
        root=ET.fromstring(body)
        for entry in root.findall('s:Contents',ns):
            key=entry.findtext('s:Key',namespaces=ns)
            if key.endswith('.zip'):names.append((key,int(entry.findtext('s:Size',namespaces=ns))))
        token=root.findtext('s:NextContinuationToken',namespaces=ns)
        if not token:return names

def cache_binance_archive(key,size):
    from event_dataset_common import safe_path,canonical
    import hashlib
    pointer=safe_path('binance-archive-index',key,'.json')
    if pointer.exists():
        meta=json.loads(pointer.read_text());body=Path(meta['path']).read_bytes()
        if hashlib.sha256(body).hexdigest()!=meta['sha256']:raise ValueError('cached Binance digest mismatch')
        return body,meta
    # Same official public bucket as the inventory. On B1 the CloudFront
    # hostname stalls mid-body; direct S3 returns the complete, checksummed file.
    url=S3+'/'+key
    body,_=fetch(url,max(size+1024,1_000_000));checksum,_=fetch(url+'.CHECKSUM',4096)
    sha=hashlib.sha256(body).hexdigest()
    if checksum.decode().split()[0].lower()!=sha:raise ValueError('Binance archive checksum mismatch')
    sha,path=save_original('BINANCE_EURUSDT_TRADES',body)
    meta={'url':url,'path':path,'sha256':sha,'first_received_at_utc':str(now()),'bytes':len(body)}
    pointer.parent.mkdir(parents=True,exist_ok=True)
    from shared.model100_h1_features import _atomic
    _atomic(pointer,canonical(meta).encode());return body,meta

def select_binance_trade_csv(archive,key):
    """Select the expected trade CSV, tolerating identical publisher duplicates."""
    archive_name=key.rsplit('/',1)[-1]
    if not archive_name.lower().endswith('.zip'):
        raise ValueError('unexpected Binance archive key')
    expected=archive_name[:-4]+'.csv'
    csv_infos=[item for item in archive.infolist()
               if not item.is_dir() and item.filename.lower().endswith('.csv')]
    matches=[item for item in csv_infos if item.filename.rsplit('/',1)[-1]==expected]
    if not matches or len(matches)!=len(csv_infos):
        raise ValueError('archive must contain only the expected trade CSV')
    identity={(item.file_size,item.CRC) for item in matches}
    if len(identity)!=1:
        raise ValueError('conflicting duplicate trade CSV entries')
    # Prefer the publisher's root entry; otherwise accept one uniquely named
    # nested copy. Stable ordering makes archives deterministic.
    matches.sort(key=lambda item:(item.filename!=expected,item.filename))
    return matches[0].filename

def ingest_archive(db,key,size):
    source_key='BINANCE:'+key.rsplit('/',1)[-1]
    status,old=get_state(db,TABLE,source_key)
    if status=='OK':return {'archive':key,'status':'ALREADY_IMPORTED'}
    import hashlib
    body,meta=cache_binance_archive(key,size);url=meta['url'];sha=meta['sha256'];path=meta['path']
    inserted=trades=0;buffer=[];previous_id=None;gaps=0;dates=[]
    with zipfile.ZipFile(io.BytesIO(body)) as z:
        trade_csv=select_binance_trade_csv(z,key)
        with z.open(trade_csv) as stream:
            parsed=archive_trades(stream)
            for day,group in itertools.groupby(parsed,key=lambda r:r['t'].date()):
                batch=list(group)
                for r in batch:
                    if previous_id is not None and r['id']!=previous_id+1:gaps+=1
                    previous_id=r['id']
                if gaps:
                    state(db,TABLE,source_key,'DATA_GAP',{'url':url,'path':path,'sha256':sha,'id_gaps':gaps})
                    raise ValueError('individual-trade ID gap: affected day not labelled')
                trades+=len(batch);dates.append(day.isoformat());buffer.extend(batch)
                # At least one following day is needed for 24h outcomes.
                if len(dates)>=2:
                    event_day=datetime.fromisoformat(dates[-2]);end=event_day+timedelta(days=1)
                    inserted+=build_labels(db,buffer,'BINANCE_TRADES','EURUSDT','TRADE',event_day,end,sha)
                    buffer=[r for r in buffer if r['t']>=end-timedelta(seconds=60)]
    boundary='NONE'
    if buffer:
        event_day=datetime.fromisoformat(dates[-1])
        nextday=event_day+timedelta(days=1)
        nextkey='data/spot/daily/trades/EURUSDT/EURUSDT-trades-'+nextday.strftime('%Y-%m-%d')+'.zip'
        try:
            extra,_=fetch(S3+'/'+nextkey,200_000_000)
            check,_=fetch(S3+'/'+nextkey+'.CHECKSUM',4096)
            if hashlib.sha256(extra).hexdigest()!=check.decode().split()[0]:raise ValueError('boundary checksum')
            save_original('BINANCE_EURUSDT_TRADES',extra)
            with zipfile.ZipFile(io.BytesIO(extra)) as ez:
                with ez.open(next(n for n in ez.namelist() if n.endswith('.csv'))) as es:
                    extra_rows=list(archive_trades(es))
                    if any(b['id']!=a['id']+1 for a,b in zip(extra_rows,extra_rows[1:])):raise ValueError('boundary trade ID gap or conflict')
                    if buffer and extra_rows and extra_rows[0]['id']!=buffer[-1]['id']+1:raise ValueError('boundary trade ID gap')
                    buffer.extend(extra_rows)
            boundary='NEXT_DAY_VERIFIED'
        except urllib.error.HTTPError as e:
            if e.code!=404:raise
            boundary='NEXT_DAY_NOT_YET_PUBLISHED'
        inserted+=build_labels(db,buffer,'BINANCE_TRADES','EURUSDT','TRADE',event_day,nextday,sha)
    detail={'url':url,'path':path,'sha256':sha,'trade_rows':trades,'inserted':inserted,
            'first_day':dates[0] if dates else None,'last_day':dates[-1] if dates else None,
            'id_gaps':gaps,'boundary_windows':boundary}
    state(db,TABLE,source_key,'WAITING_BOUNDARY' if boundary=='NEXT_DAY_NOT_YET_PUBLISHED' else 'OK' if gaps==0 else 'DATA_GAP',detail)
    return detail

def recent_trades(db):
    # Aggregate IDs are a different namespace. Keep provider/count definition
    # separate from individual trade archives; quantities/delta remain exact.
    key='BINANCE_AGG:RECENT';_,prior=get_state(db,TABLE,key)
    cursor=prior.get('next_id');all_rows=[];pages=0
    while pages<20:
        query={'symbol':'EURUSDT','limit':1000}
        if cursor is not None:query['fromId']=cursor
        else:query['startTime']=int((now()-timedelta(hours=3)).replace(tzinfo=timezone.utc).timestamp()*1000)
        # Reuse the primary REST origin already used by the existing H1 parser.
        # B1's market-data mirror stalls after its first TLS response block.
        body,_=fetch('https://api.binance.com/api/v3/aggTrades?'+urllib.parse.urlencode(query),2_000_000)
        data=json.loads(body);pages+=1
        if not data:break
        _,path=save_original('BINANCE_EURUSDT_AGG',body)
        for r in data:
            if cursor is not None and int(r['a'])<cursor:raise ValueError('nonmonotonic aggregate ID')
            p,q=float(r['p']),float(r['q']);t=datetime.fromtimestamp(r['T']/1000,timezone.utc).replace(tzinfo=None)
            all_rows.append(dict(id=int(r['a']),p=p,q=q,notional=p*q,t=t,side=-1 if r['m'] else 1,
                                 n=1,bid=None,ask=None))
        cursor=int(data[-1]['a'])+1
        if len(data)<1000:break
    # A bounded on-disk overlap retains pre-event baseline between hourly runs.
    from event_dataset_common import ROOT,canonical
    cache=ROOT/'binance-recent.json';cache.parent.mkdir(parents=True,exist_ok=True)
    old=json.loads(cache.read_text()) if cache.exists() else []
    for r in old:r['t']=datetime.fromisoformat(r['t'])
    merged={r['id']:r for r in old+all_rows};rows=sorted(merged.values(),key=lambda r:(r['t'],r['id']))
    inserted=0
    if rows:
        inserted=build_labels(db,rows,'BINANCE_AGG','EURUSDT','TRADE',rows[0]['t'],rows[-1]['t'],__import__('hashlib').sha256(canonical(rows).encode()).hexdigest())
        keep=[r for r in rows if r['t']>=now()-timedelta(hours=26)]
        from shared.model100_h1_features import _atomic
        _atomic(cache,canonical(keep).encode())
    detail={'next_id':cursor,'rows_received':len(all_rows),'pages':pages,'inserted':inserted,
            'observation_definition':'AGGREGATE_TRADE_RECORDS_NOT_INDIVIDUAL_FILLS',
            'last_trade':str(rows[-1]['t']) if rows else prior.get('last_trade'),
            'catchup_pending':pages==20 and len(data)==1000}
    state(db,TABLE,key,'OK',detail)
    state(db,TABLE,'BINANCE_RECENT','OK',detail);return detail

def dukascopy(db):
    from fxcm_h1_parser import fetch_dukascopy_hour,_dukascopy_expected_closed
    from model100_ingest import decode_dukascopy_bi5
    from event_dataset_common import ROOT,canonical
    key='DUKASCOPY:CURSOR';_,prior=get_state(db,TABLE,key)
    # Recent hours first, then resumable historical event-hour repair. Historical
    # start is the earliest Brain EURUSD calendar period, never an invented feed.
    c=db.cursor();c.execute('''SELECT MIN(FullDate) FROM brain_calendar WHERE CurrencyCode IN ('USD','EUR') AND FullDate>='2007-01-01' ''');first=c.fetchone()[0];c.close()
    cursor=datetime.fromisoformat(prior.get('cursor',str(first or datetime(2007,1,1))))
    cutoff=now().replace(minute=0,second=0,microsecond=0)
    # Historical repair ONLY. Current EURUSD ticks belong to Rates 2.0.
    # Stop historical requests seven days before now; never start a parallel
    # live quote collector when MT5 is missing or late.
    if cursor>=cutoff-timedelta(days=7):return {'status':'HISTORICAL_BACKFILL_COMPLETE'}
    hours=[cursor+timedelta(hours=h) for h in range(48)]
    samples=[];done=0;reused=0;downloaded=0
    for hour in hours:
        archive_key='DUKASCOPY:'+hour.isoformat();status,detail=get_state(db,TABLE,archive_key)
        if status=='EMPTY_CONFIRMED':continue
        if status=='OK':
            body=Path(detail['path']).read_bytes();sha=detail['sha256']
            if __import__('hashlib').sha256(body).hexdigest()!=sha:
                raise ValueError('DUKASCOPY cached archive SHA256 mismatch: '+hour.isoformat())
            reused+=1
        elif _dukascopy_expected_closed(hour.replace(tzinfo=timezone.utc)):
            state(db,TABLE,archive_key,'EMPTY_CONFIRMED',{'reason':'EXPECTED_WEEKEND_CLOSURE'});continue
        try:
            if status!='OK':
                body,url,_=fetch_dukascopy_hour(hour.replace(tzinfo=timezone.utc))
            ticks=decode_dukascopy_bi5(body,hour.replace(tzinfo=timezone.utc),period='hour')
            if not ticks:
                raise ValueError('EMPTY_TICK_FILE_DURING_EXPECTED_FX_SESSION')
        except Exception as e:
            if status=='OK':
                raise  # Preserve the cached archive receipt for investigation.
            state(db,TABLE,archive_key,'ERROR',{
                'period_start_utc':hour.isoformat(),'period_end_utc':(hour+timedelta(hours=1)).isoformat(),
                'type':type(e).__name__,'message':str(e)[:180],
                'reused_hours':reused,'downloaded_hours':downloaded})
            raise
        if status!='OK':
            sha,path=save_original('DUKASCOPY_TICKS',body);downloaded+=1
            state(db,TABLE,archive_key,'OK',{'path':path,'sha256':sha,'url':url})
        samples.extend(dict(t=t.event_at.replace(tzinfo=None),p=(t.bid+t.ask)/2,bid=t.bid,ask=t.ask,q=None,side=None,n=1) for t in ticks)
        done+=1
    inserted=0
    if samples:
        inserted+=build_labels(db,samples,'DUKASCOPY','EURUSD','QUOTE',cursor,cursor+timedelta(days=1),__import__('hashlib').sha256(canonical([h.isoformat() for h in hours]).encode()).hexdigest())
    state(db,TABLE,key,'OK',{'cursor':str(cursor+timedelta(days=1)),'hours':done,'inserted':inserted})
    return {'hours':done,'inserted':inserted,'reused_hours':reused,'downloaded_hours':downloaded}

def rates_ticks(db):
    root=Path('/home/model100-data/rates-v2-ticks');receipts=sorted(root.glob('*/*/complete.json'))
    # Each source/hour is admitted only after comparison with the EXISTING
    # MATCHED H1 row. File SHA and receipt link are checked on every new batch.
    groups={};new=[];inventory=[];latest={};pending={}
    for path in receipts:
        meta=json.loads(path.read_text());source=meta['source_id'];key='MT5:'+source+':'+str(meta['start_utc'])
        status,_=get_state(db,TABLE,key);inventory.append((path,meta,key,status))
        latest[source]=max(latest.get(source,0),meta['end_utc'])
        if status!='OK':pending.setdefault(source,[]).append(meta['start_utc'])
    for path,meta,key,status in inventory:
        source=meta['source_id']
        # Backfilled hours need their preceding baseline and following 24h,
        # even when the entire batch is older than today's wall clock.
        context=meta['end_utc']>=latest[source]-27*3600 or any(
            t-86460<=meta['end_utc'] and meta['start_utc']<=t+90000 for t in pending.get(source,[]))
        if status=='OK' and not context:continue
        data=path.with_name('ticks.jsonl.gz')
        if __import__('hashlib').sha256(data.read_bytes()).hexdigest()!=meta['sha256']:raise ValueError('MT5 raw archive mismatch')
        if meta['quality']!='MATCHED_H1_REAGGREGATED':raise ValueError('MT5 raw H1 verification missing')
        with gzip.open(data,'rt') as f:
            batch=[]
            for line in f:
                t=json.loads(line);batch.append(dict(id=t[0],t=datetime.fromtimestamp(t[1]/1000,timezone.utc).replace(tzinfo=None),
                    p=(t[2]+t[3])/2,bid=t[2],ask=t[3],q=None,side=None,n=1))
        if len(batch)!=meta['rows']:raise ValueError('MT5 raw row count mismatch')
        group=groups.setdefault(meta['source_id'],{'rows':[],'shas':[]})
        group['rows'].extend(batch);group['shas'].append(meta['sha256']);new.append((key,meta))
    if not groups:
        state(db,TABLE,'MT5_RATES_V2','WAITING_RAW_TICKS',{'receipts':len(receipts),'source':'EXISTING_RATES_V2_ONLY'})
        return {'receipts':len(receipts),'new_rows':0,'status':'WAITING_RAW_TICKS'}
    added=0;count=0;latest=None
    for source,group in groups.items():
        rows=group['rows'];shas=group['shas'];rows.sort(key=lambda r:r['t']);count+=len(rows)
        provider='MT5_'+__import__('hashlib').sha256(source.encode()).hexdigest()[:20]
        added+=build_labels(db,rows,provider,'EURUSD','QUOTE',rows[0]['t'],rows[-1]['t'],__import__('hashlib').sha256(''.join(sorted(shas)).encode()).hexdigest(),source)
        latest=max(latest,rows[-1]['t']) if latest else rows[-1]['t']
    for key,meta in new:state(db,TABLE,key,'OK',meta)
    state(db,TABLE,'MT5_RATES_V2','OK',{'ticks':count,'latest_tick':str(latest),'inserted':added})
    return {'ticks':count,'latest_tick':str(latest),'inserted':added}

def run(db):
    out={'errors':[],'source_errors':[]}
    history_only=os.environ.get('BRAIN_REACTION_HISTORY_ONLY')=='1'
    max_archives=max(1,min(100,int(os.environ.get('BRAIN_REACTION_MAX_ARCHIVES','2'))))
    lanes=[] if history_only else [('MT5_RATES_V2',rates_ticks),('BINANCE_RECENT',recent_trades),('DUKASCOPY_HISTORY',dukascopy)]
    for lane,fn in lanes:
        try:out[lane]=fn(db)
        except Exception as e:
            message=str(e)[:180]
            state(db,TABLE,lane,'ERROR',{'type':type(e).__name__,'message':message})
            out['errors'].append(lane+':'+type(e).__name__)
            out['source_errors'].append({'lane':lane,'type':type(e).__name__,'message':message})
    try:
        monthly=listing('data/spot/monthly/trades/EURUSDT/')
        # Daily archives cover the publication gap after the latest complete
        # monthly archive. Re-evaluate the inventory hourly, never skip November
        # merely because October is the newest monthly publication.
        latest_month=max(k.rsplit('-',2)[-2]+'-'+k.rsplit('-',1)[-1][:2] for k,_ in monthly)
        daily=listing('data/spot/daily/trades/EURUSDT/')
        daily=[(k,s) for k,s in daily if k.rsplit('/',1)[-1][15:22]>latest_month]
        recent_daily=sorted(daily,reverse=True)[:2]
        out['daily']=[ingest_archive(db,k,s) for k,s in recent_daily]
        pending_daily=[(k,s) for k,s in daily if get_state(db,TABLE,'BINANCE:'+k.rsplit('/',1)[-1])[0]!='OK']
        pending=[(k,s) for k,s in monthly if get_state(db,TABLE,'BINANCE:'+k.rsplit('/',1)[-1])[0]!='OK']
        # Bounded hourly slices; dedicated native backfill can use the same job.
        results=[ingest_archive(db,k,s) for k,s in pending[:max_archives]]
        daily_results=[ingest_archive(db,k,s) for k,s in pending_daily[:max_archives]]
        out['daily_backfill']=daily_results
        remaining=sum(get_state(db,TABLE,'BINANCE:'+k.rsplit('/',1)[-1])[0]!='OK' for k,_ in monthly)
        daily_remaining=sum(get_state(db,TABLE,'BINANCE:'+k.rsplit('/',1)[-1])[0]!='OK' for k,_ in daily)
        state(db,TABLE,'BINANCE:INVENTORY','OK',{'archives_total':len(monthly),'remaining':remaining,
              'daily_remaining':daily_remaining,'latest_month':latest_month})
        out['archives']=results;out['historical_pending']=remaining
    except Exception as e:
        message=str(e)[:180]
        state(db,TABLE,'BINANCE:ARCHIVES','ERROR',{'type':type(e).__name__,'message':message})
        out['errors'].append('BINANCE_ARCHIVES:'+type(e).__name__)
        out['source_errors'].append({'lane':'BINANCE_ARCHIVES','type':type(e).__name__,'message':message})
    return out

if __name__=='__main__':cli(TABLE,run)
