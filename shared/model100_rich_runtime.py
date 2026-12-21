"""ID168 extension. V1 commits first; V2 has independent recovery/status."""
import asyncio
import gzip
import hashlib
import json
from datetime import datetime,timedelta,timezone
from pathlib import Path
from .model100_h1_features import Config,canonical,digest,clock,_atomic
from .model100_feature_store import TABLE,SETS,parsed
from .model100_feature_cli import capture
from .model100_native_prices import NativePriceFeatureBuilder as FeatureBuilder
from .model100_rich_context import RichContextBuilder,VERSION,GROUPS,MAX_BYTES,contract
from .model100_rich_store import insert_contexts

ROOT=Path(__file__).resolve().parents[1]
RUNTIME=Path('/brain/model100-featurebuilder-20261109/v2-runtime')
V1='model100-h1-v1hex-20261109'
# New writer generation. Reader defaults in model100_rich_context/store remain
# pinned to the existing dataset until a separately approved consumer switch.
DATASET='model100-h1-v2full-native-20261222-storage-v3'


def code_hash():
    names=['shared/model100_rich_context.py','shared/model100_rich_sources.py',
           'shared/model100_rich_store.py','shared/model100_rich_runtime.py',
           'shared/storage_payloads.py','shared/storage_async.py',
           'shared/storage_rich_context.py','shared/storage_model100.py',
           'shared/model100_h1_features.py','shared/model100_feature_sources.py',
           'shared/model100_feature_cli.py','shared/model100_feature_store.py',
           'parser/model100_feature_store_parser.py','shared/model100_context_versions.py','shared/model100_native_prices.py']
    return digest({n:hashlib.sha256((ROOT/n).read_bytes()).hexdigest() for n in names})




async def capture_extra(data,start,end):
    from dotenv import load_dotenv
    import sys
    load_dotenv('/brain/Brain-Services/.env',override=False)
    sys.path.insert(0,str(ROOT/'shared'))
    from common import build_engines
    from .model100_rich_sources import enrich
    v,b,s=build_engines()
    try:return await enrich(b,v,data,start,end)
    finally:
        for e in (v,b,s):await e.dispose()


def retain(data,prefix):
    raw=canonical(data).encode();sha=hashlib.sha256(raw).hexdigest()
    p=RUNTIME/(prefix+'-'+sha+'.json.gz')
    if not p.exists():_atomic(p,gzip.compress(raw,mtime=0))
    return dict(path=str(p),sha256=sha)


def read_input(ref):
    p=Path(ref['path']).resolve()
    if not p.is_relative_to(RUNTIME) or not p.is_file():raise ValueError('UNTRUSTED_V2_CAPTURE')
    raw=gzip.decompress(p.read_bytes())
    if hashlib.sha256(raw).hexdigest()!=ref['sha256']:raise ValueError('V2_CAPTURE_SHA_MISMATCH')
    return json.loads(raw)


def prepared_rows(mode,schema,due):
    from .model100_feature_store import decode_row
    manifest=json.loads((RUNTIME/(mode+'-verified-manifest.json')).read_text())
    if manifest['schema_hash']!=digest(schema):raise ValueError('V2_SHARD_SCHEMA_MISMATCH')
    wanted={clock(t) for t in due};found=set()
    for shard in manifest['shards']:
        if clock(shard['last_cutoff'])<min(wanted) or clock(shard['first_cutoff'])>max(wanted):continue
        p=Path(shard['path']).resolve()
        if not p.is_relative_to(RUNTIME):raise ValueError('UNTRUSTED_SHARD_PATH')
        raw_file=p.read_bytes()
        if hashlib.sha256(raw_file).hexdigest()!=shard['file_sha256']:raise ValueError('V2_SHARD_FILE_SHA')
        raw=gzip.decompress(raw_file)
        if hashlib.sha256(raw).hexdigest()!=shard['sha256']:raise ValueError('V2_SHARD_CONTENT_SHA')
        for line in raw.splitlines():
            p=json.loads(line);t=clock(p['cutoff_utc'])
            if t not in wanted:continue
            if p['dataset_version']!=DATASET or p['mode']!=mode:raise ValueError('V2_SHARD_IDENTITY')
            rich=parsed(p['rich_context'])
            if digest(rich)!=p['rich_sha256']:raise ValueError('V2_SHARD_RICH_SHA')
            if digest(dict(row_hash=p['row_hash'],payload_sha256=p['payload_sha256'],rich_sha256=p['rich_sha256']))!=p['context_sha256']:raise ValueError('V2_SHARD_CONTEXT_SHA')
            found.add(t);yield decode_row(p,schema),rich
    if found!=wanted:raise ValueError('V2_SHARD_CUTOFF_MISSING')


def write_status(db,mode,history,result):
    c=db.cursor(dictionary=True)
    c.execute(f'SELECT status_json FROM {SETS} WHERE dataset_version=%s AND mode=%s',(DATASET,mode))
    row=c.fetchone();previous=parsed(row['status_json']) if row and row.get('status_json') else {}
    lanes=previous.get('lanes',{});lane='history' if history else 'live';old=lanes.get(lane,{})
    record={**result,'last_run_at_utc':datetime.now(timezone.utc).isoformat()}
    if result.get('inserted',0)>0:record['last_new_data_at_utc']=record['last_run_at_utc']
    elif old.get('last_new_data_at_utc'):record['last_new_data_at_utc']=old['last_new_data_at_utc']
    if 'capture' not in record and old.get('capture'):record['capture']=old['capture']
    lanes={**lanes,lane:record}
    state='FAILED_RETRY_NEXT_NATIVE_TICK' if any(v.get('status','').startswith('FAILED') for v in lanes.values()) else result['status']
    state_json={**previous,'lanes':lanes,'last_lane':lane}
    c.execute(f'UPDATE {SETS} SET last_run_at_utc=UTC_TIMESTAMP(6),last_status=%s,status_json=%s WHERE dataset_version=%s AND mode=%s',
              (state,canonical(state_json),DATASET,mode));db.commit();c.close()


def live_lower_bound(bootstrap,last):
    boundary=clock(bootstrap)+timedelta(hours=1)
    return max(boundary,clock(last)-timedelta(days=7)) if last else boundary


def bounded_research_news(data,extra,start,end):
    """Apply the existing source-capture date window to a retained full snapshot.

    Four preceding days exceed every V2 news/previous-window dependency (48h).
    Keep the original retained SHA references; never refit or rewrite source rows.
    STRICT_ASOF receipt-time admission is left entirely to its existing builder.
    """
    if data.get('capture_mode') != 'RESEARCH':
        return data,extra
    lower=clock(start)-timedelta(days=4);upper=clock(end)
    news=[r for r in data.get('news',[]) if clock(r.get('date_dt')) and lower<=clock(r['date_dt'])<=upper]
    keys={(r['press'],int(r['source_id'])) for r in news}
    return {**data,'news':news},{**extra,'news':[r for r in extra.get('news',[]) if (r['press'],int(r['source_id'])) in keys]}


def update_v2(db,history=False):
    out={};now=datetime.now(timezone.utc).replace(minute=0,second=0,microsecond=0)
    for mode in ('RESEARCH','STRICT_ASOF'):
        key='V2_'+mode
        try:
            c=db.cursor(dictionary=True)
            c.execute(f'SELECT * FROM {SETS} WHERE dataset_version=%s AND mode=%s',(DATASET,mode));reg=c.fetchone()
            if not reg:
                c.close();out[key]=dict(status='SUCCESS_UNCHANGED',detail='V2_NOT_REGISTERED');continue
            schema=parsed(reg['schema_json'])
            state=parsed(reg.get('status_json')) or {}
            if state.get('enabled') is False:
                c.close();out[key]=dict(status='SUCCESS_UNCHANGED',detail='V2_DISABLED_BY_ROOT');continue
            if reg['builder_code_sha256']!=code_hash() or schema.get('rich_contract')!=contract():raise ValueError('V2_NEW_VERSION_REQUIRED')
            bootstrap=clock(state.get('bootstrap_end_utc'))
            if not bootstrap:raise ValueError('BOOTSTRAP_BOUNDARY_REQUIRED')
            # Native EURUSD candle timestamps define the context calendar. Input
            # groups still admit only source versions available at the cutoff;
            # an absent Yahoo candle is represented by normal masks/provenance.
            from .model100_context_versions import resolve_generations
            c.execute(f"SELECT dataset_version,schema_json,status_json FROM {SETS} WHERE mode=%s AND dataset_version LIKE 'model100-h1-v2full-%%'",(mode,))
            chain=resolve_generations(c.fetchall(),DATASET,schema)
            versions=[r['dataset_version'] for r in chain]
            lower=clock(state.get('recovery_start_utc','2025-01-01')) if history else live_lower_bound(bootstrap,None)
            upper=min(now,bootstrap) if history else now
            placeholders=','.join(['%s']*len(versions))
            c.execute(f"""SELECT DISTINCT DATE_ADD(n.date,INTERVAL 1 HOUR) AS cutoff_utc FROM brain_rates_eur_usd n
                         WHERE n.date>=%s AND n.date<%s AND NOT EXISTS
                         (SELECT 1 FROM {TABLE} f WHERE f.mode=%s AND f.dataset_version IN ({placeholders})
                          AND f.cutoff_utc=DATE_ADD(n.date,INTERVAL 1 HOUR)) ORDER BY n.date LIMIT 256""",
                      ((lower-timedelta(hours=1)).replace(tzinfo=None),upper.replace(tzinfo=None),mode,*versions))
            due=[clock(r['cutoff_utc']).isoformat() for r in c.fetchall()];c.close()
            if due:
                # Bound captures by time as well as row count on sparse gaps.
                capture_end=clock(due[0])+timedelta(days=7)
                due=[t for t in due if clock(t)<=capture_end]
            if not due:
                result=dict(status='SUCCESS_UNCHANGED',inserted=0)
            else:
                meta=None
                latest=RUNTIME/(mode+('-native-history' if history else '')+'-latest-capture.json')
                if latest.is_file():
                    cached=json.loads(latest.read_text())
                    if clock(cached['end'])>=clock(due[-1]) and clock(cached.get('start')) and clock(cached['start'])<=clock(due[0]):meta=cached
                if meta:
                    data=read_input(meta['base']);extra=read_input(meta['extra'])
                else:
                    start=clock(due[0])-timedelta(days=4)
                    data=asyncio.run(capture(start,due[-1],Config(mode=mode)))
                    extra=asyncio.run(capture_extra(data,start,due[-1]))
                    meta=dict(base=retain(data,mode+'-base'),extra=retain(extra,mode+'-extra'),start=start.isoformat(),end=due[-1])
                    # Reproducibility evidence only; the original history capture
                    # remains pinned so a retry cannot silently change old rows.
                    _atomic(latest,canonical(meta).encode())
                data,extra=bounded_research_news(data,extra,due[0],due[-1])
                from .model100_native_prices import capture_native_prices,apply_native_prices
                native = capture_native_prices(db,clock(due[0])-timedelta(days=4),due[-1])
                native_ref = retain(native,mode+'-native-prices')
                extra = {**extra,'yahoo_prices':data.get('prices',[])}
                data = apply_native_prices(data,native)
                meta = {**meta,'native_prices':native_ref}
                base=FeatureBuilder(data,Config(mode=mode),schema)
                rich=RichContextBuilder(base,extra)
                counts=insert_contexts(db,((base.build_at(t),rich.build_at(t)) for t in due),schema,version=DATASET)
                result=dict(status='SUCCESS_NEW_DATA' if counts['inserted'] else 'SUCCESS_UNCHANGED',
                            **counts,first_cutoff=due[0],last_cutoff=due[-1],capture=meta,
                            rich_source_diagnostics=extra.get('diagnostics',{}),batch_limit=256,calendar='BRAIN_EURUSD_H1_BAR_CLOSE',source_generations=versions)
            write_status(db,mode,history,result);out[key]=result
        except Exception as e:
            db.rollback();out[key]=dict(status='FAILED_RETRY_NEXT_NATIVE_TICK',error_type=type(e).__name__,reason=str(e)[:160])
            write_status(db,mode,history,out[key])
    return out
