"""Optional B1 read-only adapter for the native service.
Uses the supplied immutable feature-store format and verifies all row hashes.
Credentials are supplied at deployment, never included. No model or parser writes.
The runtime must grant SELECT only to this reader's account.
"""
from datetime import timezone
from functools import lru_cache
from threading import RLock,local
from time import monotonic
from pathlib import Path
from model100_context_versions import resolve_generations
from export_contract import digest
import os,json
from export_contract import Context as VerifiedContext,utc,ContractError
from model100_core import Context
from event_layers import Supplement,before_hour,regime

_tls=local();_lock=RLock();_snapshot=None;_loaded_at=0.;_generation_cache={}

def _connect():
    import mysql.connector
    c=getattr(_tls,'conn',None)
    if c is None or not c.is_connected():
        c=mysql.connector.connect(host=os.environ['EURUSD_READ_HOST'],port=int(os.getenv('EURUSD_READ_PORT','3306')),
            user=os.environ['EURUSD_READ_USER'],password=os.environ['EURUSD_READ_PASSWORD'],database='brain',
            autocommit=False,connection_timeout=10,time_zone='+00:00')
        _tls.conn=c
    return c

def _select(sql,args,limit,*,row_adapter=None):
    conn=_connect();cur=None
    try:
        conn.start_transaction(readonly=True)
        cur=conn.cursor(dictionary=True,buffered=False);cur.execute(sql,args)
        result=[]
        for r in cur:
            if len(result)>=limit:raise ContractError('READ_BOUND_EXCEEDED')
            result.append(r)
        # Drain and close the streaming cursor before opening payload cursors.
        # Keep the transaction (and table metadata lock) until hydration ends.
        cur.close();cur=None
        if row_adapter is not None:result=row_adapter(conn,result)
        return result
    except Exception:
        # Avoid reusing a connection with an unread cursor or failed transaction.
        try:conn.close()
        finally:_tls.conn=None;_tls.rich_reader=None
        raise
    finally:
        if _tls.conn is conn:
            try:
                if cur is not None:cur.close()
            finally:conn.rollback()

@lru_cache(maxsize=16)
def schema(version,mode):
    x=_select('SELECT schema_json FROM vlad_model100_h1_feature_sets WHERE dataset_version=%s AND mode=%s',(version,mode),1)
    if len(x)!=1:raise ContractError('NO_PINNED_SCHEMA')
    s=x[0]['schema_json'];return json.loads(s) if isinstance(s,str) else s

def generations(mode,version):
    key=(mode,version,os.environ.get('MODEL100_SCHEMA_FILE'))
    with _lock:
        cached=_generation_cache.get(key)
        if cached and monotonic()-cached[0]<60:return cached[1]
    rows=_select("SELECT dataset_version,schema_json,status_json,schema_hash FROM vlad_model100_h1_feature_sets WHERE mode=%s AND dataset_version LIKE 'model100-h1-v2full-%%'",(mode,),128)
    for r in rows:
        if digest(json.loads(r['schema_json']) if isinstance(r['schema_json'],str) else r['schema_json'])!=r['schema_hash']:
            raise ContractError('REGISTRY_SCHEMA_HASH_MISMATCH')
    pinned=json.loads(Path(os.environ['MODEL100_SCHEMA_FILE']).read_text())
    chain=resolve_generations(rows,version,pinned)
    with _lock:_generation_cache[key]=(monotonic(),chain)
    return chain


def _hydrate_contexts(conn,rows):
    from shared.storage_model100 import hydrate_records,FORMAT
    from shared.storage_payloads import PayloadStore
    from shared.storage_rich_context import RichContextStore
    result=[]
    for row in rows:
        if 'storage_format' not in row:
            if 'rich_context' not in row:raise ContractError('UNKNOWN_CONTEXT_STORAGE')
            result.append(row);continue
        if row['storage_format']!=FORMAT:
            raise ContractError('UNKNOWN_CONTEXT_STORAGE')
        if row.get('rich_context') is not None:
            envelope=json.loads(row['rich_context']) if isinstance(row['rich_context'],str) else row['rich_context']
            if not isinstance(envelope,dict) or envelope.get('_brain_storage_codec')!='gzip-base64-v1':
                raise ContractError('UNKNOWN_CONTEXT_STORAGE')
        cached=getattr(_tls,'rich_reader',None)
        if cached is None or cached.payloads.db is not conn:
            with conn.cursor() as cur:
                cur.execute('SELECT DATABASE()');storage_schema=cur.fetchone()[0]
            cached=RichContextStore(PayloadStore(conn,storage_schema),cache_bytes=8*1024**2)
            _tls.rich_reader=cached
        result.extend(hydrate_records(conn,[row],cached.payloads.schema,rich_as_object=True,rich_reader=cached))
    return result


def get_context(at,mode,version):
    chain=generations(mode,version) if version=='AUTO_COMPATIBLE' else None
    versions=[r['dataset_version'] for r in chain] if chain else [version]
    placeholders=','.join(['%s']*len(versions))
    # Select only the tiny PK first. Sorting large rich JSON rows can exhaust
    # MySQL's sort buffer even for a single hour; the full read is an exact PK.
    present={r['dataset_version'] for r in _select(f"SELECT dataset_version FROM vlad_model100_h1_features WHERE dataset_version IN ({placeholders}) AND mode=%s AND cutoff_utc=%s",(*versions,mode,utc(at).replace(tzinfo=None)),len(versions))}
    if len(present)>1:raise ContractError('AMBIGUOUS_IMMUTABLE_CONTEXT_GENERATIONS')
    actual=next((v for v in versions if v in present),None)
    if actual is None:return None
    x=_select("""SELECT *
                 FROM vlad_model100_h1_features WHERE dataset_version=%s AND mode=%s AND cutoff_utc=%s""",
                 (actual,mode,utc(at).replace(tzinfo=None)),1,row_adapter=_hydrate_contexts)
    if len(x)!=1:raise ContractError('IMMUTABLE_CONTEXT_DISAPPEARED')
    s=schema(actual,mode)
    c=VerifiedContext.from_export(x[0],s)
    values=[c.values[k] for k in s['feature_order']]
    return dict(verified=True,cutoff_utc=c.cutoff,mode=mode,dataset_version=actual,schema_hash=c.schema_hash,
                requested_dataset_version=version,verified_schema=s,
                feature_values=values,missing_masks=[int(v is None) for v in values],rich_context=c.groups)


def readiness(state, init_config=None):
    from datetime import datetime
    import reverse_learning as rl
    mode=os.environ['MODEL100_MODE'];version=os.environ['MODEL100_DATASET_VERSION']
    chain=generations(mode,version);versions=[r['dataset_version'] for r in chain]
    placeholders=','.join(['%s']*len(versions))
    available={r['cutoff_utc'] for r in _select(f"SELECT DISTINCT cutoff_utc FROM vlad_model100_h1_features WHERE mode=%s AND dataset_version IN ({placeholders})",(mode,*versions),1000000)}
    rates=state.np_rates.get('brain_rates_eur_usd')
    if not rates:raise ContractError('NATIVE_H1_RATES_NOT_READY')
    init_config=init_config or {}
    start=datetime.fromisoformat(init_config.get('date_from',state.CACHE_DATE_FROM))
    end=datetime.fromisoformat(init_config['date_to']) if init_config.get('date_to') else datetime.max
    controls=[r['date'] for r in state.global_rates.get('brain_rates_eur_usd',[]) if start<=r['date']<=end]
    required=set()
    for var in state.VAR_RANGE:
        for at in controls:
            required.update(d for d,_ in rl.collect_extremums_back(rates,at,limit=state.ML_EXTREMUM_LIMIT,extremum_interval=var))
    from brain_framework import model_input_cutoff
    required={model_input_cutoff(t,'brain_rates_eur_usd').replace(tzinfo=None) for t in required}
    missing=required-available
    if missing:return dict(ready=False,reason='NATIVE_EXTREMUM_CONTEXT_GAPS: '+str(len(missing))+' first='+str(min(missing)))
    return dict(ready=True,generations=versions,required_extrema=len(required),missing_extrema=0)


@lru_cache(maxsize=8192)
def _regime_at_hour(at,mode,version):
    r=get_context(at,mode,version)
    if not r:return None
    return regime(Context(utc(r['cutoff_utc']),mode,r['dataset_version'],r['schema_hash'],tuple(r['feature_values']),
                  tuple(r['missing_masks']),tuple(schema(r['dataset_version'],mode)['feature_order']),r['rich_context']))

def supplementary_snapshot(mode,version):
    """Refresh source snapshot no more than once per hour; historical clocks stay intact.
    All rows in one supplemental SELECT are consistent; immutable revisions and
    availability checks prevent late imports from changing earlier cutoffs.
    A complete calendar vintage adapter is not yet available in the supplied export.
    """
    global _snapshot,_loaded_at
    with _lock:
        if _snapshot and _snapshot[0]==(mode,version) and monotonic()-_loaded_at<3600:return _snapshot[1]
        limit=int(os.getenv('EURUSD_READ_ROW_LIMIT','1000000'))
        cols='provider,event_key,window_name,revision_sha256,event_time,window_end,first_received_at_utc,last_seen_at_utc,payload_json,quality_json'
        reaction=_select('SELECT '+cols+' FROM vlad_reaction_labels',(),limit)
        surprise=_select('SELECT '+cols+' FROM vlad_market_surprise',(),limit)
        rates=_select('SELECT * FROM vlad_mt_rates_h1 WHERE source_id=%s AND symbol=%s',('mt5-eurusd-01','EURUSD'),limit)
        bank=Supplement(reaction,surprise,rates,regime_lookup=lambda at:_regime_at_hour(before_hour(at),mode,version))
        _snapshot=((mode,version),bank);_loaded_at=monotonic();return bank


def snapshot_contract():
    import copy,hashlib
    mode=os.environ['MODEL100_MODE'];version=os.environ['MODEL100_DATASET_VERSION']
    chain=generations(mode,version);versions=[r['dataset_version'] for r in chain]
    semantic=copy.deepcopy(chain[0]['schema']);semantic['rich_contract']['max_bytes']=None
    marks=','.join(['%s']*len(versions))
    stats=_select(f"SELECT COUNT(*) AS source_rows,MIN(cutoff_utc) AS first_cutoff,MAX(cutoff_utc) AS last_cutoff FROM vlad_model100_h1_features WHERE mode=%s AND dataset_version IN ({marks})",(mode,*versions),1)[0]
    identity=_select('SELECT @@server_uuid AS source_uuid',(),1)[0]['source_uuid']
    files=['model.py','model100_core.py','model100_store.py','model100_analogs.py','event_layers.py','brain_reader.py','export_contract.py','config.toml','analogs/full_analogs_09b.jsonl.gz.manifest.json']
    files+=['../shared/'+n+'.py' for n in ('storage_model100','storage_payloads','storage_rich_context',
                                            'storage_async','model100_rich_store','model100_feature_store',
                                            'model100_h1_features','model100_rich_context')]
    root=Path(__file__).parent
    proof=dict(schema_sha256=digest(semantic),mode=mode,source_uuid=identity,
               immutable_store='MODEL100_IMMUTABLE_HISTORY',
               historical_revisions=sorted({r.get('state',{}).get('historical_revision') for r in chain if r.get('state',{}).get('historical_revision')}),
               reader=os.environ['MODEL100_CANONICAL_READER'],supplement=os.environ['EURUSD_NATIVE_SUPPLEMENT_PROVIDER'],
               code={f:hashlib.sha256((root/f).read_bytes()).hexdigest() for f in files})
    global _reader_revision,_snapshot
    revision=digest(proof)
    with _lock:
        if globals().get('_reader_revision') not in (None,revision):
            from model100_store import invalidate_context_cache
            invalidate_context_cache()
            _regime_at_hour.cache_clear()
            _snapshot=None
        _reader_revision=revision
    return proof,dict(strategy='immutable-v2-canonical-reader',source_rows=stats['source_rows'],
                      context_storage_formats=['inline','model100-object-v1'],
                      context_storage_reader_sha256=proof['code']['brain_reader.py'],
                      source_first_cutoff=str(stats['first_cutoff']),source_last_cutoff=str(stats['last_cutoff']),
                      source_generations=versions)
