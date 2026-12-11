"""One bounded pass of the existing explanation pipeline after Signals publication.
No model import/call, training, server startup, state gate or catalog readiness.
The ordinary B1 trade-history INSERT is the durable producer; normal Cron retries.
"""
import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
from types import SimpleNamespace

if __package__ in (None, ''):
    # Direct CLI launch must not shadow stdlib queue with our queue.py.
    here=Path(__file__).resolve().parent
    sys.path=[p for p in sys.path if Path(p or '.').resolve()!=here]
    sys.path.insert(0,str(here.parent))
    __package__='brain_explanations'

from .contracts import digest, utc, select_components, EvidenceError
from .store import ArtifactStore
from .queue import Queue
from .catalog import Catalog, timestamp
from .projection import hydrate, identifier
from .runtime import Runtime
from .pipeline import generate


async def source_basis(raw, config, engines, store):
    """Use frozen rich provenance when present; otherwise bounded dataset links.

    Examples from a persisted group never become proven Core training membership.
    Stored dataset update times gate the evidence, not the time of this worker.
    """
    from sqlalchemy import text, bindparam
    spec=config['explanations'].get('source',{})
    signal=dict(raw['signal']);cutoff=utc(signal['decision_at'])
    model_asof=utc(signal['bar_date']+'+00:00') if len(signal['bar_date'])==19 else utc(signal['bar_date'])
    signal['model_asof']=min(cutoff,model_asof).isoformat();signal['evidence_cutoff']=cutoff.isoformat()
    components=select_components(raw.get('components',[]),signal['score'])
    ctx={};rows=[]
    dataset=spec.get('dataset')
    if spec.get('adapter') in ('context_events','numeric_delta') and dataset:
        table=identifier(dataset)
        context=spec.get('context_table') or config.get('ctx',{}).get('table') or dataset+'_indexes'
        ids=sorted({int(code.split('_')[0]) for t in components for code in t.get('features',{}).values()
                    if len(code.split('_'))==3 and all(x.isdigit() for x in code.split('_'))})
        if ids:
            async with engines['vlad'].connect() as conn:
                query=text('SELECT /*+ MAX_EXECUTION_TIME(1500) */ * FROM '+identifier(context)+' WHERE id IN :ids').bindparams(bindparam('ids',expanding=True))
                ctx={str(r['id']):dict(r) for r in (await conn.execute(query,{'ids':ids})).mappings().all()}
            async with engines[spec.get('engine','vlad')].connect() as conn:
                columns=set((await conn.execute(text("SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=:table"),{'table':dataset})).scalars())
                event_field=spec.get('event_field','date');event_column=spec.get('event_column',event_field)
                date=identifier(event_column);group=identifier(spec.get('context_field','event_type'))
                update=spec.get('available_field')
                if update not in columns:update='updated_at' if 'updated_at' in columns else None
                zone=__import__('zoneinfo').ZoneInfo(spec.get('timezone','UTC'))
                groups=[None] if spec['adapter']=='numeric_delta' else sorted({str(r.get(spec.get('context_field','event_type')) or '') for r in ctx.values()})
                for name in groups[:64]:
                    if name=='':continue
                    where=date+'<=:asof'
                    if name is not None:where=group+'=:group AND '+where
                    if update:where+=' AND '+identifier(update)+'<=:cutoff'
                    limit=1000 if name is None else 3
                    found=(await conn.execute(text('SELECT /*+ MAX_EXECUTION_TIME(1500) */ * FROM '+table+' WHERE '+where+' ORDER BY '+date+' DESC LIMIT '+str(limit)),
                        {'group':name,'asof':model_asof.astimezone(zone).replace(tzinfo=None),
                         'cutoff':cutoff.astimezone(zone).replace(tzinfo=None)})).mappings().all()
                    if update:
                        for row in found:
                            rows.append({**dict(row),event_field:row[event_column],'_recorded_available_at':row[update]})
        rows=await hydrate(rows,spec,engines)
    bounded={**spec,'verify_membership':False,'representatives_per_group':3}
    catalog=Catalog(bounded,namespace=str(raw['signal']['model']),observed_at=datetime.now(timezone.utc)) if spec.get('adapter') in ('context_events','numeric_delta','calendar','native') else None
    if catalog:
        catalog.update(sorted(rows,key=lambda r:str(r.get(spec.get('event_field','date')))),ctx,max_records=1000)
        for row in catalog.rows.values():
            recorded=row['cells'].get('_recorded_available_at')
            if recorded:
                row['available_at']=timestamp(recorded,spec.get('timezone','UTC'))
                row['availability']='persisted_dataset_timestamp; representative_not_training_membership'
        catalog.version=digest(catalog.document())
    resolved=[]
    for ordinal,t in enumerate(components):
        features=[]
        for code in t.get('features',{}).values():
            info=catalog.describe(code,signal['model_asof'],knowledge_cutoff=signal['evidence_cutoff']) if catalog else None
            if info:
                info['source_role']='illustrative_dataset_link_not_proven_training_observation'
                features.append(info)
        resolved.append({**t,'features':features,'examples':[r for f in features for r in f['examples']][:3],
                         'history':t.get('history',[]),'evidence_ref':digest([raw,ordinal]),
                         'subject_ref':digest([t['kind'],t['key']])})
    runtime=Runtime.__new__(Runtime);runtime.store=store;runtime.history={};runtime.raw=config['explanations']
    provider={};key,news=await store.latest('brain-llm-news-snapshot-v1')
    if news and utc(news['observed_at'])<=cutoff:provider['news_snapshot']=key
    from .news import select, KIND
    if news and utc(news['observed_at'])>cutoff:
        async with store.engine.connect() as conn:
            keys=(await conn.execute(text('SELECT artifact_key FROM brain.brain_explanation_artifact WHERE kind=:kind ORDER BY created_at DESC,artifact_key DESC LIMIT 32'),{'kind':KIND})).scalars().all()
        for candidate in keys:
            prior=await store.get(candidate)
            if prior and utc(prior['observed_at'])<=cutoff:
                news=prior;break
    context=select(news,signal['instrument'],cutoff) if news and config['explanations'].get('market_context',{}).get('brain_llm_news') else []
    return {**raw,'signal':signal,'components':resolved,'market_context':context,
            'model_metadata':{'request_parameters':raw.get('provider',{}).get('request_parameters',{}),
                              'ml':config.get('ml',{}),'eml':config.get('eml',{}),
                              'input_stage':'learned_associations' if config.get('ml',{}).get('enabled') else 'model_features'}}


async def run(root):
    from dotenv import load_dotenv
    load_dotenv(root/'.env')
    from common import build_engines
    from brain_framework import _load_service_config, _run_serialized_dataset_pipeline
    from sqlalchemy import text
    enabled=False
    for path in root.glob('[0-9]*/config.local.json'):
        try:enabled=enabled or json.loads(path.read_text()).get('explanations',{}).get('enabled') is True
        except (ValueError,OSError):pass
    if not enabled:return
    engines=build_engines();vlad,brain,super_engine=engines
    try:
        async with brain.connect() as local,super_engine.connect() as canonical:
            if (await local.execute(text('SELECT @@server_uuid'))).scalar()!=(await canonical.execute(text('SELECT @@server_uuid'))).scalar():return
        async def process():
            store=ArtifactStore(super_engine,writer=True,max_bytes=2097152)
            queue=Queue(super_engine,writer=True,outbox_engine=brain,lease_seconds=360)
            await queue.ingest(0,1)
            job=await queue.claim(0)
            if not job:
                from .news import refresh
                await refresh(store,brain)
                return
            raw=job['evidence'];config=_load_service_config(str(root/str(int(raw['signal']['model']))))
            options=config.get('explanations',{});generation=options.get('generation',{})
            targets=generation.get('target_signal_ids')
            if not options.get('enabled') or (targets is not None and raw['signal']['signal_id'] not in targets):
                await queue.retry(job,EvidenceError('disabled'));return
            try:
                # Native/EML frozen witnesses remain reusable; no catalog is built here.
                provider=raw.get('provider',{});document=await store.get(provider['generation'])
                if document and document.get('schema')=='brain-semantic-catalog-v1':
                    runtime=Runtime.__new__(Runtime);runtime.store=store;runtime.history={};runtime.raw=options
                    runtime.config=SimpleNamespace(max_factors=15,horizons=(1,3,6,12,24));runtime.model_metadata={}
                    evidence=await runtime.resolve(raw)
                else:
                    try:evidence=await source_basis(raw,config,{'vlad':vlad,'brain':brain,'super':super_engine},store)
                    except Exception as exc:
                        evidence={**raw,'components':[{**t,'features':[],'history':[]} for t in raw.get('components',[])],
                                  'market_context':[],'enrichment_error':type(exc).__name__}
                transport=None
                if generation.get('queue_admission_verified') and any(t.get('features') for t in evidence.get('components',[])):
                    if generation.get('provider')=='openrouter':
                        from .openrouter_transport import OpenRouter
                        transport=OpenRouter(model=generation['model'],api_key_env=generation.get('api_key_env','OPENROUTER_API_KEY'),
                            max_tokens=generation.get('max_tokens',8192),timeout=generation.get('timeout_seconds',120),
                            max_request_usd=generation.get('max_request_usd',.1),reasoning_effort=generation.get('reasoning_effort','high'))
                        runtime=Runtime.__new__(Runtime);runtime.store=store;runtime.raw=options;runtime.status={};runtime.transport=transport
                        runtime.state=SimpleNamespace(cache_writer=True,engine_super=super_engine)
                        if not await runtime.reserve_cloud_request(job):transport=None
                    elif generation.get('provider')=='ollama':
                        from .transport import Ollama
                        import os
                        transport=Ollama(os.getenv('BRAIN_OLLAMA_URL','http://192.168.188.192:11434'),expected_digest=generation.get('model_digest'));transport.purpose='analyst'
                result=await asyncio.to_thread(generate,evidence,transport)
                result['publication_ready']=False
                if result.get('llm'):
                    receipt={'signal_key':job['key'],'attempt':job['attempts'],'receipt':result['llm']}
                    key=await store.put('llm-receipt',digest([job['key'],job['attempts']]),receipt)
                    result['llm']={'artifact_key':key,'sha256':digest(receipt),'version':result['prompt_version']}
                await queue.complete(job,result)
                from .news import refresh
                try:await refresh(store,brain)
                except Exception:pass
            except Exception as exc:
                if job['attempts']>=queue.max_attempts:
                    result=await asyncio.to_thread(generate,raw,None);result['publication_ready']=False
                    result['validation']['internal_error']=type(exc).__name__;await queue.complete(job,result)
                else:await queue.retry(job,exc)
        # Existing zero-wait MySQL pipeline admission: one bounded worker, no daemon.
        await _run_serialized_dataset_pipeline(super_engine,'brain:details:published',process,'published-details',wait=False)
    finally:
        for engine in engines:await engine.dispose()


if __name__=='__main__':
    try:asyncio.run(run(Path(__file__).resolve().parents[2]))
    except Exception as exc:
        print(json.dumps({'error':type(exc).__name__}));raise SystemExit(1)
