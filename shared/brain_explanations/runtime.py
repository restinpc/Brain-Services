"""Optional Framework extension; no model-specific generator or new daemon.

Startup schedules a bounded background consumer after preload. All database and
LLM work happens there. /values only attaches an already published manifest.
"""
import asyncio
from collections import OrderedDict
from datetime import datetime, timezone, timedelta
import json
import math
import os
import time
from .contracts import Config, EvidenceError, canonical, digest, utc, config_identity, select_components
from .catalog import Catalog, restore, timestamp
from .history import HistoricalIndex
from .store import ArtifactStore
from .queue import Queue
from .pipeline import generate
from .transport import Ollama, admission, Busy


def representative_rows(dataset,spec):
    """Bound only the explanatory catalog, never the model's dataset/history."""
    limit=spec.get('representatives_per_group')
    if limit is None:return [dict(row) for row in dataset]
    if type(limit) is not int or not 1<=limit<=16:raise EvidenceError('invalid representative limit')
    import heapq
    groups={};field=spec.get('context_field','event_type');date=spec.get('event_field','date')
    for ordinal,row in enumerate(dataset):
        if row.get(date) is None:continue
        group=str(row.get(field) or '').lower().strip()
        if not group:continue
        at=timestamp(row[date],spec.get('timezone','UTC'))
        heap=groups.setdefault(group,[]);entry=(at,ordinal,row)
        if len(heap)<limit:heapq.heappush(heap,entry)
        elif entry[:2]>heap[0][:2]:heapq.heapreplace(heap,entry)
    return [dict(row) for heap in groups.values() for _,_,row in sorted(heap)]


class Runtime:
    def __init__(self,state,configuration,gate,log=None):
        self.state=state;self.raw=configuration.get('explanations',{});config_error=None
        try:self.config=Config.parse(configuration)
        except Exception as exc:self.config=Config();self.raw={};config_error=type(exc).__name__
        if self.config.delivery=='published':
            # Published-result work is invoked by normal Cron, not model state.
            self.config=Config()
        self.input_stage='eml_output' if configuration.get('eml',{}).get('enabled') else ('native_ml_universe' if state.USE_ML_VALUES else 'model_features')
        self.model_metadata={'input_stage':self.input_stage,'ml':configuration.get('ml',{}),'eml':configuration.get('eml',{}),'source':{k:v for k,v in self.raw.get('source',{}).items() if k in ('adapter','dataset','label_ru','fields','mode_definitions')}}
        self.gate=gate;self.log=log or (lambda *a:None);self.task=None;self.ready=False
        self.catalog=None;self.root=None;self.revision=None;self.receipts=OrderedDict();self.history={}
        self.pending_training=asyncio.Queue(maxsize=self.config.max_pending);self.training_keys={}
        self.pending_receipts=asyncio.Queue(maxsize=self.config.max_pending)
        self.rate_tokens={}
        self.price_chunks={};self.news_snapshot=None
        self.core_model_id=None
        self.declared_model_id=configuration.get('service',{}).get('id')
        self.pending_linear=asyncio.Queue(maxsize=1)
        self.pending_native=asyncio.Queue(maxsize=self.config.max_pending)
        self.status={'enabled':self.config.enabled,'ready':False,'last_error':config_error,'completed':0}
        self.parameters_hash=digest(config_identity({k:v for k,v in configuration.items() if k not in ('runtime','explanations','service')}))
        self.parameters_hash=digest([self.parameters_hash,self.raw.get('source',{}),state.PORT])

    def start(self):
        if self.config.enabled:self.task=asyncio.create_task(self.run(),name='brain-explanations')

    async def close(self):
        if self.task:
            self.task.cancel()
            try:await self.task
            except asyncio.CancelledError:pass

    async def capture_call(self,request,revision,invoke,*,rates_table=None):
        from .provenance import collect,final_requested
        if not self.config.enabled or (self.config.capture_mode=='final' and not final_requested()):
            return await invoke()
        with collect(self.config.max_bytes) as lineage:
            result=await invoke()
        self.observed(request,result,revision,lineage,rates_table=rates_table)
        return result

    def observed(self,request,payload,revision,lineage=None,rates_table=None):
        """Inside the existing namespace read lease. Constant-time metadata only."""
        if not self.ready or str(revision)!=str(self.revision) or not self.root:return
        try:
            raw=canonical(payload)
            if len(raw)>self.config.max_bytes:return
            key=digest([request,digest(payload)])
            self.receipts[key]={'enabled':True,'schema':'brain-explanation-provider-v1',
                'generation':self.root,'parameters_hash':self.parameters_hash,
                'payload_sha256':digest(payload),'port':int(self.state.PORT),'request':request,
                'input_stage':self.input_stage,
                'rates_table':rates_table,
                'asof':timestamp(request[2],self.raw.get('timezone','UTC'))}
            targets=self.raw.get('generation',{}).get('target_signal_ids')
            if targets is not None:self.receipts[key]['target_signal_ids']=list(targets)
            if self.news_snapshot:self.receipts[key]['news_snapshot']=self.news_snapshot
            training_key=self.training_keys.get(digest([str(request[2]),digest(payload)]))
            if training_key:self.receipts[key]['training_key']=training_key
            if lineage and lineage.linear and not self.pending_linear.full():
                identity=digest([self.root,request,lineage.linear[0][1]]);artifact=digest(['linear-witness',identity])
                self.pending_linear.put_nowait((identity,lineage.linear[0],digest(payload)))
                self.receipts[key]['linear_witness']=artifact
            if lineage and lineage.complete and lineage.events and not self.pending_native.full():
                events=json.loads(canonical(lineage.events));received=[]
                for event in events:
                    for row in event.get('records',[]):
                        if row.get('capture_received_at'):received.append(row.pop('capture_received_at'))
                identity=digest([self.root,request,digest(payload),events]);artifact=digest(['native-witness',identity])
                self.pending_native.put_nowait((identity,events,digest(payload)))
                self.receipts[key]['native_witness']=artifact
                if received:self.receipts[key]['native_captured_at']=max(received)
            if not self.pending_receipts.full():
                self.pending_receipts.put_nowait(json.loads(canonical(self.receipts[key])))
            self.receipts.move_to_end(key)
            while len(self.receipts)>128:self.receipts.popitem(last=False)
        except Exception:pass

    def attach(self,response,request):
        if not self.ready or not isinstance(response,dict):return response
        try:
            manifest=self.receipts.get(digest([request,digest(response.get('payLoad') or {})]))
            if manifest:response['explanation']=manifest
        except Exception:pass
        return response

    async def attach_saved(self,response,request):
        """Final cache hits reuse captured receipts; never reconstruct old traces."""
        self.attach(response,request)
        from .provenance import final_requested
        if not final_requested() or not self.ready or 'explanation' in response:return response
        try:
            identity=digest([self.root,request,digest(response.get('payLoad') or {})])
            manifest=await self.store.get(digest(['provider-receipt',identity]))
            if (manifest and manifest.get('generation')==self.root
                and manifest.get('parameters_hash')==self.parameters_hash
                and manifest.get('payload_sha256')==digest(response.get('payLoad') or {})
                and manifest.get('request')==request):response['explanation']=manifest
        except Exception:pass
        return response

    async def flush_receipts(self):
        while not self.pending_receipts.empty():
            manifest=self.pending_receipts.get_nowait()
            try:
                identity=digest([manifest['generation'],manifest['request'],manifest['payload_sha256']])
                key=digest(['provider-receipt',identity])
                # The first completed capture is immutable. A refreshed news
                # snapshot must not rewrite a cached calculation's provenance.
                if await self.capture_store.get(key) is None:
                    await self.capture_store.put('provider-receipt',identity,manifest)
            finally:self.pending_receipts.task_done()

    def install_capture(self,model_module):
        if self.config.enabled:
            try:
                import inspect
                from pathlib import Path
                paths=set(Path(__file__).parent.glob('*.py'));model_path=Path(model_module.__file__).resolve();paths.add(model_path)
                self.core_model_id=int(self.raw.get('core_model_id',self.declared_model_id or model_path.parent.name))
                if not 1<=self.core_model_id<=100000:raise EvidenceError('invalid Core model identity')
                for value in vars(model_module).values():
                    try:
                        path=Path(inspect.getsourcefile(value)).resolve()
                        if path.parent==model_path.parent:paths.add(path)
                    except (TypeError,ValueError,OSError):pass
                files=sorted((p.name,digest(p.read_text(encoding='utf-8'))) for p in paths)
                self.parameters_hash=digest([self.parameters_hash,files,getattr(model_module,'MODEL_CACHE_VERSION',None)])
            except Exception:self.status['last_error']='SourceFingerprintUnavailable';self.config=Config();return
        binding=self.raw.get('source',{}).get('transform_binding')
        if not self.config.enabled or not binding:return
        original=getattr(model_module,binding,None)
        if not callable(original) or original.__module__!='brain_eml.engine':
            self.status['last_error']='UnsupportedTransformBinding';return
        from functools import wraps
        @wraps(original)
        def capture_transform(state,values,*,mode=0):
            result=original(state,values,mode=mode)
            try:
                from .provenance import active,linear
                if active():
                    from brain_eml.engine import normalize
                    registry=getattr(model_module,self.raw.get('source',{}).get('state_identity_binding',''),None)
                    identity=next((k for k,v in registry.items() if v is state),None) if isinstance(registry,dict) else None
                    if identity is not None:linear(state,normalize(values,mode),result,digest(identity))
            except Exception:pass
            return result
        setattr(model_module,binding,capture_transform)

    async def flush_linear(self):
        if self.pending_linear.empty():return
        identity,(state,document),payload_hash=self.pending_linear.get_nowait()
        try:
            from .linear import witness
            rows=await asyncio.to_thread(witness,state,document)
            groups={}
            for code,row in rows.items():groups.setdefault(digest(code)[:2],{})[code]=row
            buckets={}
            for group,entries in groups.items():
                chunks=[];codes=list(entries)
                for offset in range(0,len(codes),100):
                    part={'rows':{k:entries[k] for k in codes[offset:offset+100]}}
                    chunks.append(await self.capture_store.put('linear-witness-chunk',digest(part),part))
                buckets[group]=chunks
            await self.capture_store.put('linear-witness',identity,{'buckets':buckets,'payload_sha256':payload_hash,
                'state_identity':document['state_identity']})
        finally:self.pending_linear.task_done()

    async def flush_native(self):
        while not self.pending_native.empty():
            identity,events,payload_hash=self.pending_native.get_nowait()
            try:
                grouped={}
                for event in events:
                    if event.get('kind')=='feature':grouped.setdefault(event['code'],[]).append(event)
                buckets={}
                for code,entries in grouped.items():
                    group=digest(code)[:2];part={'rows':{code:entries}}
                    key=await self.capture_store.put('native-witness-chunk',digest(part),part)
                    buckets.setdefault(group,[]).append(key)
                await self.capture_store.put('native-witness',identity,{'buckets':buckets,'payload_sha256':payload_hash})
            finally:self.pending_native.task_done()

    async def witness_rows(self,provider,kind,codes):
        if not provider.get(kind.replace('-','_')):return {}
        document=await self.store.get(provider[kind.replace('-','_')])
        if not document or document.get('payload_sha256')!=provider['payload_sha256']:
            raise EvidenceError('missing or incompatible transform witness')
        result={}
        for bucket in {digest(code)[:2] for code in codes}:
            for key in document['buckets'].get(bucket,[]):
                part=await self.store.get(key)
                if not part:raise EvidenceError('missing witness chunk')
                result.update({k:v for k,v in part['rows'].items() if k in codes})
        return result

    async def check_schema(self):
        from sqlalchemy import text
        async with self.state.engine_super.connect() as conn:
            # SUPER is the existing canonical B1 connection; explicit schema
            # qualification prevents using Vlad's service database by accident.
            await conn.execute(text('SELECT artifact_key FROM brain.brain_explanation_artifact LIMIT 0'))
            await conn.execute(text('SELECT signal_key FROM brain.brain_signal_explanation LIMIT 0'))
            nullable=(await conn.execute(text("SELECT IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA='brain' AND TABLE_NAME='brain_signal_explanation' AND COLUMN_NAME='trade_history_id'"))).scalar()
            if nullable!='YES':raise EvidenceError('optional Predict trade-link migration is required')
        async with self.state.engine_brain.connect() as conn:
            # Trade history is canonical B1-only; children may submit Predict
            # evidence without a local trade outbox. Missing B1 history is fatal.
            self.local_outbox=bool((await conn.execute(text("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA='brain' AND TABLE_NAME='brain_trade_history'"))).scalar())
            if self.local_outbox or self.state.cache_writer:
                await conn.execute(text('SELECT explanation_pending,explanation_port FROM brain.brain_trade_history LIMIT 0'))
            if self.core_model_id is not None:
                # Do not advertise a manifest until same-write cache provenance
                # is supported locally. No DDL or schema repair at startup.
                prefix='brain_signal'+str(self.core_model_id)
                targets=self.raw.get('generation',{}).get('target_signal_ids')
                suffix='('+ '|'.join(str(int(x)) for x in targets)+')' if targets else '[0-9]+'
                rows=(await conn.execute(text('''SELECT t.TABLE_NAME,
                    MAX(c.COLUMN_NAME=CASE WHEN t.TABLE_NAME=:inputs THEN 'explanation_manifest' ELSE 'explanation_evidence' END) AS present
                    FROM information_schema.TABLES t LEFT JOIN information_schema.COLUMNS c
                    ON c.TABLE_SCHEMA=t.TABLE_SCHEMA AND c.TABLE_NAME=t.TABLE_NAME
                    WHERE t.TABLE_SCHEMA='brain' AND (t.TABLE_NAME=:inputs OR t.TABLE_NAME REGEXP :pattern)
                    GROUP BY t.TABLE_NAME'''),{'inputs':'brain_neuronet'+str(self.core_model_id),
                    'pattern':'^'+prefix+'(_history_[a-z_]+|_'+suffix+')$'})).all()
                if not rows or not any(r[0]=='brain_neuronet'+str(self.core_model_id) for r in rows) or any(not r[1] for r in rows):
                    raise EvidenceError('same-write Core cache evidence migration is required')

    async def read_result(self,key,cutoff=None):
        from sqlalchemy import text
        import re
        if not isinstance(key,str) or not re.fullmatch('[a-f0-9]{64}',key):return None
        async with self.state.engine_super.connect() as conn:
            row=(await conn.execute(text('SELECT status,result,result_sha256 FROM brain.brain_signal_explanation WHERE signal_key=:key AND status=\'ready\''),{'key':key})).first()
        if not row:return None
        if cutoff is not None:
            saved=json.loads(row[1]);used=saved.get('evidence',{}).get('signal',{})
            if utc(used.get('evidence_cutoff',used.get('decision_at')))>utc(cutoff):return None
        return {'status':row[0],'result':row[1],'result_sha256':row[2]}

    async def enqueue_predict(self,evidence):
        if not self.config.enabled or not self.ready or not hasattr(self,'queue'):
            raise EvidenceError('explanations are not ready')
        if not isinstance(evidence,dict) or evidence.get('schema')!='brain-decision-evidence-v1' or evidence.get('trace_reconciled') is not True:
            raise EvidenceError('actual Core decision witness required')
        if evidence.get('selection_policy')!='absolute10_aligned5_v1':
            raise EvidenceError('current factor policy witness required')
        provider=evidence.get('provider',{})
        if provider.get('port')!=int(self.state.PORT) or not evidence.get('components'):
            raise EvidenceError('wrong provider or empty decision witness')
        if self.core_model_id is not None and evidence.get('signal',{}).get('model')!=self.core_model_id:
            raise EvidenceError('wrong Core model')
        signal=evidence.get('signal',{})
        from .contracts import number
        if number(signal.get('score'))==0:raise EvidenceError('no directional Predict')
        if utc(signal['decision_at'])>datetime.now(timezone.utc):raise EvidenceError('future decision')
        catalog=await self.store.get(provider.get('generation'))
        if not catalog or catalog.get('parameters_hash')!=provider.get('parameters_hash'):
            raise EvidenceError('frozen provider unavailable')
        return await self.queue.enqueue(evidence,int(self.state.PORT))

    def install(self,app):
        from fastapi import Request,HTTPException
        @app.post('/explanations/predict',include_in_schema=False,status_code=202)
        async def explanation_predict(request:Request):
            if not request.client or request.client.host not in ('127.0.0.1','::1'):
                raise HTTPException(status_code=403,detail='local Core only')
            payload=bytearray()
            async for chunk in request.stream():
                if len(payload)+len(chunk)>524288:raise HTTPException(status_code=413,detail='decision witness budget')
                payload.extend(chunk)
            try:key=await self.enqueue_predict(json.loads(payload))
            except (ValueError,TypeError,KeyError):raise HTTPException(status_code=422,detail='usable captured Predict required')
            return {'status':'pending','key':key}

        @app.get('/explanations/result',include_in_schema=False)
        async def explanation_result(request:Request,key:str,cutoff:str=None):
            if not request.client or request.client.host not in ('127.0.0.1','::1'):
                raise HTTPException(status_code=403,detail='local Details only')
            try:result=await self.read_result(key,cutoff)
            except Exception:result=None
            if result is None:raise HTTPException(status_code=404,detail='saved explanation unavailable')
            return result

    async def publish_catalog(self):
        s=self.state;revision=s.snapshot_cache_revision
        if self.root and revision==self.revision:return
        spec=self.raw.get('source',{})
        if not spec:raise EvidenceError('source adapter not configured')
        observed=datetime.now(timezone.utc)
        catalog=self.catalog or Catalog(spec,namespace=str(s.PORT),observed_at=observed)
        catalog.observed_at=observed.isoformat()
        # Model calls remain readers. The background work cannot mutate model
        # arrays; an exclusive refresh waits for this read lease to finish.
        async with self.gate.read():
            revision=s.snapshot_cache_revision
            # Freeze scalar row dictionaries only. No DB work holds the model
            # state lease; source corrections publish a new generation later.
            dataset=await asyncio.to_thread(representative_rows,s.dataset,spec)
            contexts={k:dict(v) for k,v in (s.ctx_index or {}).items()}
        from .projection import hydrate
        dataset=await hydrate(dataset,spec,{'vlad':s.engine_vlad,'brain':s.engine_brain,'super':s.engine_super})
        provider=spec.get('provider')
        if provider:
            from importlib import import_module
            import inspect
            module,sep,name=provider.partition(':')
            if not sep:raise EvidenceError('invalid source provider')
            callback=getattr(import_module(module),name)
            if inspect.iscoroutinefunction(callback):
                dataset=await callback(dataset,engines={'vlad':s.engine_vlad,'brain':s.engine_brain,'super':s.engine_super},previous=catalog.rows)
            else:dataset=await asyncio.to_thread(callback,dataset)
        observed=datetime.now(timezone.utc);catalog.observed_at=observed.isoformat()
        await asyncio.to_thread(catalog.update,dataset,contexts,max_records=self.config.max_records)
        # Content-addressed chunks reuse unchanged data. No large JSON or DB
        # traversal in /values; one root key enters the Core response.
        groups={}
        for group,refs in catalog.groups.items():
            chunks=[]
            for offset in range(0,len(refs),200):
                records={ref:catalog.rows[ref] for ref in refs[offset:offset+200]}
                chunk={'rows':records};identity=digest(chunk)
                chunks.append(await self.store.put('source-chunk',identity,chunk))
            groups[group]=chunks
        document={'namespace':catalog.namespace,'version':catalog.version,'specification':catalog.spec,
                  'numeric_seed':catalog.numeric_seed,
                  'contexts':catalog.contexts,'groups':groups,'observed_at':observed.isoformat(),
                  'parameters_hash':self.parameters_hash,'revision':str(revision),'schema':'brain-semantic-catalog-v1'}
        recent={'rows':sorted(catalog.rows.values(),key=lambda r:r['event_at'],reverse=True)[:12]}
        document['recent_key']=await self.store.put('recent-source-rows',digest(recent),recent)
        root=await self.store.put('catalog-'+str(s.PORT),digest(document),document)
        self.catalog=catalog;self.root=root;self.revision=revision;self.ready=True;self.status['ready']=True
        # Full source text is durable in chunks. Keep only the reusable index
        # and compact metadata resident between background updates.
        for row in catalog.rows.values():
            for field in ('text','body'):row['cells'].pop(field,None)

    async def refresh_prices(self):
        s=self.state;spec=self.raw.get('source',{});observed=datetime.now(timezone.utc)
        captured={}
        async with self.gate.read():
            for table,rows in s.global_rates.items():
                token=(id(rows),len(rows),s.last_rates_refresh.get(table))
                if self.rate_tokens.get(table)==token:continue
                # The existing Framework reconciles the last 72h / 50 D1 bars.
                # Initial load reads once; subsequent passes reuse that policy.
                span=1200 if table.endswith('_day') else 73
                if table in self.rate_tokens and rows:
                    from bisect import bisect_left
                    dates=s.global_rates_dates.get(table,[])
                    first=bisect_left(dates,rows[-1]['date']-timedelta(hours=span)) if dates else 0
                else:first=0
                captured[table]=([dict(r) for r in rows[first:]],token)
        for table,(rows,token) in captured.items():
            index=self.history.setdefault(table,HistoricalIndex(str(s.PORT),horizons=self.config.horizons))
            updates=[]
            for row in rows:
                value=row.get('open');at=row.get('date')
                if value is None:continue
                at_iso=timestamp(at,self.raw.get('timezone','UTC'))
                available=max(utc(at_iso),observed).isoformat()
                version=digest([at_iso,str(value)])
                old=index.prices.get(table,{}).get(utc(at_iso))
                if old and old.version==version:continue
                updates.append({'at':at_iso,'available_at':available,'value':value,'version':version})
            await asyncio.to_thread(index.update_prices,table,updates)
            self.rate_tokens[table]=token
        if captured:await self.persist_prices()

    async def persist_prices(self):
        tables={}
        for table,index in self.history.items():
            chunks=self.price_chunks.setdefault(table,{})
            for block in index.dirty_price_blocks.get(table,set()):
                def encode_block():
                    prices=index.prices[table]
                    return [{'at':at.isoformat(),'available_at':prices[at].available_at.isoformat(),
                             'value':prices[at].value,'version':prices[at].version}
                            for at in sorted(index.price_blocks[table][block])]
                document={'table':table,'block':block,'prices':await asyncio.to_thread(encode_block)}
                chunks[block]=await self.store.put('price-chunk',digest(document),document)
            tables[table]=[chunks[k] for k in sorted(chunks)]
        document={'tables':tables,'port':self.state.PORT,'parameters_hash':self.parameters_hash}
        await self.store.put('prices-'+str(self.state.PORT),digest(document),document)
        for index in self.history.values():index.dirty_price_blocks.clear()

    async def recover(self):
        _,prices=await self.store.latest('prices-'+str(self.state.PORT))
        if prices and prices.get('parameters_hash')==self.parameters_hash:
            for table,chunks in prices['tables'].items():
                index=self.history.setdefault(table,HistoricalIndex(str(self.state.PORT),horizons=self.config.horizons))
                for key in chunks:
                    document=await self.store.get(key)
                    if not document:raise EvidenceError('missing persisted prices')
                    index.update_prices(table,document['prices'])
                    if 'block' in document:self.price_chunks.setdefault(table,{})[document['block']]=key
                if self.price_chunks.get(table):index.dirty_price_blocks.pop(table,None)
        _,document=await self.store.latest('catalog-'+str(self.state.PORT))
        if document and document.get('parameters_hash')==self.parameters_hash:
            partial={**document,'rows':{},'groups':{}}
            for group,chunks in document['groups'].items():
                refs=[]
                for key in chunks:
                    chunk=await self.store.get(key)
                    if not chunk:raise EvidenceError('missing persisted sources')
                    partial['rows'].update(chunk['rows']);refs.extend(chunk['rows'])
                partial['groups'][group]=refs
            self.catalog=restore(partial)

    async def resolve(self,raw):
        provider=raw['provider'];document=await self.store.get(provider['generation'])
        if not document or document['parameters_hash']!=provider['parameters_hash']:
            raise EvidenceError('frozen catalog unavailable')
        # Resolve only groups used by selected factors, not the whole source.
        partial={**document,'rows':{},'groups':{}}
        temporary=restore({**partial,'groups':{k:[] for k in document['groups']}})
        selected=[]
        output_codes={code for c in raw.get('components',[]) for code in c.get('features',{}).values()}
        linear=await self.witness_rows(provider,'linear-witness',output_codes)
        native=await self.witness_rows(provider,'native-witness',output_codes)
        for component in raw.get('components',[]):
            codes=list(component.get('features',{}).values())
            if provider.get('input_stage')=='eml_output':
                codes=[r['code'] for code in codes if linear.get(code,{}).get('reconciled') for r in linear[code]['contributors']]
            for code in codes:
                # The native forward mapping is authoritative; hashes do not
                # get reverse-decoded by this adapter.
                if temporary.spec['adapter'] in ('context_events','numeric_delta'):
                    ctx=temporary.contexts.get(str(code).split('_')[0],{})
                    group=str(ctx.get(temporary.spec.get('context_field','event_type')) or '').lower().strip()
                    selected.append(group)
                elif temporary.spec['adapter']=='calendar':selected.append(str(code) if str(code) in document['groups'] else str(code).rsplit('_',1)[0])
        for group in set(selected):
            refs=[]
            for key in document['groups'].get(group,[]):
                chunk=await self.store.get(key)
                if not chunk:raise EvidenceError('source chunk unavailable')
                partial['rows'].update(chunk['rows']);refs.extend(chunk['rows'])
            partial['groups'][group]=refs
        selector=document['specification'].get('selector_provider')
        criteria={}
        if selector:
            from importlib import import_module
            module,sep,name=selector.partition(':')
            if not sep:raise EvidenceError('invalid source selector')
            criteria=getattr(import_module(module),name)(provider)
            partial['rows']={k:r for k,r in partial['rows'].items() if all(r['cells'].get(field)==value for field,value in criteria.items())}
            partial['groups']={k:[ref for ref in refs if ref in partial['rows']] for k,refs in partial['groups'].items()}
            partial['version']=digest([partial['version'],criteria])
        catalog=restore(partial);signal=dict(raw['signal']);components=[]
        signal['evidence_cutoff']=min(utc(signal['decision_at']),utc(raw.get('calculation_at') or signal['decision_at'])).isoformat()
        signal['model_asof']=min(utc(signal['decision_at']),utc(provider['asof'])).isoformat()
        training=None
        if provider.get('training_key'):
            candidate=await self.store.get(provider['training_key'])
            if candidate and candidate.get('catalog_key')==provider['generation'] and candidate.get('universe_sha256')==provider['payload_sha256'] and utc(candidate['control'])<=utc(signal['evidence_cutoff']):
                training=candidate
        for ordinal,term in enumerate(select_components(raw.get('components',[]),signal['score'],self.config.max_factors)):
            features=[];examples=[]
            for code in term.get('features',{}).values():
                if provider.get('input_stage')=='eml_output':
                    path=linear.get(code,{})
                    infos=[catalog.describe(r['code'],signal['model_asof'],knowledge_cutoff=signal['evidence_cutoff']) for r in path.get('contributors',[])]
                    if path.get('reconciled') and infos and all(infos):
                        info={'code':code,'description_ru':None,'semantic_status':'unresolved','stage':'eml_linear_combination',
                            'source_refs':sorted({ref for f in infos for ref in f['source_refs']}),
                            'examples':[r for f in infos for r in f['examples']][:4],'linear_path':path}
                    else:info=None
                elif code in native:
                    events=native[code];records={}
                    for event in events:
                        for row in event.get('records',[]):
                            known=max(utc(row['available_at']),utc(provider.get('native_captured_at',row['available_at'])))
                            if utc(row['event_at'])<=utc(signal['model_asof']) and known<=utc(signal['evidence_cutoff']):
                                records[row['source_ref']]={**row,'available_at':known.isoformat()}
                    info={'code':code,'source_refs':list(records),'examples':list(records.values())[:4],
                          'stage':'native_provider_input','description_ru':next((e.get('description_ru') for e in events if e.get('description_ru')),None),
                          'semantic_status':'verified_catalog'} if records else None
                else:info=catalog.describe(code,signal['model_asof'],knowledge_cutoff=signal['evidence_cutoff'])
                if info:features.append(info);examples.extend(info['examples'])
            item={**term,'joint':term['kind']=='neuron','subject_ref':digest([provider['generation'],term['kind'],term['key']]),
                  'evidence_ref':digest([raw,ordinal]),'features':features,'examples':examples[:3],'history':[]}
            if not features or len(features)!=len(term.get('features',{})):item['lineage_status']='incomplete'
            if provider.get('input_stage')=='eml_output' and not all(f.get('linear_path',{}).get('reconciled') for f in features):
                # Identical spellings before and after EML do not mean identical
                # semantics. Never attribute a mixed matrix row to its namesake.
                item['lineage_status']='unresolved_transform'
            if training and provider.get('input_stage')!='eml_output':
                wanted=set(term.get('features',{}).values())
                matches=[r for r in training['records'] if wanted.issubset(r['codes'])]
                item['training_observations']={'role':'actual_training_membership','objective':training['objective'],
                    'stage':'native_ml_input','n':len(matches),'buy_objective':sum(r['target_sign']>0 for r in matches),
                    'sell_objective':sum(r['target_sign']<0 for r in matches),'examples':matches[:3],
                    'mode':training['mode'],'evidence_ref':provider['training_key']}
                try:
                    item['history'].extend(await self.training_reactions(item,training,matches,signal,provider))
                except EvidenceError as exc:item['training_history_status']=type(exc).__name__
            # Source-population replay is explicitly not original ML membership.
            try:
                if features and item['lineage_status']=='verified' and not catalog.spec.get('representatives_per_group') and all('group' in f for f in features):
                    item['population_ref']=digest([catalog.version,[(f['group'],f['shift']) for f in features]])
                    table='brain_rates_'+signal['instrument'].lower().replace('/','_')+('_day' if signal['day'] else '')
                    index=self.history.get(table)
                    if index:
                        codes=[]
                        unit=24 if signal['day'] else int(catalog.spec.get('shift_unit_hours',1))
                        for feature in features:
                            code=digest([criteria,feature['group'],feature['shift'],unit]);codes.append(code)
                            if index.feature_versions.get(code)==catalog.version:continue
                            updates=[]
                            for ref in feature['source_refs']:
                                row=catalog.rows[ref];event=utc(row['event_at']);step=unit*3600
                                slot=datetime.fromtimestamp(math.ceil(event.timestamp()/step)*step,tz=timezone.utc)+timedelta(hours=unit*feature['shift'])
                                updates.append({'feature':code,'source_ref':ref,'version':row['version'],'event_at':event.isoformat(),
                                                'available_at':row['available_at'],'slot':slot.isoformat()})
                            await asyncio.to_thread(index.reconcile_feature,code,catalog.version,updates,document['observed_at'])
                        identity=index.cache_identity(codes,table,signal['evidence_cutoff'],parameters_hash=provider['parameters_hash'],dataset_version=catalog.version,outcome_cutoff=signal['model_asof'])
                        history_key=digest(['historical-pattern',identity]);history=await self.store.get(history_key)
                        if history is None:
                            history=await asyncio.to_thread(index.precompute,codes,table,signal['evidence_cutoff'],parameters_hash=provider['parameters_hash'],dataset_version=catalog.version,outcome_cutoff=signal['model_asof'])
                            history_key=await self.store.put('historical-pattern',history['key'],history)
                        for hours,stats in history['horizons'].items():
                            if stats['n']:
                                item['history'].append({**stats,'subject_ref':item['population_ref'],'fidelity':'exact_source_predicate',
                                    'role':'retrospective_replay','objective':'price_return','cutoff':history['cutoff'],
                                    'entry_definition':'next_model_frame_plus_encoding_shift',
                                    'horizon_hours':int(hours),'artifact_ref':history_key,
                                        'evidence_ref':digest([history_key,item['population_ref'],int(hours)])})
                        # Prefer an actual intersection witness to unrelated
                        # representative articles from different historical dates.
                        joint=next((stats['examples'][0] for stats in history['horizons'].values() if stats.get('examples')),None)
                        if joint:
                            matched=[catalog.rows[ref] for ref in joint['source_refs'] if ref in catalog.rows]
                            item['joint_examples']=[{**joint,'role':'retrospective_source_intersection_not_training',
                                                     'sources':matched}]
                            # Retrospective witnesses remain in joint_examples. They
                            # must not replace the independently selected source examples.
            except EvidenceError as exc:item['history_status']=str(exc)[:96]
            components.append(item)
        context=await self.market_context(signal,document,provider)
        return {**raw,'signal':signal,'components':components,'catalog_version':catalog.version,'market_context':context,'model_metadata':raw.get('model_metadata') or {**self.model_metadata,'request_parameters':provider.get('request')}}

    async def training_reactions(self,item,training,matches,signal,provider):
        """Price markouts on exact prepared-record dates, explicitly in-sample.

        Extremum targets are never treated as successful trades. This reuses the
        same indexed engine and preserves both the training and outcome cutoffs.
        EML output rows are deliberately ineligible for namesake membership.
        """
        table='brain_rates_'+signal['instrument'].lower().replace('/','_')+('_day' if signal['day'] else '')
        index=self.history.get(table)
        if not index or not matches:return []
        version=provider['training_key'];feature=digest(['actual-training-dates',version,item['subject_ref']])
        if index.feature_versions.get(feature)!=version:
            rows=[{'feature':feature,'source_ref':version+':'+str(i),'version':digest(row),
                   'event_at':row['at'],'slot':row['at'],'available_at':training['control']}
                  for i,row in enumerate(matches)]
            await asyncio.to_thread(index.reconcile_feature,feature,version,rows,training['control'])
        kwargs={'parameters_hash':provider['parameters_hash'],'dataset_version':version,'outcome_cutoff':signal['model_asof']}
        identity=index.cache_identity((feature,),table,signal['evidence_cutoff'],**kwargs)
        key=digest(['training-markouts',identity]);history=await self.store.get(key)
        if history is None:
            history=await asyncio.to_thread(index.precompute,(feature,),table,signal['evidence_cutoff'],**kwargs)
            key=await self.store.put('training-markouts',identity,history)
        return [{**stat,'subject_ref':item['subject_ref'],'fidelity':'exact_predicate','role':'training_observations',
                 'objective':'price_return','cutoff':history['cutoff'],'horizon_hours':int(hours),'artifact_ref':key,
                 'evidence_ref':digest([key,item['subject_ref'],int(hours)]),
                 'training_ref':version,'entry_definition':'open_at_prepared_extremum_record_time',
                 'independent_validation':False}
                for hours,stat in history['horizons'].items() if stat['n']]

    async def market_context(self,signal,own_catalog,provider=None):
        result=[];cutoff=min(utc(signal['decision_at']),utc(signal.get('model_asof',signal['decision_at'])))
        if (provider or {}).get('news_snapshot'):
            from .news import select
            snapshot=await self.store.get(provider['news_snapshot'])
            if snapshot:result.extend(select(snapshot,signal['instrument'],min(utc(signal['decision_at']),utc(signal.get('evidence_cutoff',signal['decision_at'])))))
        table='brain_rates_'+signal['instrument'].lower().replace('/','_')+('_day' if signal['day'] else '')
        index=self.history.get(table)
        if index:
            prices=index.prices.get(table,{})
            # Bounded hourly lookup, independent of the retained price history.
            hour=cutoff.replace(minute=0,second=0,microsecond=0)
            ends=[at for offset in range(49) if (at:=hour-timedelta(hours=offset)) in prices and prices[at].available_at<=cutoff]
            if ends:
                end=max(ends);last=prices[end]
                for hours in (1,6,24):
                    first=prices.get(end-timedelta(hours=hours))
                    if first and first.available_at<=cutoff:
                        change=(last.value/first.value-1)*100
                        item={'kind':'price_markout','hours':hours,'end_at':end.isoformat(),
                              'available_at':max(first.available_at,last.available_at).isoformat(),
                              'entry':first.value,'exit':last.value,'change_pct':change,'magnitude_pct':abs(change),
                              'direction':'rise' if change>0 else 'fall' if change<0 else 'flat','direct_decision_link':False}
                        item['evidence_ref']=digest(item);item['subject_ref']=item['evidence_ref'];result.append(item)
        catalogs=[own_catalog]
        for port in self.raw.get('market_context',{}).get('catalog_ports',[])[:4]:
            if type(port) is not int or not 1024<=port<=65535:continue
            _,catalog=await self.store.latest('catalog-'+str(port))
            if catalog:catalogs.append(catalog)
        seen=set()
        for catalog in catalogs:
            if not catalog.get('recent_key'):continue
            recent=await self.store.get(catalog['recent_key'])
            for row in (recent or {}).get('rows',[]):
                if row['source_ref'] in seen or not cutoff-timedelta(hours=24)<=utc(row['event_at'])<=cutoff or utc(row['available_at'])>cutoff:continue
                seen.add(row['source_ref'])
                item={'kind':'source_context','source':row,'direct_decision_link':False,'available_at':row['available_at'],
                      'evidence_ref':digest(row),'subject_ref':digest(['market',row['source_ref'],row['version']])}
                result.append(item)
                if len(seen)>=2:return result
        return result

    async def reserve_cloud_request(self,job):
        """One conservative paid-call reservation, durable across B1 restarts.

        Reuse the artifact table and existing canonical MySQL pipeline lock.
        Unknown HTTP outcomes keep their reservation; no automatic paid retry.
        """
        from decimal import Decimal
        from sqlalchemy import text
        from brain_framework import _run_serialized_dataset_pipeline
        generation=self.raw.get('generation',{})
        budget_id=generation.get('budget_id','')
        import re
        if not re.fullmatch('[a-z0-9-]{1,20}',budget_id):raise EvidenceError('cloud budget id required')
        cap=Decimal(str(generation.get('budget_usd',0)))
        prior=Decimal(str(generation.get('prior_cost_usd',-1)))
        hold=Decimal('0.10')
        if not (0<cap<=Decimal('0.50') and 0<=prior<=cap):raise EvidenceError('invalid cloud budget')
        if Decimal(str(self.transport.max_request_usd))>hold:raise EvidenceError('cloud request exceeds reservation')
        if not self.state.cache_writer:raise EvidenceError('cloud generation only on B1')
        kind='or-hold-'+budget_id
        async def reserve():
            header={'cap_usd':str(cap),'prior_cost_usd':str(prior),'reservation_usd':str(hold)}
            await self.store.put('or-budget-config',budget_id,header)
            if await self.store.get(digest([kind,job['key']])):return False
            async with self.state.engine_super.connect() as conn:
                count=int((await conn.execute(text('SELECT COUNT(*) FROM brain.brain_explanation_artifact WHERE kind=:kind'),{'kind':kind})).scalar())
            if prior+(count+1)*hold>cap:
                self.status['cloud_budget_exhausted']=True;return False
            await self.store.put(kind,job['key'],{'signal_key':job['key'],'reserved_usd':str(hold)})
            self.status['cloud_reserved_requests']=count+1
            self.status['cloud_reserved_usd']=str(prior+(count+1)*hold)
            return True
        return await _run_serialized_dataset_pipeline(self.state.engine_super,'brain:details:openrouter-budget',reserve,'details')

    async def one(self):
        await self.queue.ingest(int(self.state.PORT),self.config.max_pending)
        job=await self.queue.claim(int(self.state.PORT))
        if not job:return
        try:
            evidence=await self.resolve(job['evidence'])
            transport=self.transport if job['attempts']<=self.queue.max_attempts else None
            if transport is not None and type(transport).__name__=='OpenRouter':
                if not await self.reserve_cloud_request(job):transport=None
            result=await asyncio.to_thread(generate,evidence,transport)
            if result.get('llm'):
                receipt={'signal_key':job['key'],'attempt':job['attempts'],'receipt':result['llm']}
                key=await self.store.put('llm-receipt',digest([job['key'],job['attempts']]),receipt)
                result['llm']={'artifact_key':key,'sha256':digest(receipt),'version':result['prompt_version']}
            if result.get('retryable') and job['attempts']<self.queue.max_attempts:
                await self.queue.retry(job,TimeoutError());return
            if await self.queue.complete(job,result):self.status['completed']+=1
        except Exception as exc:
            if job['attempts']>=self.queue.max_attempts:
                result=await asyncio.to_thread(generate,job['evidence'],None)
                result['validation']['internal_error']=type(exc).__name__
                await self.queue.complete(job,result)
            else:await self.queue.retry(job,exc)

    def training(self,records,*,control,parameters,mode,universe):
        """Side-channel after native training; no retraining/model calls or SQL."""
        if not self.ready or self.pending_training.full():return
        try:
            zone=self.raw.get('timezone','UTC')
            rows=[{'at':timestamp(r.date,zone),'target_sign':int(r.sign),'codes':list(r.codes),
                   'base_amp':float(r.base_amp)} for r in records]
            document={'role':'actual_training_membership','objective':'extremum_labels',
                'control':timestamp(control,zone),'parameters':parameters,'mode':mode,
                'catalog_key':self.root,'universe_sha256':digest(universe),'records':rows}
            if len(canonical(document))>self.config.max_bytes:return
            identity=digest(document);key=digest(['training-membership',identity])
            self.pending_training.put_nowait((identity,document))
            self.training_keys[digest([str(control),digest(universe)])]=key
            while len(self.training_keys)>128:self.training_keys.pop(next(iter(self.training_keys)))
        except Exception:pass

    async def flush_training(self):
        while not self.pending_training.empty():
            identity,document=self.pending_training.get_nowait()
            try:await self.capture_store.put('training-membership',identity,document)
            finally:self.pending_training.task_done()

    async def refresh_news(self):
        # Reuse the Framework's cancellation-safe, canonical MySQL pipeline
        # lock. Other model processes recheck the same 60s artifact under it.
        from brain_framework import _run_serialized_dataset_pipeline
        from .news import refresh
        async def operation():return await refresh(self.store,self.state.engine_super)
        self.news_snapshot,_=await _run_serialized_dataset_pipeline(
            self.state.engine_super,'brain:llm:news-snapshot:v1',operation,'brain_llm')

    async def run(self):
        while True:
            try:
                fill=getattr(self.state,'fill_task',None)
                if getattr(self.state,'_fill_cache_active',False) or (fill is not None and not fill.done()):
                    await asyncio.sleep(10);continue
                coordinator=getattr(self.state,'runtime_coordinator',None)
                if coordinator is not None and (getattr(coordinator,'model_active',0) or getattr(coordinator,'model_waiting',0)):
                    await asyncio.sleep(2);continue
                # Reuse Framework's existing cache ownership detector. A child
                # may compute model inputs, but may never own shared explanations.
                if self.state.cache_writer is None:
                    await asyncio.sleep(10);continue
                if not hasattr(self,'store'):
                    await self.check_schema()
                    self.store=ArtifactStore(self.state.engine_super,writer=self.state.cache_writer)
                    self.capture_store=ArtifactStore(self.state.engine_super,writer=True)
                    self.queue=Queue(self.state.engine_super,writer=True,producer=self.state.cache_writer,
                        outbox_engine=self.state.engine_brain,lease_seconds=360,
                        target_signal_ids=self.raw.get('generation',{}).get('target_signal_ids'))
                    if self.state.cache_writer:
                        url=os.getenv('BRAIN_OLLAMA_URL','http://192.168.188.192:11434')
                        generation=self.raw.get('generation',{})
                        self.status['generation_enabled']=generation.get('queue_admission_verified') is True
                        self.transport=None
                        if self.status['generation_enabled']:
                            if generation.get('provider','ollama')=='openrouter':
                                from .openrouter_transport import OpenRouter
                                self.transport=OpenRouter(model=generation.get('model','deepseek/deepseek-v4.1-flash-1017'),
                                    api_key_env=generation.get('api_key_env','OPENROUTER_API_KEY'),
                                    max_tokens=generation.get('max_tokens',6000),timeout=generation.get('timeout_seconds',120),
                                    max_request_usd=generation.get('max_request_usd',0.10),reasoning_effort=generation.get('reasoning_effort','low'))
                            elif generation.get('provider','ollama')=='ollama':
                                self.transport=Ollama(url,expected_digest=generation.get('model_digest'),num_ctx=generation.get('num_ctx',8192),max_request_bytes=generation.get('max_request_bytes',49152))
                                if generation.get('mode')=='analyst':self.transport.purpose='analyst'
                            else:raise EvidenceError('unknown explanation provider')
                        await self.recover()
                if not self.state.cache_writer:
                    root,document=await self.store.latest('catalog-'+str(self.state.PORT))
                    if document and document.get('parameters_hash')==self.parameters_hash:
                        self.root=root;self.revision=document['revision'];self.ready=True;self.status['ready']=True
                    if self.raw.get('market_context',{}).get('brain_llm_news') is True:
                        from .news import KIND
                        self.news_snapshot,_=await self.store.latest(KIND)
                    await self.flush_training();await self.flush_native();await self.flush_linear();await self.flush_receipts()
                    if self.local_outbox:
                        await self.queue.ingest(int(self.state.PORT),self.config.max_pending)
                    await asyncio.sleep(10);continue
                if self.raw.get('market_context',{}).get('brain_llm_news') is True:
                    try:
                        await self.refresh_news()
                    except Exception as exc:self.status['news_error']=type(exc).__name__
                await self.refresh_prices()
                await self.publish_catalog()
                await self.flush_training()
                await self.flush_native();await self.flush_linear();await self.flush_receipts()
                await self.one()
                self.status['last_error']=None
            except asyncio.CancelledError:raise
            except Exception as exc:
                self.status['last_error']=type(exc).__name__
            await asyncio.sleep(5)
