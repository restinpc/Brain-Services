"""Optional source lineage side channel; exceptions never enter model math.

Providers describe their transformations once, without model-specific prompts.
Consumers must persist a complete immutable version before advertising its key.
"""
from contextvars import ContextVar
from contextlib import contextmanager
from .contracts import canonical

_collector=ContextVar('brain_explanation_lineage',default=None)


class LineageBatch:
    def __init__(self,max_bytes=524288):
        self.events=[];self.bytes=0;self.max_bytes=max_bytes;self.complete=True
        self.linear=[]

    def emit(self,event):
        if not self.complete:return
        try:
            raw=canonical(event)
            if self.bytes+len(raw)>self.max_bytes:
                self.complete=False;self.events.clear();return
            self.events.append(__import__('json').loads(raw));self.bytes+=len(raw)
        except Exception:
            self.complete=False;self.events.clear()


@contextmanager
def collect(max_bytes=524288):
    batch=LineageBatch(max_bytes);token=_collector.set(batch)
    try:yield batch
    finally:_collector.reset(token)


def emit(event):
    sink=_collector.get()
    if sink is not None:sink.emit(event)


def active():return _collector.get() is not None


def linear(state,values,output,state_identity):
    sink=_collector.get()
    if sink is None or sink.linear:return
    # Freeze input/output dictionaries; weights are already immutable native
    # arrays and remain shared references until the off-path consumer finishes.
    try:
        if state.W.nbytes+state.M.nbytes>16*1024**2:return
        document={'input':dict(values),'output':dict(output),'state_identity':state_identity}
        if len(canonical(document))>sink.max_bytes:return
        sink.linear.append((state,document))
    except Exception:pass


def factor(code,source_refs,*,stage,expression,description_ru=None,population=None,records=None):
    emit({'kind':'feature','code':str(code),'source_refs':source_refs,'stage':stage,
          'expression':expression,'description_ru':description_ru,'population':population,'records':records or []})


def aliases(mapping,*,at=None):
    sink=_collector.get()
    if sink is None:return
    for event in sink.events:
        if at is not None:
            from .contracts import utc
            try:
                if utc(event.get('population',{}).get('context_at'))!=utc(at):continue
            except (TypeError,ValueError):continue
        if event.get('kind')=='feature' and event['code'] in mapping:event['code']=mapping[event['code']]


def native_feature(code,records,*,at,dataset_version,description_ru=None,expression='native_provider'):
    if not active():return
    try:
        from .contracts import digest,utc
        from datetime import datetime,timezone
        received=datetime.now(timezone.utc)
        def safe(value):
            if isinstance(value,datetime):return value.isoformat()
            if isinstance(value,dict):return {str(k):safe(v) for k,v in value.items()}
            if isinstance(value,(list,tuple)):return [safe(v) for v in value]
            if type(value).__name__=='Decimal':return str(value)
            return value
        sources=[]
        for record in records[:12]:
            data=safe(record)
            cells={k:(v[:900] if isinstance(v,str) else v) for k,v in data.items()}
            available=data.get('available_at') or data.get('feature_ready_at_utc') or data.get('observed_at_utc') or data.get('event_available_at_utc') or data.get('source_available_at_utc')
            if available is None:continue
            event=data.get('event_at') or data.get('published_at') or available
            # The current input snapshot is known at capture. An old release
            # timestamp alone never certifies when this model saw that version.
            version=digest(data);ref='native:'+dataset_version+':'+version
            sources.append({'source_ref':ref,'version':version,'event_at':utc(event).isoformat(),
                'available_at':utc(available).isoformat(),'capture_received_at':received.isoformat(),'cells':cells,'semantic_status':'source_owned',
                'description_ru':data.get('description_ru')})
        factor(code,[r['source_ref'] for r in sources],stage='native_provider_input',expression=expression,
               description_ru=description_ru,records=sources,population={'context_at':str(at),'dataset_version':dataset_version})
    except Exception:pass


def training(records,*,control,parameters,mode,label_definition):
    sink=_collector.get()
    if sink is None:return
    # Called on prepared native records, never replays training or changes records.
    sink.emit({'kind':'training_membership','control':control,'parameters':parameters,
               'mode':mode,'label_definition':label_definition,'records':records})


_final_requested = ContextVar('brain_final_explanation_requested', default=False)


def final_requested():
    return _final_requested.get()


def final_request(function):
    """Scope a /values request, including copied executor/singleflight contexts.

    This flag is metadata only: it never enters a numerical cache identity.
    Intermediate calls and /compute_batch do not opt in implicitly.
    """
    from functools import wraps
    @wraps(function)
    async def scoped(*args, **kwargs):
        token = _final_requested.set(kwargs.get('_explain') is True)
        try:
            return await function(*args, **kwargs)
        finally:
            _final_requested.reset(token)
    return scoped
