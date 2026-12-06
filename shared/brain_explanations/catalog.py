"""Dataset adapters, shared by every model using the same transformation.

No model ids or prompts. Adapter identity and field mapping belong in TOML.
Only a provider may certify its own native feature/source mapping. Generic
context membership is a source population, not proof of ML training membership.
"""
from collections import defaultdict
from datetime import datetime, date, time, timezone
from zoneinfo import ZoneInfo
import re
from .contracts import EvidenceError, canonical, digest, number, utc, informative_source


def timestamp(value, zone):
    if isinstance(value,str):value=datetime.fromisoformat(value.replace('Z','+00:00'))
    if not isinstance(value,datetime):raise EvidenceError('invalid dataset timestamp')
    if value.tzinfo is None:
        clock=ZoneInfo(zone);early=value.replace(tzinfo=clock,fold=0);late=value.replace(tzinfo=clock,fold=1)
        if early.utcoffset()!=late.utcoffset():raise EvidenceError('ambiguous or nonexistent source local clock')
        value=early
    return utc(value).isoformat()


def primitive(value):
    if isinstance(value,(datetime,date,time)):return value.isoformat()
    if isinstance(value,(str,int,float,bool)) or value is None:return value
    # Decimal is deliberately represented exactly, never silently rounded.
    if type(value).__name__=='Decimal':return str(value)
    raise EvidenceError('unsupported source cell')


class Catalog:
    def __init__(self, specification, *, namespace, observed_at):
        self.spec=dict(specification);self.namespace=namespace;self.observed_at=utc(observed_at).isoformat()
        if self.spec.get('adapter') not in ('context_events','numeric_delta','calendar','native'):
            raise EvidenceError('unsupported explanation source adapter')
        self.rows={};self.groups=defaultdict(list);self.contexts={};self.version=None
        self.numeric_seed=None

    def update(self, dataset, ctx_index, *, max_records=100000):
        """Off-path delta reconciliation. Unchanged rows retain their first receipt.

        A caller supplies the existing immutable namespace dataset; no SQL here.
        Source row identities, exact cells and versions survive re-training.
        """
        spec=self.spec;zone=spec.get('timezone','UTC');old=self.rows;rows={};groups=defaultdict(list)
        if len(dataset)>max_records:raise EvidenceError('source catalog record budget')
        previous=None
        for raw in dataset:
            pk=raw.get(spec.get('id_field','id'))
            if pk is None and spec.get('identity_fields'):
                if all(raw.get(k) is not None for k in spec['identity_fields']):
                    pk=digest([primitive(raw[k]) for k in spec['identity_fields']])
            if pk is None:continue
            event=raw.get(spec.get('event_field','date'))
            if event is None:continue
            cells={k:primitive(v) for k,v in raw.items() if isinstance(k,str) and not isinstance(v,(dict,list,tuple))}
            row_version=digest(cells);ref=spec.get('dataset','dataset')+':'+str(pk)
            event_at=timestamp(event,zone)
            known=raw.get(spec.get('available_field','available_at'))
            prior=old.get(ref) or (self.numeric_seed if self.numeric_seed and self.numeric_seed['source_ref']==ref else None)
            same=prior and prior.get('source_version',prior['version'])==row_version
            received_at=prior.get('received_at',prior['available_at']) if same else self.observed_at
            if known is not None:
                available_at=max(utc(timestamp(known,zone)),utc(received_at)).isoformat();availability='source_recorded_and_received'
            else:
                prior=old.get(ref)
                available_at=prior['available_at'] if prior and prior.get('source_version',prior['version'])==row_version else self.observed_at
                availability='first_observed'
            kind=str(raw.get(spec.get('group_field',spec.get('context_field','event_type'))) or '').lower().strip()
            adapter=spec['adapter'];description=raw.get(spec.get('description_field','description_ru'))
            if adapter=='numeric_delta':
                try:value=number(raw.get(spec.get('value_field','value')))
                except (TypeError,ValueError):continue
                if previous is None:
                    self.numeric_seed={'source_ref':ref,'source_version':row_version,'version':row_version,
                                       'received_at':received_at,'available_at':available_at}
                    previous=(value,ref,available_at,event_at);continue
                delta=value-previous[0]
                kind='rate_hike' if delta>0 else 'rate_cut' if delta<0 else 'rate_unchanged'
                label=spec.get('label_ru','Значение числового ряда')
                description=f'{label}: {value:g}; изменение относительно предыдущего наблюдения {delta:+g}'
                cells['comparison_source_ref']=previous[1];cells['previous_value']=previous[0]
                cells['previous_event_at']=previous[3];cells['previous_available_at']=previous[2]
                cells['delta']=delta
                available_at=max(utc(available_at),utc(previous[2])).isoformat()
                previous=(value,ref,available_at,event_at)
            if adapter=='calendar':
                from .source_math import calendar_key
                kind=calendar_key(raw)
                title=raw.get(spec.get('title_field','event_name'))
                if title and re.search('[А-Яа-яЁё]',str(title)):
                    description=str(title)+': '+', '.join(label+' '+str(raw[field]) for field,label in
                        [('actual_value','факт'),('forecast_value','прогноз'),('previous_value','предыдущее значение')]
                        if raw.get(field) is not None)
            source_version=row_version;row_version=digest([source_version,cells,kind])
            prior=old.get(ref)
            if known is None and prior and prior['version']!=row_version:
                available_at=max(utc(available_at),utc(self.observed_at)).isoformat()
            row={'source_ref':ref,'version':row_version,'source_version':source_version,'event_at':event_at,'available_at':available_at,
                 'received_at':received_at,'declared_available_at':timestamp(known,zone) if known is not None else None,
                 'availability':availability,'group':kind,'cells':cells,'description_ru':description,
                 'semantic_status':'source_owned' if description else 'unresolved',
                 'field_metadata':spec.get('fields',{}),'hidden_fields':spec.get('hidden_fields',[])}
            rows[ref]=row;groups[kind].append(ref)
        self.rows=rows;self.groups=groups
        self.contexts={str(info['id']):{k:primitive(v) for k,v in info.items() if not isinstance(v,(dict,list,tuple))}
                       for info in ctx_index.values() if isinstance(info,dict) and info.get('id') is not None}
        self.version=digest([self.namespace,sorted((k,r['version'],r['available_at']) for k,r in rows.items()),self.contexts,spec])
        return self

    def document(self):
        return {'namespace':self.namespace,'version':self.version,'specification':self.spec,
                'rows':self.rows,'groups':dict(self.groups),'contexts':self.contexts,'numeric_seed':self.numeric_seed}

    def describe(self, code, cutoff, *, max_examples=3, knowledge_cutoff=None):
        """Resolve existing code spelling; do not infer native hashes backwards."""
        spec=self.spec;adapter=spec['adapter'];ctx=None;shift=0;mode=None
        if adapter in ('context_events','numeric_delta'):
            m=re.fullmatch(r'(\d+)_(\d+)_(\d+)',str(code))
            if not m:return None
            ctx=self.contexts.get(m[1]);mode=int(m[2]);shift=int(m[3])
            if not ctx:return None
            group=str(ctx.get(spec.get('context_field','event_type')) or '').lower().strip()
        elif adapter=='calendar':
            # Declarative calendar mapping comes from the same pure classifier.
            if str(code) in self.groups:group=str(code)
            elif re.search(r'_0_\d+$',str(code)):
                group,last=str(code).rsplit('_',1);shift=int(last)
            else:return None
        else:return None
        cutoff=utc(cutoff);known=utc(knowledge_cutoff) if knowledge_cutoff else cutoff
        refs=[ref for ref in self.groups.get(group,[]) if utc(self.rows[ref]['event_at'])<=cutoff and utc(self.rows[ref]['available_at'])<=known
              and (not spec.get('verify_membership') or self.rows[ref]['cells'].get('source_membership_status')=='verified_frozen_transform')]
        if not refs:return None
        examples=[self.rows[ref] for ref in sorted(refs,key=lambda r:self.rows[r]['event_at'],reverse=True)
                  if informative_source(self.rows[ref]['cells'])][:max_examples]
        label=None
        if ctx:label=ctx.get('description_ru') or ctx.get('text_ru')
        if not label and adapter=='numeric_delta':
            direction={'rate_hike':'увеличения','rate_cut':'снижения','rate_unchanged':'сохранения прежнего значения'}[group]
            label=f'Исторические наблюдения {direction} показателя «{spec.get("label_ru","числовой ряд")}»'
        if not label and adapter=='calendar':
            label=examples[0].get('description_ru')
        return {'code':str(code),'description_ru':label,'semantic_status':'verified_catalog' if label else 'unresolved',
                'group':group,'mode':mode,'shift':shift,'shift_unit_hours':spec.get('shift_unit_hours',1),
                'source_refs':refs,'examples':examples,'stage':'source_population',
                'population_ref':digest([self.version,group,shift,mode])}


def restore(document):
    result=Catalog(document['specification'],namespace=document['namespace'],observed_at=datetime.now(timezone.utc))
    result.rows=document['rows'];result.groups=document['groups'];result.contexts=document['contexts'];result.version=document['version']
    result.numeric_seed=document.get('numeric_seed')
    return result
