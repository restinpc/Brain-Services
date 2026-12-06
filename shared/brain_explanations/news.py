"""Read existing Brain LLM ratings; never classify news or call a model.

Shared B1 snapshot is published before a decision and frozen by its manifest.
No Model77/78 import, dataset, port or materialized ensemble table is required.
"""
from datetime import datetime, timezone, timedelta
import math
import re
import statistics
from urllib.parse import urlsplit, parse_qsl, urlencode
from .contracts import EvidenceError, digest, utc

MODELS=('gpt-oss:20b','gemma3:12b','deepseek-r1:8b')
SOURCES=('cnn','nyt','wsj','twp','tgd')
CURRENCIES=('usd','eur','btc','eth')
KIND='brain-llm-news-snapshot-v1'


def committee(scores,base,quote):
    # Same base-minus-quote / committee interpretation used by existing
    # consumers. Invalid legacy outliers are rejected, never silently clamped.
    if base not in CURRENCIES or quote not in CURRENCIES or base==quote:return None
    edges=[]
    for model in MODELS:
        row=scores.get(model,{})
        values=[row.get(c) for c in (base,quote)]
        if any(isinstance(v,bool) or not isinstance(v,(int,float)) or not math.isfinite(v) or not -10<=v<=10 for v in values):return None
        edges.append(float(values[0]-values[1]))
    mean=statistics.fmean(edges);median=statistics.median(edges)
    mean_abs=statistics.fmean(map(abs,edges))
    coherence=abs(mean)/mean_abs if mean_abs else 0.
    vote=max(sum(v>0 for v in edges),sum(v<0 for v in edges))
    agreement='unanimous' if vote==3 else 'majority' if vote>=2 else 'mixed'
    return {'edges':dict(zip(MODELS,edges)),'mean_edge':mean,'median_edge':median,
            'dispersion':statistics.pstdev(edges),'coherence':coherence,
            'agreement_class':agreement,'agreement_count':vote,'agreement_ratio':vote/3,
            'confidence':min(abs(median)/10,2)*(vote/3)*(.5+.5*coherence),
            'direction':'positive' if median>0 else 'negative' if median<0 else 'neutral',
            'scale':'base_minus_quote_rating_not_percent_or_probability'}


def url_key(value):
    p=urlsplit(value);host=re.sub(r'^(?:www|edition)\.','',p.netloc.lower())
    query=sorted((k,v) for k,v in parse_qsl(p.query) if not k.lower().startswith('utm_') and k.lower() not in ('mod','rss','cmp','ref','src','smid'))
    return host+p.path.rstrip('/')+('?' + urlencode(query) if query else '')


def words(text):return set(re.findall(r'[^\W_]{3,}',text.lower(),re.UNICODE))


def select(snapshot,instrument,cutoff,limit=3,max_age_hours=24):
    cutoff=utc(cutoff)
    # A post-decision SELECT cannot prove pre-decision rating availability.
    if utc(snapshot['observed_at'])>cutoff:return []
    parts=instrument.lower().split('/')
    if len(parts)!=2:return []
    candidates=[]
    for row in snapshot.get('rows',[]):
        published=utc(row['published_at']);available=utc(row['available_at'])
        if not cutoff-timedelta(hours=max_age_hours)<=published<=cutoff or available>cutoff:continue
        result=committee(row['scores'],*parts)
        if not result or result['median_edge']==0:continue
        # Direction-neutral ordering: no signal/BUY/SELL parameter exists.
        candidates.append({**row,'assessment':result})
    candidates.sort(key=lambda r:(abs(r['assessment']['median_edge']),r['assessment']['agreement_count'],
                                  r['assessment']['coherence'],r['published_at']),reverse=True)
    chosen=[];urls=set();titles=[];bodies=[];used_sources=set()
    # First pass admits at most one per source. Second fills remaining slots.
    for distinct in (True,False):
        for row in candidates:
            if len(chosen)>=min(5,limit):break
            if distinct and row['press'] in used_sources:continue
            key=url_key(row['url']);title=words(row['title']);body=words(row['text'])
            if key in urls or any(title and len(title&t)/len(title|t)>=.75 for t in titles):continue
            if any(len(body)>=12 and len(b)>=12 and len(body&b)/len(body|b)>=.85 for b in bodies):continue
            urls.add(key);titles.append(title);bodies.append(body);used_sources.add(row['press'])
            # Dedupe is conservative lexical evidence, not proof all related
            # headlines across languages describe different events.
            item={'kind':'brain_llm_news','source':{'cells':{'title':row['title'],'text':row['text'],
                  'publisher':row['press'],'url':row['url']},'event_at':row['published_at']},
                  'assessment':row['assessment'],'ratings':row['scores'],'rating_ids':row['rating_ids'],
                  'available_at':row['available_at'],'published_at':row['published_at'],
                  'rating_observed_at':snapshot['observed_at'],'instrument':instrument,
                  'direct_decision_link':False,'dedupe_policy':'canonical_url_title_body_overlap_v1'}
            item['evidence_ref']=digest(item);item['subject_ref']=digest(['news',row['press'],row['news_id'],item['evidence_ref']])
            chosen.append(item)
    return chosen


def sql_utc(value):
    # These are explicitly *_utc columns of BrainNewsPublicationTime, not the
    # ambiguous legacy news.date or MySQL server's session clock.
    if not isinstance(value,datetime):value=datetime.fromisoformat(str(value))
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else utc(value)


async def read_snapshot(engine,*,per_source=128):
    from sqlalchemy import text
    rows=[]
    async with engine.connect() as conn:
        # Only bounded PK tails and existing press_news_id lookups. No OFFSET,
        # global GROUP BY/full-history scan, queue writes or LLM calls.
        for press in SOURCES:
            query=f"""SELECT /*+ MAX_EXECUTION_TIME(1500) */ n.id,n.url,n.title,LEFT(n.text,1600) body,
                t.published_at_utc,t.first_seen_at_utc,t.ingested_at_utc,t.publication_precision,
                l.id rating_id,l.model,l.currency,l.result
                FROM (SELECT id,url,title,text FROM brain.brain_{press}_news ORDER BY id DESC LIMIT :limit) n
                JOIN brain.brain_news_publication_time t ON t.source=:press AND t.news_id=n.id
                JOIN brain.brain_llm l ON l.press=:press AND l.news_id=n.id
                WHERE t.publication_precision='EXACT' AND t.published_at_utc IS NOT NULL
                AND l.model IN (:m0,:m1,:m2) AND l.currency IN ('usd','eur','btc','eth')"""
            found=(await conn.execute(text(query),{'press':press,'limit':min(256,max(1,per_source)),
                       **{'m'+str(i):m for i,m in enumerate(MODELS)}})).mappings().all()
            grouped={}
            for record in found:
                row=grouped.setdefault(record['id'],{'news_id':record['id'],'press':press,'url':record['url'] or '',
                     'title':record['title'] or '','text':record['body'] or '',
                     'published_at':sql_utc(record['published_at_utc']).isoformat(),'scores':{},'rating_ids':[],
                     'source_available_at':max(sql_utc(v)+timedelta(seconds=1) for v in
                         (record['first_seen_at_utc'],record['ingested_at_utc']) if v is not None).isoformat()
                         if record['first_seen_at_utc'] and record['ingested_at_utc'] else None})
                row['scores'].setdefault(record['model'],{})[record['currency']]=record['result']
                row['rating_ids'].append(record['rating_id'])
            rows.extend(grouped.values())
    observed=datetime.now(timezone.utc).isoformat() # AFTER all source reads
    for row in rows:
        row['rating_ids'].sort()
        # The snapshot itself proves present availability even for migrated
        # rows without a historical receipt; never backdate it.
        row['available_at']=max(utc(observed),utc(row['published_at']),utc(row['source_available_at'] or observed)).isoformat()
    return {'schema':KIND,'observed_at':observed,'rows':rows,'per_source_limit':per_source,
            'complete_history':False,'zero_origin':'legacy_zero_may_be_error_fallback'}


async def refresh(store,engine,now=None):
    now=utc(now or datetime.now(timezone.utc))
    key,document=await store.latest(KIND)
    if document and timedelta(0)<=now-utc(document['observed_at'])<timedelta(seconds=60):return key,document
    document=await read_snapshot(engine)
    key=await store.put(KIND,digest(document),document)
    return key,document
