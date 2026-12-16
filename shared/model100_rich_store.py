"""Immutable V2 payloads in the existing table, with bounded streaming reads."""
import json
from .model100_h1_features import canonical, digest, clock
from .model100_feature_store import TABLE, SETS, encode_row, decode_row, parsed
from .model100_rich_context import VERSION, DATASET, GROUPS, MAX_BYTES, unpack

FIXED_COLUMNS='dataset_version,mode,cutoff_utc,schema_hash,feature_values,missing_masks,provenance,row_hash,payload_sha256,builder_version,value_encoding'


def encode_context(row,rich,schema,version=DATASET):
    if rich['cutoff_utc']!=row['timestamp'] or rich['mode']!=row['mode']:
        raise ValueError('RICH_CUTOFF_MODE_MISMATCH')
    if rich['version']!=VERSION or schema.get('rich_contract',{}).get('version')!=VERSION:
        raise ValueError('RICH_SCHEMA_MISMATCH')
    for k,v in rich['groups'].items():
        if rich['group_sha256'].get(k)!=digest(v):raise ValueError('RICH_GROUP_SHA_MISMATCH')
    raw=canonical(rich)
    if MAX_BYTES is not None and len(raw.encode())>MAX_BYTES:raise ValueError('RICH_CONTEXT_SIZE_LIMIT')
    p=encode_row(row,schema,version)
    p['builder_version']=VERSION
    p.update(rich_context=raw,rich_sha256=digest(rich))
    p['context_sha256']=digest(dict(row_hash=p['row_hash'],payload_sha256=p['payload_sha256'],rich_sha256=p['rich_sha256']))
    return p


def insert_contexts(db,rows,schema,version=DATASET,*,factored_schema=None,factored_table=None):
    if (factored_schema is None)!=(factored_table is None):raise ValueError('INCOMPLETE_FACTORED_CONTEXT_LOCATION')
    if factored_schema is None:
        from .storage_model100 import table_layout
        location=table_layout(db,TABLE)
        if location is not None:factored_schema,factored_table=location
    if factored_schema is not None:
        from .storage_model100 import insert_contexts as insert_factored
        return insert_factored(db,rows,schema,version,factored_schema,factored_table)
    new=seen=0;c=db.cursor(dictionary=True)
    try:
        for row,rich in rows:
            p=encode_context(row,rich,schema,version)
            c.execute(f'SELECT context_sha256 FROM {TABLE} WHERE dataset_version=%s AND mode=%s AND cutoff_utc=%s',
                      (version,p['mode'],p['cutoff_utc']))
            old=c.fetchone()
            if old:
                if old['context_sha256']!=p['context_sha256']:raise ValueError('IMMUTABLE_RICH_HISTORY_CONFLICT')
                seen+=1;continue
            cols=tuple(p)
            c.execute(f'INSERT INTO {TABLE} ('+','.join(cols)+') VALUES ('+','.join('%s' for _ in cols)+')',tuple(p[k] for k in cols))
            new+=1
            if new%16==0:db.commit()
        db.commit()
    except Exception:
        db.rollback();raise
    finally:c.close()
    return dict(inserted=new,unchanged=seen)


def decode_context_record(r,schema,version,groups,numeric,verified_rich=None):
    """One numerical/API contract for inline and verified factored storage."""
    has_rich=bool(schema.get('rich_contract'));full=set(groups)==set(GROUPS)
    if has_rich and digest(dict(row_hash=r['row_hash'],payload_sha256=r['payload_sha256'],rich_sha256=r['rich_sha256']))!=r['context_sha256']:
        raise ValueError('CONTEXT_SHA_MISMATCH')
    out={'timestamp':clock(r['cutoff_utc']).isoformat(),'mode':r['mode'],'dataset_version':version}
    if numeric:out['numeric']=decode_row(r,schema)
    if not has_rich:
        out['rich_context']=None;out['rich_missing_reason']='V1_HAS_NO_RICH_CONTEXT'
    elif verified_rich is not None:
        rich,sha=verified_rich
        if sha!=r['rich_sha256']:raise ValueError('RICH_SHA_MISMATCH')
        if full:out['rich_context']=unpack(rich)
        elif groups:out['rich_context']={'groups':unpack(rich['groups'])}
    elif full:
        rich=parsed(r['rich_context'])
        if digest(rich)!=r['rich_sha256']:raise ValueError('RICH_SHA_MISMATCH')
        out['rich_context']=unpack(rich)
    elif groups:
        hashes=parsed(r['group_sha256']);selected={g:parsed(r['rich_'+g]) for g in groups}
        if any(digest(v)!=hashes[g] for g,v in selected.items()):raise ValueError('GROUP_SHA_MISMATCH')
        out['rich_context']={'groups':unpack(selected)}
    return out


async def get_context_range(engine,start,end,mode,version=DATASET,groups=GROUPS,numeric=True,*,factored_schema=None,factored_table=None):
    """Server-side read. Selected groups are independently hash checked.

    Full reads additionally validate the complete context SHA. Fixed-only
    callers do not transfer rich_context; no filesystem snapshot dependency.
    """
    from sqlalchemy import text
    if set(groups)-set(GROUPS):raise ValueError('UNKNOWN_RICH_GROUP')
    if (factored_schema is None)!=(factored_table is None):raise ValueError('INCOMPLETE_FACTORED_CONTEXT_LOCATION')
    if factored_schema is not None:
        from .storage_model100 import get_context_range as factored_range
        async for result in factored_range(engine,start,end,mode,version,groups,numeric,factored_schema,factored_table):
            yield result
        return
    async with engine.connect() as c:
        # SQLAlchemy owns this connection and transaction throughout iteration.
        # Resolve the format under its metadata lock; never acquire a second
        # pool slot (including pool_size=1) or mask missing/corrupt payloads.
        await c.execute(text('SELECT 1'))
        from .storage_async import with_payload_store
        from .storage_model100 import table_layout,get_context_range_on_connection
        location=await with_payload_store(c,'brain',lambda p:table_layout(p.db,TABLE))
        if location is not None:
            from contextlib import aclosing
            async with aclosing(get_context_range_on_connection(c,start,end,mode,version,groups,numeric,*location)) as rows:
                async for result in rows:yield result
            return
        schema=parsed((await c.execute(text(f'SELECT schema_json FROM {SETS} WHERE dataset_version=:v AND mode=:m'),
                                             dict(v=version,m=mode))).scalar_one())
        has_rich=bool(schema.get('rich_contract'))
        if has_rich and schema['rich_contract'].get('version')!=VERSION:raise ValueError('UNSUPPORTED_RICH_CONTRACT')
        columns=FIXED_COLUMNS if numeric else 'cutoff_utc,mode,row_hash,payload_sha256,rich_sha256,context_sha256'
        if numeric:columns+=',rich_sha256,context_sha256'
        full=set(groups)==set(GROUPS)
        if not has_rich:columns=FIXED_COLUMNS if numeric else 'cutoff_utc,mode'
        elif full:columns+=',rich_context'
        elif groups:
            columns+=",JSON_EXTRACT(rich_context,'$.group_sha256') AS group_sha256"
            columns+=''.join(",JSON_EXTRACT(rich_context,'$.groups."+g+"') AS rich_"+g for g in groups)
        result=await c.stream(text(f'SELECT {columns} FROM {TABLE} FORCE INDEX (PRIMARY) WHERE dataset_version=:v AND mode=:m AND cutoff_utc>=:a AND cutoff_utc<=:b ORDER BY cutoff_utc'),
                              dict(v=version,m=mode,a=clock(start).replace(tzinfo=None),b=clock(end).replace(tzinfo=None)),
                              execution_options={'yield_per':16})
        try:
            async for r in result.mappings():
                yield decode_context_record(r,schema,version,groups,numeric)
        finally:await result.close()


async def get_context(engine,T,mode,version=DATASET,groups=GROUPS,numeric=True,*,factored_schema=None,factored_table=None):
    from contextlib import aclosing
    async with aclosing(get_context_range(engine,T,T,mode,version,groups,numeric,
                                        factored_schema=factored_schema,factored_table=factored_table)) as rows:
        async for r in rows:return r
    return None
