"""Model100 storage adapter; original public context API and hashes.

New fixed-row table plus common object store, in the same caller transaction.
No implicit DDL or environment switch. A validated table format selects storage.
"""
import json
import re
import base64
import hashlib
import zlib
from .model100_h1_features import clock,digest,canonical
from .model100_feature_store import SETS,parsed,decode_row
from .model100_rich_context import VERSION,GROUPS
from .model100_rich_store import encode_context,FIXED_COLUMNS
from .storage_payloads import PayloadStore,StorageConflict
from .storage_rich_context import RichContextStore
from .storage_async import with_payload_store


def table_name(schema,table):
    if not all(isinstance(s,str) and re.fullmatch(r'[A-Za-z0-9_]{1,64}',s) for s in [schema,table]):
        raise ValueError('INVALID_FACTORED_CONTEXT_LOCATION')
    return f'`{schema}`.`{table}`'


def key(version,mode,cutoff):return (version,mode,clock(cutoff).isoformat())


def verify_legacy_envelope(value, expected_sha):
    """Verify existing gzip storage without changing its representation or hashes."""
    fields={'_brain_storage_codec','_brain_storage_payload_b64','_brain_storage_raw_sha256'}
    if not isinstance(value,dict) or set(value)!=fields or value['_brain_storage_codec']!='gzip-base64-v1':
        raise StorageConflict('UNSUPPORTED_LEGACY_RICH_ENVELOPE')
    raw_sha=value['_brain_storage_raw_sha256']
    payload=value['_brain_storage_payload_b64']
    if not isinstance(raw_sha,str) or not re.fullmatch('[0-9a-f]{64}',raw_sha) or not isinstance(payload,str) or len(payload)>96*1024**2:
        raise StorageConflict('INVALID_LEGACY_RICH_ENVELOPE')
    try:
        compressed=base64.b64decode(payload,validate=True)
        decoder=zlib.decompressobj(31)
        raw=decoder.decompress(compressed,64*1024**2+1)
        if not decoder.eof or decoder.unused_data or len(raw)>64*1024**2:
            raise StorageConflict('LEGACY_RICH_DECODE_LIMIT')
        context=json.loads(raw)
    except StorageConflict:
        raise
    except (ValueError,zlib.error) as error:
        raise StorageConflict('INVALID_LEGACY_RICH_ENCODING') from error
    if hashlib.sha256(raw).hexdigest()!=raw_sha or digest(context)!=expected_sha:
        raise StorageConflict('LEGACY_RICH_SHA_MISMATCH')
    return value


def import_records(db,records,storage_schema,storage_table):
    """Import already verified legacy records without recomputing old versions.

    Caller commits/rolls back. <=16 full rows per transaction batch. Original
    rich_context stays NULL for factored objects. Already existing, verified gzip
    envelopes retain their original JSON representation in that nullable column.
    """
    table=table_name(storage_schema,storage_table);records=list(records)
    if len(records)>16:raise ValueError('FACTORED_CONTEXT_BATCH_LIMIT')
    payloads=PayloadStore(db,storage_schema);rich=RichContextStore(payloads)
    new=[];objects=[];seen=0;schemas={}
    with db.cursor() as c:
        for r in records:
            identity=(r['dataset_version'],r['mode'])
            if identity not in schemas:
                c.execute(f'SELECT schema_json FROM `{storage_schema}`.`{SETS}` WHERE dataset_version=%s AND mode=%s',identity)
                schema_row=c.fetchone()
                if schema_row is None:raise StorageConflict('MISSING_CONTEXT_SCHEMA')
                schemas[identity]=parsed(schema_row[0])
            decode_row(r,schemas[identity])
            c.execute(f'SELECT row_hash,payload_sha256,rich_sha256,context_sha256 FROM {table} WHERE dataset_version=%s AND mode=%s AND cutoff_utc=%s FOR UPDATE',
                      (r['dataset_version'],r['mode'],r['cutoff_utc']))
            old=c.fetchone()
            if old:
                if tuple(old)!=tuple(r[k] for k in ['row_hash','payload_sha256','rich_sha256','context_sha256']):
                    raise StorageConflict('IMMUTABLE_RICH_HISTORY_CONFLICT')
                seen+=1;continue
            if r.get('rich_context') is not None:
                context=parsed(r['rich_context'])
                legacy=isinstance(context,dict) and '_brain_storage_codec' in context
                if legacy:verify_legacy_envelope(context,r['rich_sha256'])
                elif digest(context)!=r['rich_sha256']:raise StorageConflict('RICH_IMPORT_SHA')
                if digest(dict(row_hash=r['row_hash'],payload_sha256=r['payload_sha256'],rich_sha256=r['rich_sha256']))!=r['context_sha256']:
                    raise StorageConflict('CONTEXT_IMPORT_SHA')
                identity=key(r['dataset_version'],r['mode'],r['cutoff_utc'])
                if not legacy:
                    objects.append((identity,dict(dataset_version=identity[0],mode=identity[1],cutoff_utc=identity[2]),context))
            else:legacy=False
            fixed={k:v for k,v in r.items() if k!='rich_context'}
            if legacy:fixed['rich_context']=r['rich_context'] if isinstance(r['rich_context'],str) else canonical(context)
            new.append(fixed)
        rich.write_many(objects)
        for r in new:
            cols=list(r)
            c.execute(f'INSERT INTO {table} ('+','.join('`'+k+'`' for k in cols)+') VALUES ('+
                      ','.join(['%s']*len(cols))+')',tuple(r[k] for k in cols))
    return dict(inserted=len(new),unchanged=seen)


FORMAT='model100-object-v1'


def table_layout(db,table):
    """Pin table metadata in caller transaction before detecting its layout.

    The cutover uses the existing writer lease. Readers retain their metadata
    lock until rollback, so a rename cannot mix inline rows and factored rows.
    No schema changes and no connection or transaction ownership here.
    """
    if not re.fullmatch(r'[A-Za-z0-9_]{1,64}',table):raise ValueError('INVALID_CONTEXT_TABLE')
    with db.cursor() as c:
        c.execute('SELECT DATABASE()');schema=c.fetchone()[0]
        PayloadStore(db,schema)._transaction()
        location=table_name(schema,table)
        c.execute(f'SELECT 1 FROM {location} LIMIT 0');c.fetchall()
        c.execute(f'SHOW COLUMNS FROM {location}')
        columns={r[0]:r for r in c.fetchall()}
    inline='rich_context' in columns;marker=columns.get('storage_format')
    if inline and marker is None:return None
    if marker is not None and marker[4]==FORMAT:
        if not inline or (columns['rich_context'][1].lower()=='json' and columns['rich_context'][2]=='YES'):
            return schema,table
    raise StorageConflict('UNSUPPORTED_CONTEXT_TABLE_LAYOUT')


def export_records(db,identities,storage_schema,storage_table,*,rich_as_object=False,rich_reader=None):
    """Reconstruct <=16 complete legacy rows for a separate shadow rollback.

    No writes/DDL/commits. Caller must keep a consistent transaction and restore
    rows to a separate table before validating/cutting over. Not a live reversal
    of concurrent writers, and never an automatic fallback on corruption.
    """
    identities=list(identities)
    if len(identities)>16:raise ValueError('FACTORED_CONTEXT_BATCH_LIMIT')
    table=table_name(storage_schema,storage_table)
    records=[]
    with db.cursor() as c:
        for version,mode,cutoff in identities:
            at=clock(cutoff).replace(tzinfo=None)
            c.execute(f'SELECT * FROM {table} WHERE dataset_version=%s AND mode=%s AND cutoff_utc=%s',
                      (version,mode,at))
            raw=c.fetchone()
            if raw is None:raise StorageConflict('MISSING_FACTORED_CONTEXT')
            records.append(dict(zip([col[0] for col in c.description],raw)))
    return hydrate_records(db,records,storage_schema,rich_as_object=rich_as_object,rich_reader=rich_reader)


def hydrate_records(db,records,storage_schema,*,rich_as_object=False,rich_reader=None):
    """Hydrate already selected rows without reading the same PK twice."""
    records=list(records)
    if len(records)>16:raise ValueError('FACTORED_CONTEXT_BATCH_LIMIT')
    payloads=PayloadStore(db,storage_schema);payloads._transaction()
    reader=rich_reader or RichContextStore(payloads);out=[]
    if reader.payloads.db is not db or reader.payloads.prefix!=payloads.prefix:
        raise ValueError('RICH_READER_CONNECTION_MISMATCH')
    for original in records:
        record=dict(original)
        if 'storage_format' in record and record.pop('storage_format')!=FORMAT:
            raise StorageConflict('UNSUPPORTED_CONTEXT_TABLE_LAYOUT')
        legacy=record.get('rich_context')
        record['rich_context']=None
        if legacy is not None:
            original_envelope=verify_legacy_envelope(parsed(legacy),record.get('rich_sha256'))
            record['rich_context']=original_envelope if rich_as_object else canonical(original_envelope)
        elif record.get('rich_sha256') is not None:
            identity=key(record['dataset_version'],record['mode'],record['cutoff_utc'])
            result=reader.read_many([identity],with_proofs=True)[0]
            if result is None:raise StorageConflict('MISSING_FACTORED_CONTEXT')
            _,context,sha=result
            if sha!=record['rich_sha256']:raise StorageConflict('RICH_EXPORT_SHA')
            record['rich_context']=context if rich_as_object else canonical(context)
        if record.get('context_sha256') is not None and digest(dict(row_hash=record['row_hash'],payload_sha256=record['payload_sha256'],
                       rich_sha256=record['rich_sha256']))!=record['context_sha256']:
            raise StorageConflict('CONTEXT_EXPORT_SHA')
        out.append(record)
    return out



def insert_contexts(db,rows,schema,version,storage_schema,storage_table):
    new=seen=0;batch=[]
    try:
        for row,rich in rows:
            batch.append(encode_context(row,rich,schema,version))
            if len(batch)==16:
                result=import_records(db,batch,storage_schema,storage_table);db.commit();batch=[]
                new+=result['inserted'];seen+=result['unchanged']
        if batch:
            result=import_records(db,batch,storage_schema,storage_table);db.commit()
            new+=result['inserted'];seen+=result['unchanged']
    except Exception:db.rollback();raise
    return dict(inserted=new,unchanged=seen)


async def get_context_range(engine,start,end,mode,version,groups,numeric,storage_schema,storage_table):
    from contextlib import aclosing
    async with engine.connect() as conn:
        async with aclosing(get_context_range_on_connection(conn,start,end,mode,version,groups,numeric,storage_schema,storage_table)) as rows:
            async for row in rows:yield row


async def get_context_range_on_connection(conn,start,end,mode,version,groups,numeric,storage_schema,storage_table):
    from sqlalchemy import text
    from .model100_rich_store import decode_context_record
    table=table_name(storage_schema,storage_table)
    if set(groups)-set(GROUPS):raise ValueError('UNKNOWN_RICH_GROUP')
    args=dict(v=version,m=mode,a=clock(start).replace(tzinfo=None),b=clock(end).replace(tzinfo=None))
    schema=parsed((await conn.execute(text(f'SELECT schema_json FROM {SETS} WHERE dataset_version=:v AND mode=:m'),args)).scalar_one())
    has_rich=bool(schema.get('rich_contract'))
    if has_rich and schema['rich_contract'].get('version')!=VERSION:raise ValueError('UNSUPPORTED_RICH_CONTRACT')
    columns=FIXED_COLUMNS if numeric else 'cutoff_utc,mode,row_hash,payload_sha256,rich_sha256,context_sha256'
    if numeric:columns+=',rich_sha256,context_sha256'
    legacy_column=bool((await conn.execute(text('''SELECT 1 FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA=:schema AND TABLE_NAME=:table AND COLUMN_NAME='rich_context' ''')
        ,dict(schema=storage_schema,table=storage_table))).first())
    if has_rich and groups:
        columns+=',rich_context' if legacy_column else ',NULL AS rich_context'
        if set(groups)!=set(GROUPS):
            columns+=",JSON_EXTRACT(rich_context,'$.group_sha256') AS group_sha256" if legacy_column else ',NULL AS group_sha256'
            for group in groups:
                columns+=(f",JSON_EXTRACT(rich_context,'$.groups.{group}') AS rich_{group}" if legacy_column else f',NULL AS rich_{group}')
    reader=None;last=None
    while True:
        params=dict(args);where=''
        if last is not None:where=' AND cutoff_utc>:last';params['last']=last
        rows=(await conn.execute(text(f'SELECT {columns} FROM {table} FORCE INDEX(PRIMARY) '
            f'WHERE dataset_version=:v AND mode=:m AND cutoff_utc>=:a AND cutoff_utc<=:b{where} '
            'ORDER BY cutoff_utc LIMIT 16'),params)).mappings().all()
        if not rows:return
        verified=[None]*len(rows)
        if has_rich and groups:
            indices=[i for i,r in enumerate(rows) if r.get('rich_context') is None]
            keys=[key(version,mode,rows[i]['cutoff_utc']) for i in indices]
            def load(payloads):
                nonlocal reader
                if reader is None:reader=RichContextStore(payloads,cache_bytes=32*1024**2)
                return reader.read_many(keys,None if set(groups)==set(GROUPS) else groups,with_proofs=True)
            loaded=await with_payload_store(conn,storage_schema,load)
            for i,proof in zip(indices,loaded):verified[i]=proof
        for record,proof in zip(rows,verified):
            if has_rich and groups and proof is None and record.get('rich_context') is None:raise StorageConflict('MISSING_FACTORED_CONTEXT')
            yield decode_context_record(record,schema,version,groups,numeric,
                                        (proof[1],proof[2]) if proof is not None else None)
        last=rows[-1]['cutoff_utc']
