"""Bounded, caller-owned migration primitives for Model100.

No credentials, commits, scheduling, table deletion or automatic cutover. The
operator retains the existing writer lease during final catch-up and rename.
Copying only creates/verifies the shadow; the working table remains intact.
"""
import hashlib
import json
import re
import datetime
import decimal
import struct
from .model100_feature_store import TABLE,SETS,parsed
from .storage_model100 import FORMAT,table_name,table_layout,import_records,export_records
from .storage_payloads import encode,StorageConflict

KEY=('dataset_version','mode','cutoff_utc')
JSON_COLUMNS=('rich_context','feature_values','missing_masks','provenance')


def _ordered(value):
    if isinstance(value,dict):return {k:_ordered(value[k]) for k in sorted(value)}
    if isinstance(value,list):return [_ordered(v) for v in value]
    return value


def fingerprint(record):
    values={k:parsed(v) if k in JSON_COLUMNS else v for k,v in record.items()}
    return hashlib.sha256(encode(_ordered(values))).hexdigest()


def records_equal(left,right):
    """Exact typed equality without allocating a second giant typed JSON tree."""
    def equal(a,b):
        if type(a) is not type(b):return False
        if isinstance(a,dict):return a.keys()==b.keys() and all(equal(a[k],b[k]) for k in a)
        if isinstance(a,(list,tuple)):return len(a)==len(b) and all(equal(x,y) for x,y in zip(a,b))
        if isinstance(a,float):return struct.pack('>d',a)==struct.pack('>d',b)
        if isinstance(a,decimal.Decimal):return str(a)==str(b)
        if isinstance(a,datetime.datetime):return a.isoformat()==b.isoformat() and a.fold==b.fold
        return a==b
    if left.keys()!=right.keys():return False
    return all(equal(parsed(left[k]),parsed(right[k])) if k in JSON_COLUMNS else equal(left[k],right[k]) for k in left)


def create_shadow(db,schema,target):
    """Create an empty factored table with all existing indexes and FKs."""
    original=table_name(schema,TABLE);shadow=table_name(schema,target)
    if target==TABLE:raise ValueError('SHADOW_MUST_BE_SEPARATE')
    if table_layout(db,TABLE) is not None:raise StorageConflict('SOURCE_ALREADY_FACTORED')
    with db.cursor() as c:
        c.execute('SELECT CONSTRAINT_NAME FROM information_schema.KEY_COLUMN_USAGE '
                  'WHERE REFERENCED_TABLE_SCHEMA=%s AND REFERENCED_TABLE_NAME=%s',(schema,TABLE))
        if c.fetchall():raise StorageConflict('INCOMING_FOREIGN_KEYS_REQUIRE_EXPLICIT_MIGRATION')
        c.execute(f'SHOW CREATE TABLE {original}');ddl=c.fetchone()[1]
        ddl=ddl.replace(f'CREATE TABLE `{TABLE}`',f'CREATE TABLE {shadow}',1)
        count=[0]
        def rename_constraint(match):
            count[0]+=1
            name='m100_'+hashlib.sha256((schema+'.'+target).encode()).hexdigest()[:16]+'_'+str(count[0])
            return 'CONSTRAINT `'+name+'`'
        ddl=re.sub(r'CONSTRAINT `[^`]+`',rename_constraint,ddl)
        c.execute(ddl)
        c.execute(f"ALTER TABLE {shadow} MODIFY COLUMN rich_context JSON NULL, ADD COLUMN storage_format VARCHAR(32) NOT NULL DEFAULT '{FORMAT}'")


def upgrade_legacy_column(db,schema,target):
    """Add only an instant nullable column to an unswitched, factored shadow."""
    if target==TABLE or table_layout(db,TABLE) is not None or table_layout(db,target) is None:
        raise StorageConflict('LEGACY_UPGRADE_REQUIRES_UNSWITCHED_SHADOW')
    with db.cursor() as c:
        c.execute(f'SHOW COLUMNS FROM {table_name(schema,target)} LIKE \'rich_context\'')
        existing=c.fetchone()
        if existing is not None:
            if existing[1].lower()!='json' or existing[2]!='YES':raise StorageConflict('LEGACY_COLUMN_SCHEMA_CONFLICT')
            return dict(added_legacy_envelope_column=False)
        c.execute(f'ALTER TABLE {table_name(schema,target)} ADD COLUMN rich_context JSON NULL, ALGORITHM=INSTANT')
    return dict(added_legacy_envelope_column=True)


def copy_next(db,schema,source,target,*,after=None,reverse=False,identities=None):
    """Copy and verify <=16 rows, returning a resumable PK and byte-free metrics.

    Caller commits this batch before persisting its returned cursor. Concurrent
    inserts behind the cursor require the final missing-key pass under the
    existing writer lease. Never interpret end-of-scan as a safe cutover.
    """
    if source==target:raise ValueError('COPY_TARGET_MUST_BE_SEPARATE')
    src=table_name(schema,source);dst=table_name(schema,target)
    args=tuple(after) if after is not None else ()
    where=' WHERE (dataset_version,mode,cutoff_utc)>(%s,%s,%s)' if after is not None else ''
    with db.cursor() as c:
        if identities is None:
            c.execute(f'SELECT dataset_version,mode,cutoff_utc FROM {src} FORCE INDEX(PRIMARY){where} ORDER BY dataset_version,mode,cutoff_utc LIMIT 16',args)
            identities=c.fetchall()
        else:
            identities=list(identities)
            if after is not None or not 1<=len(identities)<=16 or any(len(k)!=3 for k in identities) or len(set(identities))!=len(identities):
                raise ValueError('EXPLICIT_KEY_BATCH_INVALID')
        if not identities:return dict(rows=0,after=after)
        if reverse:records=export_records(db,identities,schema,source)
        else:
            records=[]
            for identity in identities:
                c.execute(f'SELECT * FROM {src} WHERE dataset_version=%s AND mode=%s AND cutoff_utc=%s',identity)
                records.append(dict(zip([v[0] for v in c.description],c.fetchone())))
    if reverse:
        with db.cursor() as c:
            for record in records:
                identity=tuple(record[k] for k in KEY)
                c.execute(f'SELECT * FROM {dst} WHERE dataset_version=%s AND mode=%s AND cutoff_utc=%s FOR UPDATE',identity)
                row=c.fetchone()
                if row is not None:
                    old=dict(zip([v[0] for v in c.description],row))
                    if not records_equal(old,record):raise StorageConflict('ROLLBACK_ROW_CONFLICT')
                    continue
                columns=list(record)
                c.execute(f'INSERT INTO {dst} ('+','.join('`'+k+'`' for k in columns)+') VALUES ('+','.join(['%s']*len(columns))+')',tuple(record[k] for k in columns))
    else:
        import_records(db,records,schema,target)
        restored=export_records(db,identities,schema,target,rich_as_object=True)
        if any(not records_equal(a,b) for a,b in zip(records,restored)):
            raise StorageConflict('SHADOW_COLUMN_PARITY_FAILED')
    return dict(rows=len(identities),after=identities[-1])


def missing_keys(db,schema,source,target,limit=16):
    """Find backfilled-history/tail gaps without scanning JSON payloads."""
    if not isinstance(limit,int) or not 1<=limit<=16:raise ValueError('KEY_BATCH_LIMIT')
    src=table_name(schema,source);dst=table_name(schema,target)
    with db.cursor() as c:
        c.execute(f'SELECT s.dataset_version,s.mode,s.cutoff_utc FROM {src} s '
                  f'LEFT JOIN {dst} t ON t.dataset_version=s.dataset_version AND t.mode=s.mode AND t.cutoff_utc=s.cutoff_utc '
                  f'WHERE t.dataset_version IS NULL ORDER BY s.dataset_version,s.mode,s.cutoff_utc LIMIT {limit}')
        return c.fetchall()
