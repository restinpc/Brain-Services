"""Operator-owned Model100 switching primitives, with explicit transaction scope.

No scheduling, credentials, lock acquisition or deletion. Caller must hold both
the native parser filesystem lease and model100-h1-feature-store advisory lock.
"""
from .storage_model100 import table_name,table_layout
from .storage_model100_migration import copy_next,missing_keys
from .storage_payloads import StorageConflict


def catch_up(db,schema,source,target,*,reverse=False,max_batches=64):
    total=0
    for _ in range(max_batches):
        keys=missing_keys(db,schema,source,target)
        if not keys:db.rollback();return total
        result=copy_next(db,schema,source,target,reverse=reverse,identities=keys)
        db.commit();total+=result['rows']
    raise StorageConflict('CATCHUP_BOUND_REACHED_NO_SWITCH')


def parity(db,schema,source,target,*,allow_target_extra=False):
    """Check every PK and immutable proof plus every non-JSON original column.

    The bounded backfill already reconstructed and compared all JSON values.
    Immutable payload/row/context hashes detect any later payload replacement.
    No cardinality estimates are used. Missing/ambiguous layouts fail closed.
    """
    src=table_name(schema,source);dst=table_name(schema,target)
    with db.cursor() as c:
        c.execute(f'SHOW COLUMNS FROM {src}');columns=c.fetchall()
        scalar=[r[0] for r in columns if r[0] not in ('rich_context','storage_format') and 'json' not in r[1].lower()]
        if not {'row_hash','payload_sha256','rich_sha256','context_sha256'}.issubset(scalar):
            raise StorageConflict('IMMUTABLE_PROOFS_REQUIRED')
        join=' AND '.join('s.`'+k+'`=t.`'+k+'`' for k in ('dataset_version','mode','cutoff_utc'))
        difference=' OR '.join('NOT(CAST(s.`'+k+'` AS BINARY)<=>CAST(t.`'+k+'` AS BINARY))' for k in scalar)
        c.execute(f'SELECT COUNT(*) FROM {src} s LEFT JOIN {dst} t ON {join} WHERE t.dataset_version IS NULL OR {difference}')
        if c.fetchone()[0]:raise StorageConflict('IMMUTABLE_SOURCE_TARGET_PARITY_FAILED')
        c.execute(f'SELECT COUNT(*) FROM {src}');before=c.fetchone()[0]
        c.execute(f'SELECT COUNT(*) FROM {dst}');after=c.fetchone()[0]
    db.rollback()
    if after<before or (not allow_target_extra and after!=before):raise StorageConflict('EXACT_ROW_COUNT_MISMATCH')
    return dict(source_rows_exact=before,target_rows_exact=after,immutable_and_scalar_mismatches=0)


def switch(db,schema,source,shadow,retained):
    if table_layout(db,source) is not None:raise StorageConflict('SOURCE_NOT_INLINE')
    if table_layout(db,shadow) is None:raise StorageConflict('SHADOW_NOT_FACTORED')
    db.rollback()
    result=parity(db,schema,source,shadow)
    with db.cursor() as c:
        c.execute(f'RENAME TABLE {table_name(schema,source)} TO {table_name(schema,retained)}, '
                  f'{table_name(schema,shadow)} TO {table_name(schema,source)}')
    db.commit()
    return result


def rollback(db,schema,source,retained,rejected):
    if table_layout(db,source) is None:raise StorageConflict('SOURCE_NOT_FACTORED')
    if table_layout(db,retained) is not None:raise StorageConflict('BACKUP_NOT_INLINE')
    db.rollback()
    added=catch_up(db,schema,source,retained,reverse=True)
    result=parity(db,schema,source,retained)
    with db.cursor() as c:
        c.execute(f'RENAME TABLE {table_name(schema,source)} TO {table_name(schema,rejected)}, '
                  f'{table_name(schema,retained)} TO {table_name(schema,source)}')
    db.commit()
    return dict(**result,new_rows_restored=added)
