"""Native /values layout: original keys and SQL reads, shared exact payload bytes.

Writers hold the logical table's metadata lock in their caller-owned transaction.
Only explicitly registered, hash-verified views select the shared layout. Ordinary
tables retain the original INSERT policy. No DDL, commit, GC or retry on this path.
The operator must migrate and prove parity before atomically exchanging names.
"""
import hashlib
import re
from pathlib import Path

from sqlalchemy import text

if __package__:
    from .db_runtime import execute_query, run_sync_query
    from .storage_payloads import PayloadStore
else:
    from db_runtime import execute_query, run_sync_query
    from storage_payloads import PayloadStore

REGISTRY = 'brain_storage_values_layout'
FORMAT = 'values-exact-v1'
WRITER_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
FIELDS = ('service_url', 'pair', 'day_flag', 'date_val', 'params_hash', 'params_json', 'result_json')
PARAMS = ('url', 'pair', 'day', 'dv', 'ph', 'pj', 'rj')
EMPTY_SQL = "('{}','[]','z:eJyrrgUAAXUA+Q==','z:eJyLjgUAARUAuQ==')"


def ident(value):
    if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z0-9_]{1,64}', value):
        raise ValueError('VALUES_STORAGE_IDENTIFIER')
    return '`' + value + '`'


class _Cursor:
    """Reuse PayloadStore through public SQLAlchemy execution/error handling."""
    def __init__(self, connection):
        self.connection = connection
        self.result = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        if self.result is not None:
            self.result.close()

    def execute(self, sql, params=()):
        if self.result is not None:
            self.result.close()
        self.result = self.connection.exec_driver_sql(sql, tuple(params))

    def executemany(self, sql, params):
        if self.result is not None:
            self.result.close()
        self.result = self.connection.exec_driver_sql(sql, [tuple(p) for p in params])

    def fetchone(self):
        return self.result.fetchone()

    def fetchall(self):
        return self.result.fetchall()


class _Connection:
    def __init__(self, connection):
        self.connection = connection

    def get_autocommit(self):
        return not self.connection.in_transaction()

    def cursor(self):
        return _Cursor(self.connection)


async def layout(connection, table, *, execute=execute_query):
    """Acquire MDL before deciding the physical target. Never cache across commits."""
    name = ident(table)
    if not connection.in_transaction():
        raise RuntimeError('VALUES_STORAGE_TRANSACTION_REQUIRED')
    await execute(connection, text(f'SELECT id FROM {name} LIMIT 0'))
    row = (await execute(connection, text('''
        SELECT TABLE_TYPE FROM information_schema.TABLES
        WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=:table
    '''), {'table': table})).fetchone()
    if row is None:
        raise RuntimeError('VALUES_STORAGE_TABLE_MISSING')
    if row[0] == 'BASE TABLE':
        return None
    if row[0] != 'VIEW':
        raise RuntimeError('VALUES_STORAGE_TABLE_TYPE')
    row = (await execute(connection, text(f'''
        SELECT l.ref_table,l.format_version,l.view_sha256,v.VIEW_DEFINITION,DATABASE(),c.COLLATION_NAME
        FROM {ident(REGISTRY)} l JOIN information_schema.VIEWS v
          ON v.TABLE_SCHEMA=DATABASE() AND v.TABLE_NAME=l.logical_table
        JOIN information_schema.COLUMNS c
          ON c.TABLE_SCHEMA=v.TABLE_SCHEMA AND c.TABLE_NAME=v.TABLE_NAME AND c.COLUMN_NAME='result_json'
        WHERE l.logical_table=:table
    '''), {'table': table})).fetchone()
    if (row is None or row[1] != FORMAT or not row[3]
            or hashlib.sha256(row[3].encode()).digest() != bytes(row[2])):
        raise RuntimeError('VALUES_STORAGE_UNVERIFIED_VIEW')
    ident(row[0]); ident(row[4]); ident(row[5])
    if row[0] in (table, REGISTRY, 'brain_storage_payload', 'brain_storage_ref'):
        raise RuntimeError('VALUES_STORAGE_REFERENCE_TARGET')
    return dict(ref_table=row[0], schema=row[4], collation=row[5])


def _insert_shared(sync, schema, refs, collation, rows, strict, repair_empty):
    """Preserve original metadata/IDs on a duplicate, including empty repair."""
    if not sync.in_transaction():
        raise RuntimeError('VALUES_STORAGE_TRANSACTION_REQUIRED')
    store = PayloadStore(_Connection(sync), schema)
    affected = 0
    for start in range(0, len(rows), 128):
        part = rows[start:start + 128]
        if not strict:
            # Lock and preserve already-populated winners before uploading any
            # losing body. SQL, including collation, decides key equivalence.
            incoming = []; parameters = {}
            for index, row in enumerate(part):
                names = ('url', 'pair', 'day', 'dv', 'ph')
                incoming.append('SELECT ' + str(index) + ' AS ordinal,' + ','.join(
                    ':' + name + str(index) + ' AS ' + name for name in names))
                parameters.update((name + str(index), row[name]) for name in names)
            # Discover existing primary keys without locking missing cache keys.
            # RR gap locks on misses can invert the later payload -> reference
            # insertion order. Recheck each discovered winner under row locks.
            found = sync.execute(text(f'''
                SELECT i.ordinal,r.id FROM ({' UNION ALL '.join(incoming)}) i
                JOIN {ident(refs)} r ON r.service_url=i.url AND r.pair=i.pair
                 AND r.day_flag=i.day AND r.date_val=i.dv AND r.params_hash=i.ph
            '''), parameters)
            identities = list(found); found.close(); skip = set()
            if identities:
                keys = sorted({row[1] for row in identities})
                existing = sync.execute(text(f'''
                    SELECT r.id,CONVERT(p.body USING utf8mb4) COLLATE {ident(collation)} IN {EMPTY_SQL}
                    FROM {ident(refs)} r JOIN brain_storage_payload p ON p.id=r.payload_id
                    WHERE r.id IN ({','.join(':id'+str(i) for i in range(len(keys)))})
                    ORDER BY r.id FOR UPDATE
                '''), {'id'+str(i): key for i,key in enumerate(keys)})
                winners = {row[0] for row in existing if not repair_empty or not row[1]}
                existing.close()
                skip = {ordinal for ordinal,key in identities if key in winners}
            part = [row for index, row in enumerate(part) if index not in skip]
            if not part:
                continue
        # Preserve the exact existing codec bytes; no decode/re-encode or rounding.
        ids = store.put_blobs([r['rj'].encode('utf-8') for r in part])
        data = [dict((k, row[k]) for k in PARAMS[:-1]) | {'payload_id': pid}
                for row, pid in zip(part, ids)]
        sql = f'''INSERT {'' if strict else 'IGNORE '}INTO {ident(refs)}
            (service_url,pair,day_flag,date_val,params_hash,params_json,payload_id)
            VALUES (:url,:pair,:day,:dv,:ph,:pj,:payload_id)'''
        if repair_empty:
            sql += f''' ON DUPLICATE KEY UPDATE payload_id=IF(
                (SELECT CONVERT(p.body USING utf8mb4) COLLATE {ident(collation)}
                 FROM brain_storage_payload p WHERE p.id={ident(refs)}.payload_id)
                 IN {EMPTY_SQL}, VALUES(payload_id), payload_id)'''
        result = sync.execute(text(sql), data)
        affected += result.rowcount
        result.close()
    return affected


async def insert_rows(connection, table, rows, *, strict=False, repair_empty=False):
    """Use in the existing endpoint/fill/Init transaction; returns affected rows."""
    rows = list(rows)
    if not rows:
        return 0
    if strict and repair_empty:
        raise ValueError('VALUES_STORAGE_INSERT_POLICY')
    if any(set(row) != set(PARAMS) or not isinstance(row['rj'], str) for row in rows):
        raise ValueError('VALUES_STORAGE_INSERT_FIELDS')
    target = await layout(connection, table)
    if target is not None:
        affected = 0
        for start in range(0, len(rows), 128):
            part = rows[start:start + 128]
            affected += await run_sync_query(connection, lambda sync: _insert_shared(
                sync, target['schema'], target['ref_table'], target['collation'], part, strict, repair_empty))
        return affected
    sql = f'''INSERT {'' if strict else 'IGNORE '}INTO {ident(table)}
        ({','.join(ident(f) for f in FIELDS)}) VALUES (:url,:pair,:day,:dv,:ph,:pj,:rj)'''
    if repair_empty:
        sql += f''' ON DUPLICATE KEY UPDATE result_json=IF(
            result_json IN {EMPTY_SQL},VALUES(result_json),result_json)'''
    affected = 0
    for start in range(0, len(rows), 5000):
        result = await execute_query(connection, text(sql), rows[start:start + 5000])
        affected += result.rowcount
        result.close()
    return affected


async def delete_rows(connection, table, where, parameters):
    """Native clear_cache removes references only, in its existing transaction.

    `where` is generated by Framework, never arbitrary user SQL. Payload collection
    is a separate operator action and must never delete referenced objects.
    """
    if not where or ';' in where or '--' in where or '/*' in where:
        raise ValueError('VALUES_STORAGE_DELETE_FILTER')
    target = await layout(connection, table)
    name = ident(table if target is None else target['ref_table'])
    return (await execute_query(connection, text(f'DELETE FROM {name} WHERE {where}'), parameters)).rowcount
