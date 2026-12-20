"""Explicit native GDELT shadow reconciliation; no automatic production action.

The operator retains original tables/archives and owns backup/window/space and
replication guards. Journal IDs are an append-only SET, never an ordered commit
cursor. Rescan the entire set after the final writer fence (or replica SQL drain).
Keep it across all receivers and rollback. ROW replication does not execute
source triggers on replicas; receiver reconciliation reads its own old table.
"""
import hashlib
import re

from gdelt_payload_compaction import projection_sql
from innodb_page_maintenance import qualified_table


def iter_changed_ids(expected, actual):
    """Merge ordered native row hashes; retain additions, revisions and deletes.

    A rolling, bounded-transaction scan is not a snapshot by itself. The caller
    must install capture before scanning and union ALL captured IDs after the
    final writer fence/replica drain, including late commits below its cursor.
    Hashes must come from the same native MySQL expression and timezone.
    """
    def checked(rows):
        previous=0
        for ident,digest in rows:
            if type(ident) is not int or not previous<ident<2**64:
                raise ValueError("STRICTLY_ORDERED_POSITIVE_IDS_REQUIRED")
            if not isinstance(digest,str) or not re.fullmatch(r"[0-9a-f]{64}",digest):
                raise ValueError("NATIVE_SHA256_REQUIRED")
            previous=ident
            yield ident,digest
    left,right=iter(checked(expected)),iter(checked(actual))
    a,b=next(left,None),next(right,None)
    while a is not None or b is not None:
        if b is None or (a is not None and a[0]<b[0]):
            yield a[0];a=next(left,None)
        elif a is None or b[0]<a[0]:
            yield b[0];b=next(right,None)
        else:
            if a[1]!=b[1]:yield a[0]
            a,b=next(left,None),next(right,None)


def _session(conn):
    if not conn.get_autocommit() or getattr(conn,"server_status",0)&1:
        raise RuntimeError("DEDICATED_AUTOCOMMIT_CONNECTION_REQUIRED")
    with conn.cursor() as c:
        c.execute("SELECT @@session.sql_log_bin")
        if c.fetchone() != (0,):
            raise RuntimeError("LOCAL_NONREPLICATED_IDLE_SESSION_REQUIRED")


def _triggers(source, journal):
    qualified_table(source);saved=qualified_table(journal)
    prefix="td08_delta_"+hashlib.sha256((source+":"+journal).encode()).hexdigest()[:20]
    insert=lambda value: (f"INSERT INTO {saved} (`id`) VALUES ({value}.id) "
                          "ON DUPLICATE KEY UPDATE id=VALUES(id)")
    return {prefix+"_i":("INSERT",insert("NEW")),
            prefix+"_u":("UPDATE","BEGIN "+insert("OLD")+"; "+insert("NEW")+"; END"),
            prefix+"_d":("DELETE",insert("OLD"))}


def prepare_journal(conn, source, journal, *, guard):
    """Idempotent DDL; only adopt exact definitions owned by this source pair.

    Install all triggers BEFORE the initial snapshot/prefix reconciliation.
    Never reset the journal on resume. This session excludes DDL from replication;
    normal source ROW sessions log trigger effects, subject to existing filters.
    """
    guard();_session(conn)
    quoted=qualified_table(source);saved=qualified_table(journal)
    if source==journal:raise ValueError("JOURNAL_MUST_DIFFER")
    marker="td08-delta:"+hashlib.sha256((source+":"+journal).encode()).hexdigest()
    schema,table=source.split(".")
    with conn.cursor() as c:
        c.execute("SELECT TABLE_COMMENT FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s",tuple(journal.split(".")))
        old=c.fetchone()
        if old is None:
            guard()
            c.execute(f"CREATE TABLE {saved} (id BIGINT UNSIGNED NOT NULL PRIMARY KEY) ENGINE=InnoDB COMMENT=%s",(marker,))
        elif old[0]!=marker:raise RuntimeError("FOREIGN_JOURNAL")
        c.execute("SELECT COLUMN_NAME,COLUMN_TYPE,IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s ORDER BY ORDINAL_POSITION",tuple(journal.split(".")))
        if c.fetchall()!=(("id","bigint unsigned","NO"),):raise RuntimeError("JOURNAL_SCHEMA_MISMATCH")
        for name,(event,body) in _triggers(source,journal).items():
            c.execute("SELECT EVENT_OBJECT_TABLE,EVENT_MANIPULATION,ACTION_TIMING,ACTION_STATEMENT FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA=%s AND TRIGGER_NAME=%s",(schema,name))
            existing=c.fetchone()
            if existing is None:
                guard()
                c.execute(f"CREATE TRIGGER `{schema}`.`{name}` AFTER {event} ON {quoted} FOR EACH ROW {body}")
            elif existing!=(table,event,"AFTER",body):raise RuntimeError("FOREIGN_TRIGGER_DEFINITION")
    guard()
    return {"source":source,"journal":journal,"triggers":list(_triggers(source,journal))}


def remove_owned_triggers(conn, source, journal, *, guard, current_table=None):
    """Retain journal data. Call only when no remaining receiver needs capture."""
    guard();_session(conn);qualified_table(source)
    current_table=current_table or source;qualified_table(current_table)
    schema,table=current_table.split(".")
    if schema!=source.split(".")[0]:raise ValueError("TRIGGER_SCHEMA_MUST_MATCH")
    with conn.cursor() as c:
        for name,(event,body) in _triggers(source,journal).items():
            c.execute("SELECT EVENT_OBJECT_TABLE,EVENT_MANIPULATION,ACTION_TIMING,ACTION_STATEMENT FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA=%s AND TRIGGER_NAME=%s",(schema,name))
            existing=c.fetchone()
            if existing is None:continue
            if existing!=(table,event,"AFTER",body):raise RuntimeError("FOREIGN_TRIGGER_DEFINITION")
            guard();c.execute(f"DROP TRIGGER `{schema}`.`{name}`")
    guard()


def sync_ids(conn, source, target, ids, *, guard, compact=True, gcam_zlib=False):
    """Atomically copy CURRENT native rows and deletes for <=512 explicit IDs.

    Replaying a committed batch is safe. Unacknowledged IDs stay in the journal.
    Native INSERT SELECT preserves stored typed JSON/float bits; only redundant
    RAW is projected. Source and target must be on the SAME MySQL instance.
    compact=False copies the current source payload without projection. It does
    not reconstruct deleted RAW; full original recovery uses retained archives.
    """
    guard();_session(conn)
    old=qualified_table(source);new=qualified_table(target)
    if source==target:raise ValueError("SOURCE_AND_TARGET_MUST_DIFFER")
    if not isinstance(ids,(list,tuple)) or not 1<=len(ids)<=512 or any(type(i) is not int or not 0<i<2**64 for i in ids):
        raise ValueError("BOUNDED_POSITIVE_ID_BATCH_REQUIRED")
    ids=sorted(set(ids));placeholders=",".join(["%s"]*len(ids))
    with conn.cursor() as c:
        def columns(name):
            c.execute("SELECT COLUMN_NAME,COLUMN_TYPE,IS_NULLABLE,GENERATION_EXPRESSION FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s ORDER BY ORDINAL_POSITION",tuple(name.split(".")))
            return c.fetchall()
        a,b=columns(source),columns(target)
        normalize=lambda rows:[("payload" if r[0] in ("raw_payload","feature_inputs") else r[0],*r[1:]) for r in rows]
        compared_b=b
        if gcam_zlib:
            if compact:raise ValueError("GCAM_COPY_MUST_PRESERVE_PAYLOAD")
            if ([r for r in a if r[0]=='gcam']!=[('gcam','json','YES','')]
                    or [r for r in b if r[0]=='gcam']!=[('gcam','longblob','YES','')]):
                raise RuntimeError("GCAM_JSON_TO_LONGBLOB_REQUIRED")
            c.execute("SELECT COLUMN_COMMENT FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s AND COLUMN_NAME='gcam'",tuple(target.split('.')))
            if c.fetchone()!=('brain:gcam:zlib-v1',):raise RuntimeError("GCAM_FORMAT_MARKER_REQUIRED")
            compared_b=[(r[0],'json',*r[2:]) if r[0]=='gcam' else r for r in b]
        if len(a)!=33 or normalize(a)!=normalize(compared_b) or any(r[3] for r in a+b):
            raise RuntimeError("GDELT_33_COLUMN_CONTRACT_REQUIRED")
        source_payload=[r[0] for r in a if r[0] in ("raw_payload","feature_inputs")]
        if len(source_payload)!=1:raise RuntimeError("SINGLE_PAYLOAD_COLUMN_REQUIRED")
        fields=",".join("`"+r[0]+"`" for r in b)
        projected=projection_sql().replace("s.raw_payload","s.`"+source_payload[0]+"`")
        values=",".join("("+projected+")" if compact and r[0] in source_payload else "s.`"+r[0]+"`" for r in a)
        if gcam_zlib:
            values=",".join("COMPRESS(CAST(s.gcam AS CHAR CHARACTER SET utf8mb4))" if r[0]=='gcam' else 's.`'+r[0]+'`' for r in a)
        conn.begin()
        try:
            c.execute(f"DELETE FROM {new} WHERE id IN ({placeholders})",ids);deleted=c.rowcount
            c.execute(f"INSERT INTO {new} ({fields}) SELECT {values} FROM {old} s WHERE s.id IN ({placeholders}) ORDER BY s.id",ids);copied=c.rowcount
            if gcam_zlib:
                equal=" AND ".join('(CAST(s.`'+r[0]+'` AS BINARY)<=>'+('UNCOMPRESS(t.gcam)' if r[0]=='gcam' else 'CAST(t.`'+r[0]+'` AS BINARY)')+')' for r in a)
                equal+=" AND (t.gcam IS NULL OR UNCOMPRESSED_LENGTH(t.gcam) BETWEEN 1 AND 67108864)"
                c.execute(f"SELECT COUNT(*),COALESCE(SUM(NOT({equal})),0) FROM {old} s JOIN {new} t USING(id) WHERE s.id IN ({placeholders})",ids)
                count,invalid=c.fetchone()
                if count!=copied or invalid:raise RuntimeError("GCAM_COPY_EXACT_PARITY_FAILED")
            guard();conn.commit()
        except BaseException:
            conn.rollback();raise
    return {"requested_ids":len(ids),"deleted_target_rows":deleted,"copied_current_rows":copied}
