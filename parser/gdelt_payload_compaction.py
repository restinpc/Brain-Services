"""Bounded, transactional GDELT payload migration; no credentials or auto-run.

The operator supplies the existing backup/window/restore preflight as `guard`.
Run only on the canonical writer: changes use its normal ROW replication.
Keep the archive until an independently verified external archive exists.
This module never rebuilds, drops or truncates a table.
"""
import re

from GDELT import FEATURE_PAYLOAD_FIELDS, GDELT_SOURCE_LOCK


def identifier(name):
    if not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z0-9_]{1,64}", name):
        raise ValueError("INVALID_TABLE_IDENTIFIER")
    return "`" + name + "`"


def projection_sql():
    alias = "s"
    cases = []
    for kind, keys in FEATURE_PAYLOAD_FIELDS.items():
        objects = [
            f"IF(JSON_CONTAINS_PATH({alias}.raw_payload,'one','$.{key}'),"
            f"JSON_OBJECT('{key}',JSON_EXTRACT({alias}.raw_payload,'$.{key}')),JSON_OBJECT())"
            for key in keys
        ]
        cases.append("WHEN '" + kind + "' THEN JSON_MERGE_PRESERVE(" + ",".join(objects) + ")")
    return "CASE s.record_type " + " ".join(cases) + " ELSE NULL END"


def prepare(conn, archive, *, guard):
    """DDL is separate from row transactions and always requires preflight."""
    guard()
    with conn.cursor() as c:
        c.execute(f"""CREATE TABLE {identifier(archive)} (
            id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
            record_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
            raw_payload JSON NOT NULL,
            original_sha BINARY(32) NOT NULL,
            compact_sha BINARY(32) NOT NULL,
            restored TINYINT UNSIGNED NOT NULL DEFAULT 0
        ) ENGINE=InnoDB ROW_FORMAT=DYNAMIC""")
    conn.commit()


def batch(conn, table, archive, *, after_id, through_id, limit=128, rollback=False, guard):
    """Return durable cursor after one atomic archive+update transaction.

    Save the returned cursor only after success. On response loss, reuse the old
    cursor: archived rows and exact compare-and-swap make replay idempotent.
    A conflicting row aborts the whole batch; no overwriting newer payloads.
    Invalid legacy rows retain their full source for later repair.
    """
    if (type(after_id) is not int or type(through_id) is not int
            or not 0 <= after_id <= through_id or type(limit) is not int or not 1 <= limit <= 512):
        raise ValueError("INVALID_BATCH_RANGE")
    source, saved = identifier(table), identifier(archive)
    if source == saved:
        raise ValueError("ARCHIVE_MUST_DIFFER")
    guard()
    acquired = False
    try:
        with conn.cursor() as c:
            c.execute("SELECT GET_LOCK(%s,0)", (GDELT_SOURCE_LOCK,))
            acquired = c.fetchone()[0] == 1
            if not acquired:
                raise RuntimeError("GDELT_SOURCE_SNAPSHOT_LOCK_BUSY")
            conn.begin()
            scan = saved if rollback else source
            c.execute(f"SELECT id FROM {scan} WHERE id>%s AND id<=%s ORDER BY id LIMIT %s FOR UPDATE",
                      (after_id, through_id, limit))
            ids = [row[0] for row in c.fetchall()]
            if not ids:
                conn.commit()
                return {"cursor": through_id, "visited": 0, "affected_rows": 0}
            lo, hi = ids[0], ids[-1]
            c.execute(f"""SELECT COUNT(*) FROM {saved} WHERE id BETWEEN %s AND %s
                AND UNHEX(SHA2(CAST(raw_payload AS BINARY),256))<>original_sha""", (lo, hi))
            if c.fetchone()[0]:
                raise RuntimeError("GDELT_ARCHIVE_INTEGRITY_FAILED")
            if rollback:
                c.execute(f"""SELECT COUNT(*) FROM {saved} a LEFT JOIN {source} s ON s.id=a.id
                    WHERE a.id BETWEEN %s AND %s AND a.restored=0 AND
                    (s.id IS NULL OR BINARY s.record_key<>BINARY a.record_key OR
                     UNHEX(SHA2(CAST(s.raw_payload AS BINARY),256))<>a.compact_sha)""", (lo, hi))
                if c.fetchone()[0]:
                    raise RuntimeError("GDELT_ROLLBACK_CONFLICT")
                c.execute(f"""UPDATE {source} s JOIN {saved} a ON a.id=s.id
                    SET s.raw_payload=a.raw_payload, a.restored=1
                    WHERE a.id BETWEEN %s AND %s AND a.restored=0""", (lo, hi))
            else:
                projected = projection_sql()
                eligible = ("s.provider='gdelt' AND JSON_TYPE(s.raw_payload)='OBJECT' "
                    "AND s.record_type IN ('event','mention','article_metadata') "
                    "AND (s.feature_parse_errors IS NULL OR JSON_LENGTH(s.feature_parse_errors)=0) "
                    "AND NOT JSON_CONTAINS_PATH(s.raw_payload,'one','$._encoding_errors')")
                # Re-entering a restored range needs an explicit new migration/archive.
                c.execute(f"SELECT COUNT(*) FROM {saved} WHERE id BETWEEN %s AND %s AND restored=1", (lo, hi))
                if c.fetchone()[0]:
                    raise RuntimeError("GDELT_RANGE_ALREADY_ROLLED_BACK")
                c.execute(f"""INSERT INTO {saved}(id,record_key,raw_payload,original_sha,compact_sha)
                    SELECT s.id,s.record_key,s.raw_payload,UNHEX(SHA2(CAST(s.raw_payload AS BINARY),256)),
                    UNHEX(SHA2(CAST(({projected}) AS BINARY),256))
                    FROM {source} s LEFT JOIN {saved} a ON a.id=s.id
                    WHERE s.id BETWEEN %s AND %s AND a.id IS NULL AND {eligible}
                    AND CAST(s.raw_payload AS BINARY)<>CAST(({projected}) AS BINARY)""", (lo, hi))
                c.execute(f"""SELECT COUNT(*) FROM {saved} a JOIN {source} s ON s.id=a.id
                    WHERE a.id BETWEEN %s AND %s AND (BINARY s.record_key<>BINARY a.record_key OR
                    (CAST(s.raw_payload AS BINARY)<>CAST(a.raw_payload AS BINARY) AND
                     UNHEX(SHA2(CAST(s.raw_payload AS BINARY),256))<>a.compact_sha))""", (lo, hi))
                if c.fetchone()[0]:
                    raise RuntimeError("GDELT_COMPACTION_CONFLICT")
                c.execute(f"""UPDATE {source} s JOIN {saved} a ON a.id=s.id
                    SET s.raw_payload=({projected}) WHERE s.id BETWEEN %s AND %s
                    AND {eligible}
                    AND CAST(s.raw_payload AS BINARY)=CAST(a.raw_payload AS BINARY)""", (lo, hi))
            changed = c.rowcount
            guard()
            conn.commit()
            return {"cursor": hi, "visited": len(ids), "affected_rows": changed}
    except BaseException:
        conn.rollback()
        raise
    finally:
        if acquired:
            with conn.cursor() as c:
                c.execute("SELECT RELEASE_LOCK(%s)", (GDELT_SOURCE_LOCK,))
                if c.fetchone()[0] != 1:
                    raise RuntimeError("GDELT_SOURCE_SNAPSHOT_LOCK_LOST")
