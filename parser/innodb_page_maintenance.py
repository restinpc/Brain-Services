"""Explicit native page-compression maintenance; no credentials or auto-run.

Use a dedicated autocommit PyMySQL connection. The required operator guard owns
the backup EX lock for the entire call and verifies restore, window, capacity,
startup options (no --skip-new), workload and replication. Schema options are
changed once on the canonical writer; physical maintenance is LOCAL per node.
Neither operation changes columns, indexes, numeric precision or row values.
"""
import hashlib
import re


def qualified_table(table):
    if not isinstance(table, str) or not re.fullmatch(r"[A-Za-z0-9_]{1,64}\.[A-Za-z0-9_]{1,64}", table):
        raise ValueError("QUALIFIED_TABLE_REQUIRED")
    return ".".join("`" + part + "`" for part in table.split("."))


def algorithm(value):
    if not isinstance(value, str) or value.lower() not in ("none", "zlib", "lz4"):
        raise ValueError("UNSUPPORTED_PAGE_COMPRESSION")
    return value.lower()


def schema_contract(ddl):
    # AUTO_INCREMENT can legitimately advance while online DDL accepts inserts.
    return re.sub(r" AUTO_INCREMENT=\d+", "", ddl)


def _inspect(conn, table):
    if not conn.get_autocommit() or getattr(conn, "server_status", 0) & 1:
        raise RuntimeError("DEDICATED_AUTOCOMMIT_CONNECTION_REQUIRED")
    quoted = qualified_table(table)
    with conn.cursor() as c:
        c.execute("SELECT @@server_id,@@session.lock_wait_timeout,@@session.innodb_ddl_threads,"
                  "@@innodb_file_per_table,@@old_alter_table,@@innodb_optimize_fulltext_only")
        identity = c.fetchone()
        if identity[1:] != (2, 1, 1, 0, 0):
            raise RuntimeError("ONLINE_DDL_SESSION_PREFLIGHT_REQUIRED")
        c.execute("SELECT ENGINE,ROW_FORMAT,CREATE_OPTIONS FROM information_schema.TABLES "
                  "WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s", tuple(table.split(".")))
        info = c.fetchone()
        if info is None or info[:2] != ("InnoDB", "Dynamic"):
            raise RuntimeError("DYNAMIC_FILE_PER_TABLE_INNODB_REQUIRED")
        match = re.search(r"\bcompression=[\"']?(none|zlib|lz4)", info[2], re.I)
        compression = match.group(1).lower() if match else "none"
        c.execute("SHOW INDEX FROM " + quoted)
        fields = [d[0].lower() for d in c.description]
        position = fields.index("index_type")
        if any(row[position].upper() == "FULLTEXT" for row in c.fetchall()):
            raise RuntimeError("ONLINE_OPTIMIZE_FULLTEXT_UNSUPPORTED")
        c.execute("SHOW CREATE TABLE " + quoted)
        ddl = c.fetchone()[1]
    return quoted, identity[0], compression, ddl


def set_compression(conn, table, compression, *, guard, writer_server_id=1):
    """One replicated metadata-only ALTER, or a verified idempotent no-op."""
    guard()
    compression = algorithm(compression)
    quoted, server_id, before, ddl = _inspect(conn, table)
    if server_id != writer_server_id:
        raise RuntimeError("CANONICAL_WRITER_REQUIRED")
    if before == compression:
        return {"changed": False, "compression": compression, "ddl": ddl}
    with conn.cursor() as c:
        c.execute("ALTER TABLE " + quoted + " COMPRESSION='" + compression
                  + "', ALGORITHM=INPLACE, LOCK=NONE")
    _, _, after, after_ddl = _inspect(conn, table)
    if after != compression:
        raise RuntimeError("COMPRESSION_METADATA_NOT_APPLIED")
    strip = lambda text: re.sub(r" COMPRESSION='(?:none|zlib|lz4)'", "", schema_contract(text), flags=re.I)
    if strip(ddl) != strip(after_ddl):
        raise RuntimeError("UNEXPECTED_SCHEMA_CHANGE")
    guard()
    return {"changed": True, "compression": compression, "ddl_before": ddl, "ddl_after": after_ddl}


def optimize_local(conn, table, compression, *, guard):
    """Native online physical rebuild, excluded from the binary log explicitly.

    The caller retains preimages and verifies full row fingerprints afterward.
    On response loss inspect the job and inode before any retry; this function
    never retries DDL or changes replication settings.
    """
    guard()
    compression = algorithm(compression)
    quoted, _, before, ddl = _inspect(conn, table)
    if before != compression:
        raise RuntimeError("EXPECTED_COMPRESSION_METADATA_REQUIRED")
    with conn.cursor() as c:
        c.execute("OPTIMIZE NO_WRITE_TO_BINLOG TABLE " + quoted)
        result = c.fetchall()
    if not any(r[-2:] == ("status", "OK") for r in result) or any(r[-2] == "error" for r in result):
        raise RuntimeError("LOCAL_OPTIMIZE_FAILED")
    _, _, after, after_ddl = _inspect(conn, table)
    if after != compression or schema_contract(ddl) != schema_contract(after_ddl):
        raise RuntimeError("UNEXPECTED_SCHEMA_CHANGE")
    guard()
    return {"result": result, "compression": compression,
            "schema_sha256": hashlib.sha256(schema_contract(after_ddl).encode()).hexdigest()}
