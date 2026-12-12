#!/usr/bin/env python3
"""Explicit, resumable services FLOAT -> DOUBLE migration; no backup tables.

Select one explicit brain_, vlad_ or sasha_ prefix per database/journal.
This complements, and does not replace, the server migration.

Default: read-only plan. Apply requires a server UUID, an offline-writers assertion,
and a persistent journal. The journal stores DDL and hashes, NOT table row data.
Requires Python 3.9+ and PyMySQL on the database maintenance host.
"""
from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import math
import os
from pathlib import Path
import re
import struct
import sys
import tempfile
from datetime import datetime, timezone
from typing import Any, Iterator

VERSION = 1
ALLOWED_PREFIXES = ("brain_", "vlad_", "sasha_")
# Exact legacy project tables found in the complete working-schema inventory.
# No wildcard admission of other schemas, historical shadow copies or SQL objects.
EXACT_PROJECT_TABLES = frozenset((
    'audit_drop_frame_signals_run', 'audit_m11_cut', 'audit_m11_cut_final',
    'audit_m11_drop_tables_checked_final', 'audit_m11_drop_tables_final',
    'audit_m11_keep_final', 'audit_m11_raw', 'audit_m11_raw_final',
    'master_rates', 'test', 'macro_usa_gdp_growth', 'macro_usa_pce_inflation',
    'macro_usa_trade_balance',
))
IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
COLUMN = re.compile(r"^(?P<indent>[ \t]*)`(?P<name>(?:``|[^`\r\n])+)`[ \t]+(?P<body>[^\r\n]+)", re.M)
FLOAT = re.compile(r"^float\b(?:[ \t]*\([ \t]*\d+(?:[ \t]*,[ \t]*\d+)?[ \t]*\))?", re.I)
MODULUS = 1 << 256


class MigrationError(RuntimeError):
    pass


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def qid(name: str) -> str:
    # Column names come from metadata, including possible embedded backticks.
    if not isinstance(name, str) or not name or '\x00' in name:
        raise MigrationError('INVALID_IDENTIFIER')
    return '`' + name.replace('`', '``') + '`'


def table_name(name: str) -> str:
    if not IDENT.fullmatch(name) or not (name.startswith(ALLOWED_PREFIXES) or name in EXACT_PROJECT_TABLES):
        raise MigrationError('OUT_OF_SCOPE_TABLE:' + name)
    return name


def widen_definition(body: str) -> str:
    def replace(match: re.Match[str]) -> str:
        return 'DOUBLE' if match[0].startswith('FLOAT') else 'double'
    return FLOAT.sub(replace, body, count=1)


def ddl_plan(table: str, ddl: str, metadata: list[dict[str, Any]]) -> dict[str, Any] | None:
    table_name(table)
    floats = {c['COLUMN_NAME'] for c in metadata if c['DATA_TYPE'].lower() == 'float'}
    if not floats:
        return None
    # Dependent generated values may change when their inputs gain precision.
    # Refuse the entire table instead of silently reporting a partial migration.
    if any(c.get('GENERATION_EXPRESSION') or 'GENERATED' in c.get('EXTRA', '').upper().replace('DEFAULT_GENERATED', '') for c in metadata):
        raise MigrationError('GENERATED_COLUMNS_REQUIRE_REVIEW:' + table)
    clauses: list[str] = []
    seen: set[str] = set()

    def replace(match: re.Match[str]) -> str:
        name = match['name'].replace('``', '`')
        body = match['body']
        if name not in floats:
            return match[0]
        if name in seen or not FLOAT.match(body):
            raise MigrationError('DDL_METADATA_MISMATCH:' + table + '.' + name)
        seen.add(name)
        new = widen_definition(body)
        # Only remove the SHOW CREATE column-list separator, not a quoted comma.
        clause = new.rstrip()
        if clause.endswith(','):
            clause = clause[:-1]
        clauses.append('MODIFY COLUMN ' + qid(name) + ' ' + clause)
        return match['indent'] + qid(name) + ' ' + new

    expected = COLUMN.sub(replace, ddl)
    if seen != floats:
        raise MigrationError('UNPARSED_FLOAT_COLUMNS:' + table)
    return {
        'table': table, 'columns': sorted(floats), 'before_ddl': ddl,
        'expected_ddl': expected,
        'sql': 'ALTER TABLE ' + qid(table) + ' ' + ', '.join(clauses) + ', ALGORITHM=COPY, LOCK=EXCLUSIVE',
    }


def row_digest(row: tuple[Any, ...], numeric: list[bool]) -> bytes:
    h = hashlib.sha256()
    if len(row) != len(numeric):
        raise MigrationError('FINGERPRINT_ROW_SHAPE')
    for value, is_numeric in zip(row, numeric):
        if value is None:
            h.update(b'N')
        elif is_numeric:
            value = float(value)
            if not math.isfinite(value):
                raise MigrationError('NONFINITE_STORED_VALUE')
            h.update(b'F' + struct.pack('>d', value))
        else:
            # MySQL supplies HEX(CAST(column AS BINARY)); no lossy text decoding.
            if isinstance(value, bytes):
                value = value.decode('ascii')
            raw = bytes.fromhex(value)
            h.update(b'B' + struct.pack('>Q', len(raw)) + raw)
    return h.digest()


def fingerprint_rows(rows: Iterator[tuple[Any, ...]], metadata: list[dict[str, Any]]) -> dict[str, Any]:
    numeric = [c['DATA_TYPE'].lower() in ('float', 'double') for c in metadata]
    total = 0
    xor = 0
    count = 0
    # Order-independent, constant-memory SHA-256 multiset fingerprint. Count and
    # modular sum retain duplicate multiplicity (unlike XOR alone).
    for row in rows:
        number = int.from_bytes(row_digest(row, numeric), 'big')
        total = (total + number) % MODULUS
        xor ^= number
        count += 1
    names = [c['COLUMN_NAME'] for c in metadata]
    return {'version': 'IEEE754_SHA256_MULTISET_V1', 'rows': count,
            'columns_sha256': hashlib.sha256(json.dumps(names, ensure_ascii=True).encode()).hexdigest(),
            'sum256': f'{total:064x}', 'xor256': f'{xor:064x}'}


def fingerprint_rows_parallel(rows: Iterator[tuple[Any, ...]], metadata: list[dict[str, Any]], workers: int) -> dict[str, Any]:
    """Keep the V1 digest exact; bound decoded rows and keep DB access in parent."""
    if workers == 1:
        return fingerprint_rows(rows, metadata)
    import collections
    import concurrent.futures
    import itertools
    import multiprocessing

    iterator = iter(rows)
    first = list(itertools.islice(iterator, 4096))
    if len(first) < 4096:
        return fingerprint_rows(iter(first), metadata)
    source = itertools.chain(first, iterator)
    result = fingerprint_rows(iter(()), metadata)
    total = xor = count = 0
    # spawn does not inherit the parent's MySQL connection or table locks.
    with concurrent.futures.ProcessPoolExecutor(
            max_workers=workers, mp_context=multiprocessing.get_context('spawn')) as pool:
        pending = collections.deque()
        while True:
            block = list(itertools.islice(source, 1024))
            if not block:
                break
            pending.append(pool.submit(fingerprint_rows, block, metadata))
            if len(pending) >= 2 * workers:
                part = pending.popleft().result()  # Any failure aborts; no partial digest.
                total = (total + int(part['sum256'], 16)) % MODULUS
                xor ^= int(part['xor256'], 16)
                count += part['rows']
        while pending:
            part = pending.popleft().result()
            total = (total + int(part['sum256'], 16)) % MODULUS
            xor ^= int(part['xor256'], 16)
            count += part['rows']
    result.update(rows=count, sum256=f'{total:064x}', xor256=f'{xor:064x}')
    return result


def write_journal(path: Path, data: dict[str, Any]) -> None:
    if path.is_symlink():
        raise MigrationError('JOURNAL_SYMLINK_REFUSED')
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=path.parent, delete=False) as handle:
        temp = Path(handle.name)
        try:
            os.chmod(temp, 0o600)
            json.dump(data, handle, ensure_ascii=True, indent=2, allow_nan=False)
            handle.write('\n')
            handle.flush()
            os.fsync(handle.fileno())
        except BaseException:
            temp.unlink(missing_ok=True)
            raise
    try:
        os.replace(temp, path)
        fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        temp.unlink(missing_ok=True)


@contextlib.contextmanager
def journal_lock(path: Path):
    import fcntl
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    lock_path = Path(str(path) + '.lock')
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT | getattr(os, 'O_NOFOLLOW', 0), 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


class MysqlStore:
    def __init__(self, connection: Any, fingerprint_workers: int = 1):
        if fingerprint_workers not in (1, 4, 8, 16, 32):
            raise MigrationError("INVALID_FINGERPRINT_WORKERS")
        self.db = connection
        self.fingerprint_workers = fingerprint_workers

    def rows(self, sql: str, args: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        with self.db.cursor() as cur:
            cur.execute(sql, args)
            if cur.description is None:
                return []
            names = [d[0] for d in cur.description]
            return [dict(zip(names, row)) for row in cur.fetchall()]

    def execute(self, sql: str, args: tuple[Any, ...] = ()) -> None:
        with self.db.cursor() as cur:
            cur.execute(sql, args)

    def identity(self) -> dict[str, Any]:
        return self.rows('SELECT @@server_uuid AS server_uuid, @@version AS version, DATABASE() AS db_name, '
                         '@@read_only AS read_only, @@super_read_only AS super_read_only')[0]

    def metadata(self, table: str) -> list[dict[str, Any]]:
        return self.rows('SELECT COLUMN_NAME,DATA_TYPE,GENERATION_EXPRESSION,EXTRA FROM information_schema.COLUMNS '
                         'WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s ORDER BY ORDINAL_POSITION', (table,))

    def ddl(self, table: str) -> str:
        records = self.rows('SHOW CREATE TABLE ' + qid(table_name(table)))
        if not records or 'Create Table' not in records[0]:
            raise MigrationError('TABLE_DDL_MISSING:' + table)
        return records[0]['Create Table']

    def inventory(self, prefix: str, tables: list[str]) -> list[dict[str, Any]]:
        selected = set(tables)
        restriction = ('AND t.TABLE_NAME IN (' + ','.join(['%s'] * len(selected)) + ') '
                       if selected else '')
        rows = self.rows("SELECT DISTINCT t.TABLE_NAME,t.ENGINE,t.DATA_LENGTH,t.INDEX_LENGTH "
                         "FROM information_schema.TABLES t JOIN information_schema.COLUMNS c "
                         "ON c.TABLE_SCHEMA=t.TABLE_SCHEMA AND c.TABLE_NAME=t.TABLE_NAME "
                         "WHERE t.TABLE_SCHEMA=DATABASE() AND t.TABLE_TYPE='BASE TABLE' AND c.DATA_TYPE='float' "
                         + restriction + "ORDER BY t.TABLE_NAME", tuple(sorted(selected)))
        return [r for r in rows if r['TABLE_NAME'].startswith(prefix)
                and (not selected or r['TABLE_NAME'] in selected)]

    def collect(self, prefix: str, tables: list[str]) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
        plans = []
        blocked = []
        for row in self.inventory(prefix, tables):
            table = row['TABLE_NAME']
            try:
                if row['ENGINE'] not in ('InnoDB', 'MyISAM'):
                    raise MigrationError('ENGINE_REQUIRES_REVIEW:' + str(row['ENGINE']))
                plan = ddl_plan(table, self.ddl(table), self.metadata(table))
                if plan is not None:
                    plan['estimated_table_bytes'] = int(row['DATA_LENGTH'] or 0) + int(row['INDEX_LENGTH'] or 0)
                    plans.append(plan)
            except MigrationError as exc:
                blocked.append({'table': table, 'reason': str(exc)})
        return plans, blocked

    def fingerprint(self, table: str) -> dict[str, Any]:
        import pymysql
        columns = self.metadata(table)
        if not columns:
            raise MigrationError('FINGERPRINT_COLUMNS_MISSING:' + table)
        select = []
        for col in columns:
            name = qid(col['COLUMN_NAME'])
            select.append('CAST(' + name + ' AS DOUBLE)' if col['DATA_TYPE'].lower() in ('float', 'double')
                          else 'HEX(CAST(' + name + ' AS BINARY))')
        with self.db.cursor(pymysql.cursors.SSCursor) as cur:
            cur.execute('SELECT ' + ','.join(select) + ' FROM ' + qid(table))
            return fingerprint_rows_parallel(iter(cur), columns, self.fingerprint_workers)

    def warnings(self) -> list[dict[str, Any]]:
        return self.rows('SHOW WARNINGS')

    @contextlib.contextmanager
    def locked_table(self, table: str):
        self.execute('LOCK TABLES ' + qid(table) + ' WRITE')
        try:
            yield
        finally:
            self.execute('UNLOCK TABLES')

    def relock(self, table: str) -> None:
        # COPY ALTER may release explicit table locks. Writers must stay stopped
        # over the entire operation, not just for a single SQL statement.
        self.execute('LOCK TABLES ' + qid(table) + ' WRITE')

    @contextlib.contextmanager
    def migration_lock(self, key: str):
        locked = self.rows('SELECT GET_LOCK(%s,0) AS acquired', (key,))[0]['acquired']
        if locked != 1:
            raise MigrationError('ANOTHER_MIGRATION_IS_RUNNING')
        try:
            yield
        finally:
            self.rows('SELECT RELEASE_LOCK(%s)', (key,))


def check_warnings(warnings: list[dict[str, Any]]) -> None:
    for warning in warnings:
        code = int(warning['Code'])
        text = str(warning['Message'])
        metadata_only = (code == 1287 and "'utf8mb3' is deprecated" in text
                         or code == 3778 and 'deprecated character set UTF8MB3' in text
                         or code == 1681 and text.startswith('Integer display width is deprecated'))
        if not metadata_only:
            raise MigrationError('ALTER_WARNING:' + str(code) + ':' + text)


def migrate_one(store: Any, plan: dict[str, Any], journal: dict[str, Any], path: Path) -> None:
    table = plan['table']
    entry = journal['tables'].get(table)
    with store.locked_table(table):
        actual = store.ddl(table)
        if entry is not None:
            # The saved preimage is authoritative after an interrupted DDL.
            plan = entry['plan']
            # Unreviewed DDL warnings must not disappear merely on restart.
            check_warnings(entry.get('ddl_warnings', []))
        elif actual != plan['before_ddl']:
            raise MigrationError('SCHEMA_CHANGED_SINCE_PLAN:' + table)

        if entry is None:
            entry = {'state': 'PREPARED', 'plan': plan, 'before': store.fingerprint(table), 'prepared_at': now()}
            journal['tables'][table] = entry
            write_journal(path, journal)  # Durable BEFORE any implicit-commit DDL.
        if actual == plan['before_ddl']:
            if store.fingerprint(table) != entry['before']:
                raise MigrationError('ROWS_CHANGED_SINCE_PREPARE:' + table)
            store.execute(plan['sql'])
            warnings = store.warnings()  # Read warnings before the next statement.
            entry['ddl_warnings'] = warnings
            write_journal(path, journal)
            store.relock(table)
            check_warnings(warnings)
            actual = store.ddl(table)
        elif actual != plan['expected_ddl']:
            raise MigrationError('UNEXPECTED_SCHEMA_ON_RESUME:' + table)

        if actual != plan['expected_ddl']:
            raise MigrationError('POST_ALTER_SCHEMA_MISMATCH:' + table)
        after = store.fingerprint(table)
        if after != entry['before']:
            raise MigrationError('POST_ALTER_DATA_FINGERPRINT_MISMATCH:' + table)
        entry.update(state='VERIFIED', after=after, verified_at=now())
        write_journal(path, journal)


def run_apply(store: Any, identity: dict[str, Any], args: argparse.Namespace) -> dict[str, Any]:
    if not args.writers_stopped or not args.expect_server_uuid or not args.journal:
        raise MigrationError('APPLY_REQUIRES_WRITERS_STOPPED_EXPECT_SERVER_UUID_AND_JOURNAL')
    if args.expect_server_uuid.lower() != str(identity['server_uuid']).lower():
        raise MigrationError('SERVER_UUID_MISMATCH')
    if identity['read_only'] or identity['super_read_only']:
        raise MigrationError('READ_ONLY_SERVER_REFUSED:do not disable replication protections')
    scope = {'database': identity['db_name'], 'prefix': args.prefix, 'tables': sorted(set(args.table))}
    path = Path(args.journal).absolute()
    key = 'brain-double-' + hashlib.sha256(str(identity['db_name']).encode()).hexdigest()[:32]
    with journal_lock(path), store.migration_lock(key):
        plans, blocked = store.collect(args.prefix, args.table)
        if blocked:
            raise MigrationError('PREFLIGHT_BLOCKED:' + json.dumps(blocked, ensure_ascii=True))
        if path.exists():
            if path.is_symlink():
                raise MigrationError('JOURNAL_SYMLINK_REFUSED')
            journal = json.loads(path.read_text(encoding='utf-8'))
            if (journal.get('version') != VERSION or journal.get('server_uuid') != identity['server_uuid']
                    or journal.get('scope') != scope):
                raise MigrationError('JOURNAL_IDENTITY_OR_SCOPE_MISMATCH')
        else:
            journal = {'version': VERSION, 'server_uuid': identity['server_uuid'], 'scope': scope,
                       'started_at': now(), 'status': 'RUNNING', 'tables': {}}
        # Include tables already promoted but not verified before a crash.
        work = {p['table']: p for p in plans}
        for table, entry in journal['tables'].items():
            if entry['state'] != 'VERIFIED':
                work[table] = entry['plan']
            elif store.ddl(table) != entry['plan']['expected_ddl']:
                raise MigrationError('VERIFIED_TABLE_SCHEMA_DRIFT:' + table)
        journal['status'] = 'RUNNING'
        journal.pop('error', None)
        write_journal(path, journal)
        store.execute("SET SESSION sql_mode=CONCAT_WS(',',@@sql_mode,'STRICT_ALL_TABLES')")
        store.execute('SET SESSION lock_wait_timeout=60')
        try:
            for table in sorted(work):
                migrate_one(store, work[table], journal, path)
                print(json.dumps({'table': table, 'state': 'VERIFIED'}, ensure_ascii=True), file=sys.stderr, flush=True)
            remaining = store.inventory(args.prefix, args.table)
            if remaining:
                raise MigrationError('FLOAT_COLUMNS_REMAIN_AFTER_MIGRATION')
            journal.update(status='COMPLETE', finished_at=now(), remaining_float_tables=0)
            write_journal(path, journal)
            return {'status': 'COMPLETE', 'verified_tables': len(journal['tables']), 'remaining_float_tables': 0,
                    'journal': str(path), 'additional_backup_tables': 0}
        except BaseException as exc:
            journal.update(status='STOPPED', error={'type': type(exc).__name__, 'message': str(exc), 'at': now()})
            write_journal(path, journal)
            raise


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    mode = p.add_mutually_exclusive_group()
    mode.add_argument('--apply', action='store_true')
    mode.add_argument('--verify-only', action='store_true', help='read-only inventory; exit 2 if FLOAT remains')
    p.add_argument('--fingerprint-workers', type=int, choices=(1, 4, 8, 16, 32), default=1,
                   help='bounded hash processes; MySQL reads and locks remain in this process')
    p.add_argument('--defaults-file', help='MySQL client credentials file; never printed or copied')
    p.add_argument('--host')
    p.add_argument('--port', type=int)
    p.add_argument('--socket')
    p.add_argument('--user')
    p.add_argument('--database', default='brain')
    p.add_argument('--prefix', required=True, help='brain_, vlad_ or sasha_ prefix; a confirmed exact project table also requires matching --table')
    p.add_argument('--table', action='append', default=[], help='repeat to restrict scope; must start with prefix')
    p.add_argument('--expect-server-uuid')
    p.add_argument('--writers-stopped', action='store_true', help='assert all relevant writers remain paused; does NOT pause them')
    p.add_argument('--journal', help='persistent JSON file outside web root, required for --apply')
    return p


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    exact = args.prefix in EXACT_PROJECT_TABLES and set(args.table) == {args.prefix}
    if not IDENT.fullmatch(args.database) or not IDENT.fullmatch(args.prefix) or not (args.prefix.startswith(ALLOWED_PREFIXES) or exact):
        raise MigrationError('INVALID_DATABASE_OR_PREFIX')
    for table in args.table:
        table_name(table)
        if not table.startswith(args.prefix):
            raise MigrationError('TABLE_OUTSIDE_PREFIX:' + table)
    if not (args.defaults_file or args.host or args.socket):
        raise MigrationError('EXPLICIT_CONNECTION_REQUIRED')
    # Check mutation gates before even opening a connection.
    if args.apply and not (args.writers_stopped and args.expect_server_uuid and args.journal):
        raise MigrationError('APPLY_REQUIRES_WRITERS_STOPPED_EXPECT_SERVER_UUID_AND_JOURNAL')
    try:
        import pymysql
    except ImportError as exc:
        raise MigrationError('PYMYSQL_REQUIRED:use the approved maintenance Python environment') from exc
    options = {'database': args.database, 'autocommit': True, 'charset': 'utf8mb4',
               'connect_timeout': 10, 'read_timeout': 86400, 'write_timeout': 60}
    for key, value in [('host', args.host), ('port', args.port), ('user', args.user), ('unix_socket', args.socket),
                       ('read_default_file', args.defaults_file), ('password', os.environ.get('MYSQL_PWD'))]:
        if value is not None:
            options[key] = value
    connection = pymysql.connect(**options)
    try:
        store = MysqlStore(connection, fingerprint_workers=args.fingerprint_workers)
        identity = store.identity()
        version = str(identity['version'])
        match = re.match(r'(\d+)\.(\d+)\.(\d+)', version)
        if 'MariaDB' in version or not match or tuple(map(int, match.groups())) < (8, 0, 17):
            raise MigrationError('MYSQL_8_0_17_OR_NEWER_REQUIRED')
        # Misspelled explicitly selected tables must not produce a false zero.
        for table in args.table:
            store.ddl(table)
        if args.apply:
            result = run_apply(store, identity, args)
        else:
            plans, blocked = store.collect(args.prefix, args.table)
            remaining = len(store.inventory(args.prefix, args.table))
            result = {'mode': 'VERIFY' if args.verify_only else 'PLAN', 'identity': identity,
                      'prefix': args.prefix, 'selected_tables': args.table,
                      'float_tables': remaining, 'float_columns_planned': sum(len(p['columns']) for p in plans),
                      'plans': plans, 'blocked': blocked, 'additional_backup_tables': 0}
            print(json.dumps(result, ensure_ascii=True, indent=2))
            return 2 if blocked or args.verify_only and remaining else 0
        print(json.dumps(result, ensure_ascii=True, indent=2))
        return 0
    finally:
        connection.close()


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except Exception as error:
        print(json.dumps({'status': 'FAILED', 'type': type(error).__name__, 'error': str(error)}, ensure_ascii=True), file=sys.stderr)
        raise SystemExit(1)
