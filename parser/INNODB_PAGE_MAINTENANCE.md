# Native parser table maintenance

`innodb_page_maintenance.py` provides two explicit SQL operations. It loads no
credentials, starts no services and performs no automatic migration. Existing
native JSON, DECIMAL/FLOAT values, columns, indexes and parser/model interfaces
are preserved. This uses transparent page compression, not ROW_FORMAT=COMPRESSED.

Use a new dedicated autocommit PyMySQL connection with session
`lock_wait_timeout=2` and `innodb_ddl_threads=1`. The required `guard` must verify
the exact instance/table, a successfully restored full preimage, available
space in datadir/tmpdir and for binlog/rollback, workload and replication health.
It must attest no `--skip-new` startup option and hold the existing
`/run/lock/brain-backup.lock` EX throughout each operation. Never release another
owner's lock or stop backup, Init or training to obtain the window.

Check datadir and tmpdir separately: they can reside on different filesystems.
For a session that performs a local rebuild, `SET SESSION innodb_tmpdir` can
place online-DDL sort files in a private mysql-owned directory on a filesystem
with sufficient space. Attest the setting and leave its GLOBAL value unchanged.
The shadow table still resides beside the original table. If both use one
filesystem, budget both allocations together, plus concurrent growth and rollback
reserve; existing files already count against the measured available space.
Keep the original apparent size in the budget for sparse-file restoration.

1. Compare physical allocated bytes on a full isolated table copy, real reader
   outputs, native numeric values, parser writes, SQL/physical backup restore
   and rollback. Sampling percentages are not production savings.
2. Verify the table's canonical replication ownership on every node. After all
   selected nodes pass preflight, call `set_compression` **once on B1**, allowing
   the metadata-only ALTER to replicate normally. Confirm the option on every
   child and that no table inode changed in this metadata step.
3. Call `optimize_local` on **one node at a time** under its backup EX gate. This
   uses `OPTIMIZE NO_WRITE_TO_BINLOG TABLE`: the local physical rebuild is not
   repeated by replication. It does not change `sql_log_bin` or replica filters.
   InnoDB implements this as native online ALTER FORCE for eligible tables.
4. Require the final status OK (the native recreate/analyze note is expected),
   unchanged schema, full-row fingerprints/counts and actual model query output
   equality. Compare performance and monitor native replication before the next
   node. Report st_blocks*512 before/after separately from background df changes.

For rollback, set compression to `none` once on the canonical writer and, after
the same preflight, perform sequential local rebuilds. The retained full archive
also restores the original logical data. Source rollback requires no decoder:
MySQL handles the page format transparently. No data/archive is dropped by the
helper. Sparse physical restores may allocate the file's apparent size; budget
that size rather than relying on its current compressed allocation.

Assign a stable operator job ID and retain a receipt containing phase, inode,
schema, high-water mark, full fingerprint, backup/restore proof and rollback
location. On interruption or response loss inspect that job and the actual
table. If the rebuild committed, resume verification without repeating DDL;
otherwise reconcile the previous attempt before scheduling another one.
`set_compression` is idempotent. Physical rebuilds intentionally have no automatic
retry. These operations never resume MyISAM/InnoDB bulk migration.

Native behavior is documented in the [MySQL 8.4 OPTIMIZE TABLE manual](https://dev.mysql.com/doc/refman/8.4/en/optimize-table.html)
and [transparent page compression manual](https://dev.mysql.com/doc/refman/8.4/en/innodb-page-compression.html).
The [online DDL space requirements](https://dev.mysql.com/doc/refman/8.4/en/innodb-online-ddl-space-requirements.html)
and [`innodb_tmpdir` reference](https://dev.mysql.com/doc/refman/8.4/en/innodb-parameters.html#sysvar_innodb_tmpdir)
describe the separate sort and intermediate-table locations.
