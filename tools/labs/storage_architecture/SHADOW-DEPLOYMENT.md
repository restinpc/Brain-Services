# Additive Model100 shadow release

Owner authorized production migration on 2026-12-16, explicitly without another
full backup restore. The existing full backup is retained. This release adds
only unused storage modules and an explicit operator CLI; existing parser,
reader, model code hashes and service behavior are unchanged.

`tools/model100_storage_migrate.py status|prepare|copy --defaults-file <existing-file>`
uses an existing configured MySQL connection without new accounts. `prepare`
and `copy` require `--execute`. Source is the authoritative B1 brain schema.
The shadow is brain_storage_model100_shadow_20261216. Source records, schemas,
versions, hashes, numeric precision, indexes and FKs are preserved. No SQL binlog
setting is changed; all production writes remain logged. No purge is performed.

Each transaction copies and reconstructs at most 16 rows, verifies every column
and commits only after parity. Default pilot is four batches. Resume starts
after the shadow's greatest committed primary key; it does not certify coverage
of late historical inserts. A distinct migration advisory lock prevents two
copies, without taking the parser lease or stopping source writers. New shared
tables must be absent at prepare time; partial DDL failures require inspection.

This command deliberately cannot rename, switch, drop, GC or alter source tables.
Before a later activation: deploy all compatible consumers, register the new
immutable writer generation under the existing native writer lease, resolve
all missing keys, validate immutable hashes and model results, then atomically
rename. Original table remains the rollback copy until post-switch parity and
performance pass. Drop only the exact old table after the approved checks.

The standalone MySQL test uses 144 accepted real historical contexts on the
network-disabled, binlog-disabled isolated lab. It exercises forward copy,
reverse copy and all original column parity with the unmodified original
reader/writer files. This is not a production saving or complete-model test.

After two development increments: measure DB growth and technical debt, agree
optimization/refactoring, implement and validate ingestion, training, numerical
results and application behavior. Record actual allocated bytes separately
from MySQL estimates and retained rollback copies. No automatic cleanup.
