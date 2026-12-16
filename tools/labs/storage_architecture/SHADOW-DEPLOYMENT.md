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


## Approved completion procedure

`tools/model100_storage_rollout.py` is an explicit operator invocation for this
single Model100 migration, not a scheduler. It resumes bounded copying, waits
for the original parser lease, verifies every PK and immutable proof, benchmarks
the actual reader, checks all 960 Encoder cases on eight current contexts, and
compares nonempty actual /values payload hashes across B1-B4. A measured physical
saving and <=25% warm wall/CPU regression are required before atomic switching.
After switching it repeats data, reader, model and HTTP checks, validates an
idempotent native-writer replay, then removes only the named retained old table.
A post-switch failure restores any new rows and atomically returns to inline
storage. A finalized backup is never blindly renamed or reconstructed on error.

The original full backup remains intact. No additional restore checks, binlog
purges, logging changes, training stops or MySQL restarts are part of this tool.
All writes stay binary-logged. Copy CPU runs at idle priority; the faster parity
comparator preserves JSON object values, list order, scalar types, float bits,
Decimal representation, datetimes and every non-JSON column. It does not change
any model input or model computation. Copying is separately capped to six hours.
The exact tested source HEAD must remain unchanged, otherwise the operation stops.
