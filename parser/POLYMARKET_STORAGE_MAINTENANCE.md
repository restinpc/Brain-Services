# Polymarket native page storage

New price tables use MySQL transparent LZ4 page compression. Column types,
indexes, numeric precision, writer SQL and reader interfaces are unchanged.
Existing tables require explicit maintenance; CREATE IF NOT EXISTS does not
convert them. The generic `innodb_page_maintenance.py` supplies canonical
metadata changes and sequential LOCAL physical rebuilds.

## Accepted full-copy experiment

On an isolated MySQL 8.4.8, all 99,751,156 source rows and all 11 native columns
matched through LZ4 and rollback. The original SQL archive was fully restored.
Every method produced identical historical Model52 SQL results for 288 days,
with fixed market metadata. This tests that reader's inputs, not full training
or every downstream cache/Details publication.

| Private full-copy method | Allocated bytes | Full Model52 SQL median, seconds |
|---|---:|---:|
| Restored original | 24,436,019,200 | 1046.412 |
| LZ4 after native LOCAL rebuild | 10,062,155,776 | 1069.967 |
| Rollback NONE after native LOCAL rebuild | 26,323,456,000 | 1075.108 |

These are laboratory allocations, not production savings. LZ4 saved 58.82%
relative to the restored copy. The source B1 file allocated 28,873,613,312 bytes;
its expected gain must be replaced with actual measured production results.
Ordinary rebuilding left only about 8.8% gain relative to that source file.

Sequential forced-flush write samples showed a regression. Interleaved controls
did not reproduce the INSERT penalty. Actual parser INSERT/UPSERT SQL was then
tested on future-only temporary rows in the same full copy, preserving originals:

| Interleaved workload, median seconds | NONE | LZ4 |
|---|---:|---:|
| Five 24-row batches, one commit | 0.011052 | 0.011089 |
| 500-row batch with one existing key | 0.035545 | 0.030388 |
| 500 new rows, commit | 0.037673 | 0.033796 |
| 500 existing rows, changed values, commit | 0.065979 | 0.092314 |

Each used two warmup and fifteen measured interleaved rounds. The existing
parser requests history after `get_last_timestamp(...) + 1`; the first two
scenarios represent incremental writes and commit cadence. Mass rewriting of
existing rows was slower and is not approved by these incremental results.
Do not represent every UPDATE scenario as performance-neutral. A 32,768-row LZ4
physical export/copy/import also preserved every column and passed CHECK QUICK;
this supplements earlier zlib XtraBackup tests and is not a full LZ4 XtraBackup
restore claim. Sparse restore space must use the apparent file size.

## Production and recovery

Follow `INNODB_PAGE_MAINTENANCE.md`: verified retained preimage, completed backup,
existing backup EX gate, sufficient datadir/sort/binlog/rollback space, safe
workload and healthy canonical replication are mandatory. The measured private
rebuild sort-file peak was 18,505,408,512 bytes. Place sort files in a private
mysql-owned directory using SESSION innodb_tmpdir when the default partition
cannot accommodate the budget; do not change GLOBAL defaults.

The price writer can update existing IDs. Before using a fixed source fingerprint,
verify no later writes and acquire the existing registered writer's output lease
for the maintenance window. Never stop an active writer to take its lease,
remove lock files or alter its schedule. Keep the owned lease bounded, verify
its process/inode/kernel lock, and release only the owned lease after reconciling
outcomes. Recheck B1 ownership before each child maintenance launch.

Change compression metadata once on B1, observe replication, and rebuild one
production table at a time with LOCAL OPTIMIZE. Retain the full original archive.
Record allocated blocks, filesystem free space, row fingerprints, query outputs,
load and replication separately. On a lost response inspect the stable job and
inode; resume verification if committed, without repeating DDL. Rollback sets
NONE once on B1 and locally rebuilds only the nodes that need physical rollback,
using the verified post-LZ4 inode as their new preimage. Never merge learned
states or change data precision as part of this physical maintenance.
