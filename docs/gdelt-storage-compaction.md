# GDELT storage compaction

`GDELT.storage_inputs()` is the storage boundary shared by SQL and JSONL. It
keeps the source inputs still consumed after parsing:

| Record type | Retained payload fields |
| --- | --- |
| event | EventRootCode, GoldsteinScale, QuadClass, AvgTone |
| mention | Confidence, MentionDocTone |
| article_metadata | V2Tone, Themes, V2Themes |

The parser computes `record_key` from the complete input before this boundary.
Compaction does not merge observations, change their identity, round numbers or
modify the other typed columns. Existing parser diagnostics remain available;
invalid input shape or encoding raises an exception with a bounded identifier
and source digest rather than storing a permanent full raw copy.

Existing tables can retain the physical `raw_payload` column name. Newly created
tables use `feature_inputs` and InnoDB page compression LZ4. Both physical names
are supported by the writer and Model100 reader. Model101 reads the unchanged
typed columns. Creating a parser does not automatically rebuild an existing
table or change its compression policy.

## Explicit migration

There is no automatic production migration. Keep the existing backup locks,
restore proof, capacity guards and resource policy. Verify each node separately.

1. Prove complete required-data and configured-model equivalence on an isolated
   copy. Measure allocated filesystem blocks, complete-table operations and
   restoration; an individual JSON compression ratio is not a table saving.
2. Before reconciling a historical snapshot, install the owned ID-set capture
   with `gdelt_tablespace_delta.prepare_journal()`. Capture is an unordered set;
   always replay the entire set after the final writer fence. `loaded_at` is
   preserved on GDELT replays and cannot identify historical revisions.
3. Use bounded native row hashes to find changes predating capture. Do not pin
   a long production-wide MVCC read view. Preserve additions, revisions,
   deletions and both identities of a primary-key move.
4. Restore the retained full archive and current delta, including typed GCAM and
   negative-zero handling from Brain's canonical logical restore code. Preserve
   the original restore recipe and its precision-correction evidence. Prove
   actual current recovery before removing any original table.
5. A verified compressed export may be imported into an unpublished shadow via
   Transportable Tablespaces. Preserve sparse allocation and indexes; account
   for transfer, import growth, current delta and rollback capacity. An exact
   incoming file SHA-256 binds an import to its source semantic proof. Native
   `CHECKSUM TABLE` is an additional decoding check, not a standalone proof.
6. Under the existing writer fence, drain the source binlog news barrier on
   receivers. Replication may stay running if no writer can change this table
   after that barrier. Reconcile each receiver from its own original table.
   Never assume children have identical histories without proving equivalence.
7. `sync_ids()` copies at most 512 keys natively and transactionally. For a set
   spanning batches, remove all affected shadow keys before reinsertion when
   cross-batch unique-key or primary-key moves are possible. Only an unpublished
   shadow may be left partially reconciled; the original remains available.
8. Verify current required data, count, indexes, AUTO_INCREMENT and recovery.
   Publish with one atomic rename, retaining the original. Rebind only the
   exact owned capture triggers. Local physical imports/swaps must not replay
   independently as replicated DDL on every node.
9. Verify parsers, dependent models and canonical replication. Remove only
   task-owned obsolete copies after those checks; retain required archives.
   Report live-table size reduction separately from actual filesystem space
   released by cleanup and unrelated laboratory cleanup.

## Resume and rollback

Record durable phases, exact table/space identities, Git SHA, owned fence and
job receipts before each mutation. On a lost response, inspect those identities
before continuing. Do not blindly repeat an import, rename or destructive DDL.
Committed ID batches can be replayed; a captured set must never be cleared as a
commit cursor. Capture must remain continuous through all receiver switches.

While the original is retained, a rollback must first reconcile **current**
changed/deleted keys and the new tail from the live table into the original,
using `sync_ids(..., compact=False)` under the same writer fence. Preserve new
writes and AUTO_INCREMENT before reversing the atomic rename. Never roll back
by blindly renaming an obsolete original over current data. Once originals are
removed, use the retained verified full archive plus current delta/deletion
manifest and the documented typed restore recipe.

Model weights, contexts, feature-store generations and training state are not
part of this storage rewrite and must not be deduplicated or recreated.
