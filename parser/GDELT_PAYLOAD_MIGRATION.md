# GDELT payload storage

`GDELT.record` hashes the complete input before projecting the payload. It keeps
the type-specific fields consumed by Model100, including their original
types, missing keys and numeric strings. Of the nine possible fields, GKG tone
is omitted when typed tone already has precedence; raw theme fallbacks are
omitted only when every exact uppercased theme name is already in the typed
theme union. This is independent of configured theme families. Fully parsed
GKG records therefore need no duplicate RAW feature fields. Missing/partial
typed inputs retain their required fallbacks. Event and mention numeric inputs
are unchanged. All typed GKG columns and observation
identities retain their existing contract. Following canonical ingestion policy,
incomplete auxiliary feature/encoding interpretation retains the full original
source with explicit diagnostics; these records are never compacted by this
rule. Replays do not rewrite existing payloads.

Existing Model100 readers already implement these typed-field precedence/union
rules. No training, Init, cached context, learned state, or reader code change
is required. The source identity still hashes the entire original input before
any omission. This writer change affects future records only; it does not
compact or rebuild historical production rows. The migration below remains the
conservative nine-field projection and does not apply the GKG omission rule.

`gdelt_payload_compaction` is the separately invoked existing-row migration.
It has no credentials, CLI, automatic startup or production configuration load.
The operator must provide the established preflight as the required `guard`
callback. It must attest the exact canonical writer/schema, verified production
restore receipt and maintenance window, replication health, active Init/training
constraints and space budget, and hold `/run/lock/brain-backup.lock` EX throughout
DDL and each batch. Checking the lock once and releasing it is insufficient.
Use the existing PyMySQL connection with autocommit enabled; this migration owns
its transaction and must not run inside another transaction.

1. Select the canonical writer and a fixed source high-watermark. Do not execute
   the same replicated migration independently on children.
2. After preflight, call `prepare(conn, archive, guard=guard)` once with a new
   archive name. Existing archives are retained and must be reconciled, never
   silently recreated. Archive DDL commits separately from row transactions.
3. Call `batch(conn, source, archive, after_id=cursor, through_id=high_watermark,
   limit=128, guard=guard)`. Persist its returned cursor only after success.
   On uncertain outcome, replay the previous cursor; do not skip the range.
4. Archive insertion and payload update commit atomically. Native JSON is copied
   inside MySQL, avoiding float conversion through application serializers.
   SHA-256 checks protect the archive and compare-and-swap protects changed rows.
   The existing parser/Model100 snapshot lock serializes each bounded batch.
   Legacy parse errors and encoding errors retain their full original payload.
5. To roll back, scan the archive from cursor zero with the same API and
   `rollback=True`. Conflicts abort the transaction. Repeating rollback is safe.
   A rolled-back range cannot be compacted again using the same archive.

The archive itself consumes space. No archive is dropped or truncated by this
module. A separately verified external archive and explicit deletion safety
confirmation are required before reclaiming its space. Row updates do not imply
filesystem space reclamation: evaluate and test the separately gated rebuild.
Restoring source code alone does not recreate omitted RAW fields; existing model
readers already accept the projected payload, and migration rollback restores
the preimages of rewritten historical rows.

Validation: `python -m unittest discover -s tests -p 'test_gdelt*.py'`.
The opt-in MySQL regression requires the private TD-08 socket and the verified
`td08_gdelt.full_dynamic` fixture. Set `BRAIN_TD08_LAB_TEST=1` only there. It
creates a fresh uniquely named lab schema, checks exact values, interruption,
replay, lock exclusion, rollback conflicts and archive corruption, and retains
the lab evidence. It never loads production credentials.
