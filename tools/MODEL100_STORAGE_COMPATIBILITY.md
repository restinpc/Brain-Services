# Existing Model100 envelope compatibility

The production backfill stopped before switching at 46,928 verified rows.
Some historical rows already contain a `gzip-base64-v1` envelope rather than
the ordinary rich-context object. Their numeric row hashes, embedded raw SHA256,
decoded rich SHA256 and checked group hashes remain valid. They are not new
compression candidates and their prior savings must not be counted again.

The factored layout retains a nullable `rich_context` JSON column. Ordinary
contexts are factored into immutable objects and leave this column SQL NULL.
Existing envelopes are copied unchanged after bounded gzip/base64 verification
against both original hashes. The reader returns the original representation;
no values, parameter/version keys, embedded bytes or original proof columns
are replaced. Unknown/malformed envelopes fail closed.

An unswitched old shadow can receive this nullable column with an explicit
`upgrade-shadow` action using ALGORITHM=INSTANT only. The operator requires the
native filesystem writer lease and existing SQL/migration locks. It cannot
upgrade the working table, silently rebuild a table or switch/finalize it.

Executing builder code changes require a new immutable writer generation:
`model100-h1-v2full-native-20261216-storage-v2`, whose parent is storage-v1.
Never re-pin the previous generation's registered builder hash.

## Accepted bounded real-data test

Sixteen real consecutive historical rows, nine ordinary and seven existing
envelopes, were copied entirely inside Brain-1 to the guarded isolated MySQL
instance. All original SQL values and proof columns matched after reconstruction.
Instant upgrade and replay of the old shadow layout passed.

The actual native reader and six numeric/full/partial API cases preserved their
results. Encoder comparisons gave 918 bitwise-identical successes and 162
identical pre-existing errors across the nine readable contexts.

The seven envelope contexts already cause native reader errors in the inline
baseline. These seven errors remain identical after migration; they are not
successful functional checks. Repairing the old readers' envelope interpretation
would change baseline behavior and is outside this representation-preserving
change. Required historical information is retained for that separate repair.

The first harness comparison was order-sensitive for JSON object members; the
accepted test uses the existing canonical comparison helper, preserving list
order, scalar types and every float bit.

No production switch, source-data update, old-table deletion, binlog purge,
configuration change or full-backup restoration was performed by this test.
