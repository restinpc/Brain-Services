# Model100 production integration candidate

Production deployment is approved by the owner on 2026-12-16. This branch is a candidate, not an installed optimization. The previous all-component lab package is preserved separately; its savings are not production savings.

## Implemented

- Exact immutable rich-context objects and templates, with original numeric payloads, provenance, schemas and all context/group hashes.
- Native Model101 brain_reader hydration in the same read-only transaction and metadata lock. The old inline table remains readable. A validated storage_format marker selects the factored layout after an atomic rename; no configuration-file race or joined view.
- Connection-owned 8 MiB immutable blob cache. No full-context caching, model math change or data precision change.
- Native Model100 writer and async reader auto-detection; a single checked-out connection, including pool_size=1.
- A new immutable writer generation, linked to the previous generation with the exact existing schema. Never update an old generation's builder hash.
- Bounded migration and reverse-migration primitives (16 rows), exact column verification, original indexes/FKs, and key-only gap discovery. No automatic deletion or table activation.

## Validation and release conditions

Run tests/test_storage_model100_generation.py and tests/test_storage_model100_reader.py locally. The explicit MySQL runner tests/storage_model100_cutover_mysql_lab.py only accepts a fresh storage_prod_lab_* schema on the existing isolated, network-disabled, binlog-disabled lab instance. It uses the previously accepted 144 real records; it never loads production credentials.

The initial 8.3x result was an invalid asymmetric harness timing: only the factored branch included two expensive typed JSON comparisons. It is not evidence of an 8.3x application regression. The standalone benchmark measures actual reader wall/CPU time separately from validation. With the 8 MiB immutable blob cache, the latest direct run measured 144 contexts 6.713 -> 7.315 s (empty application cache), and warm 24-context median 1.195 -> 1.191 s. CPU rose approximately 16%/7%; do not claim a CPU improvement or complete-model throughput proof. Existing warm MySQL buffers are not a cold-disk measurement.

Before source rollout, coordinate the existing native parser writer lease and model lifecycle ownership. Prepare a new generation and validate the complete compatible lineage. Register it before switching writers; allow existing readers to refresh their generation cache before its first new row. Preserve all prior generations.

Owner's latest instruction on 2026-12-16 explicitly stops full backup restore verification. The existing full backup remains the emergency fallback. No new full restore or root-space prerequisite is part of this migration. All migration writes retain session and server binary logging; no log purges or retention reductions are performed.

Before table activation, identify every loaded consumer (including offline tools with direct rich_context SQL), backfill in bounded transactions, catch up rows inserted behind the scan cursor, and verify keys and original hashes under the existing writer lease. The old table remains the local rollback copy through post-switch data, model-result and performance checks. After those checks pass, the explicitly authorized finalize action removes only the exact old table. No space is considered freed while its physical file remains.

Rollback restores new factored rows into the retained inline table before atomic renaming. Keep the compatible reader/writer code and new immutable generation during a format rollback. Blindly reverting source to the previous writer generation can create overlapping historical identities and is not a safe rollback.

The earlier restore attempt and its failure receipt are historical evidence; do not resume that work. The separate readback checksum was stopped on the owner's instruction. Neither model caches nor other agents' files are changed.

## Development cycle

After two development increments: compare database growth and technical debt against the last measured baseline; propose storage optimization and code refactoring; apply approved changes; validate data acquisition, synchronization, training, computations and application behavior. Record actual physical bytes, rows and performance before/after. Dangerous cleanup and rebuilds require explicit approval; this document installs no scheduler or monitoring account.
