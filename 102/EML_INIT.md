# Exact EML historical Init

Operational settings: `eml_init.toml`. They do not change the existing model/config
fingerprint or checkpoint keys. The core solver, model algorithm, complete history,
factors and reverse traversal stay unchanged.

Only the canonical B1 cache writer runs prewarm. Children read B1 SQL cache and
verify their assigned rows; no child fit is started by Init. Other services retain
the existing filler unless they explicitly enable this EML capability.

Forward fits preserve native sparse solver state across increasing causal anchors.
Reverse fits remain independent full fits; only immutable prepared features/indexes
are reused. All checkpoints use existing checksums, atomic writes/readback, storage
permissions and free-space reserve. Already valid checkpoints are reused. The usual
B1 filler then publishes using unchanged values/cache APIs and SQL verification.

Up to 32 threads are admitted using CPU affinity/cgroup capacity and available RAM.
The configured budget is an estimate, not a hard RSS limit: per-fit solver ceiling
remains 8192 MiB; pool allowance is 327680 MiB with host reserve 32768 MiB and per-fit
estimate 10240 MiB. Headroom is checked again before each new fit. A refused admission
stops explicitly and preserves completed checkpoints; it never prunes factors.

Init cache status includes `eml_prewarm` (state, tasks, checkpoints completed, admitted
workers). Child cache waits extend only on actual publication/checkpoint progress,
not heartbeat. Native fits drain before cancellation; never force-kill or delete
learned-state/cache files. Source revision changes fail closed. Restart/resume uses
existing lifecycle and Init authorization, retaining existing cache/checkpoints.

This optimization targets historical Init. Ordinary online cold requests retain
the existing independent fit behavior; no incremental online training is claimed.

Acceptance: tests/eml_prefix_equivalence.py, tests/eml_prefix_init.py,
tests/test_eml_init_prewarm.py and existing Framework Init/publication tests.
Exact solver-generation regression rejects an unreviewed core engine update.

## Acceptance on B1 (2026-12-02)

Framework Init/publication/prewarm: 41 tests PASS. Exact synthetic solver states:
240/240; MQL durable checkpoint/readback/reuse: 54/54; actual 32-thread dispatch:
PASS (not a speed benchmark). Generated prefix kernel matches the reviewed sparse
engine 0c686c2 exactly except snapshot/yield extension.

Read-only production-data proof: 209481 calendar source rows; 110672 EURUSD H1
candles and 121569 possible factors. Two forward prefix states (110652 and 110672
candles, 31648 and 31658 active factors) match production checkpoints bit-for-bit,
including weights, counters, precision and outputs; final state also matches an
independent original full fit. Prefix price hashes and causal feature fingerprints
matched before fitting. Preparation 31.08 s; prefix continuation 134.06 s; original
full fit 204.82 s in this run (1.53x). Peak test RSS 1890.92 MiB. This is a limited
sample, not a 32-worker throughput claim. Reverse remains full fit by design.
Production checkpoints were read only; test compilation caches and files were
isolated under /tmp. No production SQL writes or model activation in the proof.
