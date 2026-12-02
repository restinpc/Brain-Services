# Optional sparse_numba storage

Both dense and sparse policies execute the same `_kernel_impl`: the search,
coordinate order, prefix objective, signs, K/L/M topology, neurogenesis, causal
row order and final independent precision calculation are unchanged.

Unwritten entries are float64 zero. There is no pruning or approximation. Sparse
row dictionaries hold every explicitly written entry, including zero updates.
M-coordinate evaluation visits nonzero Z entries in ascending historical order;
omitted entries contribute exactly zero reward difference. No parallel mutation
of typed dictionaries is used.

Successful weights are frozen in CSC arrays. Inference reconstructs the same
F-contiguous `W[:,pos]` block and uses the original NumPy matrix expression; it
evaluates all active output nodes, including nodes with no present input.

The original `numba` and `reference` backends retain dense allocation behavior.
`sparse_numba` is an explicit per-service configuration choice. Active-factor and
memory guards still fail without returning a partial result. The sparse memory
estimate reserves 256 bytes per dictionary entry and 1024 per allocated row pair,
plus sort buffers and the existing input/index estimate. This is a conservative
allocation estimate, not a substitute for measuring full-process RSS.

Compilation tests must set NUMBA_CACHE_DIR before importing Numba. The frozen rc2
oracle under tests/fixtures is test-only and must not share a production cache.

Acceptance includes unchanged dense behavior against the frozen oracle, all 12
mode/direction/parameter combinations, nonintegral float64 inputs, active growth,
guard failures, immutable outputs, and exact comparison on real historical data.

## Durable reuse

The optional shared StateCheckpoints stores immutable successful states as private,
atomic NPZ files (no pickle), with code/config/causal-data identity and full array
checksums. Source appends after the training cutoff do not invalidate an old
state. Historical source or candle changes produce a different key. Corrupt
checkpoints fail closed and remain available for investigation. Production and
test directories are separated; tests use BRAIN_EML_STATE_DIR. No pruning occurs.

Model102 keeps the original daily refit boundaries. A repeated request or a new
H1 candle within the same boundary reuses the completed state. A new daily
boundary still performs the original full causal fit; no incremental optimizer
or shortened history is introduced.

Real-history acceptance: exact solver state on 110459 rows (31583 factors,
51588 nonzero edges), plus every historical output key, order, float64 bit and
precision 0.5366397941143447 compared to the frozen original rc2 implementation.
First and last control full fits measured 212.77s / 269.63s with 1.62 / 1.90 GiB
peak RSS in isolated tests. These measurements do not guarantee Init duration.
