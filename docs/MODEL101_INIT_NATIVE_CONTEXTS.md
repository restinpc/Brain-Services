# Microservice 101: native H1 context lifecycle

101 uses AUTO_COMPATIBLE storage generations. The pinned 489-field schema, modes,
feature order, groups, as-of clocks and aggregation rules must match exactly;
only the transport byte ceiling may differ. The reader traverses registered
history_source_version ancestry, verifies each concrete schema and every returned
fixed/rich/context SHA, and preserves the actual dataset_version and schema_hash.
Incompatible new generations are never admitted. The frozen historical analogue
index retains its own original dataset identity; its records and algorithm are unchanged.

The V2 writer enumerates native brain_rates_eur_usd timestamps. A context at T
contains only sources admissible by T, including closed price bars; it does not
use the open native candle as a feature. Yahoo remains a supplementary source.
A missing Yahoo bar does not remove a context: normal missing masks, staleness,
source availability clocks and provenance remain authoritative. V1 is unchanged.
New immutable generation model100-h1-v2full-20261201 follows the prior generation.
Existing rows are never updated or retagged. Root registry cutover reuses the
existing writer fence/named lock and preserves a checked registry preimage.

The same registered parser 168 performs live updates and bounded native-history
recovery. SQL anti-joins over the complete registered ancestry prevent duplicates.
Recovery is bounded by 256 missing rows and seven calendar days per capture.
Its warm-up boundary is December 1, 2024, covering existing January 2025 Native ML
requirements; no source observations are manufactured. Subsequent hourly runs
continue from actual missing keys. No additional scheduler or writer is created.

Init is restricted to the service's EURUSD H1 scope, with all 120 Param/Type/Var
combinations. Dataset completeness and every required 50-extremum window are
checked before cache construction. The existing NamespaceSnapshot adapter tracks a schema/code/immutable-store
contract; source row counts and new hours are separate freshness metrics.
Appending immutable contexts does not invalidate already correct historical cache. CPU work yields to
health/status requests. Optional weight dictionaries are required only when configured.
READY does not activate a model, create trading signals or change training flags.
