# Host-local service configuration

Shared model defaults stay in tracked config.toml (or legacy config.json).
Optional config.local.json in the same service directory contains only node-specific deltas and is ignored by Git. Objects merge recursively; null removes a setting. False, zero and empty strings remain literal values. Invalid local JSON stops startup rather than silently changing settings.

Keep credentials in the existing ignored .env. Do not commit local deltas, datasets, checkpoints, caches or deployment evidence. Runtime-only limits and previously approved node settings are preserved during reconciliation without restarting active services.

Code changes are committed and pushed to the working branch before ordinary git pull / shell/pull.sh distribution. Do not edit shared production code without recording its commit.
