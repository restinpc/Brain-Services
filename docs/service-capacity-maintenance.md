# Python capacity / PHP admission

Capacity is a local admission ABI, not a model result. PHP needs the capacity
before opening `/values`, so the SQL-backed root endpoint cannot replace it.
It consumes service_id, pid, port, http_inflight_limit and values_request_timeout.
Schema 2 additionally requires readiness=ready, Linux boot_id, pid_start_ticks
and a SHA256 generation binding boot/model/PID/birth/port. The original unversioned
ABI remains accepted only before that model's first maintenance marker. A partial
new schema or a downgrade after conversion is rejected. Generation is process identity, not a weight
or checkpoint generation; no learned state is changed.

A failed initial preload aborts startup without publishing ready capacity.
Python schedules publication after preload and after its own TCP listener is
present. It writes an exclusive temporary file, sets permissions, fsyncs, reads
back the complete JSON, and only then replaces the public path. No partially
written inode is published. A missing file defers only that model; malformed or
stale identity outside an announced maintenance operation remains an explicit
failure. A service does not become data-ready merely because it has capacity.

## Authorized per-model restart (not an automatic deployment command)

Reuse `shared.service_maintenance.ModelMaintenance` and the existing model inode
in `/var/lib/brain-model-lifecycle`. The helper sends no signals and starts no
processes. It is to be held around the existing authorized lifecycle procedure.

1. Assign an operation_id before doing anything. Attempt the model EX lease.
   If busy, leave Python running and retry later; continue other models. Acquiring
   EX is the drain barrier for existing PHP training and HTTP SH leases. There is
   no unsafe gap between proving they drained and closing admission.
   For a long-lived PHP training owner, first drain the **existing** PHP HTTP
   admission slots: supply its verified effective `http_inflight_limit`, the
   existing slot directory, and an explicit finite `drain_timeout` to the helper.
   This is the PHP policy, including any operator override, not the Python compute
   concurrency. Slots are acquired in ascending order, so controllers serialize
   on slot zero. New PHP calls then use their normal busy/confirmed-rollback path
   and release their outer training SH lease; existing HTTP calls finish before
   their own slots can be acquired. Only then may the helper acquire model EX.
   No Python process is stopped during this bounded wait. A timeout releases
   only this controller's handles, leaves Python running, and writes no closed
   model marker. Other models and Model5 are outside the selected slot namespace.
2. The helper durably records `closed` on that same locked inode. While EX is
   held, new PHP requests defer. If the controller crashes, the closed record
   keeps them deferred after the OS releases its lock. Model5 is not included
   unless it is explicitly selected; never scan all lock files into this scope.
3. Gracefully stop only the exact old Python PID/birth. Wait for its actual exit
   and its runtime's singleflight/worker/read-write lease drain. An HTTP timeout
   does not establish that the useful shared worker has finished. Do not force
   termination, replay an unknown COMMIT, or spawn a duplicate.
4. Start with the original interpreter/cwd/environment and exact tested Git
   version. Reconcile any ambiguous launch against the exact PID/birth receipt;
   never retry a launch simply because its response was lost.
5. Python publishes its own schema-2 capacity after binding. Check actual API
   data readiness, loaded source SHA, process identity, listener owner and model
   response contract. Pass that read-only proof to `verified_open` with the
   expected PID/birth/port. The helper checks file/schema/generation again after
   the readiness callback, and records the verified open generation.
6. PHP compares the live capacity generation with the verified open marker; an
   unexpected replacement cannot inherit its predecessor's readiness proof.
   Release only this helper's EX handle. PHP can now retain SH for the whole HTTP
   request. A failure leaves closed state, not stale capacity or fail-open.

A closed operation may be resumed with the exact same operation_id after its
controller has exited. A different operation or corrupt lock record requires
explicit reconciliation. Never clear or unlink its inode to force recovery.

Missing metadata and closed maintenance use the existing typed admission defer
and confirmed-rollback path. CLI training records a 30-second retry_after on its
owned signal inode, with no permanent deactivation, fake input or publication.
No PHP restart is needed on subsequent Python restarts.

## First installation and tests

Verify the actual PHP caller identity against the existing lifecycle directory
and each selected model inode before installing the consumer. CLI root success
does not establish PHP-FPM access. The HTTP shared lease needs directory traversal
and read access to that same inode; it must not receive write access or a different
lock namespace. Some production inodes were created with root-only permissions.
Do not silently chmod, chown, replace or unlink them. An explicitly approved
read-only ACL can grant the web UID traversal and model-inode read access while
preserving all existing effective permissions, inode identities and live locks.
Capture exact ACL/mode/dev/inode preimages and verify rollback first. If access
is not proved, leave the candidate local and keep the existing production code.

The first installation changes PHP code, so it requires its normal one-time
code-load verification. Install the backwards-compatible consumer first while
the unchanged Python processes continue to serve their original unversioned
capacity. This retains the previous ABI validation, removes the environment-only
fallback, and adds controlled missing-file waiting and lifecycle fencing.
The original producer has no birth/generation proof; do not claim that protection
for a model until its conversion has finished.

Convert one explicitly selected model at a time under its existing EX barrier.
Drain old PHP training/HTTP callers before stopping Python. Python publishes its
own schema-2 capacity, the controller verifies readiness, and the same inode's
open generation permanently disables the old ABI for this model. A failed start
stays closed, while the other 49 services continue on their existing ABI or their
already verified schema 2. Busy models and all protected Model5 work are left
running and retried later without acquiring unrelated barriers. Do not stop or
reload PHP on later Python-only restarts.

## Code rollback

Before any Python conversion, the consumer-only installation is reversible by
Git revert: no maintenance markers or process state have changed. After a
conversion, keep the upgraded consumer and acquire the same targeted EX barrier
before reverting the producer code. Drain useful work, stop the exact candidate
incarnation, and start the previous Git version with its original runtime.
Verify its expected loaded version and API/data readiness. Only this explicit
rollback may call `verified_open(..., legacy_rollback=True)`. It validates the
original unversioned ABI, actual listener owner, PID/birth and readiness, then
binds that process incarnation to the existing inode's open generation. PHP
rechecks the live birth/boot/PID/port against that proof. A later replacement or
an unsolicited old-format file is rejected. This is not automatic fallback.

A failed rollback remains closed. Preserve the upgraded consumer until all
converted models are reconciled and there are no incomplete operations; blindly
reverting to a consumer that ignores maintenance markers is unsafe.

On isolated Linux, set BRAIN_SERVER_TEST_ROOT to the exact candidate Server
checkout and PYTHONPATH to this checkout's shared and tests directories. Run
`python -m unittest tests/test_capacity_lifecycle.py` (or discover that filename).
The 4 x 50 matrix uses lightweight real PID/HTTP fixtures and actual publisher,
PHP admission and lifecycle functions. It is a capacity-contract test, not a
claim that 200 complete Brain models with production data have been restarted.

## Shared metadata and systemd PrivateTmp
Production capacity JSON lives in the existing /var/lib/brain-model-lifecycle directory, not /tmp. PHP-FPM may have PrivateTmp and cannot observe Python global /tmp. MODE=dev retains its temporary path. The unchanged unversioned producer path is consulted only before first conversion or after an explicit verified legacy rollback; schema-2 conversion permanently fences that fallback. No PHP restart or PrivateTmp/config relaxation is required. The private mount namespace regression runs actual UID48 PHP and demonstrates the old consumer failing while the new shared path succeeds.

Production publication first creates or verifies hard-link aliases of the existing /tmp/brain_py_admission_MODEL_SLOT.lock inodes in the lifecycle directory. It never replaces an old inode, changes old modes, releases leases or repairs drift. New exclusively created slots receive0644; existing unreadable slots require a separately approved read-only ACL. PHP uses the shared alias only for admission_contract=shared-inode-v1. The controller verifies the mapping before and after readiness. Overrides larger than the published shared limit fail closed with an explicit policy mismatch.

For an explicit code rollback to a verified older producer, namespace_rollback=True atomically bridges its verified capacity into the shared namespace and reuses the same slot inodes. legacy_rollback=True is additionally required only for the original unversioned producer ABI. Git/runtime/API/PID/birth/listener checks still precede opening admission; a conflicting canonical file is never overwritten. The caller must pass the expected version/data proof, not just HTTP200. Keep the compatible consumer while rolling back a producer, and verify FPM readback before reverting consumer code.

Long-lived old CLI readers, including the protected readonly NER PHP daemons, still read the global /tmp metadata name. A normal production publication therefore keeps that name as a hard-link alias of the same complete canonical JSON inode, after validating the old target and refusing a foreign live owner. Both names are removed on exit only when owned by that PID. This is a compatibility name, not a second independently computed capacity record. Protected PHP processes are not restarted.
