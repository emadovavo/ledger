# Ledger v3.0.0-rc.7 changelog

## Backup and restore compatibility

- RC.7 backup writes checkpoint manifests with `formatVersion: 1`. Restore
  rejects earlier unversioned checkpoint manifests and manifests with legacy
  exports or policy sidecars.
- RC.7 removes the legacy incremental Raft backup order and cannot replay
  histories containing it. The [RC.7 backup cutover](upgrades.md#rc7-backup-cutover)
  starts on fresh data and Raft WAL volumes. RC.6 business data, audit history,
  and cluster state stay on the retained source volumes.
- Fresh RC.7 volumes use storage schema 4. Startup refuses schema 2 and 3
  volumes, including an RC.6 Pod restarted with an unchanged mutable image tag.
- The operator requires a fresh PVC-backed Cluster when no StatefulSet or
  matching Pod can establish the image of a hostPath workload.
- The operator rejects unverifiable image tags such as `latest` when an
  RC.1–RC.6 StatefulSet or orphaned PVC could otherwise be opened by an RC.7
  binary. For hostPath storage without workload objects, use fresh directories.
- Existing clients can still call `IncrementalBackup` and decode its response.
  It creates a complete checkpoint and can reuse immutable SSTs already present
  at the destination. Backup affinity and sealed credentials are available
  immediately on fresh RC.7 cluster state; no backup capability activates.
- `ledgerctl store backup` now acknowledges a committed Start and exits with
  the backup ID. Use `ledgerctl backup status <id>` to inspect the job or
  `ledgerctl store backup --sync` to wait for completion. Automation that
  previously treated command success as a completed backup must add `--sync`
  or poll status. The operator's BackupRun Jobs use `--sync`.
- The gRPC protocol revision stays at 40.

## Numscript

- `SaveNumscript` compiles source before proposing the save. Unsupported asset
  scaling and `scoped()` are refused in compiled branches even when the
  script enables them. An unsuccessful save leaves the version and `latest`
  unchanged. The same feature policy applies to inline scripts. See the
  [scope of the compiler check](../technical/architecture/subsystems/scripting/numscript-library.md#syntax-validation).
- For inline orders without a transaction-reference skip, admission can
  reject unsupported asset scaling, a static compiler capacity limit, or a
  missing or invalid required argument before proposing the batch. The error
  can take precedence over a refusal from an earlier order. This adds no audit
  entry and leaves the idempotency key available for a corrected request.
- An invalid external variable value can now return `NUMSCRIPT_COMPILE_ERROR`
  with `NumscriptCompileInvalidVariableValue`. For example, an account literal
  supplied for a `monetary` argument previously returned
  `NUMSCRIPT_EXECUTION_ERROR` with `NumscriptInvalidMonetaryLiteral`.
- At apply, the VM uses current covered values. A concurrent balance change
  can change the result on the same attempt, including an audited
  `INSUFFICIENT_FUNDS` retained under the key. A change that directs execution
  to an uncovered key still returns retryable `STALE_INPUTS_RESOLUTION`.
- Live Numscript execution now requires the `EXECUTION_READY` preparation
  journal outcome. The [cutover guide](upgrades.md#rc7-backup-cutover)
  explains why WAL from earlier development builds must stay with their source
  cluster.

- An unkeyed inline script that fails to parse, compile, or bind its
  arguments is rejected even when admission predicts a reference skip.
- Missing or invalid `meta()` values still return `NUMSCRIPT_EXECUTION_ERROR`.
  Clients now receive `NUMSCRIPT_METADATA_NOT_FOUND` or
  `NUMSCRIPT_BAD_META_VALUE` with `account` and `key`. The former `scope`
  or `source` fact is absent.
- VM execution reports an asset mismatch as `NUMSCRIPT_ASSET_MISMATCH` with
  `expected` and `got`, and a negative balance as `NUMSCRIPT_NEGATIVE_BALANCE`
  with `account` and `amount`. Both retain `NUMSCRIPT_EXECUTION_ERROR`.
- Asset colors, account interpolation, mid-script calls, `get_amount()` and
  `get_asset()` no longer require a feature pragma.
- `save` preserves an account's negative balance when setting aside funds.
  It cannot increase the room left within an overdraft limit. A script that
  spends beyond the remaining room receives `INSUFFICIENT_FUNDS`.
- A negative balance read into a `monetary` origin can now produce an
  audited FSM refusal and a retained keyed outcome where preparation
  previously returned retryable `PRELOAD_UNAVAILABLE`.
- Repeated postings to the same accounts use the same coverage keys. The
  preparation journal counts reads and no longer adds two entries per
  posting.
