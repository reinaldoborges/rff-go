# SQLite acceptance store

For the separate MySQL adapter, see [MySQL acceptance store](mysql.md).
For integrity findings and authorized repair, see
[integrity maintenance](integrity-maintenance.md).

`adapters/sqlite` provides a host-injected file-backed acceptance store.
`sqlite.Open` takes a file path and canonical, round-tripping codecs for entity
and state identifiers; `sqlite.StringCodec` supports string identifiers.
Close the store when finished. It uses SQLite immediate transactions, a
five-second busy timeout, foreign keys, and `synchronous=FULL`. Durability
depends on the filesystem and hardware honoring SQLite's sync and locking
requirements. In-memory databases are not supported by this adapter.

The adapter owns its `rff_` tables and rejects unsupported schemas without
rewriting or migrating them. Old disposable stores must be explicitly
discarded and recreated by an operator.
Unreadable operation records are isolated to the affected identity or scan.
Older adapter versions cannot open the new schema.
`Store.AcceptAtomic` lets a same-file host authorize and write its own audit in
the acceptance transaction; its callback must leave replays read-only.
It persists hook dispatch, worker claims, started attempts, and safe outcomes.
The coordinator can reconcile expired attempts, retry hooks, enter intervention,
record a commit-pending work-success marker, and finish authorized abort
recovery. `AuthorizedHookControls`, `AuthorizedControls`, and
`AuthorizedMigration` call host authorization for every request, including
replay; hosts own actor attribution and audit. New hook controls validate
pinned behavior under the transition fence, while notification controls check
stored identifier compatibility.
`InputIngress` persists typed commands, events, and human decisions before
calling the host, deduplicates their semantic payloads, and replays durable
outcomes. The host must authorize every submission and persist enough approved
context to reconcile it after restart. Its handler must atomically record and
deduplicate outcomes with domain effects by input ID; transient errors leave
inputs pending for host-scheduled reconciliation.
For same-file hosts, `Store.AcceptInputAtomic` atomically records the input
outcome with execution acceptance or a classified definitive rejection.
The host provides domain commits; automatic rejection recovery is supported.
`sqlite.NewNotificationOutbox` provides fenced local handoff and durable delivery
claims, including recovery after claim expiry. Incompatible delivery records
are inspectable through `ReadNotificationCompatibility` and do not prevent
other deliveries. For domain data stored in the
same SQLite file, `Store.CommitAtomic` lets the host check and update its domain
tables in the adapter transaction, atomically recording the receipt and enabled
notification intent. Its callback must use only the provided transaction and
must not control or retain it. Rejection discards callback writes. Separate
stores use the host commit and handoff reconciliation interfaces instead.
`ExecutionMigrator` supports host-authorized pre-commit conversion with pinned
destination validation, original-request replay, and worker fencing. Converters
receive the old encoded state; domain verification and audit remain host-owned.
Migration preserves policy and deadlines, and fenced started attempts are
recorded as unknown. Compatibility discovery is not exhaustive: in-flight and
completed work depends on a worker or coordinator encountering missing behavior.

```sh
go test ./adapters/sqlite
go test ./adapters/sqlite -run TestAcceptanceStoreContract
go test ./adapters/sqlite -run 'TestCoordinator|TestAbortRecovery|TestRecoveryDeadline|TestAuthorizedRetry|TestSQLiteWorker'
go test ./adapters/sqlite -run 'TestNotificationHandoff|TestNotificationRepair'
go test ./adapters/sqlite -run TestNotificationDelivery
go test ./adapters/sqlite -run TestAtomicCommit
go test ./adapters/sqlite -run TestIncompatibleExecution
go test ./adapters/sqlite -run TestMigration
go test ./runtime ./adapters/sqlite -run 'TestTrackedOperation|TestRuntimeOperation|TestRuntimeConcurrentOperations|TestOperationProcessRestart|TestOperationRecordIsolation' -count=1
go test ./adapters/sqlite -run TestTimer
go test ./adapters/sqlite -run 'TestTypedInput|TestTypedCommand'
go test ./runtime -run TestNotificationWorker
go test ./runtime
go test ./internal/taskmanager
```
