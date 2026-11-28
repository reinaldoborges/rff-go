# Lower-level reconciliation

These paths are alternatives to, or supplements for, the
[embedded lifecycle](lifecycle.md). Also see
[Continuation](continuation.md) and [worker paths](worker-paths.md).

When using the lower-level API, `Coordinator.Reconcile` scans persisted active
executions; the host must call it regularly, including without wakeups, and
often enough to renew its leases.
`RunReconciliation` can schedule these scans using a bounded `WakeupQueue` and
a polling ticker. Notify the queue after durable work changes; notifications
are coalesced hints and can be lost. The loop performs an initial scan, owns
and stops the ticker, and returns on a scan error or cancellation. The host
must observe errors and restart it with a new ticker when appropriate.
`Coordinator.Status` reports the last scan separately from worker capacity.
For capacity reporting, configure a `WorkerMonitor` with an explicit stale
threshold and have the host periodically report each worker's `Status()`.
Unready, draining, and stale workers contribute no available slots; no slots
is degraded execution capacity, not failed persistence or acceptance.
`CommitCoordinator` separately scans commit-pending work against a host-owned
commit boundary. The host must enforce transition fences and atomically persist
its final receipt with domain state or definitive rejection; errors leave the
outcome unknown for later reconciliation. Use the same coordinator owner when
driving both scans in one process.
`NotificationCoordinator` similarly reconciles a host-owned, fenced, idempotent
outbox handoff. Unknown handoff outcomes are retried; definitive failures require
an authorized retry or waiver. The host must schedule this scan and provide the
outbox. Use the same coordinator owner for all scans.
