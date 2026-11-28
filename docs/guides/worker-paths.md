# Worker and compatibility paths

The host schedules these paths when not managed by the
[embedded lifecycle](lifecycle.md). For coordinator scans, see
[lower-level reconciliation](reconciliation.md).

`NotificationWorker` claims and delivers intents independently, renews claims
while delivering, and schedules retries with its own configured timing. When
used outside the lifecycle, the host schedules worker calls. Downstream delivery
must be idempotent by intent ID. A delivery error is returned even when retry
scheduling succeeds.
Timed-out deliveries may continue if the provider ignores context cancellation;
their late results cannot complete the timed-out claim.
When a worker cannot rehydrate a pinned hook before starting it, the adapter
persists a safe compatibility diagnostic without consuming an attempt.
`CompatibilityCoordinator` revalidates these blocks after behavior is restored;
it also discovers missing pinned behavior for waiting, quiesced retry/recovery,
and intervention work, fencing any unstarted claim. It does not interrupt
started or successfully completed hooks. The host must schedule that scan and
use the same coordinator owner.
SQLite's `ReadCompatibility` can inspect a diagnostic even when an identifier
or state value cannot be decoded.
`InspectionStore` lists retained executions and returns payload-free protocol
summaries, including compatibility diagnostics and hook attempt history. The
host must authorize access and protect application-provided failure details.
`TimerScheduler` persists typed timer events with stable IDs and original
deadlines. The host can schedule `TimerWorker.RunOne` calls or enable lifecycle
timer delivery, and supplies a durable handler that deduplicates by timer ID.
Delivery is at least once, and errors
leave claims to expire for recovery. Timer scheduling is not atomic with
application state: hosts must reconcile missing timers from durable workflow
state after a crash. Unavailable timer event codecs block only the affected
timer and persist a diagnostic, available through `BlockedTimers`. The worker
revalidates blocked timers before each scan and resumes them when their pinned
codec can decode the original event. When no other timer can be claimed, it
reports the remaining incompatibility rather than an empty queue.
