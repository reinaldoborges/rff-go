# Embedded transition lifecycle

For the design and host responsibilities, see the home
[lifecycle guide](https://github.com/reinaldoborges/rff-home/blob/master/docs/agents/fsm-runtime/lifecycle.md).
For lower-level progress paths, see [reconciliation](reconciliation.md),
[worker paths](worker-paths.md), and [Continuation](continuation.md).

`runtime.NewLifecycle` optionally runs the existing transition and commit
coordinators and a bounded pool of hook workers. Supply the durable store,
versioned hook runner and classifier, fenced host commit, coordinator and
worker lease settings, capacity, clocks, and a positive polling interval
shorter than the coordinator lease. Call `Start(ctx)` to synchronously check
transition and commit work and report startup errors; worker claims begin
asynchronously. Even when `Start` reports a scan error, independent paths run
and the host must call `Shutdown`. Thereafter the lifecycle polls without
further requests; `Wakeup()` is only a hint and may be dropped.

`Status()` reports each path's initial check, running state and safe error
classification. Readiness requires a successful check and healthy execution
for every required path, not an empty backlog. The optional integrity-sweep
path does not gate readiness; monitor its status separately. Local available
capacity is separate: busy hooks can exhaust it without making durable checks
unready. Transition and commit reconciliation share a path and lease; hook
worker paths are independently supervised. No other paths are enabled implicitly.
Lifecycle hook stores must implement `CheckHookActivities`, and notification
outboxes must implement `CheckNotificationActivities`. These methods check
durable inventory without claiming work or consuming attempts, so checks can
continue even when cancellation-ignoring work occupies all local slots. A
successful inventory check does not prove a future claim or report will succeed;
a recoverable claim or report failure remains visible until a worker can retry,
even if an inventory check could succeed.

Before `Start`, call `EnableNotifications` to explicitly configure the
notification store, fenced handoff, delivery store, delivery function, worker
capacity and independent delivery timing. This adds a handoff scan and bounded
delivery worker paths to lifecycle supervision. Startup and polling recover
durable work even without wakeups. A successful handoff completes the
transition; delivery is independently retried by stable intent ID and never
repeats hooks or rolls back domain state. The host must make downstream effects
idempotent. Delivery errors whose retry was durably scheduled are surfaced and
retried; store and handoff errors follow the normal path classification rules.
A timed-out adapter that ignores cancellation continues to occupy local
delivery capacity until it returns.

Recognized lease conflicts are retried; use `LifecycleConfig.ClassifyError` to
classify other errors as recoverable or fatal. Unclassified errors stop the
affected path. Recoverable errors are signaled and retried after the configured
poll interval, even if wakeups arrive. These retries do not renew durable
attempt budgets or deadlines. Correct a stopped path and call `RestartPath`
with its name from `Status()`; a new lifecycle can also be started after
shutdown. Monitor `Errors()` and inspect `Err()` for the latest error per path.
`Err()` retains the last observed error even after recovery; use the current
`Status()` classification and readiness to determine whether a path is healthy.
Unlike `Status`, `Err` and `Start` errors may contain sensitive host or store
details; do not persist or expose them without sanitizing.
Call `Shutdown(ctx)` to stop scans and claims and drain hooks and deliveries
while renewing activity leases. If the context expires, unfinished work is cancelled and
renewal stops; the error means external work may still be running. Do not
close its dependencies until the host has accounted for any work that ignores
cancellation. Restart reconciliation handles expired attempts under their
existing policy and fences; external effects remain at-least-once.

The host remains responsible for authorization, its durable domain commit,
timing appropriate to its workload, and ensuring one logical lifecycle owns
the store. Continuation, typed input, timer delivery, and notification paths
are optional and explicitly enabled. The lifecycle does not provide global
capacity or multi-node coordination. Existing lower-level APIs remain available.

## Complete lifecycle demonstration

See the [continuous host demonstration](lifecycle-demonstration.md).

## Timer delivery

Timer delivery can be explicitly enabled before `Start` with
`Lifecycle.EnableTimerDelivery(store, resolver, handler, TimerLifecycleConfig)`.
Provide positive capacity, a worker ID, clock and valid lease and renewal
intervals; the lifecycle poll interval must be shorter than the timer lease.
Each timer worker is an independently supervised path named `timer-worker-N`.
It checks immediately and polls thereafter, including after missed wakeups.
The host handler authorizes any resulting domain request and durably
deduplicates effects by timer ID. A failed delivery retains its fenced claim
until expiry; classify recoverable host errors to retry, or explicitly restart
a stopped path after correcting the cause. Shutdown stops new claims and
renews active deliveries while draining; deadline expiry cancels unfinished
deliveries, which can be recovered after their leases expire.
