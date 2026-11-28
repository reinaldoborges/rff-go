# Integrity maintenance

For design semantics and their limits, see home
[durable-work selection and integrity](https://github.com/reinaldoborges/rff-home/blob/master/docs/architecture/durable-work-selection.md).
The following describes the SQLite/MySQL APIs.

## Timer integrity maintenance

SQLite and MySQL detect unreadable or identity-inconsistent timer records when
timer operations encounter them. Indexed timer claims also compare each SQL
candidate's deadline, completion, compatibility, and lease projection with its
serialized `TimerRecord` in the same transaction. Detection fails visibly with
`runtime.ErrIntegrity` and atomically records a safe finding. A finding
quarantines that timer, including its claims, renewals, completions and
compatibility mutations; independently validated timers remain eligible.
Repeated detection is deduplicated; a recurring condition creates a new
history entry for the same protected locator. Already-running external effects
are not stopped or undone.

Timer projections are workload-specific indexes, not authority. Claims order
by deadline seconds, nanoseconds, then the full ID; instants retain signed Unix
seconds and nanoseconds. A corrupt projection can make a timer disappear from
the candidate query or disturb which timer appears globally earliest. Claims
validate only selected candidates, so this path does not guarantee discovery
of hidden projection corruption and does not run a mandatory full integrity
sweep. Authorized resolution rebuilds projection fields from the current
readable serialized timer; it cannot discover rows hidden by incorrect
metadata. No latency improvement is claimed.

## Notification selection integrity

SQLite and MySQL select due, uncompleted notifications in full execution-ID
byte order and compare each selected candidate's due, completion, and lease
projection with its serialized work before claiming it. Due-time and lease
expiry equality remain eligible. A prior compatibility diagnostic does not
remove work from selection: incompatible candidates are rechecked in order,
their diagnostics are persisted, and a later successful claim still succeeds.

Notification projections are also only selection aids. Corrupt metadata can
hide otherwise eligible work or change which notification appears globally
first; validating selected candidates cannot detect rows filtered out by that
metadata. This path does not promise global completeness under hidden
projection corruption or run a mandatory full sweep. A detected mismatch
quarantines that notification; execution and reservation findings also block
dependent notification operations while independent work remains eligible.
Authorized maintenance can rebuild a detected notification projection from
its readable serialized work and record the repair in the audit history.

Use `sqlite.OpenIntegrityMaintenance` or `mysql.OpenIntegrityMaintenance`
with a host authorization callback to inspect and resolve findings without
starting workers or initializing the normal store. Every inspection, audit
read and resolution invokes that callback. The host must supply a safe acting
identity and reason, protect the maintenance handle and locators, and avoid
putting user IDs, secrets or raw errors in audit context. Inspection
authorization covers the store-wide list; audit and resolution authorization
include the finding ID, and resolution also includes the locator. `FindingsPage` and
`AuditPage` use exclusive numeric cursors and bounded pages; `Findings` and
`Audit` return `runtime.ErrIntegrityPageRequired` when their bounded first
page would omit history. Findings expose no timer ID or record payload.

Unreadable authority is never automatically rewritten or deleted. For an
unreadable execution, `IntegrityMaintenance.RestoreExecution` is the
worker-free, authorized path for a trusted host to supply a replacement
authoritative record. It revalidates the inspected revision, execution and
reservation projections, dependency snapshot, and current leases/fences. The
exact unreadable bytes are retained in an immutable adapter archive with a
locator and digest; archiving, restoration, audit, and finding resolution are
committed together. Archived bytes are available only through the authorized
maintenance API, not normal runtime reads, and there is no purge operation.
Unknown dependencies or stale observations conflict without partial changes.
Restoration does not retry started hooks or downstream calls, undo external
effects, or choose a domain recovery outcome; the host must apply its existing
recovery rules to the restored execution.

Timer and input findings retain their existing authorized `Resolve` paths;
hook and notification projection findings use their projection-rebuild paths.
An identical authorized resolution replay returns its original outcome
without another audit entry; a different decision conflicts. A missing record
does not clear a finding, and unavailable schema, finding, or audit storage
fails closed. Normal initialization still rejects malformed records without
writing. Timer and selection integrity checks do not run a mandatory global
sweep or guarantee discovery of records or projection mismatches not
encountered by their ordinary operations.

## Pending input selection integrity

SQLite and MySQL select pending inputs using transactionally maintained
channel and outcome-presence projections. A listing is exact-channel,
case-sensitive, ordered by full input-ID bytes, and unbounded. MySQL's
channel-prefix index is only a candidate lookup; the full channel value is
rechecked. Returned records and projections are checked in the same
transaction. A detected mismatch fails with `runtime.ErrIncompleteInputList`
(wrapping `runtime.ErrIntegrity`) and
quarantines the input. A known finding blocks the affected exact channel; an
unreadable record with unknown channel blocks listings for every channel until
authorized resolution. A `Submit` targeting a quarantined input does not invoke
its handler.

An authorized `Resolve` rebuilds only the derived projection from a readable,
valid authoritative input record and atomically records an audit. Unreadable
authority must be restored by a trusted host first. Projection corruption that
has not yet been encountered can hide a matching input and allow an incomplete
successful list. Optional checks or sweeps do not establish a current global
snapshot and are not part of ordinary selection readiness.

## Optional integrity sweeps

The SQLite and MySQL maintenance handles expose `RunIntegritySweep(ctx, actor,
reason, batchSize)` for host-scheduled, authorized bounded checks. Each call
advances at most `batchSize` records per selection table, up to
`runtime.MaxIntegrityPageSize`. Progress is durable and reports coverage
within captured high-water marks; later inserts and changes behind a cursor
are not covered.

To supervise sweeps with the embedded lifecycle, configure
`LifecycleConfig.IntegritySweep` with an `IntegritySweepConfig` whose
`RunBatch` invokes the authorized maintenance handle once, and positive
`Interval` and `OverdueAfter` values. Monitor `Status().IntegritySweep`,
including path health, progress, and overdue status. This optional path does
not gate readiness or prove a current global integrity snapshot. Hosts
scheduling sweeps themselves must monitor them independently.

See the [lifecycle integrity tests](../../runtime/lifecycle_integrity_test.go)
and [SQLite sweep tests](../../adapters/sqlite/integrity_sweep_test.go) for
executable examples.
