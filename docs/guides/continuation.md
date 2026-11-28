# Durable Continuation

For design requirements, see the home
[Continuation contract](https://github.com/reinaldoborges/rff-home/blob/master/docs/contracts/continuation.md).
For an example, see the [renewal host](renewal-example.md).

`ContinuationDiscovery` and the adapters' durable marker stores retain
Continuation intents for a `ContinuationDriver`. To have the embedded
lifecycle schedule these, call `EnableContinuation` before `Start` with the
durable continuation store, pinned machine registry, complete driver
configuration (including acceptor, authorized fenced delivery host, origin
revision lookup, codecs, clock and lease duration), and a nonempty owner. The
commit host must attest to durable Continuation commits, and the lease duration
must exceed the lifecycle polling interval. Pass a replayable
marker source for separate stores, or nil only when commits atomically persist
intents in the runtime store. The independent `continuation` path scans at
startup and polls thereafter; evaluation and delivery run asynchronously after
the initial inventory. Its errors and interventions are supervised like other
paths. It is not enabled merely because the store supports Continuation.
Acceptance pins an opted-in target's policy; the shared-store commit writes a
marker atomically. Separate-store hosts must attest to atomically retaining a
replayable marker before commit, and enable or schedule discovery. Receipt reconciliation
waits for the matching runtime marker. Listing a marker does not establish that
its origin is ready for evaluation; `ContinuationReady` checks the successful
receipt and original reservation release. Missing origins return
`ErrContinuationOriginMissing`; discovery leaves those host markers
unacknowledged for retry, and readiness diagnoses previously stored orphans.
Without lifecycle supervision the host must keep polling durable markers. The driver evaluates only the
pinned machine version, persists its first decision, and uses the pinned
attempt, deadline, and retry policy. Reservation waits pause an already
started attempt. Exhaustion and definitive denial require an authorized retry;
an authorized waiver fences evaluation and reconciles acceptance before it
finishes. Use `ContinuationControls` for authorized control and inspection.
The successor-acceptance substrate reserves a stable binding before a
separate-store host records its authorization, origin revision, receipt and
durable writer fence. Schedule `SuccessorRecovery.Reconcile` to resolve
uncertain outcomes; lack of a response is not evidence that acceptance failed.
For a shared database, `AcceptSuccessorAtomicDecision` runs the host's origin
check, authorization, audit and fence in the adapter transaction and retains
definitive denial or supersession. Host integration
must enforce the fence for every state writer and release it only with a
fenced cancellation or safe completion. A host unable to do so must reject
acceptance. The receipt timestamp starts the execution deadline; host and
runtime clocks must be compatible.

Preparation, inspection, finalization and atomic adapter callbacks are
trusted internal primitives, not externally authorized endpoints. Use
`Acceptor.ReplaySuccessor` and `Acceptor.InspectSuccessor` with host disclosure
authorization, and authorize any other disclosure separately. Internal recovery must remain
available without replay permission. A `ContinuationDeliveryHost` must check
the delivery permit's expiry inside the acceptance transaction using a clock
consistent with the runtime. Its lookup must serialize with in-flight
acceptance, and cancellation must atomically return existing acceptance or
supersession, or persist a tombstone that rejects every delayed delivery for
that identity. An unknown result is not proof of absence. Do not route
Continuation delivery through an unfenced legacy acceptance path.
Its source must retain unacknowledged markers across restarts and provide
pagination cursors that remain valid when earlier markers are acknowledged.
The separate-host cancellation restart contract can be run on both adapters
with `go test ./adapters/sqlite ./adapters/mysql -run '^TestSuccessorCancellationProcessRestart$' -count=1`
and a disposable MySQL DSN. Its SQLite host is a test fixture, not a
production fencing implementation.
Driver, control, and process-restart coverage for both adapters can be run
with `go test ./internal/successorcontract ./adapters/sqlite ./adapters/mysql -run '^(TestDeliveryPermitCheckedAtHostAcceptance|TestWaiverTombstoneRacesAcceptance|TestContinuationDriv)' -count=1`
and a disposable MySQL DSN.
