# Tracked downstream operations

For design requirements, see the home
[downstream-operation contract](https://github.com/reinaldoborges/rff-home/blob/master/docs/contracts/downstream-operations.md).
For a runnable host, see the [renewal example](renewal-example.md).

Hooks may explicitly call `runtime.TrackOperation` with the hook's context.
The worker supplies the capability only when its store implements
`OperationStore`; invoking it without an active capability fails rather than
calling the downstream adapter. Supply a stable operation key, kind, behavior
and semantic comparator versions, safe input, a result codec version, and
preflight and validation callbacks. The comparator must be side-effect-free
and must not re-enter the store. A result is either typed data, an explicit
`NoResult`, or a host-classified definitive failure with a safe `FailureCode`.
The host must not persist secrets or raw errors. Its adapter maps the supplied
execution ID and key to a collision-free, provider-compatible idempotency
identity and uses distinct keys for different record/purpose pairs and
compensation. Business deduplication across executions remains host-owned.
Recover remains host-defined work under the existing transition recovery
budget; ordinary retry does not compensate automatically. Mark a tracked
compensation with `Compensation: true` and durably declare its prerequisites
with `Prerequisites: []string{"charge"}`. Use a non-nil empty slice only when
the host has explicitly determined that the compensation is independent. A
nil prerequisite list is an incomplete declaration and fails closed when
tracked effects remain unresolved; missing, unsettled, conflicting, or cyclic
prerequisites block dispatch and replay. The host remains responsible for
declaring the complete dependency set and deciding whether settled outcomes
make compensation appropriate, including equivalent gates for untracked calls.

The adapters durably record possible dispatch before the call and its confirmed
result before returning. Matching calls replay the recorded result; conflicts,
missing behavior, codecs, unverifiable equality, stale attempts and uncertain
results fail explicitly. A dispatch error is unknown unless the host's
`ClassifyDispatch` callback supplies verifiable provider evidence. The
`Reconcile` callback may establish success, a definitive failure, or
authoritative absence. Absence permits redispatch only when evidence also
proves every earlier call is quiescent. A confirmed success whose required
result cannot be retained is durably marked unavailable and blocks redispatch,
dependent compensation, and work completion. Reconciliation or an authorized
resolution may supply a verified result; a resolution still requires a
separate authorized retry before work resumes.
Unknown mutations require a `SafeRepeatGuarantee` bound to the exact identity,
provider scope, host-verified non-secret input fingerprint, and overlap
horizon; evidence and guarantees are revalidated immediately before dispatch,
and a required host verifier must prove that the guarantee's `OverlapUntil`
covers the latest possible effect of both old and repeated calls. This provider
effect horizon is independent of the hook deadline; the guarantee must remain
valid through `OverlapUntil`, and repeats fail closed when that horizon cannot
be established.
Hosts must also reject repeats of reads when a new response could change the
original result. Evidence records should contain only safe provenance and
validity bounds, never credentials, secrets or raw errors.

An irreconcilable operation remains unresolved and blocks work success and
final abort, including after process restart. `AuthorizedOperationResolver`
provides an authorization, audit and idempotency boundary for evidence-backed
operator resolutions during intervention. Resolution fences stale reports but
does not schedule or resume work. An authorized identical resolution replay
returns its prior result even after evidence expires or a separate retry leaves
intervention; changed semantics conflict. A separately authorized retry or
abort must pass the existing transition phase gates. `OperationInspector`
exposes retained safe data; the host must authorize access.
Compensation-prerequisite enforcement remains separate and is not provided
here. Fencing cannot stop an external call already in flight, and the runtime
makes no exactly-once effect guarantee.

An execution migration with tracked operations requires the optional operation
compatibility verifier passed to `NewExecutionMigrator`. It receives the
recorded bindings and outcomes and must prove that the destination can honor
them, including provider identity, result codecs, immutable references,
prerequisites and evidence. Set `OperationRequest.Provider` to a stable,
non-secret provider identity before dispatch; migration blocks if any recorded
operation lacks it or if compatibility cannot be proved. Evidence for a
pinned provider must identify the same provider.
Successful migration fences the prior coordinator and hook claims; the
coordinator must acquire a fresh transition lease before resuming.
The shared migration and process-restart contracts run against both adapters
with a disposable MySQL DSN:
`go test ./adapters/sqlite ./adapters/mysql -run '^(TestRuntimeMigrationContract|TestRuntimeOperationMigration|TestRuntimeMigrationWithoutProvider|TestContinuationMigrationContract|TestMigrationOperationProcessRestart|TestMigrationWriteProcessCrash)$' -count=1`.
