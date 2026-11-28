# Recurring-renewal host example

Run commands from the repository root with a fresh disposable database.

`examples/renewal` is a runnable, non-production host integration using the
public typed FSM/runtime APIs. It defaults to a file-backed SQLite store and a
deterministic fake provider; it does not change the task-manager fixture, call a
real payment service, or promise exactly-once external effects.

Run the happy path:

```sh
go run ./examples/renewal -db ./renewal.db
```

The host commits `AwaitingApproval`, requires an authorized typed approval to
commit `Due`, and then lets durable Continuations request `PaymentCaptured` and
`Renewed`. The charge is a tracked operation in the `PaymentCaptured` target
hook, before that state commits. The host owns the plan-period guard, committed
revision, workload/operator authorization, safe inspection, provider evidence,
and refund recovery. Starting a plan provisions an explicit grant for the
`renewal-worker`; continuation acceptance checks that grant and the committed
origin revision in the host transaction. `Host.SetWorkloadAuthorization`
changes the grant only for an authorized operator.

Each command opens and closes its database, so the following commands exercise
recovery across actual process restarts. A lost response applies the provider
charge first; the later `drive` reconciles the same operation identity and
recorded result before progression:

```sh
go run ./examples/renewal -db ./lost.db -plan lost-plan -action start
go run ./examples/renewal -db ./lost.db -plan lost-plan -action approve
go run ./examples/renewal -db ./lost.db -plan lost-plan -action charge-once -provider-mode lost-response
go run ./examples/renewal -db ./lost.db -plan lost-plan -action drive
```

For a possible late call, `drive` stops at intervention while lookup remains
inconclusive. The fake late call is released only by the explicit command;
evidence resolution and retry are separate authorized actions:
Retry and abort require a caller-chosen request ID. Reuse it after a lost
response; choose a new ID only for a new control decision.

```sh
go run ./examples/renewal -db ./late.db -plan late-plan -action start
go run ./examples/renewal -db ./late.db -plan late-plan -action approve
go run ./examples/renewal -db ./late.db -plan late-plan -action charge-once -provider-mode late-call
go run ./examples/renewal -db ./late.db -plan late-plan -action drive
go run ./examples/renewal -db ./late.db -plan late-plan -action late-call
go run ./examples/renewal -db ./late.db -plan late-plan -action resolve
go run ./examples/renewal -db ./late.db -plan late-plan -action retry -request-id late-retry-1
go run ./examples/renewal -db ./late.db -plan late-plan -action drive
```

To demonstrate confirmed-charge recovery before `PaymentCaptured` commits, use
`-provider-mode fail-after-charge`, then run the separately authorized abort
and recovery commands. The tracked refund has a distinct identity and depends
on the charge; the committed domain state remains `Due`. A host-authorized
reattempt is available only after the refund is confirmed:

```sh
go run ./examples/renewal -db ./refund.db -plan refund-plan -action start
go run ./examples/renewal -db ./refund.db -plan refund-plan -action drive
go run ./examples/renewal -db ./refund.db -plan refund-plan -action approve
go run ./examples/renewal -db ./refund.db -plan refund-plan -action charge-once -provider-mode fail-after-charge
go run ./examples/renewal -db ./refund.db -plan refund-plan -action abort -request-id refund-abort-1
go run ./examples/renewal -db ./refund.db -plan refund-plan -action drive
go run ./examples/renewal -db ./refund.db -plan refund-plan -action configure -provider-mode normal
go run ./examples/renewal -db ./refund.db -plan refund-plan -action reattempt
go run ./examples/renewal -db ./refund.db -plan refund-plan -action drive
```

The separate-store protocol can be run with `-db ./runtime.db -host-db
./host.db`; it retains host commit markers and successor receipts independently
from runtime records. For real MySQL host coverage, set `RFF_MYSQL_DSN` to a
disposable MySQL 8.4 database:

```sh
go run ./examples/renewal -backend mysql -dsn "$RFF_MYSQL_DSN"
go test ./examples/renewal -run '^TestMySQLHostScenarioAndProcessRestart$' -count=1 -v
go test ./examples/renewal -run '^TestBatchMySQLScenarioAndProcessRestart$' -count=1 -v
```

The explicit MySQL host test creates isolated schemas and runs real-process
restart scenarios against both shared and separate runtime/host stores. It
checks workload allow/deny decisions on MySQL and uses a deterministic
A-to-B-to-A barrier for stale-origin fencing.

The batch test exercises host-owned stable membership, cursor and
per-record progress in one transition; a process restart after a confirmed
tracked effect; blocking on an inconclusive effect; and a separate durable
fan-out to one FSM entity per record. Both batch modes run against shared and
separate stores, with host-owned record claims rather than a framework batch
scheduler. Claims also fence standalone starts. For a blocked batch member,
`ApplyLateProviderCall` records provider evidence for the member;
`ResolveCharge` and `Retry` operate on the batch execution. Abort compensates
each confirmed member effect independently and waits for unknown outcomes.
The fan-out cursor counts the contiguous completed prefix, and accepted
member executions are recovered after a process restart.
See [runtime conformance verification](../testing-runtime-conformance.md)
for the exact MySQL prerequisites, commands, and full gate.

The fixture tests include shared-store SQLite, separate-store SQLite, actual
process restarts, an inconclusive/late-call barrier, a stale A-to-B-to-A origin
race, operator denial, and tracked refund recovery. The focused SQLite command
is:

```sh
go test ./examples/renewal -run '^(TestRunnableRenewalScenarioUsesSQLiteByDefault|TestLostProviderResponseReconcilesAfterRealProcessRestart|TestLateProviderCallBlocksUntilEvidenceResolutionAndSeparateRetry|TestAuthorizedAbortRefundsWithoutUndoingCommittedDueState|TestAuthorizationAndSeparateStoreProtocols|TestWorkloadAuthorizationIsDecidedByHost|TestStaleABAOriginIsSuperseded)$' -count=1
```
