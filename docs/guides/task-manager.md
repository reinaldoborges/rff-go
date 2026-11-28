# Local task-manager fixture

For the domain rules, see the home
[task-manager model](https://github.com/reinaldoborges/rff-home/blob/master/docs/architecture/task-manager.md).
Run the following commands from the repository root.

The fixture CLI is for local development and conformance testing only. Seeded
identities are opaque test values, not authentication. The test-only operator
can inspect and control executions but has no task-manager permissions.
Each invocation opens the same file-backed fixture; `drive` performs one
reconciliation round and must be run again when more work or timers are due.
No background service or real notification provider is started.
The typed fixture's `MigrateExecution` demonstrates operator-authorized migration
of pre-commit task work to behavior version 2. It verifies the authoritative
task source while SQLite holds the same-file write transaction; this does not
make migrations across separate stores atomic.
Task and Membership runtime identities are stored separately. When the adapter
schema is compatible, the fixture's identity-mapping upgrade preserves
existing active work and interrupted input replays. This does not migrate an
unsupported adapter schema; see the [SQLite adapter guide](sqlite.md). Once a
fixture database has been opened by this version, do not use older fixture
binaries against it: they do not recognize the identity mapping.

```sh
go run ./cmd/taskmanager -db ./fixture.db seed-user owner invitee
go run ./cmd/taskmanager -db ./fixture.db seed-operator operator
go run ./cmd/taskmanager -db ./fixture.db create-group owner group owner-membership
go run ./cmd/taskmanager -db ./fixture.db start-invitation owner group invitee membership invite-1 2099-01-01T00:00:00Z
go run ./cmd/taskmanager -db ./fixture.db drive
go run ./cmd/taskmanager -db ./fixture.db signal-invitation invitee membership decision-1 accept
go run ./cmd/taskmanager -db ./fixture.db drive
go run ./cmd/taskmanager -db ./fixture.db start-task invitee group task "Example task" create-task-1
go run ./cmd/taskmanager -db ./fixture.db drive
go run ./cmd/taskmanager -db ./fixture.db signal-task invitee task start-1 start
go run ./cmd/taskmanager -db ./fixture.db drive
go run ./cmd/taskmanager -db ./fixture.db list operator
go run ./cmd/taskmanager -db ./fixture.db show operator EXECUTION_ID
```

Commands print JSON on success and return nonzero on errors. Invitation signals
are `accept`, `decline`, or `revoke`; task signals are `start`, `complete`, or
`cancel`. `control OPERATOR EXECUTION_ID REQUEST_ID ACTION` supports `retry`,
`abort`, `notification-retry`, and `notification-waive`, subject to runtime
phase gates and fixture authorization. The fixture records operator actions in
its application-owned audit.

Additional commands are `group ACTOR GROUP`, `membership ACTOR MEMBERSHIP`,
`task ACTOR TASK`, `update-task ACTOR TASK TITLE`,
`assign-task ACTOR TASK MEMBERSHIP`, `remove-member ACTOR MEMBERSHIP KEY`,
`transfer ACTOR GROUP NEW_OWNER KEY`, and `close-group ACTOR GROUP`. Pass an
empty membership argument to unassign a task. Assignment history retains the
original Membership identity after unassignment or removal.

`internal/fixturecontract` provides reusable typed-API checks for invitation,
membership history, expiry, closure, access, task progression, removal,
ownership transfer, accepted-work invariants, and operator controls against a
fixture implementation, as well as notification failure and expiry behavior.

Run the CLI and fixture checks, including a real subprocess recovery test, with:

```sh
go test ./internal/taskmanager -run 'Test.*FixtureContract'
go test ./cmd/taskmanager ./internal/taskmanager
go test ./internal/taskmanager -run 'Test(FixtureRecoversExpiryAndNotificationAcrossProcessRestart|OwnershipTransferSurvivesProcessLoss)'
go test ./adapters/sqlite -run 'Test(AcceptedAndStartedWork|DomainCommit)SurvivesActualProcessLoss'
./scripts/check.sh
```

Pull-request CI runs `./scripts/check.sh`, including these conformance and
process-restart tests. Passing checks alone is not a claim of production
readiness or exactly-once external delivery; the home repository's
[acceptance matrix](https://github.com/reinaldoborges/rff-home/blob/master/docs/first-slice-acceptance.md)
defines the complete single-node gate.
