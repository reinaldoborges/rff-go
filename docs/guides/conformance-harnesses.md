# Adapter conformance harnesses

For baseline checks and the MySQL gate, see
[runtime conformance verification](../testing-runtime-conformance.md).

Adapter tests can use `internal/acceptancecontract` with an isolated store and
injected failures before commit and after commit with a lost response. The
in-memory test fake exercises that contract without claiming durability:

```sh
go test ./runtime -run TestAcceptanceStoreContract
```

`internal/runtimecontract` provides reusable execution, wakeup, worker-loss,
commit-rejection, notification-handoff, delivery and repair,
timer-delivery, compatibility, indexed-selection, typed-ingress,
authorized-control, migration, capacity,
retry-budget, pinned versions, and execution-compatibility contracts over the
runtime ports.
Run them against the SQLite adapter with:

```sh
go test ./adapters/sqlite -run 'TestRuntime.*Contract'
```
