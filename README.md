# RF-DSF Go implementation

Experimental Go implementation of the RF-DSF first slice. The `fsm` package
provides typed state-machine selection; the optional single-node runtime
coordinates durable transitions using host-injected persistence. The
[first-slice acceptance gate](https://github.com/reinaldoborges/rff-home/issues/22)
passed; this is not a production-readiness claim.

Run the standalone FSM example:

```sh
go run ./examples/fsm
```

For design terminology and decisions, start with the home repository's
[glossary](https://github.com/reinaldoborges/rff-home/blob/master/GLOSSARY.md)
and [architecture index](https://github.com/reinaldoborges/rff-home/blob/master/docs/architecture.md).
This repository documents Go APIs, host wiring, examples, and verification.

For implementation work, see [AGENTS.md](AGENTS.md). For local, container,
and optional MySQL checks, see
[runtime conformance verification](docs/testing-runtime-conformance.md).

## Durable typed inputs

Configure ingress and host handlers using the
[typed input guide](docs/guides/typed-inputs.md).

## Recurring-renewal host example

Run the fake-provider [renewal example](docs/guides/renewal-example.md) for
Continuation, tracking, restart, and recovery scenarios.

## Transition acceptance

Read [transition acceptance](docs/guides/transition-acceptance.md) for codecs,
durable IDs, and hook workers. For additional runtime paths:

- [Tracked downstream operations](docs/guides/tracked-operations.md)
- [Continuation](docs/guides/continuation.md)
- [Lower-level reconciliation](docs/guides/reconciliation.md)
- [Notification, compatibility, inspection, and timer workers](docs/guides/worker-paths.md)
- [Adapter conformance harnesses](docs/guides/conformance-harnesses.md)

### Embedded transition lifecycle

Configure and supervise the [embedded lifecycle](docs/guides/lifecycle.md).

#### Complete lifecycle demonstration

Run the [continuous host demonstration](docs/guides/lifecycle-demonstration.md).

### Timer integrity maintenance

Use the [integrity maintenance guide](docs/guides/integrity-maintenance.md)
for timer findings, authorized maintenance, and optional sweeps.

### Notification selection integrity

Read [notification selection integrity](docs/guides/integrity-maintenance.md#notification-selection-integrity)
for candidate validation and quarantine.

### Pending input selection integrity

Read [pending-input selection integrity](docs/guides/integrity-maintenance.md#pending-input-selection-integrity)
for incomplete lists and hidden corruption.

## SQLite acceptance store

Configure the [SQLite adapter](docs/guides/sqlite.md).

## MySQL acceptance store

Configure the [MySQL adapter](docs/guides/mysql.md); its integration tests
require a separate disposable database and are not run in standard Go CI.

## Local task-manager fixture

Run the test-only [task-manager fixture](docs/guides/task-manager.md).

## License

This project is licensed under the [Apache License 2.0](LICENSE).
See [third-party notices](THIRD_PARTY_NOTICES.md) when redistributing builds
that include the SQLite adapter.
