# MySQL acceptance store

For the separate SQLite adapter, see [SQLite acceptance store](sqlite.md).
For integrity findings and authorized repair, see
[integrity maintenance](integrity-maintenance.md).

`adapters/mysql` provides the same runtime persistence ports on MySQL 8.4 LTS
or later, using InnoDB. `mysql.Open` takes a standard `database/sql` MySQL DSN
that selects an application database and the same canonical identifier codecs
as the SQLite adapter. The adapter opens and owns its connection pool; close
the store when finished. Its versioned `rff_` schema is independent of
SQLite's schema: it does not import, migrate, or read data from SQLite.
The host owns application-domain tables.

Adapter transactions acquire an InnoDB serialization row lock, including
fenced leases and same-transaction host callbacks. The serialized transaction
boundary deliberately mirrors SQLite's immediate transaction semantics and
coordinates multiple adapter instances/processes. Execution, timer and input
IDs use full binary keys and full-value uniqueness; unrelated identifiers use
prefix lookup indexes with exact-value checks. Every pooled connection must
use `STRICT_TRANS_TABLES` or `STRICT_ALL_TABLES`; `mysql.Open` rejects non-strict
connections without changing server SQL mode. Host transaction callbacks must
not change the connection's SQL mode.
An incomplete, incompatible, or unsupported MySQL adapter schema is rejected;
MySQL does not automatically migrate older adapter schemas, including
version 2 stores from either feature branch.
Run the shared runtime persistence contract entry points and the
MySQL-specific schema and concurrency tests locally with
`./scripts/check-mysql.sh`, which requires `RFF_MYSQL_DSN` to point to a
disposable MySQL 8.4 database with privileges to create and drop isolated test
databases. The script also runs the recurring-renewal host scenario and
the batch conformance scenario with real-process restart against that MySQL
DSN; adapter-only MySQL coverage does not substitute for host integration.
The standard `./scripts/check.sh` and CI remain MySQL-independent.
With that DSN set, run the focused dual-adapter operation checks using:

```sh
go test ./runtime -run 'TestTrackedUnknownOperation|TestUnknownMutation|TestAuthoritativeAbsence|TestTrackedReadRepeat|TestExpiredEvidence' -count=1
go test ./adapters/sqlite ./adapters/mysql -run 'TestRuntimeOperation(Reconciliation)?Contract|TestOperationProcessRestart|TestOperationRecordIsolation' -count=1
```
