# Transition acceptance

For design obligations, see the home
[transition execution guide](https://github.com/reinaldoborges/rff-home/blob/master/docs/architecture/transition-execution.md).
For continuous execution, see the [lifecycle guide](lifecycle.md).

The `runtime` package defines an acceptor and a host-injected atomic acceptance
store. Applications supply versioned codecs, an execution-ID generator, and a
clock. Codecs must preserve semantic equality and report when it cannot be
verified. `CodecRegistry` provides concurrency-safe exact-version lookup and
rejects duplicate codec registrations; applications may also supply their own
resolver.

Execution IDs (including generated IDs), timer IDs, and input IDs must be
nonempty valid UTF-8 of at most 256 bytes. This also applies with custom
persistence adapters. Invalid IDs return `runtime.ErrInvalidDurableID` before
durable writes. Accepted IDs retain their exact bytes, including embedded NULs,
and are case-sensitive and not Unicode-normalized. Entity IDs, channels,
operation keys, and other identifiers are not subject to this limit.

The hook runner rehydrates pinned machine and codec versions and invokes state
hooks without rerunning selection. It does not schedule work, fence attempts, or
persist hook outcomes.

`HookWorker` claims hook activities through a host-injected activity store,
renews their leases while working and reporting, and supports draining.
An attempt timeout is reported without waiting for a hook that ignores context
cancellation; such a hook may continue external side effects, which the host
must make idempotent. It retains its local worker slot until it actually exits.
