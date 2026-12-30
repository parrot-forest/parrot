# Parrot Durable Service orchestration consumer

This external fixture exercises the public company Durable Service contract.

It starts an independent service process using `FileDurableServiceStore`, connects through
`TcpDurableServiceTransport`, and verifies the following behavior:

- atomic checkpoint, event batch and outbox intent commit
- namespace and tenant admission
- checkpoint CAS and fencing rejection
- event cursor and zero-limit semantics
- outbox nack/ack retry accounting
- idempotency lease claim, renew, result commit and replay
- timer claim, restart recovery and stale acknowledgement fencing

Cargo builds the matching service executable for the integration tests.

```sh
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --all-targets --no-fail-fast
cargo clippy --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --all-targets -- -D warnings
```

The loopback TCP transport and file backend are conformance references. A production company service
must implement the same request/response and transaction semantics over an authenticated RPC transport.

## Decision archive recovery

Set `PARROT_ORCHESTRATION_DATABASE_URL` to an isolated PostgreSQL database with
schema migration rights. The optional test installs `ARCHIVE_SCHEMA` and keeps
the archive rows. The source events and the atomic subscription log live in
a separate Durable Service process under a temporary directory.

```sh
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --features postgres-archive --test contract tests::archive:: -- --ignored --nocapture
```

The fixture drops the subscription reply after a successful timed commit.
It restarts the service twice, adds another decision, checks concurrent
acknowledgement and reads both receipts by their original snapshots.
Use `worker.reconcile` for an uncertain archive write. Use
`subscription.confirmed` for an uncertain cursor commit and compare the
entire returned receipt with the staged one. Neither read advances the cursor.

## Synchronous PostgreSQL promotion

Run the controller from the repository root as an unprivileged test user
with PostgreSQL server tools on PATH. It creates isolated temporary clusters
and runs the ignored `archive_promotion` contract in separate owner and recovery
processes. The optional host needs a compatible PostgreSQL Docker image and
the existing test infrastructure for SSH socket forwarding.

```sh
python3 -B tools/orchestration_archive_failover.py
python3 -B tools/orchestration_archive_failover.py --host "$TEST_HOST" --port "$TEST_PORT"
```

The archive, source and receipt log share a synchronous replication group.
The controller stops the old primary during COMMIT for both staging and
cursor confirmation. Each case runs once with the WAL retained and once
without it. The five output counts are archive objects, source events,
receipt events, checkpoint version and fencing token. Each must finish at 2.
The test covers database promotion with the application on the original
host. It does not certify regional object stores or enterprise retention.
