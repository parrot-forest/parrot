# parrot-scheme-rust orchestration integration

This fixture is intentionally outside the Parrot Cargo workspace. It consumes
the canonical `parrot-orchestration-scheme-adapter` and the published
`parrot-scheme-rust` API through public interfaces only. The local
`interop/scheme` crate supplies the resident host integration used by the
adapter.

Run it from the Parrot repository with:

```sh
cargo test --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --locked
```

All paths in the manifest are relative to this repository. No personal
checkout path, per-call OS thread, or per-call Tokio runtime is required. The
Parrot workspace itself remains VM-independent.

The tests cover canonical Datum roundtrip, Rust runtime execution through a
`SchemeNode`, cancellation propagation, and the public VM API boundary. The CI
`scheme-contracts` job runs the consumer on Ubuntu and macOS before checking
out a sibling Scheme repository. Reproduce a cell from a clean Git checkout
without a sibling `parrot-scheme-rust` using Python 3.12 and a fresh output path.

```sh
python3 -B scripts/check_orchestration_scheme_consumer.py --profile release --features legacy --output "$(mktemp -d)/consumer"
```

Select `debug` or `release` and `default` or `legacy`. Legacy enables
`parrot/parrot_envelope_legacy` on the fixture's actor dependency. The check
matches Cargo artifacts against the locked crates.io VM, local bridge, actor
features and requested build profile. It compares the Cargo listing with the
executed tests and required release scenarios. Only the independent mTLS
promotion worker is ignored. Its controller and PostgreSQL scenarios require
separate runs. Each successful cell saves `consumer.tests`, `consumer.log` and
`consumer.json` with the commit, lock and executable digests.

## Workflow approval recovery

Run the first command from the repository root. The second also requires
`PARROT_ORCHESTRATION_DATABASE_URL` pointing to an isolated test database
where the test account can apply the orchestration schema.

```sh
python3 -B scripts/orchestration_scenarios.py scheme-approval
python3 -B scripts/orchestration_scenarios.py scheme-approval-postgres
```

The VM returns the schema and two candidate orders as portable data. The
workflow rejects a string price without consuming the approval version.
After an integer price is approved, a different integer cannot replace the
stored decision. The file case starts a second process and the database
case reopens the pool. Each rebuilds the deployment from the VM.

## Authenticated Durable Service

```sh
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml live::mtls
cargo test --locked -p parrot-orchestration-durable --no-default-features --features service-mtls --doc
```

The first command runs a local TLS 1.3 fixture with ephemeral certificate
authorities. The second compiles the client and server example in
`parrot_orchestration_durable::service::mtls`. Enable `service-mtls` on Durable
and `durable-service` on the Scheme adapter. Use the DNS name in the server
certificate, independent trust stores for each role and the exact client leaf
certificate in `MtlsServiceConfig::with_route`. The protocol requires ALPN
`parrot-durable/1`. Do not fall back to the plaintext TCP fixture.

The Scheme route matches the exact application, runtime and tenant with an
empty wire run ID. Bind it to a provisioned or restored
`SchemeContinuationService` with a live authority. That handler checks the
internal stream and operation against its pinned run. An empty run is never
a wildcard. Do not expose the general raw store under this route.

Install a complete replacement configuration using `MtlsDurableServer::rotate`
and replace client transports when credentials change. Rotation is local to
one server and its clones. Coordinate all replicas at deployment time. A
dispatch that lost its reply can still have committed. Preserve the request ID
for tracing and look up the original continuation with fresh credentials.
After a crash the test checks the pending record or the single committed
terminal record before replay into a new VM. A pending record alone does
not authorize a second business effect. Production CA, key custody and
business reconciliation require separate deployment tests.

### PostgreSQL policy and journal

Set `PARROT_ORCHESTRATION_DATABASE_URL` to a disposable PostgreSQL database.
The test account must be able to migrate the schema, append policy revisions
and observe locks held by its other sessions. The tests write data and use
unique application IDs. Run from the repository root.

```sh
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --features postgres-contracts live::mtls::policy -- --nocapture
```

Build the live reader with `Arc::new(db.capability_authority())` before
moving the `PostgresAtomicDurableStore` into the journal. For existing code,
pass a clone of the journal's pool to `PostgresCapabilityAuthority::new`.
Two independent connection pools are rejected even with the same URL.
On restart, create a new local pair and call `SchemeContinuationService::restore`.
Each instance can use its own pair. Keep all sessions on one writable database
with a fixed trusted search path. Do not switch schemas, shadow policy tables
or retarget a running pool. An administrative publisher can use a separate
pool on the same policy history.

The PostgreSQL service requires a live authority even with authenticated TLS.
The journal implements `AtomicEventStore::append_batch_if_authorized`.
Wrappers must forward `event_policy_domain()` unchanged on both interfaces
and preserve `requires_atomic_event_policy()`. The raw journal is trusted
host storage. Expose only the scoped service to clients.

The service checks permissions before doing work. At commit the database
rechecks the policy revision, required operations, grant expiry and applicable
deadline after writing the feed. A revocation that won the policy lock rolls
back the transaction. An already dispatched business effect still requires
reconciliation under its original operation ID. Memory and file tests with
external authorization only check before and after I/O.

### Authenticated recovery after PostgreSQL promotion

With PostgreSQL 17 tools in PATH and an unprivileged account, run
`python3 -B tools/orchestration_scheme_mtls.py --local-only` from the repository
root. This creates disposable Unix-socket clusters with synchronous replay.
The two ignored Rust process entry points in `mtls::promotion` require the
controller. It supplies ephemeral client credentials over a private pipe.
The owner exits before or after the terminal CAS. Recovery must preserve
the exact policy, events, feed and heads. Revocation or reissue of an
otherwise identical grant must prevent restoration of the old route.

For the two-host run, build the external test executable on the Linux worker
using `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --lib --no-run`.
Use a compatible worker image with Python 3, Docker, a trusted SSH connection
and a local PostgreSQL 17 standby image on that host. Replace `--local-only`
with `--host "$TEST_HOST" --port "$TEST_PORT" --remote-bin "$REMOTE_BIN" --image "$WORKER_IMAGE"`.
The standby runs on Linux, the two service processes run successively on
the controller and the client roles alternate hosts. A private replication
link is interrupted before a probe commit. The controller confirms the old
primary has stopped before manually promoting the standby. This does not
test automatic leader election or production certificate distribution.

To move the service as well, build the Linux test executable with
`--features postgres-contracts` and add `--migrate-service` to the two-host
command. After promotion the Linux executable verifies it is connected by
Unix socket to the writable database on port 55434. The isolated service
container mounts the standby socket directory read-only. Its TLS listener
is reached through a separate private Unix socket and an SSH forward.
The client trusts the new server root and first presents the retired
identity. Only a peer TLS certificate rejection counts. The new identity
must then read the pending wait or recover the exact result. For revoked
or reissued policy, Linux must reject restoration before binding a listener.
Check each result for `restored_service=MTLS_BACKEND linux promoted unix`.

## Process handoff

```sh
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml durable::federation
```

The fixture starts a dedicated loopback Durable service and runs suspension,
evaluation and recovery in separate processes. Each process reconstructs its
trusted request from the pinned flow, procedure, capability set, budget and
parent deadline. The evaluator checks the input digest before calling the
canonical Scheme host. Its terminal CAS is acknowledged by the service, then
the transport deliberately loses the reply. A fresh service and VM recover
the exact rational `2/3` and reject a second delivery to the same token.

Other cases exercise stale deployments, a cancellation racing completion,
cancelled recovery, and an unconfirmed business effect. The latter leaves
the token untouched for host reconciliation. This tests process isolation on
one host. Cross-host authentication, key rotation and partition recovery
require separate deployment tests.

