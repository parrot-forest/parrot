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
`scheme-contracts` job runs this manifest directly on Ubuntu and macOS in both
debug and release matrix entries.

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

