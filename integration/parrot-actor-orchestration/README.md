# Actor orchestration process-federation fixture

This external consumer fixture starts the target `RemoteActorSystem` in a
separate test process, dispatches an orchestration tell through real TCP, kills
the target process, starts it again with the same durable operation ledger, and
reconnects a new source process. Replaying the same operation id receives a
completion receipt without creating a second business effect.

The fixture proves process restart and reconnect idempotency for the adapter.
It does not claim TLS certificate rotation, arbitrary in-flight crash
reconciliation, cross-host fencing, or long-stability coverage.

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 RUSTFLAGS='-C debuginfo=0' \
  cargo test --manifest-path integration/parrot-actor-orchestration/Cargo.toml \
  --offline --all-targets --no-fail-fast
```
