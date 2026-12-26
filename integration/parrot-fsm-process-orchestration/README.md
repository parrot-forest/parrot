# FSM orchestration process-federation fixture

This external consumer hosts `FsmServiceActor` behind a real TCP
`RemoteActorSystem` in a separate process. The orchestration side reconnects to
a restarted target and replays the same event id through a persistent gateway
ledger. The ledger returns the original Wire reply, so the operation remains
idempotent across process restart.

The fixture covers the public `FsmNode -> DynEngineBackend -> RemoteFsmClient`
path. It does not claim cross-host TLS rotation, durable FSM snapshots,
in-flight crash reconciliation, or long-stability coverage.

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 RUSTFLAGS='-C debuginfo=0' \
  cargo test --manifest-path integration/parrot-fsm-process-orchestration/Cargo.toml \
  --offline --all-targets --no-fail-fast
```
