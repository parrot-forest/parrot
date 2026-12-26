# FSM orchestration consumer fixture

This external fixture proves the public FSM orchestration integration without
adding Actor dependencies to `parrot-orchestration-core` or the generic runtime.
It starts a real `ThreadActorSystem`, hosts `FsmServiceActor`, routes requests
through `RemoteFsmClient`, and executes them through `DynEngineBackend` and
`FsmNode`.

The test matrix covers JSON and `+datum` wire requests, tagged orchestration
value projection, duplicate event idempotency, and missing-instance error
classification.

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 RUSTFLAGS='-C debuginfo=0' \
  cargo test --manifest-path integration/parrot-fsm-orchestration/Cargo.toml \
  --offline --all-targets
```

The package is intentionally outside the workspace. It is a consumer test and
must only use public crate APIs.
