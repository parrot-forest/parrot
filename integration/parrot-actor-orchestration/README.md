# Actor orchestration process-federation fixture

This external consumer fixture starts the target `RemoteActorSystem` in a
separate test process, dispatches an orchestration tell through real TCP, kills
the target process, starts it again with the same durable operation ledger, and
reconnects a new source process. Replaying the same operation id receives a
completion receipt without creating a second business effect.

The two `bound_stream` tests use a real TCP producer and a shared file journal.
The normal client installs `with_durable_stream` before dispatch. Two callers
race to open one operation, then retry after completion. The producer records
one opening. In the second scenario the sink loses its close acknowledgement.
The producer exits before a new process starts. That process creates only
`ActorStreamRecovery`, reads the original node context from the run checkpoint,
replays the unacknowledged last frame and calls `resume_ready_checkpoint`.
The new process needs no actor connection or separate invocation file.

Authorize the original tenant, deployment, target and consumer before replay.
The receiver must deduplicate by invocation and sequence. An unconfirmed
admission or a missing final frame remains unknown and requires business
reconciliation. Keep the operation binding at least as long as the retry and
recovery window. These fixtures cover a single host with independent processes.

The fixture proves process restart and reconnect idempotency for the adapter.
It does not claim TLS certificate rotation, arbitrary in-flight crash
reconciliation, cross-host fencing, or long-stability coverage.

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 RUSTFLAGS='-C debuginfo=0' \
  cargo test --manifest-path integration/parrot-actor-orchestration/Cargo.toml \
  --offline --all-targets --no-fail-fast
```
