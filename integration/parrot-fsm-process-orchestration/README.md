# FSM orchestration process-federation fixture

This external consumer hosts `FsmServiceActor` behind a real TCP
`RemoteActorSystem` in a separate process. The orchestration side reconnects to
a restarted target and replays the same event id through a persistent gateway
ledger. The ledger returns the original Wire reply, so the operation remains
idempotent across process restart. The target uses `parrot-fsm-core::FilePersistence`
for the instance snapshot, so the post-restart read proves the committed state
and version were recovered independently of the reply ledger. The reconnecting
source also uses a newly issued client certificate signed by the same test CA,
covering a rolling client-certificate rotation at the transport boundary.

The Decision case uses `FsmProbabilityBackend`, `DurableFsmBackend` and a
file-backed operation ledger. It runs an exact 3/10 and 7/10 split twice
against separate mTLS targets. Each generation uses a fresh client ledger.
After shutdown it reopens that ledger, checks the offline result and rejects
a different policy version under the original key. The test inspects the Wire
budget and compares the complete result, including the replay digest.

The fixture covers the public `FsmNode -> DynEngineBackend -> RemoteFsmClient`
path. The certificate rotation and snapshot checks are local conformance
fixtures. They do not claim cross-host CA/key distribution, production Durable
Service fencing, in-flight crash reconciliation, effect/outbox recovery, or
long-stability coverage.

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 RUSTFLAGS='-C debuginfo=0' \
  cargo test --manifest-path integration/parrot-fsm-process-orchestration/Cargo.toml \
  --offline --all-targets --no-fail-fast
```
