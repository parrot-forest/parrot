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

Run it with:

```sh
cargo build --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --bin durable_service
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --all-targets --no-fail-fast
cargo clippy --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --all-targets -- -D warnings
```

The loopback TCP transport and file backend are conformance references. A production company service
must implement the same request/response and transaction semantics over an authenticated RPC transport.
