# Parrot MCP orchestration consumer

This external fixture consumes the public `HttpTransport`, `McpSession` and
`McpFactProvider` APIs against a real loopback HTTP server. It covers structured
fact projection and a disconnect after tool dispatch, which must remain an
explicit retryable `Unknown` result.

## Journal recovery

The opt-in `McpFactProvider::with_durable_recovery` route pins a fact tool,
its grant and a distinct read-only status tool. Supply an `AtomicEventStore`
with a tenant-scoped client and a full business `DurableNamespace`. Use
the same scope and idempotency key on recovery. Request IDs may change.
The route supplies `operation_id` and `original_request_id` alongside the
normal fact arguments. Both tools must return an MCP structured result
with the echoed operation ID and one of these statuses.

| Status | Extra fields | Behavior |
| --- | --- | --- |
| `completed` | Nonempty `source_version` and typed `value` | Commit before returning the fact |
| `pending` or `not_found` | None | Return Unknown and query again with the same key |

The fixture runs three client processes against one persistent journal.
The server receives the original invocation and drops its response. The
second client issues only a status query. After shutdown, the third client
replays the bytes without initializing a session. This is a Parrot-specific
receipt convention using the existing MCP session, scoped to loopback HTTP.
It requires a target that implements read-only lookup and key-based deduplication.
It does not establish cross-host availability or standard JSON-RPC interoperability.

```sh
cargo test --locked --manifest-path integration/parrot-mcp-orchestration/Cargo.toml --all-targets
cargo clippy --locked --manifest-path integration/parrot-mcp-orchestration/Cargo.toml --all-targets -- -D warnings
```
