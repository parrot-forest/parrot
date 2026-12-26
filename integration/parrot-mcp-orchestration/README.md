# Parrot MCP orchestration consumer

This external fixture consumes the public `HttpTransport`, `McpSession` and
`McpFactProvider` APIs against a real loopback HTTP server. It covers structured
fact projection and a disconnect after tool dispatch, which must remain an
explicit retryable `Unknown` result.

```sh
cargo test --locked --manifest-path integration/parrot-mcp-orchestration/Cargo.toml --all-targets
cargo clippy --locked --manifest-path integration/parrot-mcp-orchestration/Cargo.toml --all-targets -- -D warnings
```
