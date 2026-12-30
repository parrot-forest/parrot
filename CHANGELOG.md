# Changelog

All notable changes to **Parrot Actor Framework** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- With the `postgres` feature, ProviderRouter supports shared reservations,
  per-run usage and independent bill reconciliation. Install
  `PROVIDER_USAGE_SCHEMA` before opting in. Drain prior in-memory writers first.
  A pending request must be reconciled before retiring the database scope.
- **Polyglot S-Expression (`+datum`) Wire Negotiation**:
  - Canonical R6RS/R7RS S-expression codecs in Rust (`crates/parrot-remote/src/sexpr.rs`), Python (`interop/python`), Erlang (`interop/erlang`), and JVM (`interop/jvm`).
  - Automatic `+datum` content-type negotiation across the Parrot Wire 1.0 remote gateway and cross-language interop adapters.
- **Maven Central Publication (`parrot-protocol-jvm`)**:
  - Published `io.github.parrot-forest:parrot-protocol-jvm:0.1.0` with signed artifacts, sources, and Javadocs.
  - Added GitHub Actions tag-triggered Maven Central release workflow (`.github/workflows/release-maven-central.yml`).
- **Typed & Local Actor Capabilities**:
  - Static typed lifecycle (`#[ParrotTypedActor(msgs(...), lifecycle)]`) and thread-confined non-`Send` actors (`#[ParrotTypedActor(msgs(...), local)]` with `LocalTypedReceive` / `LocalTypedLifecycle`).
  - Engine-neutral `LocalActor` root and child factories (`runtime.local_runtime()`, `context.local_spawner()`).
  - Native root cohorts (`FacadeRootCohort`) with shared OneForAll reconstruction across typed, dynamic, and Actix Local members.
- **Persistence, Directory & Observability**:
  - `CloudProxy` WAL-backed persistent delivery component with optional idempotent durable submission IDs.
  - Persistent `directory` role (`/system/directory`) with linearizable reads and `RESOLVE_Q/R/INVALIDATE` federation route control plane.
  - OTLP/HTTP request-chain tracing (`run --trace-otlp`), routed wire capture/replay (`parrot-app replay`), and availability-annotated measured metrics (`docs/MEASURED_METRICS.md`).

### Changed

- Memory and file timer claims use the store clock for lease validity.
  The query cutoff only selects due records. Empty owners, zero TTLs and
  overflowing expirations are rejected. Legacy reads preserve live claims.
  File stores fence stale receipts after interrupted cleanup and timer reuse.
- Declared workflow timers now use separate delivery keys on each loop
  visit, even while a previous claim is awaiting acknowledgement. Explicit
  timer nodes keep their legacy keys unless configured with `timer_scope = "step"`.
- Workflow validation now resolves declared resources before checking graph
  edges. Generated HumanTask nodes use step-scoped task ids. Complete them
  using the returned wait key. Handwritten nodes retain fixed ids unless
  configured with `task_scope = "step"`. Version the flow before redeploying.
- Workflow approvals now bind the original step and output schema. Memory and
  file stores validate decisions before advancing the version. Finish pending
  approvals and resume their workflows before upgrading. Older files still
  support direct task operations, but records without a step binding cannot
  authorize workflow recovery. Use the same frozen schema registry on restart.
- Memory and file approvals reject blank actors, expired decisions and version
  overflow. File approvals check deadlines again at publication. Scoped file
  approvals and event inboxes also check tenant and workflow identity.
- Compensation now checks both the stack and projection namespace before reading,
  saving or dispatching work. Scoped file stores enforce run bindings for legacy
  operations too. Shared custom stores should implement the new context checks.
- Subflow stores and replay now reject mismatched child identities, incomplete
  terminal records and inconsistent metering. Scoped file stores check the
  parent namespace. Older completed records without step counts remain readable.
- Memory, file and PostgreSQL compensation stores reject changes to the
  original cause, earlier attempts, impossible failure histories and conflicting
  terminal writes. Replaying a terminal projection preserves its first timestamp.
- Workflow manual compensation reports retain the failed node and reason on
  replay from sealed memory, file and PostgreSQL ledgers. The stored format
  is unchanged. Custom stacks may implement `terminal_failures` to recover
  node identities. Legacy reason-only records retain the `persisted` label.
- Memory and file idempotency stores now reject key-only writes and releases
  against token-owned claims with `Fenced`. Replaying a different result returns
  `Conflict`. Drain older file writers before upgrading. Existing unmarked
  claims remain token-owned. Let abandoned claims expire and reclaim them before
  continuing. For work that can be reassigned, retain the token from
  `claim_lease` and use `put_lease` or `release_lease`.
- Migrated repository and Maven coordinates under the [`parrot-forest`](https://github.com/parrot-forest) GitHub organization.
- Updated `ask` / `tell` admission semantics, bounded child supervision (`OneForOne` / `OneForAll` / `Resume`), and system-level operation timeout budgets (see [docs/SEMANTIC_CHANGES.md](docs/SEMANTIC_CHANGES.md)).

## [0.1.0] - 2026-12-16

### Added
- Core Rust actor framework (`parrot-api`, `parrot-api-derive`, `parrot`, `parrot-config`) supporting Actix and Thread runtimes with a unified `ParrotActorSystem` facade.
- Remote protocol stack (`parrot-remote`, `parrot-app`, `parrot-node`, `parrot-wasm`, `parrot-abi`) with TCP/QUIC mTLS transport and pluggable component hosting.
- Multi-language interoperability gateways (`interop/jvm`, `interop/python`, `interop/erlang`, `interop/cpp-lite`, `interop/typescript-lite`).
- DeathWatch, receive-timeout, backpressured actor streams, child supervision trees, and observability tools (`parrot-obs`).
