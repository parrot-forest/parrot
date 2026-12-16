<p align="center">
  <img src="assets/logo.jpg" alt="Parrot Actor Framework Logo" width="220" />
</p>

<h1 align="center">Parrot Actor Framework</h1>

<p align="center">
  <strong>A Polyglot, Multi-Engine Rust Actor Runtime & Distributed Wire Protocol</strong>
</p>

<p align="center">
  <a href="https://central.sonatype.com/artifact/io.github.parrot-forest/parrot-protocol-jvm"><img src="https://img.shields.io/maven-central/v/io.github.parrot-forest/parrot-protocol-jvm?label=parrot-protocol-jvm&color=blue" alt="Maven Central" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-AGPL--3.0--only-orange.svg" alt="License: AGPL-3.0-only" /></a>
  <img src="https://img.shields.io/badge/Rust-Edition%202024-dea584.svg" alt="Rust Edition 2024" />
  <img src="https://img.shields.io/badge/Interop-Rust%20%7C%20JVM%20%7C%20Python%20%7C%20Erlang%20%7C%20C%2B%2B%20%7C%20TS-brightgreen.svg" alt="Polyglot Interop" />
</p>

<p align="center">
  <strong>English</strong> | <a href="README_CN.md">简体中文</a>
</p>

---

## Overview

**Parrot** is a Rust actor framework providing a unified actor abstraction (`parrot-api`), pluggable **Actix** and **Thread** execution engines, a secure **Wire 1.0** remote/federation protocol over TCP and QUIC, and polyglot gateways spanning **Rust, JVM/Scala, Python, Erlang, C++, and TypeScript**.

### Key Features

- **Unified Multi-Engine Actor Runtime**: Write actors once against `parrot-api` and run them on Actix (`ActixActorSystem`), multi-threaded Tokio (`ThreadActorSystem`), or an engine-neutral runtime facade (`ParrotActorSystem`), including thread-confined `LocalActor` support for non-`Send` state.
- **Explicit Supervision & Lifecycle Contracts**: Typed and dynamic actors with bounded child supervision (`OneForOne`, `OneForAll`, `Resume`, `Stop`), `FacadeRootCohort` root groups, `DeathWatch`, idle `receive_timeout`, and backpressured actor streams.
- **Polyglot Wire 1.0 Protocol**: Remote `ask`/`tell` over mTLS TCP and QUIC with binary/Protobuf, JSON, and canonical R6RS/R7RS S-expression (`+datum`) content negotiation across Rust, JVM, Python, Erlang, C++, and TypeScript gateways.
- **Durable Delivery & Federation Control Plane**: WAL-backed `CloudProxy` with idempotent durable submission IDs, persistent `/system/directory` groups with linearizable reads, and bounded `RESOLVE_Q/R/INVALIDATE` federation routing.
- **Built-in Observability**: OTLP/HTTP request-chain tracing (`--trace-otlp`), deterministic routed wire capture & replay (`parrot-app replay`), and live gateway probing (`parrot-obs`).

---

## Architecture & Repository Layout

| Component | Path | Responsibility |
|---|---|---|
| **Core Actor API** | `crates/parrot-api`, `crates/parrot-api-derive` | Actor, message, reference, context, supervision traits, and procedural macros |
| **Actor Runtimes** | `crates/parrot`, `crates/parrot-config` | Actix & Thread engines, `ParrotActorSystem` facade, configuration validation |
| **Remote & Federation** | `crates/parrot-remote`, `crates/parrot-cpp-tls` | Wire 1.0 protocol, TCP/QUIC mTLS transports, `+datum` S-expr codec, directory/routing |
| **App Host & Node** | `crates/parrot-app`, `crates/parrot-node` | Declarative app runner, `CloudProxy`, Wasm/dylib plugin hosting, standalone node |
| **Wasm & Native ABI** | `crates/parrot-wasm`, `crates/parrot-abi` | WebAssembly component integration and C ABI bridge |
| **Polyglot Interop** | `interop/{jvm,python,erlang,cpp-lite,typescript-lite}` | Cross-language Wire 1.0 gateways & `io.github.parrot-forest:parrot-protocol-jvm` |
| **Tools & Apps** | `tools/parrot-obs`, `tools/federation-lab`, `apps/` | Gateway observability CLI/Web, federation testbed, sample applications |

---

## Quick Start

### 1. Run Your First Rust Actors

From the repository root:

```sh
cargo run --locked -p parrot --example quickstart
```

The [quickstart example](crates/parrot/examples/quickstart.rs) creates a counter actor on both the **Actix** and **Thread** engines, sends typed `ask` requests, verifies replies, and performs a clean shutdown:

```text
Actix: count=5
Thread: count=5
```

> **Note for external Cargo consumers**: Cargo does not inherit `[patch.crates-io]` from path/git dependencies. Downstream workspaces depending on `parrot`, `parrot-api`, or `parrot-remote` via path/git should pin this repository's patched Tokio (`tokio = { path = "path/to/parrot/vendor/tokio" }`). See [vendor/tokio/PARROT_PATCH.md](vendor/tokio/PARROT_PATCH.md).

### 2. JVM Gateway Dependency (Maven Central)

To host JVM/Scala/Merak components on a Parrot Wire 1.0 gateway:

```xml
<dependency>
  <groupId>io.github.parrot-forest</groupId>
  <artifactId>parrot-protocol-jvm</artifactId>
  <version>0.1.0</version>
</dependency>
```

---

## Core Examples

| Topic | Command | Contract Doc |
|---|---|---|
| Quickstart (Actix + Thread) | `cargo run --locked -p parrot --example quickstart` | [SEMANTIC_CHANGES.md](docs/SEMANTIC_CHANGES.md) |
| Cross-Engine DeathWatch | `cargo run --locked -p parrot --example typed_death_watch` | [DEATH_WATCH.md](docs/DEATH_WATCH.md) |
| Idle Receive Timeout | `cargo run --locked -p parrot --example receive_timeout` | [RECEIVE_TIMEOUT.md](docs/RECEIVE_TIMEOUT.md) |
| Backpressured Actor Streams | `cargo run --locked -p parrot --example actor_stream` | [STREAMS.md](docs/STREAMS.md) |
| Child Supervision & Factories | `cargo run --locked -p parrot --example typed_children` | [TYPED_CHILDREN.md](docs/TYPED_CHILDREN.md) |
| Root Cohorts (OneForAll) | `cargo run --locked -p parrot --example runtime_root_cohort` | [ROOT_COHORTS.md](docs/ROOT_COHORTS.md) |
| Engine-Neutral & Local Actors | `cargo run --locked -p parrot --example neutral_runtime` | [ENGINE_MIGRATION_GUIDE.md](docs/ENGINE_MIGRATION_GUIDE.md) |
| Operation Timeouts | `cargo run --locked -p parrot --example operation_timeouts` | [SYSTEM_TIMEOUTS.md](docs/SYSTEM_TIMEOUTS.md) |

Browse all runnable examples under [`crates/parrot/examples/`](crates/parrot/examples).

---

## Building & Testing

### Core Rust Workspace

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets \
  --features parrot-app/wasm,parrot-app/dylib,parrot-node/wasm,parrot-node/dylib,parrot-remote/mem \
  -- -D warnings
cargo test --locked --workspace \
  --features parrot-app/wasm,parrot-app/dylib,parrot-node/wasm,parrot-node/dylib,parrot-remote/mem \
  --no-fail-fast
```

### Polyglot Gateway & Application Gates

Requires JDK 21/Maven, Node/npm, Python 3.11+, Erlang, and `clang++` (see [`Makefile`](Makefile) and [docs/RUNTIME_TESTING.md](docs/RUNTIME_TESTING.md)):

```sh
make test-jvm-gateway
make test-app-host
make test-app-polyglot
```

### Live Gateway Observability

```sh
make build-probe
./target/debug/parrot-obs status erl=127.0.0.1:19871 ray=127.0.0.1:19873 jvm=127.0.0.1:19872
./target/debug/parrot-obs metrics erl=127.0.0.1:19871 ray=127.0.0.1:19873 jvm=127.0.0.1:19872
```

---

## Documentation

- **Runtime & Semantics**: [Semantic Changes](docs/SEMANTIC_CHANGES.md) · [Engine Migration Guide](docs/ENGINE_MIGRATION_GUIDE.md) · [Application Resource Admission](docs/APPLICATION_ADMISSION.md) · [Child Actors](docs/CHILD_ACTORS.md) · [Root Cohorts](docs/ROOT_COHORTS.md)
- **Remote, Security & Durability**: [Remote Security (mTLS & AuthZ)](docs/REMOTE_SECURITY.md) · [CloudProxy WAL Delivery](docs/CLOUD_PROXY.md) · [Standard Directory](docs/STANDARD_DIRECTORY.md) · [JVM Codec Contract](docs/JVM_CODEC_CONTRACT.md) · [TypeScript Lite Contract](docs/TYPESCRIPT_LITE_CONTRACT.md)
- **Observability & Testing**: [Observability Reference](docs/OBSERVABILITY.md) · [Measured Metrics](docs/MEASURED_METRICS.md) · [Runtime Test Gate](docs/RUNTIME_TESTING.md)

---

## Parrot Forest Ecosystem

| Project | Description |
|---|---|
| **[parrot](https://github.com/parrot-forest/parrot)** | Multi-engine Rust Actor framework & Wire 1.0 polyglot runtime *(this repo)* |
| **[merak](https://github.com/parrot-forest/merak)** | In-process & clustered Java task-graph, durable workflow & Agent runtime |
| **[merak-fsm](https://github.com/parrot-forest/merak-fsm)** | Deterministic Java 17 finite state machine library with Spring, Scheme & Parrot adapters |
| **[parrot-scheme-jvm](https://github.com/parrot-forest/parrot-scheme-jvm)** | R6RS Scheme VM for the JVM with tiered bytecode security & 1M+ Actor runtime |
| **[parrot-scheme-rust](https://github.com/parrot-forest/parrot-scheme-rust)** | Embeddable `no_std + alloc` Rust R6RS Scheme bytecode VM with slice scheduling |

---

## Changelog & License

- **Changelog**: See [CHANGELOG.md](CHANGELOG.md) for release history and milestone notes.
- **License**: Parrot's own source code, examples, tests, and documentation are licensed under [AGPL-3.0-only](LICENSE). Third-party components retain their original licenses; see [protocol/contracts/LICENSE_POLICY.md](protocol/contracts/LICENSE_POLICY.md).
