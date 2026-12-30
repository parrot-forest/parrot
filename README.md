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

[Chinese developer handbook](documents/README.md) · [Architecture](documents/architecture/README.md) · [API stability and usage](documents/api/README.md) · [WebSearch case study](documents/cases/websearch/README.md). Open `documents/index.html` locally for the searchable reference.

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

For a new actor on this branch, start with the [method-based counter](docs/FIRST-COUNTER.en.md).
Enable `actor-macros` on the candidate `parrot-actor` package. Use `#[tell]` for
admission and `#[ask]` for a reply. Existing [derived, manual and dynamic
actors](docs/COUNTER-OPTIONS.md) can share the same system without migration.
The public 0.1.0 release predates these macros.

**Optional Scheme integration.** [Run Scheme as the host](docs/SCHEME-ENTRY.md)
or [call a Scheme procedure from Rust](docs/SCHEME-MODULES.md). The adapter
lives in a separate Cargo workspace. See the [two-repository setup](docs/SCHEME-CI.md)
and [offline installation and rollback](docs/SCHEME-RELEASE.md).
Rust-only applications need no VM.

#### Published Rust package

Add `parrot-actor` to your Cargo project:

```sh
cargo add parrot-actor
```

The Cargo package is `parrot-actor`. Rust imports still use `parrot::`.
Registry consumers use standard Tokio. Parrot isolates retirement receipt
observers and retains ownership of pending cleanup if worker dispatch fails.
Run `python3 scripts/check_registry_runtime.py` with Python 3.11+ to test the
Actor library against registry Tokio in a temporary source snapshot.

**Linux GNU native plugins** require special care. With registry Tokio 1.54.2,
seven of sixteen native finalizer tests stalled during unload. Cargo does not
propagate a dependency's workspace patch. Use the locked workspace or configure
the [Tokio patch](vendor/tokio/PARROT_PATCH.md#consumer-integration) in your own
workspace. Reproduce the registry check with
`python3 scripts/check_registry_runtime.py --native` on Linux GNU.

For native deployments obtain the `parrot-tokio-source` CI artifact or run
`python3 scripts/tokio_patch.py --workspace . --output-dir target/tokio-r1`
from the matching checkout. Verify the [release digest and application lock](TOKIO_PATCH.md).

Unix components must define `PARROT_ABI_META` in the component image. Hooks may
delegate to trusted dependencies. Static scanning covers the component itself.
Review its dependencies before loading, since initializers can execute before
metadata validation. From a checkout with history, run
`python3 scripts/check_native_upgrade.py --release` to build the frozen ABI v1
fixture at `614aec05`, upgrade to the current plugin and reload the old image.
This checks a synchronous, drained rollback with fresh instances. It does not
transfer application state or qualify other binaries or compiler versions.

Or run the built-in quickstart directly from the repository root:

```sh
cargo run --locked -p parrot-actor --example quickstart
```

The [quickstart example](crates/parrot/examples/quickstart.rs) creates a counter actor on both the **Actix** and **Thread** engines, sends typed `ask` requests, verifies replies, and performs a clean shutdown:

```text
Actix: count=5
Thread: count=5
```

### 2. Polyglot SDK Dependencies (Maven Central / PyPI / npm)

- **JVM / Scala (Maven Central)**:

```xml
<dependency>
  <groupId>io.github.parrot-forest</groupId>
  <artifactId>parrot-protocol-jvm</artifactId>
  <version>0.1.0</version>
</dependency>
```

- **Python (PyPI)**: `pip install parrot-protocol-py`
- **TypeScript / JavaScript (npm)**: `npm install parrot-protocol-lite`

---

## Core Examples

| Topic | Command | Contract Doc |
|---|---|---|
| Quickstart (Actix + Thread) | `cargo run --locked -p parrot-actor --example quickstart` | [SEMANTIC_CHANGES.md](docs/SEMANTIC_CHANGES.md) |
| Cross-Engine DeathWatch | `cargo run --locked -p parrot-actor --example typed_death_watch` | [DEATH_WATCH.md](docs/DEATH_WATCH.md) |
| Idle Receive Timeout | `cargo run --locked -p parrot-actor --example receive_timeout` | [RECEIVE_TIMEOUT.md](docs/RECEIVE_TIMEOUT.md) |
| Backpressured Actor Streams | `cargo run --locked -p parrot-actor --example actor_stream` | [STREAMS.md](docs/STREAMS.md) |
| Child Supervision & Factories | `cargo run --locked -p parrot-actor --example typed_children` | [TYPED_CHILDREN.md](docs/TYPED_CHILDREN.md) |
| Root Cohorts (OneForAll) | `cargo run --locked -p parrot-actor --example runtime_root_cohort` | [ROOT_COHORTS.md](docs/ROOT_COHORTS.md) |
| Engine-Neutral & Local Actors | `cargo run --locked -p parrot-actor --example neutral_runtime` | [ENGINE_MIGRATION_GUIDE.md](docs/ENGINE_MIGRATION_GUIDE.md) |
| Operation Timeouts | `cargo run --locked -p parrot-actor --example operation_timeouts` | [SYSTEM_TIMEOUTS.md](docs/SYSTEM_TIMEOUTS.md) |

Browse all runnable examples under [`crates/parrot/examples/`](crates/parrot/examples).

---

### Rust usage and runtime contracts

1. Derive `Message` with `#[message(result = "...")]` on each message. The example uses separate `u32` and `String` result types.
2. Bind the chosen engine as `__parrot_engine`, and derive `ParrotActor` with `#[ParrotActor(engine = "actix")]` or `#[ParrotActor(engine = "thread")]`. The context type is specific to that engine.
3. Handle `BoxedMessage` by downcasting it to a concrete message and returning a boxed result. The typed `ask` interface checks and extracts the message's declared result type.
4. On Actix, use `actix::System::new().block_on(...)`. The example selects `async_handler = true`; the derive also requires a synchronous `handle_message_engine` method, which that mode bypasses. A thread-only application can use `#[tokio::main]`.
5. Create the engine system (`ActixActorSystem::new().await` or `ThreadActorSystem::shared(...)`), spawn with `EmptyConfig`, await each request, and explicitly shut down the system. The thread `shared` constructor installs the internal weak reference required by actor contexts.

`ask(...).await` waits for a reply and reports errors. `tell(...).await` waits for admission and reports rejection; successful admission does not confirm handler completion or durable delivery. Dropping the `tell` future before polling it sends nothing. See [semantic changes](docs/SEMANTIC_CHANGES.md) before migrating older examples or applications.

`ThreadActorRef` also exposes an inherent `ask(BoxedMessage)` method. The quickstart uses `ActorRefExt::ask(&actor, message)` on that reference to select the shared typed interface explicitly; importing the trait alone does not override an inherent method.

For static typed actors, [typed_death_watch.rs](crates/parrot/examples/typed_death_watch.rs) shows a Thread watcher observing an Actix actor through a different entry protocol. Run `cargo run --locked -p parrot-actor --example typed_death_watch`; see the [DeathWatch contract](docs/DEATH_WATCH.md) for bounded delivery, cancellation, and lifecycle semantics.

Dynamic actors can receive idle events on either engine. Run `cargo run --locked -p parrot-actor --example receive_timeout`; see the [receive-timeout contract](docs/RECEIVE_TIMEOUT.md) for activity reset, cancellation, bounded delivery and independence from ask deadlines.

Stream callbacks now run through real serial actor dispatch on both engines. Run `cargo run --locked -p parrot-actor --example actor_stream`; the [stream contract](docs/STREAMS.md) covers custom handlers, processing backpressure, shared task quotas and disposal.

Managed contexts can create owned child actors on either engine. Run `cargo run --locked -p parrot-actor --example child_actors`; the [child actor contract](docs/CHILD_ACTORS.md) explains initialization, bounded admission, recursive disposal and executed failure policies. Run `cargo run --locked -p parrot-actor --example child_supervision` for OneForAll Stop on both engines. For child OneForOne reconstruction, run `cargo run --locked -p parrot-actor --example child_factory` (Thread) or `cargo run --locked -p parrot-actor --example actix_child_factory` (Actix). Run `cargo run --locked -p parrot-actor --example group_restart` for coordinated child OneForAll reconstruction on both engines; see the [group recovery contract](docs/GROUP_RECOVERY.md). Managed dynamic handlers now support Resume. Static typed instances also support explicit Stop／Resume; run `cargo run --locked -p parrot-actor --example typed_supervision` and see the [static typed supervision contract](docs/TYPED_SUPERVISION.md). Thread and Actix static root factories now support bounded reconstruction through original typed references; run `cargo run --locked -p parrot-actor --example typed_factory`. Thread and Actix static parents now create owned typed child instances through a generation-owned context; run `cargo run --locked -p parrot-actor --example typed_children` and see the [typed child contract](docs/TYPED_CHILDREN.md). Static child factories now inherit or override the parent policy and support coordinated OneForAll reconstruction; run `cargo run --locked -p parrot-actor --example typed_child_factory`. Static parents can Resume child escalation without abandoning their pending init or handler; run `cargo run --locked -p parrot-actor --example typed_escalation_resume`. Dynamic parents now also preserve their in-flight execution on escalation Resume across Thread schedulers and Actix async/synchronous entry points; run `cargo run --locked -p parrot-actor --example dynamic_escalation_resume`. Failed initialization cannot be activated by Resume.

Thread and Actix support explicit groups of parentless roots, including dynamic/static factories and supplied instances. The engine-neutral runtime and facade expose the same groups; Actix groups also admit Local factories. Run `cargo run --locked -p parrot-actor --example runtime_root_cohort` for shared OneForAll reconstruction through original references. See [root groups](docs/ROOT_COHORTS.md) for registration, shared restart budgets, recovery barriers and actual retirement.

`ParrotActorSystem::start(config).await` creates a facade with a managed default Thread engine and applies its Guardian settings. `with_thread`/`with_actix` select native settings explicitly; `new` creates an empty registry for externally supplied engines. Run `cargo run --locked -p parrot-actor --example facade_guardian` for actual shared recovery through the facade.

Facade-owned engines apply creation, message execution and shutdown budgets from `ActorSystemConfig.timeouts`. Run `cargo run --locked -p parrot-actor --example operation_timeouts` for actual handler cancellation and state-preserving Resume. See [system timeout semantics and current boundaries](docs/SYSTEM_TIMEOUTS.md); synchronous native code cannot be preempted.

Thread and Actix root factories register before construction, bound constructor concurrency and retain cleanup ownership through timeout. Run `cargo run --locked -p parrot-actor --example factory_actors` (Thread) or `cargo run --locked -p parrot-actor --example actix_root_factory` (Actix); see the [factory contract](docs/FACTORY_ACTORS.md).

For call-time admission of dynamic Thread instances, `try_spawn_typed_with_config` returns original inputs on overload and retains accepted creation capacity through cancelled cleanup. Run `cargo run --locked -p parrot-actor --example bounded_instance_creation`; see [instance admission](docs/INSTANCE_CREATION_ADMISSION.md) for the opt-in limit and remaining ownership boundaries.

For engine-neutral async actors, run `cargo run --locked -p parrot-actor --example neutral_runtime` (instances, factories and parent-owned children). Run `cargo run --locked -p parrot-actor --example facade_runtime` for the existing facade with native and application-defined runtimes, named creation, actual lookup and shared shutdown. See the [engine migration guide](docs/ENGINE_MIGRATION_GUIDE.md) for selection, replacement, cancellation and capability boundaries.

For static protocols, `ParrotActorSystem::spawn_typed` and `spawn_typed_factory`
return the native `TypedActorRef` on Thread or Actix. Named `_on` variants and
explicit supervision variants capture the selected engine before polling,
including nested facades; messages keep their concrete typed mailbox. See
[static facade creation](docs/ENGINE_MIGRATION_GUIDE.md#static-protocols-through-the-facade).
The matching `spawn_typed_single*` methods use the existing single-protocol
adapter. `native_root_cohort` / `native_root_cohort_on` create a
`FacadeRootCohort` accepting typed and dynamic members, plus Actix Local members,
under one native policy and recovery barrier. See [root groups](docs/ROOT_COHORTS.md).

More examples live in [crates/parrot/examples](crates/parrot/examples). Some are interactive or require services; they are not all finite smoke tests. The [websearch application](apps/websearch/README.md) has a separate build and integration workflow.

The application runner can explicitly record incoming request chains and export them over OTLP/HTTP with `run --trace-otlp <https-url>`. It checks delivery and loss counts during shutdown; see [application tracing](docs/APP_TRACE_INGRESS.md) for options and the supported capture boundary.

For persistent delivery, the application host provides a [CloudProxy component](docs/CLOUD_PROXY.md) with a [manifest example](crates/parrot-app/examples/cloud-proxy.app.toml). Its acceptance reply follows WAL sync; remote completion and transactional receiver state are separate guarantees. Optional [durable submission IDs](docs/IDEMPOTENT_SUBMISSIONS.md) preserve the original sequence across acceptance-reply loss, ACK cleanup, and restart.

- `interop/`: JVM/Scala, Erlang, Python, C ABI, and TypeScript protocol implementations and adapters, with different capability levels. See the [TypeScript lite connection contract](docs/TYPESCRIPT_LITE_CONTRACT.md) for supported transports, explicit pb/bin payload negotiation, deadlines and limits. TS messaging takes caller-encoded bytes; the crawler example selects bin for the JVM gateway. See the [JVM codec contract](docs/JVM_CODEC_CONTRACT.md) for scalar/protobuf compatibility and the real Rust/JVM gate.

## Building & Testing

The [runtime test gate](docs/RUNTIME_TESTING.md) runs the complete `parrot-actor` package in default/legacy envelope modes and debug/release profiles. It discovers new tests automatically and includes strict lint; CI configures all four combinations on Linux and macOS.

Full workspace tests require Node/npm, a C++ compiler (`clang++` by default), Java 21/Maven, Erlang, and an activated CPython 3.11 environment. Prepare the real gateway and crawler business artifacts from the current checkout first:

```sh
export CARGO_BUILD_JOBS=2
python3 scripts/check_workspace_lockfiles.py
npm ci --prefix interop/typescript-lite
sh deploy/images/install-ray.sh
python3 -m pip install --no-deps -e ./interop/python
rustup target add wasm32-unknown-unknown
cargo install wasm-tools --version 1.261.0 --locked
make prepare-workspace-tests

cargo fmt --all --check
cargo clippy --locked --workspace --all-targets --features parrot-app/wasm,parrot-app/dylib,parrot-node/wasm,parrot-node/dylib,parrot-remote/mem -- -D warnings
cargo test --locked --workspace --features parrot-app/wasm,parrot-app/dylib,parrot-node/wasm,parrot-node/dylib,parrot-remote/mem --no-fail-fast
cargo run --locked -p parrot-actor --example quickstart
```

Use `make prepare-workspace-tests RELEASE=1` before invoking Cargo in release mode.
The workspace modes of `make test` and `scripts/run_tests.sh` prepare these artifacts
automatically. Set `PARROT_PREPARE_CRAWLER=0` only when reusing a complete debug
build of the same checkout with the shell script.

Every source workspace includes its `Cargo.lock`, including standalone Wasm applications, POCs, benchmarks and fixtures. The lockfile check discovers workspace roots through Cargo and rejects missing or Git-ignored locks. The dependency security gate uses the same discovery before auditing them.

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
