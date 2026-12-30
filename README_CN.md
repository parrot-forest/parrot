<p align="center">
  <img src="assets/logo.jpg" alt="Parrot Actor Framework Logo" width="220" />
</p>

<h1 align="center">Parrot Actor Framework</h1>

<p align="center">
  <strong>多引擎 Rust Actor 框架与跨语言分布式 Wire 1.0 运行时</strong>
</p>

<p align="center">
  <a href="https://central.sonatype.com/artifact/io.github.parrot-forest/parrot-protocol-jvm"><img src="https://img.shields.io/maven-central/v/io.github.parrot-forest/parrot-protocol-jvm?label=parrot-protocol-jvm&color=blue" alt="Maven Central" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-AGPL--3.0--only-orange.svg" alt="License: AGPL-3.0-only" /></a>
  <img src="https://img.shields.io/badge/Rust-Edition%202024-dea584.svg" alt="Rust Edition 2024" />
  <img src="https://img.shields.io/badge/Interop-Rust%20%7C%20JVM%20%7C%20Python%20%7C%20Erlang%20%7C%20C%2B%2B%20%7C%20TS-brightgreen.svg" alt="Polyglot Interop" />
</p>

<p align="center">
  <a href="README.md">English</a> | <strong>简体中文</strong>
</p>

---

## 简介

[开发者手册](documents/README.md) · [架构设计](documents/architecture/README.md) · [API 分级与用法](documents/api/README.md) · [WebSearch 案例](documents/cases/websearch/README.md)。本地浏览器打开 `documents/index.html` 可离线检索公开接口。

**Parrot** 是一个基于 Rust 构建的高性能 Actor 框架，提供统一的 Actor 抽象接口（`parrot-api`）、可插拔的 **Actix** 与 **Thread** 执行引擎、基于 TCP / QUIC mTLS 的 **Wire 1.0** 远程与联邦协议栈，以及覆盖 **Rust、JVM/Scala、Python、Erlang、C++ 与 TypeScript** 的多语言互操作网关。

### 核心特性

- **统一多引擎 Actor 运行时**：面向 `parrot-api` 编写一次 Actor 逻辑，即可无缝运行在 Actix（`ActixActorSystem`）、多线程 Tokio（`ThreadActorSystem`）或引擎中立门面（`ParrotActorSystem`）上；支持单线程非 `Send` 状态的 `LocalActor`。
- **显式监督树与生命周期契约**：同时支持静态强类型与动态 Actor，提供有界子 Actor 监督策略（`OneForOne` / `OneForAll` / `Resume` / `Stop`）、根协作组（`FacadeRootCohort`）、跨引擎 `DeathWatch`、空闲 `receive_timeout` 与带背压的 Actor 流（Streams）。
- **多语言 Wire 1.0 协议**：基于 mTLS TCP 与 QUIC 的远程 `ask` / `tell`，支持二进制 / Protobuf、JSON 与规范 R6RS/R7RS S 表达式（`+datum`）自动内容协商，实现 Rust、JVM、Python、Erlang、C++ 与 TypeScript 之间的多方互通。
- **持久投递与联邦控制面**：内置基于 WAL 落盘的 `CloudProxy`（支持幂等持久提交 ID）、提供线性一致读的持久化 `/system/directory` 目录组，以及有界版本化的 `RESOLVE_Q/R/INVALIDATE` 联邦路由控制面。
- **内建可观测性**：支持 OTLP/HTTP 请求链追踪（`--trace-otlp`）、确定性路由帧录制与本地重放（`parrot-app replay`）以及网关实时巡检工具（`parrot-obs`）。

---

## 架构与仓库结构

| 模块 | 路径 | 职责 |
|---|---|---|
| **核心 Actor API** | `crates/parrot-api`, `crates/parrot-api-derive` | Actor、消息、引用、上下文、监督特质与派生宏 |
| **Actor 运行时** | `crates/parrot`, `crates/parrot-config` | Actix 与 Thread 执行引擎、`ParrotActorSystem` 门面与配置校验 |
| **远程与联邦协议** | `crates/parrot-remote`, `crates/parrot-cpp-tls` | Wire 1.0 协议、TCP/QUIC mTLS 传输、`+datum` 编解码、目录与路由 |
| **应用宿主与节点** | `crates/parrot-app`, `crates/parrot-node` | 声明式应用宿主、`CloudProxy`、Wasm/dylib 插件托管与独立节点入口 |
| **Wasm 与原生 ABI** | `crates/parrot-wasm`, `crates/parrot-abi` | WebAssembly 组件集成与 C ABI 跨语言桥接 |
| **多语言互操作网关** | `interop/{jvm,python,erlang,cpp-lite,typescript-lite}` | 跨语言 Wire 1.0 网关及 `io.github.parrot-forest:parrot-protocol-jvm` |
| **工具与示例应用** | `tools/parrot-obs`, `tools/federation-lab`, `apps/` | 网关观测 CLI/Web、联邦实验台与示例应用 |

---

## 快速开始

### 1. 运行首个 Rust Actor 示例

在本分支编写新 Actor，推荐从[方法式计数器](docs/FIRST-COUNTER.md)开始。使用候选版
`parrot-actor` 并开启 `actor-macros`，用 `#[tell]` 表示只等待接纳，用 `#[ask]` 表示等待回复。
[派生、手写和动态入口](docs/COUNTER-OPTIONS.md)可以在同一系统中继续使用，无需迁移。
公开发布的 0.1.0 尚未包含这组宏。

**可选 Scheme 适配**支持[从 Scheme 启动和调用组件](docs/SCHEME-ENTRY.md)，也支持
[从 Rust 调用 Scheme 过程](docs/SCHEME-MODULES.md)。适配包使用独立的 Cargo 工作区。
接入时参见[双仓检出](docs/SCHEME-CI.md)和[离线安装与回退](docs/SCHEME-RELEASE.md)。
纯 Rust 应用无须安装 VM。

#### 已发布的 Rust 包

在你的 Cargo 项目中直接引入 `parrot-actor`：

```sh
cargo add parrot-actor
```

Cargo 包名为 `parrot-actor`，Rust 代码仍使用 `parrot::`。
从 crates.io 安装时默认使用标准 Tokio。Parrot 会逐个隔离退休回执的观察者，
并在工作线程派发失败时保留待清理对象的所有权。使用 Python 3.11 或更新版本执行
`python3 scripts/check_registry_runtime.py`，可在临时源码副本上运行标准 Tokio 的 Actor 库测试。

**Linux GNU 原生插件**使用标准 Tokio 1.54.2 时，16 项卸载测试中有 7 项出现阻塞。
Cargo 不会把依赖仓库的补丁传递给下游项目。请使用锁定的源码工作区，或在自己的工作区
配置 [Tokio 补丁](vendor/tokio/PARROT_PATCH.md#consumer-integration)。
在 Linux GNU 上执行 `python3 scripts/check_registry_runtime.py --native` 可复测标准版。

原生应用可从已验证的 CI 制品 `parrot-tokio-source` 获取补丁，或从同一版
Parrot 源码执行 `python3 scripts/tokio_patch.py --workspace . --output-dir target/tokio-r1`。
请先核对[补丁版本和摘要](TOKIO_PATCH.md)，再在应用工作区启用补丁并提交锁文件。

或在仓库根目录直接运行内置示例：

```sh
cargo run --locked -p parrot-actor --example quickstart
```

[quickstart.rs](crates/parrot/examples/quickstart.rs) 会在 **Actix** 和 **Thread** 两个引擎上各创建一个计数器 Actor，发送强类型 `ask` 请求校验返回值，并优雅关闭系统：

```text
Actix: count=5
Thread: count=5
```

### 2. 多语言 SDK 依赖（Maven Central / PyPI / npm）

- **JVM / Scala（Maven Central）**：

```xml
<dependency>
  <groupId>io.github.parrot-forest</groupId>
  <artifactId>parrot-protocol-jvm</artifactId>
  <version>0.1.0</version>
</dependency>
```

- **Python（PyPI）**：`pip install parrot-protocol-py`
- **TypeScript / JavaScript（npm）**：`npm install parrot-protocol-lite`

---

## 核心示例索引

| 主题 | 运行命令 | 契约文档 |
|---|---|---|
| 快速入门（Actix + Thread） | `cargo run --locked -p parrot-actor --example quickstart` | [SEMANTIC_CHANGES.md](docs/SEMANTIC_CHANGES.md) |
| 跨引擎 DeathWatch | `cargo run --locked -p parrot-actor --example typed_death_watch` | [DEATH_WATCH.md](docs/DEATH_WATCH.md) |
| 空闲接收超时 | `cargo run --locked -p parrot-actor --example receive_timeout` | [RECEIVE_TIMEOUT.md](docs/RECEIVE_TIMEOUT.md) |
| 背压 Actor 流 | `cargo run --locked -p parrot-actor --example actor_stream` | [STREAMS.md](docs/STREAMS.md) |
| 子 Actor 监督与工厂 | `cargo run --locked -p parrot-actor --example typed_children` | [TYPED_CHILDREN.md](docs/TYPED_CHILDREN.md) |
| 根协作组（OneForAll） | `cargo run --locked -p parrot-actor --example runtime_root_cohort` | [ROOT_COHORTS.md](docs/ROOT_COHORTS.md) |
| 引擎中立与 Local Actor | `cargo run --locked -p parrot-actor --example neutral_runtime` | [ENGINE_MIGRATION_GUIDE.md](docs/ENGINE_MIGRATION_GUIDE.md) |
| 操作超时预算 | `cargo run --locked -p parrot-actor --example operation_timeouts` | [SYSTEM_TIMEOUTS.md](docs/SYSTEM_TIMEOUTS.md) |

更多示例见 [`crates/parrot/examples/`](crates/parrot/examples)。

---

## 构建与测试

### 核心 Rust Workspace

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets \
  --features parrot-app/wasm,parrot-app/dylib,parrot-node/wasm,parrot-node/dylib,parrot-remote/mem \
  -- -D warnings
cargo test --locked --workspace \
  --features parrot-app/wasm,parrot-app/dylib,parrot-node/wasm,parrot-node/dylib,parrot-remote/mem \
  --no-fail-fast
```

### 多语言网关与应用集成门禁

需要准备 JDK 21/Maven、Node/npm、Python 3.11+、Erlang 与 `clang++`（详见 [`Makefile`](Makefile) 与 [docs/RUNTIME_TESTING.md](docs/RUNTIME_TESTING.md)）：

```sh
make test-jvm-gateway
make test-app-host
make test-app-polyglot
```

### 网关实时观测

```sh
make build-probe
./target/debug/parrot-obs status erl=127.0.0.1:19871 ray=127.0.0.1:19873 jvm=127.0.0.1:19872
./target/debug/parrot-obs metrics erl=127.0.0.1:19871 ray=127.0.0.1:19873 jvm=127.0.0.1:19872
```

---

## 文档导航

- **运行时与语义契约**：[语义变更说明](docs/SEMANTIC_CHANGES.md) · [引擎迁移指南](docs/ENGINE_MIGRATION_GUIDE.md) · [应用资源准入](docs/APPLICATION_ADMISSION.md) · [子 Actor 契约](docs/CHILD_ACTORS.md) · [根协作组](docs/ROOT_COHORTS.md)
- **远程、安全与持久化**：[远程安全（mTLS 与鉴权）](docs/REMOTE_SECURITY.md) · [CloudProxy WAL 投递](docs/CLOUD_PROXY.md) · [标准目录服务](docs/STANDARD_DIRECTORY.md) · [JVM 编解码契约](docs/JVM_CODEC_CONTRACT.md) · [TypeScript Lite 契约](docs/TYPESCRIPT_LITE_CONTRACT.md)
- **可观测性与测试**：[可观测性参考](docs/OBSERVABILITY.md) · [带可用性声明的指标采样](docs/MEASURED_METRICS.md) · [运行时测试门禁](docs/RUNTIME_TESTING.md)

---

## Parrot Forest 生态

| 项目 | 定位 |
|---|---|
| **[parrot](https://github.com/parrot-forest/parrot)** | 多引擎 Rust Actor 框架与 Wire 1.0 多语言联邦运行时 *（本仓库）* |
| **[merak](https://github.com/parrot-forest/merak)** | 进程内与集群化的 Java 任务图、持久工作流与 AI Agent 运行时 |
| **[merak-fsm](https://github.com/parrot-forest/merak-fsm)** | 确定性 Java 17 有限状态机库（含 Spring / Scheme / Parrot 适配） |
| **[parrot-scheme-jvm](https://github.com/parrot-forest/parrot-scheme-jvm)** | 面向 JVM 的 R6RS Scheme 解释器、分层字节码沙箱与百万级 Actor 运行时 |
| **[parrot-scheme-rust](https://github.com/parrot-forest/parrot-scheme-rust)** | 面向嵌入式的 `no_std + alloc` Rust R6RS Scheme 字节码虚拟机 |

---

## 更新日志与许可证

- **更新日志**：版本历史与演进摘要见 [CHANGELOG.md](CHANGELOG.md)。
- **许可证**：Parrot 自身源码、示例、测试与文档采用 [AGPL-3.0-only](LICENSE) 开源；第三方组件保留其原始许可，详见 [protocol/contracts/LICENSE_POLICY.md](protocol/contracts/LICENSE_POLICY.md)。
