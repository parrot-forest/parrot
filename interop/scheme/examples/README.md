# Parrot × `parrot-scheme-rust` 全维度交叉可运行示例集

所有示例均支持在 `parrot/interop/scheme` 目录下直接离线运行（`cargo run --example <name> --offline`）。

| 示例 | 覆盖维度 | 运行命令 |
| :--- | :--- | :--- |
| `01_scheme_as_actor_handler` | **Scheme 作为真实 Parrot Thread Actor 处理语言**：`ParrotSchemeActor`、生命周期钩子、`actor-reply`、`Command` 代次与 `Failure` 快照 | `cargo run --example 01_scheme_as_actor_handler --offline` |
| `02_rust_scheme_bidirectional` | **Rust ↔ Scheme 双向闭环**：真实 `ThreadActorSystem` 上 Rust `ParrotTypedActor` 与 `ParrotSchemeActor` 互调、`ParrotSystemBackend`、`typed_ask` 与 JSON 元数据导出 | `cargo run --example 02_rust_scheme_bidirectional --offline` |
| `03_pure_scheme_host_app` | **纯 Scheme 零 Rust 启动**：`SchemeActorLauncher` + `examples/scripts/pure-scheme-app.ss` + `app-manifest.sexp` | `cargo run --example 03_pure_scheme_host_app --offline` |
| `04_mode_a_component_deploy` | **Mode A 声明式部署**：L0 `.sexp` 清单部署、就绪探测、SHA-256 校验蓝绿热升级与优雅 `drain` | `cargo run --example 04_mode_a_component_deploy --offline` |
| `05_mode_b_multi_library_domain` | **Mode B 多库组合 + 领域扩展**：`AdmittedLibrarySet` 封闭多库图 + 模拟 `(merak graph)` / `(merak fsm)` 原生库 + 多参 `procedure_multi` | `cargo run --example 05_mode_b_multi_library_domain --offline` |
| `06_heterogeneous_bytes_and_datum` | **异构组件 + `+datum` 协议**：`bytes_actor` 桥接 Wasm/Dylib/远端二进制 Actor + `PortableSExpr1` + `golden-vectors.sexp` 往返 | `cargo run --example 06_heterogeneous_bytes_and_datum --offline` |
| `07_config_dsl_and_restricted_eval` | **配置 DSL + `/user/parrot-eval`**：JSON / L0 `.sexp` / L1 `.ss` 同构 `content_sha256` + 防注入结构化 `call_value` 远程受限求值 | `cargo run --example 07_config_dsl_and_restricted_eval --offline` |
| `08_guard_recovery_and_capabilities` | **不透明句柄 + 23 原语 + `guard` 容错**：`HostType<CapabilityHandle>`、`ActorCapabilityMask`、本地与 `parrot://` 远端调用、下游失败 `guard` 降级 | `cargo run --example 08_guard_recovery_and_capabilities --offline` |
| `actor_scale` | **10 万常驻 Actor 密度与共享/隔离吞吐压测** | `SCALE_ACTORS=100000 cargo run --release --example actor_scale --offline` |
| `parrot-scheme-host` (CLI 二进制) | **零 Rust CLI 启动器** | `cargo run --bin parrot-scheme-host --offline -- --entry examples/scripts/pure-scheme-app.ss --mode shared --deliver '21'` |
