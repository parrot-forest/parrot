# Parrot-FSM (`parrot-fsm-core` / `parrot-fsm-actor` / `parrot-fsm` / `parrot-fsm-scheme`)

确定性默认优先、支持多随机变量逻辑组合与精确概率推演的 Parrot 原生状态机组件族。

完整架构与接口设计规范见：[TECH_DESIGN_11_确定性与概率融合状态机架构与接口设计.md](../../docs/TECH_DESIGN_11_确定性与概率融合状态机架构与接口设计.md)。

## 模块布局

| Crate | 路径 | 职责 |
| :--- | :--- | :--- |
| **`parrot-fsm-core`** | `crates/parrot-fsm/parrot-fsm-core` | 纯 Rust 核心引擎（零 Actor / 零 Scheme 依赖）：确定性默认快路径、离散/连续/条件 RV DAG、`TrialScope` 共享采样、多 RV 逻辑组合（`And`/`Or`/`Not`/`Xor`/`Implies`/`AtLeast`）、`StochasticBranchGroup`、精确信念状态推演（精确有理数）与并行蒙特卡洛仿真 |
| **`parrot-fsm-actor`** | `crates/parrot-fsm/parrot-fsm-actor` | Parrot Actor 联邦运行时：`FsmInstanceActor`（Actor-per-Instance）与 `FsmServiceActor`（Mode A `/user/parrot-fsm` Wire 1.0 JSON + `+datum` 双协议、白名单、`DrainGate`） |
| **`parrot-fsm`** | `crates/parrot-fsm/parrot-fsm` | 统一 Facade Crate（默认导出 `core` + `actor`） |
| **`parrot-fsm-scheme`** | `interop/fsm-scheme` | 可选独立双向 Scheme 互操作包：L0 `.sexp` / L1 `.ss` 状态机 DSL、`SchemeConditionEvaluator`/`SchemeActionHandler`/`SchemeDistributionEvaluator`、以及纯 Scheme 宿主库 `(import (rnrs) (parrot fsm))` |

## 快速验证命令

```bash
# 核心 + Actor + Facade 测试
cargo test --offline -p parrot-fsm-core -p parrot-fsm-actor -p parrot-fsm

# Scheme 双向互操作测试
cargo test --offline --manifest-path interop/fsm-scheme/Cargo.toml

# 运行 6 类跨维度示例
cargo run --offline -p parrot-fsm --example deterministic_order
cargo run --offline -p parrot-fsm --example probabilistic_multi_rv_risk
cargo run --offline -p parrot-fsm-actor --example actor_per_instance_timeout
cargo run --offline -p parrot-fsm-actor --example actor_federation
cargo run --offline --manifest-path interop/fsm-scheme/Cargo.toml --example scheme_dsl_and_spi_embed
cargo run --offline --manifest-path interop/fsm-scheme/Cargo.toml --example scheme_bidirectional_fsm
```
