# API 稳定性与使用分级

这张表是给应用负责人做依赖决策用的。它不把“公开导出”直接等同于“生产承诺”，而是同时检查门面、消费者、持久数据兼容和故障语义。版本基线为 `0.1.x`，源码库存绑定到 `11a61d6d503182e93bcb371f7540e1c6e7752dbf`。逐项的使用边界、迁移建议和升级检查见[API 兼容性评估](compatibility.md)。

## 分级

| 等级 | 当前可以使用的范围 | 使用方式 |
|---|---|---|
| 稳定入口 | `parrot::stable`、`parrot_api::stable`、Core 中立契约、Provider SPI、Scheme wire v2 | 新应用优先使用。用 builder 或 DTO 隔离新增字段和枚举分支 |
| 锁版可用 | Runtime 节点契约、Durable trait、Actor/Agent/FSM/Workflow adapter、分片策略 | 固定 commit、Cargo.lock 和 feature。升级时重跑恢复、错误、回执和兼容矩阵 |
| 实验 / 慎用 | 远程接管、PostgreSQL/文件 Durable 实现、真实 Provider、MCP 跨机、流式 journal、FSM durable backend、Scheme resident host | 只能包在应用 facade 后，保留故障注入、Unknown 查询、回退和未决记录 |
| 不要新用 | `InlineSchemeHost`、旧 Scheme Datum、compatibility 重导出、私有 mailbox、文件锁、SQL 表布局、具体供应商实现 | 只用于迁移旧工程或测试。新代码使用替代入口 |

## 契约矩阵

| crate 或模块 | 推荐入口 | 级别 | 证据和边界 |
|---|---|---|---|
| `parrot` / `parrot-api` | `parrot::stable::*`、`parrot_api::stable::*`、`RequestDeadline`、类型化消息 | 稳定入口 | 稳定门面有单元测试。引擎内部模块和动态擦除类型不属于同一承诺 |
| `parrot-orchestration-core` | `FlowDefinition`、`NodeSpec`、`OrchestrationValue`、`SchemaDescriptor`、`BudgetSnapshot`、`EventEnvelope` | 稳定入口 | 不依赖 Actor、Provider、MCP 或 VM。值和图契约适合跨适配器复用 |
| `parrot-orchestration-runtime` | `NodeExecutor`、`MemoryNode`、`NodeRegistry`、`RunRequest`、`CancellationHandle`、`EventBus` | 锁版可用 | 内存执行和运行状态可用。跨主机接管、持久恢复和完整长稳仍按目标索引验收 |
| `parrot-agent-provider-api` | `Provider`、`ModelRequest`、`ModelResponse`、`ProviderEvent`、`ProviderError`、`RunUsage` | 稳定入口 | 供应商和公司网关都实现同一个 SPI。网络重试、扣费和未知费用由实现单独证明 |
| `parrot-orchestration-parrot-adapter` | `ActorNodeAdapter`、`ActorNodeRequest`、`DeliveryReceipt`、`ActorStreamServer` | 锁版可用 / 流式实验 | Ask/Tell 适配契约已公开。流式背压、断线恢复和跨机接管仍需对应报告 |
| `parrot-workflow-*` | `WorkflowDefinition`、`ActivitySpec`、`TimerSpec`、`WaitEventSpec`、`SubflowSpec` | 锁版可用 | 领域对象和 lowering 可用。跨进程长任务恢复、补偿和有界并行按 D11 验收 |
| `parrot-decision-*` | `RuleSet`、`DecisionTable`、`Predicate`、`DecisionResult`、`ConflictStrategy` | 锁版可用 | 规则、解释、事实快照和概率接口存在。外部事实、策略发布和概率回放按 D09 验收 |
| `parrot-fsm-*` | `StateMachineEngine`、`StateMachineDefinition`、`FsmInstanceCmd`、`FsmInstanceReply` | 实验 / 慎用 | 可独立运行并可接 Decision。跨主机时钟、持久定时器和回放需要独立证据 |
| `parrot-node::sharding` | `ShardHostPolicy`、`PartitionLayout`、`MemoryEntityFactory`、`ShardMigrationPlan`、`ShardMigrationSnapshotStore`、`PostgresShardMigrationSnapshotStore` | 实验 / 慎用 | 单机和受管实体场景已验证。PostgreSQL 快照后端已接入 route fencing、幂等和目标获取 API，但真实数据库、双机接管、反向迁移和容量压力仍开放 |
| `parrot-orchestration-scheme-api` | `wire::*` | 稳定入口 | v2 是 VM-neutral ABI。compatibility 模块仅为迁移保留 |
| `parrot-orchestration-scheme-adapter` | `SchemeNode`、`SchemeProjection`、`SchemeControl`、`SchemeContinuationAdmission` | 锁版可用 / resident 实验 | 复用 `parrot_scheme::Datum`。VM 生命周期和宿主能力必须按部署环境验证 |
| `interop/scheme` | `Datum`、`HostReference`、`CapabilityRegistry`、`PendingToken`、`VmTemplate`、`SharedTemplate` | 锁版可用 | 原生 Scheme 体系是权威表示。阻塞回调、租户隔离和跨主机凭据仍需门禁 |
| `parrot-agent-mcp` | MCP session、tool definition、transport trait | 实验 / 慎用 | 参数校验和审批边界已定义。跨机恢复、重复计费和未知费用需要真实 MCP 消费者 |

## 推荐依赖路线

### 纯 Actor 应用

```rust
use parrot::stable::{Message, ParrotActorSystem, RequestDeadline};
```

只安装 Actor 基础设施。不要因为未来可能使用 Workflow 或 Scheme 而提前引入它们。

### 纯内存图

```rust
use parrot_orchestration_core::{FlowDefinition, NodeSpec, OrchestrationValue};
use parrot_orchestration_runtime::{MemoryNode, NodeExecutor};
```

节点使用 `NodeExecutor`，数据使用 `OrchestrationValue`。只有需要重启恢复时才注入 Durable trait。

### Provider 或公司网关

```rust
use parrot_agent_provider_api::{ModelRequest, ModelResponse, Provider, RunUsage};
```

实现 `Provider`，把 HTTP、供应商 SDK、凭据轮换和费用结算藏在实现 crate。业务只依赖 SPI。

### Scheme 节点

```rust
use parrot_scheme::{CapabilityRegistry, Datum, SchemeActor, SharedTemplate};
use parrot_orchestration_scheme_api::wire;
```

`Datum` 是第一性表示，wire v2 只负责编排消息。JSON 只能作为显式 projection 或配置输入，不能成为 VM 内部值。

## 不要依赖的内容

不要直接构造 mailbox、Actor registry、Directory 表、Durable 文件、PostgreSQL 表、Agent journal 或 Scheme VM 私有状态。不要把“请求已经发送”“取消已经送达”或“流连接已经建立”写成外部业务完成。对任何可能产生副作用的请求，都保存 `operation_id`，遇到 Unknown 先查询再决定补偿或重试。

## 升级检查清单

1. 固定源码提交、Cargo.lock、feature、编译目标和运行配置。
2. 检查新增枚举分支、字段默认值、错误分类和 wire 版本。
3. 重跑同键幂等、旧代拒写、deadline、取消、Unknown、恢复和回执样本。
4. 对持久数据执行旧版本读取、新版本写入和回滚演练。
5. 重新生成 `documents/api/inventory.js`，运行 `npm run test:api --prefix documents/tools` 和完整页面检查。

“稳定入口”是当前源码的兼容导向入口，不能替代 crates.io 发布、跨平台验证或生产容量验收。未有对应证据的功能必须继续标成“实验 / 慎用”或“已实现待验证”。
