# API 兼容性评估

这篇页面把当前源码的公开 API 分成可以直接开发、需要锁版隔离、实验慎用和不要新用四个范围。它回答的是应用负责人最常见的问题，即现在应该依赖哪些类型，哪些能力只证明了接口存在，哪些能力还没有足够的生产语义证据。

## 评估基线

本页的 API 库存绑定到源码提交 `074e1619e32cbcc3c3742e10434eb90ae25a3f5c`。该候选新增了 PostgreSQL 迁移快照后端的公开类型并通过严格 Clippy，因此本页和索引已按同一源码重新生成。升级到新的源码提交时，必须重新生成 [`inventory.js`](inventory.js)，再重跑[页面和 API 门禁](testing.md)。

当前相关 crate 的版本仍位于 `0.1.x`。这意味着 Cargo 的兼容范围不能被当成完整的稳定承诺。`0.1.1` 到后续 `0.1` 补丁通常可以保持兼容，但新增枚举分支、收紧校验和改变恢复语义仍可能影响应用。只有固定源码提交、锁文件、特性组合、目标平台和验证报告，才能形成一个可复现的依赖基线。

## 总体裁定

| 范围 | 当前裁定 | 适合的使用方式 |
|---|---|---|
| Core 中立契约 | 可以直接开发 | 依赖值、图、Schema、事件、能力和预算。用构造器或应用 DTO 隔离新增字段 |
| Provider SPI | 可以直接开发 | 供应商客户端和公司级网关都实现同一个 `Provider`。业务不依赖具体 HTTP 或 SDK |
| Scheme wire v2 | 可以直接开发 | 依赖线协议和错误合同。VM 生命周期由原生 Scheme adapter 管理 |
| Runtime 节点契约 | 锁版可用 | 依赖 `NodeExecutor`、`MemoryNode` 和运行请求。把检查点、调度和恢复细节包在应用 facade 后 |
| Durable trait | 锁版可用 | 先选择实际后端支持的原子能力，再验证 CAS、fencing、Timer、Outbox 和 Unknown |
| Actor、Workflow、Decision adapter | 锁版可用 | 在装配层绑定，固定版本并保留回执、取消和恢复测试 |
| 远程接管和具体 Durable 后端 | 实验 / 慎用 | 只在目标环境使用，必须有故障注入、未决记录和回退方案 |
| MCP 跨机、真实供应商、FSM 持久后端和 Scheme resident host | 实验 / 慎用 | 先验证能力协商、重复执行、预算、租户隔离和长任务恢复 |
| 旧 Scheme host、旧 Datum、私有邮箱和存储布局 | 不要新用 | 只为迁移旧应用保留，所有新代码走替代入口 |

“可以直接开发”描述的是契约方向和源码可见性，不代表每一种部署形态都已经发布或通过生产容量验收。“锁版可用”还需要应用固定候选提交和验证范围。“实验 / 慎用”必须能够查询 Unknown 并且能够停止扩大影响。

## 可以直接依赖的契约

### `parrot-orchestration-core`

Core 是最适合业务应用依赖的层。它不依赖 Actor、Provider、MCP 或 Scheme VM，能够用于纯内存图、轻量决策、Workflow 定义和第三方节点注册。

推荐入口包括：

- `FlowDefinition`、`FlowId`、`FlowVersion`
- `NodeSpec`、`NodeTypeId`、`TransitionSpec`、`TransitionCondition`
- `ExecutionProfile`、`OrchestrationValue`、`MediaValue`、`MediaReference`
- `SchemaDescriptor`、`SchemaRef`、`SchemaRegistry`
- `EventEnvelope`、`EventKind`、`OrchestrationEvent`
- `CapabilitySet`、`CapabilityPolicy`、`BudgetSnapshot`、`ResourceCost`
- `NodeRetryPolicy`、`SideEffectClass`、`JoinPolicy`、`LoopPolicy`

使用 Core 时不要穷举匹配所有枚举分支。业务层应该保留未知分支的错误路径，并用自己的 DTO 屏蔽可选字段变化。Core 负责表达合同，不负责连接 Actor、调用模型、访问 MCP 或保存检查点。

```rust
use parrot_orchestration_core::{
    CapabilitySet, ExecutionPolicies, ExecutionProfile, FlowDefinition, NodeSpec,
    OrchestrationValue, SchemaDescriptor,
};

fn define_flow() -> Result<FlowDefinition, Box<dyn std::error::Error>> {
    let input_schema = SchemaDescriptor::any("demo.input")?;
    let output_schema = SchemaDescriptor::any("demo.output")?;
    let node = NodeSpec {
        id: "normalize".into(),
        kind: "memory".into(),
        version: "v1".into(),
        input_schema: input_schema.clone(),
        output_schema: output_schema.clone(),
        config: OrchestrationValue::text("trim"),
        execution: ExecutionProfile::Inline,
        timeout_ms: Some(1_000),
        max_attempts: 1,
        required_capabilities: CapabilitySet::default(),
        metadata: Default::default(),
    };
    let flow = FlowDefinition {
        id: "demo".into(),
        version: 1,
        input_schema,
        state_schema: SchemaDescriptor::any("demo.state")?,
        output_schema,
        nodes: vec![node],
        transitions: Vec::new(),
        policies: ExecutionPolicies::default(),
    };
    flow.validate()?;
    Ok(flow)
}
```

实际构造器名称以当前 rustdoc 和源码为准。上面的结构展示依赖方向，应用不应复制 Runtime 私有状态结构。

### `parrot-agent-provider-api`

Provider API 是原生供应商和公司级公共供应商服务之间的抽象边界。业务只依赖 `Provider`、`ModelRequest`、`ModelResponse`、`ProviderEvent`、`ProviderError`、`ProviderCapabilities`、`RunUsage`、`ProviderId` 和 `RequestId`。

供应商实现负责凭据、HTTP、重试、SSE 或 WebSocket、错误码映射、计费和用量查询。公司网关实现也应该遵守同一 SPI，不能要求业务代码在两套客户端之间切换。

```rust
use parrot_agent_provider_api::{ModelRequest, ModelResponse, Provider, ProviderError};

async fn complete(
    provider: &dyn Provider,
    request: ModelRequest,
) -> Result<ModelResponse, ProviderError> {
    provider.complete(request).await
}
```

调用前检查 `ProviderCapabilities`。文本、图片、语音、视频、文件、结构化输出、工具调用和流式响应是独立能力。供应商声明支持不等于本次部署已经验证，尤其要测试取消、断线、重复请求和未知费用。

### Scheme wire v2

`parrot-orchestration-scheme-api::wire` 是对外传输的稳定边界。它负责 Envelope v2、错误、deadline、budget、capability、flow/version、Unknown outcome、opaque payload、operation id 和 event identity。

Scheme 的值表示必须继续复用仓库的原生体系，也就是 `parrot_scheme::Datum`、`HostReference`、`CapabilityRegistry`、`PendingToken`、`VmTemplate`、`SharedTemplate` 和 `SchemeActor`。JSON 只能是显式 projection 或配置输入，不能替代 VM 内部的第一性 Datum。

宿主能力和 VM 生命周期由 `parrot-orchestration-scheme-adapter` 接线。禁止在应用里重新实现第二套 Datum、PendingToken、capability registry、continuation scheduler 或 VM lifecycle。

## 需要锁版隔离的契约

### Runtime

Runtime 的公共扩展点可以使用，包括 `NodeExecutor`、`MemoryNode`、`NodeRegistry`、`RunRequest`、`RunResult`、`RunStatus`、`RunCommand`、`CancellationHandle`、`EventBus` 和 `ExecutionDispatcher`。这些接口适合实现内存节点、规则节点、数据转换节点和上层适配节点。

以下内容必须通过应用 facade 隔离：

- `RunCheckpoint` 的字段布局和内存状态结构
- 内部 join、wave、retry 和 dispatch 队列
- 当前内存调度器的线程模型
- 具体检查点、EventStore、TimerStore 和 Outbox 实现
- 尚未完成多机接管的 Worker 和 ControlPlane 组合

Runtime 的形状已经足够支撑应用开发，但持久恢复、多主机调度和 Worker 接管仍需绑定到实际后端做验证。

### Durable

`CheckpointStore`、`CasStore`、`EventStore`、`AtomicEventStore`、`AtomicDurableStore`、`IdempotencyStore`、`OutboxStore`、`LeaseStore` 和 `TimerStore` 是扩展点，不是某个存储产品的安全证明。

选择实现时逐项检查：

1. 检查点是否支持版本 CAS 和 fencing。
2. Timer 是否有 claim、ack、nack 和过期租约恢复。
3. Event cursor 是否在业务提交后推进。
4. Outbox 是否能去重和保留未决发送。
5. 幂等键是否带租户、命名空间和操作版本。
6. Unknown 外部效果是否可以查询，而不是靠连接状态猜测。

File 实现适合单机和测试。PostgreSQL 或服务实现要单独验证事务范围、索引、锁、迁移和重启。不要依赖文件锁、SQL 表布局或内部序列化格式。

### Actor adapter

`ActorNodeAdapter`、`ActorNodeRequest`、`ActorNodeResponse`、`ActorCallMode`、`DeliveryReceipt`、`DeliveryReceiptStatus`、`DeliveryReceiptProvider` 和 `ActorStreamServer` 可以在装配层使用。Ask、Tell 和 stream 必须明确完成含义。

适配器返回“已接纳”时，业务不能把它写成外部动作完成。回执丢失、连接断开、取消送达不确定或节点重启时，必须保留 `operation_id` 并查询终态。流式 API 还要验证有界队列、序号、终帧、断线恢复和 Gap。

### Workflow、Decision 和 FSM

Workflow 的领域对象和 lowering 可以使用 `WorkflowDefinition`、`ActivitySpec`、`TimerSpec`、`WaitEventSpec`、`HumanTaskSpec`、`SubflowSpec` 和补偿注册接口。跨进程长任务恢复、补偿接管和有界并行仍要通过 D11 场景验证。

Decision 的 `RuleSet`、`DecisionTable`、`Rule`、`Predicate`、`DecisionResult` 和 `ConflictStrategy` 适合进程内确定性判断。策略版本、事实快照、解释、冲突处理和回放要一起保存。外部事实、概率采样、灰度、时序规则和审计后端属于实验范围。

FSM 可以独立运行，也可以作为 Decision 的状态组件。`StateMachineEngine`、`StateMachineDefinition`、`FsmInstanceCmd` 和 `FsmInstanceReply` 的进程内语义可以使用。跨主机时钟、持久定时器、动态处理器绑定和概率回放需要独立证据。

## 实验和慎用范围

以下能力不能只凭公开符号或单元测试宣称生产完成：

| 能力 | 使用前必须证明的事实 |
|---|---|
| 远程 Actor 接管 | 旧代拒写、取消状态、回执恢复、重连和 Unknown 查询 |
| PostgreSQL Durable 与迁移快照 | `PostgresShardMigrationSnapshotStore`、同一事务边界、source route fencing、sealed/active target acquisition、索引容量、迁移和故障重启 |
| 文件 Durable | fsync、原子替换、锁恢复、磁盘满和损坏处理 |
| MCP 跨机 | capability 协商、工具参数校验、审批、重复调用、任务恢复和未知费用 |
| 真实 Provider | 限额、流式断线、取消、重试、费用对账和媒体能力 |
| FSM Durable backend | 时钟一致性、定时器 claim、旧版本回放和故障接管 |
| Scheme resident host | VM 共享、线程和缓存上限、阻塞调用隔离、撤权、令牌回收和租户隔离 |
| 跨语言消费者 | 两个独立进程的键编码、协议协商、取消、重连和错误向量 |

缺少任何一项证据时，应用应把功能标记为“已实现待验证”，并限制租户、流量和副作用范围。

## 不要新用的入口

这些入口只允许旧项目迁移或测试使用：

- `InlineSchemeHost`
- 旧 `SchemeDatum` 和 JSON 假 Datum
- `compatibility` 重导出和测试专用类型
- 直接构造私有 mailbox、Actor registry 或 Directory 记录
- 直接依赖 Durable 文件名、锁文件和 PostgreSQL 表布局
- 直接依赖 Agent journal 的内部记录格式
- `TimerStore::due` 等已经被 claim、ack、nack 语义替代的入口

迁移时可以先兼容读取旧数据，再通过版本化 adapter 写入新格式。不要继续扩大旧入口的使用面，也不要在新代码里复制一套 VM 或存储生命周期。

## 应用依赖模板

纯 Actor 应用只依赖 `parrot` 和 `parrot-api` 的 stable 门面。纯内存图依赖 Core 和 Runtime。模型或公司网关只依赖 Provider API。Scheme 应用依赖原生 Scheme crate、wire v2 和 canonical adapter。只有需要跨节点、持久恢复或专用宿主时，才把对应 adapter 注入组合根。

```text
纯 Actor
  parrot::stable -> parrot_api::stable

纯内存图
  parrot-orchestration-core -> parrot-orchestration-runtime

模型或企业网关
  parrot-agent-provider-api -> 具体 Provider 实现

Scheme 节点
  parrot_scheme -> scheme-api::wire -> scheme-adapter

分布式编排
  Core -> Runtime -> Adapter -> Parrot Actor Runtime
```

普通 Actor 不需要引入 Orchestration、Workflow、Decision、Agent、FSM、Scheme 或数据库。编排层通过 adapter 使用分布式能力，存储由宿主注入，职责边界见[架构边界](../architecture/boundaries.md)。

## 升级和发布检查

每次升级都执行以下顺序：

1. 固定源码提交、Cargo.lock、特性开关、编译目标和部署配置。
2. 重新生成 API 库存，确认公开路径、弃用标记和源码行号没有漂移。
3. 检查新增枚举分支、字段默认值、Schema 校验和 wire 版本。
4. 重跑重复操作号、旧代拒写、deadline、取消、Unknown、恢复和回执样本。
5. 对持久数据执行旧版本读取、新版本写入和回滚演练。
6. 在目标平台验证真实 Provider、MCP、数据库、跨进程消费者和长任务。
7. 通过文档构建、API 门禁、完整 workspace、严格 Clippy 和发布归档检查。

可以直接使用的契约也要通过版本化锁定和消费者测试来保护。公开符号、源码单测通过、文档示例成功都不能单独证明跨机生产语义。

## 相关入口

- [API 使用与稳定性](README.md)
- [稳定性分级表](stability.md)
- [Core 与 Runtime](graph.md)
- [Durable 与对账](durable.md)
- [Actor adapter](adapters.md)
- [Agent、Provider 与 MCP](agent.md)
- [Decision 规则](decision.md)
- [FSM](fsm.md)
- [Scheme](scheme.md)
- [测试与验收](testing.md)
- [发布与回滚](release.md)
