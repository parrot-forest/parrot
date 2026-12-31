# API 使用指南：按任务找到正确的入口

这篇不是类型目录，而是告诉你在实际开发中先调用什么、返回值代表什么、错误出现后该停在哪里。所有路径都指向当前源码，示例中的业务层仍然需要自己做鉴权、日志脱敏和存储装配。

## 创建一张图

直接使用：

- `parrot_orchestration_core::FlowDefinition`
- `NodeSpec`
- `TransitionSpec`
- `SchemaDescriptor`
- `ExecutionPolicies`
- `ExecutionProfile`

图定义不负责执行。它只描述节点、边、Schema 和执行策略。创建之后先调用图校验方法，再交给 Runtime 或注册表。FlowDefinition 的 version 是流程版本，不是 Cargo crate 版本。

## 实现节点

Runtime 中的稳定入口是：

- `parrot_orchestration_runtime::NodeExecutor`
- `NodeContext`
- `NodeOutcome`
- `NodeError`
- `NodeRegistry`
- `MemoryNode`

`NodeExecutor::execute` 是最小实现。要支持取消，覆盖 `execute_with_cancel`。要支持未知结果恢复，覆盖 `interrupted_operation_id`、`resolution_proof`、`recover_attempt` 和确认方法。

NodeContext 的 input、state、budget、capabilities 和 deadline 都来自 Runtime 的准入结果。不要修改 context 里的身份来伪装另一个租户。

## 启动和查询运行

运行控制常用：

- `RunRequest`
- `RunCommand`
- `RunResult`
- `RunStatus`
- `RunInspection`
- `CancellationHandle`

Accepted 表示请求接纳，Running 表示正在执行，Waiting 表示等待外部条件，Paused 表示主动暂停，Completed、Failed、Cancelled 和 Unknown 是不同终态。Waiting 不是失败，Unknown 也不是取消。

查询 RunResult 时，先看 status，再决定能不能读取 output。Unknown 状态的 output 不应该被当成已确认结果。控制命令返回 Accepted 时，仍需要通过检查点或事件查询最终效果。

## 存储接口

Runtime 使用：

- `CheckpointStore`
- `LeaseStore`
- `TimerStore`
- `EventStore`
- `OutboxStore`
- `IdempotencyStore`
- `AtomicDurableStore`

CheckpointStore 需要 CAS。LeaseStore 需要 fencing。TimerStore 需要 claim、ack 和 nack。EventStore 需要游标和重放。OutboxStore 需要幂等外发。IdempotencyStore 需要稳定键和冲突检查。

如果适配器只实现 load/save，却把自己命名成 Durable，不要让生产 Runtime 使用它。契约不足时应在装配阶段拒绝，而不是运行到故障窗口才发现。

## Actor API

Actor 适配器的核心类型在 [parrot-orchestration-parrot-adapter](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/lib.rs)：

- `ActorCallMode`
- `ActorNodeRequest`
- `ActorNodeResponse`
- `ActorRuntimeHandle`
- `DeliveryReceipt`
- `DeliveryReceiptStatus`
- `ActorCancelRequest`
- `ActorStreamFrame`
- `StreamSink`

Ask 的结果要经过 Schema。Tell 的 Accepted 不能当成业务完成。Stream 的 chunk sequence 和终帧都要持久化或可重建。ActorFailureCode 要映射为业务能处理的错误类别。

## Provider API

Provider 入口在 [parrot-agent-provider-api](../../crates/parrot-agent/parrot-agent-provider-api/src/lib.rs)：

- `Provider`
- `ModelRequest`
- `ModelResponse`
- `ProviderCapabilities`
- `ProviderEvent`
- `ProviderError`
- `Usage`
- `FinishReason`

先读 capabilities，再构造消息。使用 stream_into 时处理 Delta、Usage 和 Completed。ProviderError::NotDispatched 只在明确未发出时可按普通重试。观察到输出后，错误可能代表 OutcomeUnknown。

## Workflow API

Workflow Runtime 公开：

- `ActivityNode`
- `TimerNode`
- `WaitEventNode`
- `HumanTaskNode`
- `SubflowNode`
- `CompensationNode`
- `WorkflowRuntime`

每个节点注入自己的 store。不要把所有等待都写成一个通用 sleep 节点。Activity、Timer、Event、HumanTask 和 Subflow 的恢复凭据不同，混在一起会让恢复器无法判断下一步。

## Decision API

Decision Core 常用：

- `RuleSet`
- `Rule`
- `Predicate`
- `DecisionResult`
- `DecisionExplanation`
- `ConflictStrategy`
- `TemporalRule`
- `FactRequest`
- `DecisionAuditRecord`

求值前校验输入和策略版本。FirstMatch 按声明顺序，HighestPriority 按优先级。事实缺失、事实未知和规则为 False 要保持区分。解释给用户看，审计记录给系统查。

## FSM API

FSM adapter 的核心是：

- `FsmOperation`
- `FsmRequest`
- `FsmResponse`
- `FsmBackend`
- `DurableFsmBackend`
- `FsmProbabilityBackend`
- `FsmTemporalStateBridge`

Transition 改变状态，Evaluate 只求值，Distribution 和 Belief 处理概率，Replay 使用历史输入。所有操作都应带 machine_id、definition_version、instance_id 和 idempotency_key。

## Scheme API

Scheme v2 wire 入口：

- `parrot_orchestration_scheme_api::wire::SchemeHeader`
- `SchemeWireEnvelope`
- `SchemeMessageKind`
- `WireError`

真实 Scheme 值使用 `parrot_scheme::Datum`。Scheme adapter 提供 `ResidentSchemeNode`、`RestartableSchemeNode`、`SchemeContinuationService` 和 `SchemeGraphHost`。旧兼容类型不作为新代码入口。

## 错误处理顺序

收到错误时按下面顺序处理：

1. 请求是否已经派发。
2. 是否观察到外部输出。
3. 是否有 operation_id。
4. 是否可以查询业务回执。
5. 是否仍持有 lease 和 fencing token。
6. 父 deadline 是否还剩时间。
7. 是否允许普通重试。

这个顺序比“看到 timeout 就 retry”可靠得多。

+
## 选择调用入口的实际顺序

先写业务目标，再选接口。需要纯函数时只依赖 Core 和 Runtime。需要等待时增加相应 store。需要 Actor、模型、MCP 或 Scheme 时，把适配器装配放到应用边界。不要为了“以后可能用到”把所有 crate 都放进基础库。

创建节点时先写 NodeSpec，再注册执行器。创建运行时先验证 FlowDefinition，再注入 NodeRegistry。接入持久化先检查后端是否提供 CAS、fencing、claim 和 cursor。接口都存在不代表语义都满足，装配层应进行能力检查。

## 字段的业务含义

run_id 是一次流程运行的身份，step_id 是图中的一次位置，attempt 是该位置的执行尝试，operation_id 是外部业务操作身份。四者不能互相替代。重试会增加 attempt，但同一个业务写操作通常保留 operation_id。事件有 event_id，Timer 有 timer_id，人工任务有 task_id，流有 stream_id。

tenant_id、application_id 和 runtime_id 是隔离边界。flow_version、node version、policy version 和 machine definition version 是解释行为所需的版本。trace_id 用于观测，不授予权限。deadline 是父调用的上限，子调用只能更早结束。

## 结构体构造建议

公开结构体适合在装配层集中构造。业务代码使用构造函数或 builder，避免在几十个节点里复制默认字段。所有默认值都要在一个地方解释清楚，例如 max_attempts=1 是否代表不可重试，或只是没有配置重试策略。

当版本升级增加字段时，编译器会提醒 Rust 结构体字面量。对 serde 配置，增加 deny_unknown_fields 的位置要谨慎。生产配置发现未知字段时应拒绝，避免拼写错误被静默忽略。

## 错误到用户消息

把底层错误分成四层：

1. 参数错误，用户或调用方修正后再试。
2. 能力错误，换 Provider、工具、节点或部署配置。
3. 临时错误，保留原身份并按 deadline 重试或等待。
4. 未知结果，先查业务回执，不允许盲目重试。

用户看到的是“需要补充照片”“正在确认付款”“审批已过期”，而不是 Fenced 或 OutcomeUnknown。日志和审计保留结构化 code，UI 只做安全投影。

## 版本升级时的穷举检查

给 RunStatus、NodeOutcome、ProviderEvent、DeliveryReceiptStatus、FsmOperation 和 SchemeMessageKind 写完整 match。新增分支时，先决定它是终态、等待态还是控制态，再决定旧版本如何处理。

旧调用方遇到未知状态，最安全的是停止推进并显示需要升级或人工处理。把未知状态转成成功会造成数据错账，把它转成失败可能触发重复副作用。

## 最小消费者

建立一个只包含一个 Runtime 和一个 MemoryNode 的消费者工程。锁定依赖版本，执行正常、输入错误、取消、预算耗尽和恢复测试。再分别加入 Durable、Actor、Provider、Workflow、Decision、FSM 和 Scheme。每加一个边界，保留前一层测试，确认问题来自新边界而不是基础图。

## 不要直接依赖的对象

不要直接读 Durable 的文件名或数据库表。不要直接创建 Actor mailbox。不要把 Provider 的 HTTP response 当作业务结果。不要把 Decision 的编译索引序列化到自己的公共协议。不要把 Scheme VM 的指针、线程或旧兼容 Datum 存入检查点。

这些对象都是实现细节或部署细节。真正的应用合同是 NodeOutcome、operation receipt、Schema、版本和恢复服务。

+
## 实际代码的导入策略

在应用入口集中写导入别名，例如把编排 Runtime 的 NodeContext 和 Agent Runtime 的 NodeContext 取不同别名。不要使用多个 crate 的 glob import。类型名称相同但生命周期和字段不同，是最容易发生误用的地方。

每个 adapter 的 public API 都应在应用边界包装一次。业务节点调用自己的 InventoryActor、WarrantyProvider 或 SchemeHost 接口，adapter 细节只在包装层出现。这样后续升级不会改动所有业务节点。

## Rust trait 的默认实现

NodeExecutor 有默认的取消和恢复方法。默认实现可以让纯内存节点快速接入，但不代表外部副作用安全。Provider 的默认 stream 可能把事件收集成 Vec，不能用于长流。Durable trait 的可选方法不能被忽略后就声称支持生产恢复。

审计 API 时要同时读 trait 注释、默认实现和具体 adapter。只看 trait 名称会漏掉最重要的语义。

+
## API 文档如何阅读

先看模块 README 和稳定性说明，再看类型签名，最后看示例和错误。不要从一个方法名推断完成语义。尤其是 dispatch、send、claim、ack、resume 和 resolve，它们往往只代表一个阶段。

结构体字段按“身份、输入、限制、结果”分组理解。身份字段决定隔离和恢复，输入字段决定业务动作，限制字段决定 budget、deadline 和 capability，结果字段决定下一步是否可推进。

## 自定义适配器

实现 adapter 时保留上层的 operation_id 和 deadline。适配器内部可以有自己的 connection id 或 attempt id，但不能替换业务操作身份。遇到外部协议没有 Unknown 状态时，适配器宁可保守返回 Unknown，也不要猜测。

+
## 组合 API 时保持一条主线

一个业务入口通常依次调用 FlowDefinition、Runtime、NodeExecutor、Durable 和观察接口。不要在同一个函数里同时创建图、打开数据库、注册 Actor、调用模型和处理回执。把装配、执行和查询分开，错误才容易解释。

## 公开 API 的最小示例原则

示例只展示完成任务所需的字段。高级选项单独解释。每个示例都给出成功输出、失败输出和重试边界。读者不应为了理解一个 MemoryNode 先阅读完整生产配置。

## 版本和 feature

公共 crate 的 feature 会影响公开类型和后端。示例命令明确写 feature。应用 Cargo.toml 固定兼容版本，升级时跑独立消费者。

+
## API 选择的案例

做文本清理只需要 Core、Runtime、MemoryNode。做审批需要 Workflow、HumanTaskStore 和事件。做规则判断需要 Decision Core 和 Decision runtime。做模型工具循环需要 Agent Provider、Session、MCP 和预算。做状态转移需要 FSM Core 和 Durable backend。用 Scheme 宿主时再加入 Scheme adapter。

如果一个案例只需要其中两层，却引入了全部组件，说明依赖边界没有守住。

## 错误检查的代码形状

调用 API 后不要马上 unwrap output。先匹配状态和错误分类，再决定查询、等待、重试或返回用户。对 Unknown 封装一个专用函数，让业务代码不能随意把它转换为失败。

## 稳定性声明

每个公共入口旁边写清“稳定入口”“锁版可用”“目标环境验收”或“兼容迁移”。声明随版本和 feature 更新，不做永久保证。

+
## 一个 API 使用者的阅读路径

先打开 Core 和 Runtime 的最小示例，理解 FlowDefinition、NodeSpec、NodeExecutor 和 RunResult。接着看 Durable 章节，理解 Waiting 和 Unknown。然后按需要进入 Actor、Agent、Workflow、Decision、FSM 或 Scheme。

不要从最底层 adapter 反向推测业务 API。adapter 的字段多，是因为它要处理网络和恢复。业务入口应只暴露任务需要的少量字段，内部再构造完整请求。

## 错误处理的推荐函数

应用可以定义 handle_outcome，输入 RunResult 和业务上下文，输出 Continue、Wait、NeedsReview 或 ReturnError。函数内部匹配 RunStatus、NodeOutcome 和错误类别。这样所有 HTTP、CLI 和 Actor 入口复用同一套判断。

## API 变更检查

升级后先编译最小消费者，再编译真实应用。搜索新增枚举分支、默认 trait 方法和结构体字段。检查存量检查点、事件、token 和 outbox。最后再打开生产流量。
