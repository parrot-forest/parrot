# 编排平台架构设计

从一张退款单看整个系统。Workflow 管审批和等待，Decision 计算是否需要人工核准，Agent 阅读附件并提取候选信息，FSM 维护退款单允许的状态转移。四者都可独立工作。是否发起实际退款由持有业务权限的节点决定，不能让模型输出直接获得支付写权。

## 依赖方向与运行方向

```text
Workflow      Decision      Agent        独立 FSM
    |             |            |             |
    |             +---- FSM adapter ---------+
    |                          |
    +------ 应用节点和执行器 ----+
                   |
        Orchestration Runtime -> Core
                   |
             存储与派发契约
                   ^
       Durable / Actor / Scheme adapter
```

图中竖线表示请求经过的边界。检查 Cargo 依赖要从实现一侧看，具体适配器依赖它实现的契约。Core 定义值、预算、图和事件，Runtime 编排节点及等待，外层装配提供存储和派发。若新增一个组件要求在通用执行循环里引用特定供应商的错误或原生宿主句柄，先把该差异转换为节点结果和可查询的业务凭据。

## 共享哪些资源

共享 Actor 运行时可以复用调度和连接。不同应用仍需隔离注册表、预算、取消范围和租户数据。专用运行时适合独立关停、资源限制或严格的延迟目标。纯规则判定和内存状态转移可以直接作为轻量节点运行。配置执行位置前要确认所选派发器真的具备相应能力。枚举能表达专用运行时，不能证明宿主已经建好了它。

把运行标识、步骤、尝试和外部操作分开。追踪系统负责串联调用，不给请求授予权限。持久化存储负责保护执行权和进度，模型供应商负责回答原请求是否计费。两边之间存在无法仅凭数据库事务关闭的失败窗口。设计评审应该要求每一个写操作都能说明派发前记录什么，提交后如何确认，无凭据时由谁处理。

## 升级的最小边界

把流程版本、规则版本、机器定义、工具清单、宿主代码和 Schema 摘要放入部署清单。允许新流量尝试新组合，旧运行按原组合继续。观测按版本和租户分组，控制高基数标签和敏感字段。若撤回后仍有旧节点等待回执，保留对应只读查证路径。清理旧代码的时点由最后一个依赖该版本的运行决定。

## 源码定位与公开成员

按全特性库存列出，成员按名称排序，枚举顺序不代表协议编码。源码行对应 `2a107d01`。表内只列直接公开成员，完整泛型、实现和特性条件以源文件为准。

|定义与位置|字段或枚举分支|固有方法或契约方法|
|---|---|---|
|[`parrot_orchestration_core::SchemaDescriptor`](../../crates/parrot-orchestration/parrot-orchestration-core/src/schema.rs#L25) struct L25|`id`、`kind`、`source`、`version`|`any`、`json_projection`、`native`、`scheme`、`validate`、`validate_definition`|
|[`parrot_orchestration_core::CapabilityPolicy`](../../crates/parrot-orchestration/parrot-orchestration-core/src/capability.rs#L18) struct L18|`delegations_used`、`denies`、`grants`、`policy_version`|`validate`|
|[`parrot_orchestration_core::ExecutionPolicies`](../../crates/parrot-orchestration/parrot-orchestration-core/src/graph.rs#L207) struct L207|`allow_cycles`、`max_steps`、`max_wall_time_ms`|—|
|[`parrot_orchestration_runtime::RuntimeRegistry`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L2597) struct L2597|—|`dedicated`、`get`、`register_shared`、`remove`|
|[`parrot_orchestration_runtime::NodeContract`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/deployment.rs#L9) struct L9|`config_schema`、`effect`、`execution`、`implementation_id`、`input_schema`、`output_schema`、`required_capabilities`|—|
|[`parrot_orchestration_runtime::OrchestrationApplication`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L3465) trait L3465|—|`application_id`、`register_nodes`|
|[`parrot_orchestration_runtime::OrchestrationControlPlane`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L3857) trait L3857|—|`events`、`inspect`、`submit`|
|[`parrot_orchestration_runtime::DispatchReceipt`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/node_queue.rs#L16) struct L16|`outcome`、`steps`、`usage`|—|
|[`parrot_orchestration_core::EventEnvelope`](../../crates/parrot-orchestration/parrot-orchestration-core/src/event.rs#L121) struct L121|`application_id`、`attempt`、`checkpoint_version`、`correlation_digest`、`event_id`、`event_type`、`fencing_token`、`node_id`、`occurred_unix_ms`、`payload`、`payload_digest`、`run_id`、`runtime_id`、`schema_version`、`sequence`、`step_id`、`tenant_id`、`trace`、`worker_id`|—|

## 依赖关系与宿主边界

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_ARCHITECTURE.md)。

### 目标

Parrot Orchestration 是 Parrot 内部的通用编排基础层。它提供图定义、节点注册、执行上下文、运行生命周期、事件、取消、预算、持久化和跨语言边界。Agent、Workflow、Decision 以及后续 Pipeline、CEP、Batch 应用都建立在这一层之上，并保持平级关系。

本设计要求同时支持两种执行形态：

- 轻量内存节点。适合纯计算、规则、表达式和小型流程，不需要 Actor System。
- Parrot Actor 节点。适合 mailbox 背压、监督、长任务、远程 Worker 和共享 Actor Runtime。

应用可以共享一个 Parrot Actor Runtime，也可以创建独立 Runtime。节点定义只保存运行时选择和绑定信息，不保存具体 Runtime 实例。

生产化协议、调度器、Durable 一致性、Actor 取消、Workflow 长流程、Decision 注册、Provider/MCP 流式边界和 Scheme ABI 细节见
[`PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md`](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md)。本文描述基线架构，新文档描述达到生产 profile 所需的目标契约和实施门禁。

三方代码评审的逐条裁定、代码漂移和采纳顺序见
[`PARROT_ORCHESTRATION_THIRD_PARTY_REVIEW.md`](../../docs/PARROT_ORCHESTRATION_THIRD_PARTY_REVIEW.md)。

### 分层

当前代码布局为 `parrot-orchestration-core`、`parrot-orchestration-runtime`、
`parrot-orchestration-durable`、可选的
`parrot-orchestration-parrot-adapter`、`parrot-orchestration-agent-adapter`、
`parrot-workflow-*`、`parrot-decision-*`、`parrot-orchestration-fsm-adapter`、
`parrot-orchestration-scheme-api` 和 `parrot-orchestration-scheme-adapter`。Scheme adapter 是连接仓库现有 `interop/scheme`
与 `parrot-scheme-rust` 的唯一实现层。
应用 crate 依赖通用层，通用层不依赖任何应用。

```text
Parrot Actor Runtime
        |
Parrot Orchestration Core
        |
Parrot Orchestration Runtime
        |
+-------------+-------------+-------------+
|             |             |
Agent         Workflow      Decision
```

### Core

Core 不依赖 Parrot Actor、Provider、MCP 或 Scheme VM。它定义：

- `OrchestrationValue`
- `SchemaDescriptor`
- `FlowDefinition`
- `NodeSpec`
- `TransitionSpec`
- `NodeContext`
- `NodeOutcome`
- `RunState`
- `OrchestrationEvent`
- `ExecutionProfile`
- `CapabilitySet`
- `BudgetSnapshot`
- `CancellationHandle`

### Runtime

`InlineRuntime::with_schema_registry` 给需要内部校验的执行器绑定部署快照。
`NodeExecutor::bind_schemas` 可返回部署专用实例。共享节点不被原地修改，检查点不携带验证器。
Workflow 包装节点向下传递快照。Decision 的内部规则定义在部署时重新接纳。

每个运行持有一份资源账本。节点只在预留范围内报告本次尝试的使用量。持久模式先用版本比较交换
写入预留，再调用执行器。同一批分支的结果一起写入检查点，随后确认成功分支的回执。
还有外部操作待确认时，先保留这些操作和已知失败，全部对账后才返回终态。
Core 定义 `ResourceCost`。Runtime 的 `run_metered` 返回本次新增的用量，Workflow 用独立尝试对象
隔离并行子流程的结算回执。AgentActivity 为每次执行创建 `RunUsage`，由 Provider SPI、路由器
和 MCP 会话共享。成功时回传实际记录的调用次数、字节和成本。通用 Runtime 无需引入 Agent 依赖。

Runtime 提供通用调度器和运行实例：

- 顺序执行
- 条件边
- 并行分支和 Join
- 有界循环
- 超时和取消
- 等待与恢复
- 节点重试边界
- 事件发布
- 可插拔持久化
- 运行实例查询

Runtime 不理解 LLM、规则表或业务流程。应用通过节点注册表提供自己的执行器。

`NodeRegistry::register` 拒绝重复 kind 并保留原执行器。组装应用时可以使用 `with_executor` 替换已知实现，例如把 Workflow 默认定时器换成带存储的版本。使用运行时动态注册的宿主应检查 `register` 返回值。

`MemoryControlPlane::event_page` 对原子后端从持久流读取，校验返回页与检查点重叠的事件。没有原子存储的旧后端仍读快照。命令进度、检查点快照和持久流尾部可能不同，消费者需保存实际处理成功的位置。

Runtime 同时提供 transport-neutral 的控制面和 Worker contract。`RunRequest`、
`RunCommand`、`CommandEnvelope`、`RunAccepted`、`RunInspection` 和
`OrchestrationControlPlane` 统一 HTTP、Actor、Scheme 与 Rust 的 admission、取消、恢复、
resolve、外部事件和人工任务命令。`MemoryControlPlane` 是可运行的嵌入式实现，使用
checkpoint、idempotency 和 command ledger，生产服务可以替换为 DurableMultiWriter 后端。
`WorkerDescriptor`、`WorkItem`、`WorkResult` 和 `WorkerQueue` 定义 worker poll、fencing、
ack/nack 与 stale worker 拒绝。`MemoryWorkerQueue` 用于 conformance 和单进程部署，生产
实现必须把同一 token/version 检查放进 Durable 事务。

`CommandEnvelope` 是父级 admission 边界。Start 在进入 runtime 前把 envelope 的 tenant
和 trace 传播到 `RunRequest`，并取 request deadline 与 envelope deadline 的较小值。这样
节点或子运行不能延长 transport command 的期限。运行时为每个 step 派生新的 span，保留
envelope trace id 和 parent span。取消、恢复和 Resolve 继续使用 checkpoint 中保存的
deadline、trace、capability 和 fencing 上下文。

Pause/Resume 采用节点边界协议。`CancellationHandle::pause()` 只设置暂停请求，当前节点
完成后 Runtime 将 pending、state、completed nodes、事件和 `CheckpointStatus::Paused` 一起
写入 checkpoint，并等待同一 handle 的 `resume()`。暂停不会打断可能已经入队的副作用，
也不会伪装成取消或 Unknown。原进程消失后，新的 Resume 从 Paused checkpoint 建立新的
执行 generation，记录 `RunResumed` 后继续剩余图，防止第二个 worker 与旧 owner 并行执行。

Durable 幂等副作用使用 `IdempotencyLease`。除 claim、commit 和 release 外，
`IdempotencyStore::renew_lease` 在同一 fencing token 下延长 TTL，旧 token、错误 owner
或已过期 lease 必须返回 `DurableError::Fenced`。Memory/File backend 已实现这一合同，
生产服务需要在同一事务中更新 claim 的 expiry 并保留 token，不得通过 key-only release
绕过 fencing。Runtime 的长任务在 lease 接近 TTL 时必须续租，续租失败要停止提交并保留
Unknown/恢复路径。

同一尝试按应用、Runtime、租户、运行、步骤、尝试号关联两张表。本地队列只接受已领取且无本地结果的外部对账，原始外部证明读取执行相同检查。运行时对无法确认的票据保留原操作号和 Unknown，检查点写入事务在运行锁内复核。 〔[T37-03.65](../../docs/progress/evidence/orchestration-legacy-conflicts-bcf984f5.json)〕

对 PostgreSQL 持久队列的同一应用、Runtime、租户、运行、步骤及尝试，`DispatchQueue::finish` 与 `PostgresOperationReceipts::record_inner` 在运行锁内互斥。先到的本地结果阻止新增外部证明，先到的任一签名凭证阻止本地结果写入，等待另一份签名完成对账。通用 Runtime 无需识别签名或后端。 〔[T37-03.64](../../docs/progress/evidence/orchestration-class-handoff-000eca95.json)〕

Runtime 的 `EventFeed::stream_feed` 分开记录本流观察到的最高确认位置和最近一次投递位置。正常等待允许确认位置落后于投递位置，低于已观察确认位置则终止并返回 `Conflict`。`validate_event_page` 与 `FeedSnapshot::validate` 独立于传输和数据库，后者同时供 PostgreSQL 与 RPC 调用。 〔[T37-03.63](../../docs/progress/evidence/orchestration-feed-validation-472cec78.json)〕

PostgreSQL `EventFeed` 按应用、Runtime、租户、运行和消费者读取位置。单条 SQL 读取末尾序号、最后一条在线事件、已归档范围和指定消费者的确认位置。末尾必须等于在线末条与快照范围中较大者，消费者不可越过末尾。分页继续使用可重复读并逐条核验身份和连续性。全部归档时快照可以独立证明末尾。事件订阅和 Scheme 运行恢复日志分别维护游标。 〔[T37-03.62](../../docs/progress/evidence/orchestration-feed-promotion-8a3892aa.json)〕

队列恢复依赖 PostgreSQL 同步复制的运行检查点、派发记录和业务回执。相同资源类别限制同时只执行一个节点。已领取却缺少结果的操作先返回 Unknown，获得有效完成与用量证明后才能结算。未派发的兄弟节点保留原票据及到期时间。两个结果都已落库时直接恢复，不重发业务操作。旧执行者即使读取了最新版本，也不能以旧令牌更新运行。 〔[T37-03.61](../../docs/progress/evidence/orchestration-queue-promotion-2f486a8d.json)〕

`RunAdmission.resolution_digests` 在同一次检查点 CAS 中保存每个已提交恢复命令的键摘要和请求摘要。Runtime 恢复后继续携带这份记录，数量受已执行步数约束。幂等存储仍负责跨请求占有、租约和结果索引。`DurableRuntime` 返回检查点当前结果，控制面的命令日志保留首次命令回执。未增加对 Scheme VM、Actor 或业务网关的依赖。 〔[T37-03.60](../../docs/progress/evidence/orchestration-resolution-intent-e58d5533.json)〕

控制面新增 `RunCommand::ResolveStep { run_id, expected_version, resolution }`，其中 `StepResolution` 携带步骤号、操作号及输出。Scheme adapter 分别授予 `SchemeOperation::InspectSteps` 读权限和 `SchemeOperation::ResolveStep` 写权限。版本与各活动步骤来自同一检查点，只有 Waiting 和 Unknown 列入快照。通用 Runtime 使用既有存储契约，Scheme 类型留在适配层。旧 Resolve 请求结构保持不变，Rust 穷尽匹配两个枚举的调用方须补充分支并重新编译。 〔[T37-03.59](../../docs/progress/evidence/orchestration-step-command-1714d25e.json)〕

并行节点可以共享业务等待键。恢复时先按操作号和可选的步骤号定位唯一活动节点，再按原节点上下文复核应用回执。自动恢复从发现回执到写入检查点始终携带步骤号。仅提供操作号时，多个活动节点匹配即拒绝。旧记录省略活动结果时，只有检查点状态明确指定的节点可以继承它。 〔[T37-03.58](../../docs/progress/evidence/orchestration-step-resolution-87ac7e34.json)〕

Workflow 的 PostgreSQL 候选选择与可取消类型归入 `workflow/waits.rs`。调度器仅按当前图拼接受信适配器提供的条件，节点和运行标识使用 SQL 绑定参数。独立应用使用已登记的种类、版本和等待表。PostgreSQL 监督器仍将 Workflow 作为内置适配器。 〔[T37-03.57](../../docs/progress/evidence/orchestration-wait-routing-2c5a6bf5.json)〕

文件存储、事件订阅、租约和服务协议可独立使用。关闭默认特性后，Durable 的 Parrot 生产依赖仅为 Core 与 Runtime。默认 `workflow` 特性保留 Activity、审批、外部收件、子流程和补偿文件实现及原有导出路径。`receipt-http` 启用 `postgres`，后者仍启用 `workflow`。Scheme 的 `durable-service` 以及独立 Actor、FSM 进程、MCP 用例均显式关闭 Durable 默认特性。Cargo 会合并同一依赖的特性，必须从最终消费工程检查依赖树。 〔[T37-05.63](../../docs/progress/evidence/orchestration-durable-standalone-b0706ad3.json)〕

PostgreSQL 控制事务先校验当前部署的活动节点规格。注册为 Passive 的自定义等待只写 `orchestration_application_cancellations` 和原有唤醒记录。仅在当前批次含 Workflow 等待时构造 Workflow 适配器，由它释放计时器或收件声明、结算审批或传播子流程取消。兼容读取仍涉及旧表，构建路径见下文。 〔[T37-05.64](../../docs/progress/evidence/orchestration-application-cancel-19646037.json)〕

通用 PostgreSQL 通过 `postgres-core` 单独编译。该生产配置仅依赖 Parrot Core、Runtime 及非业务基础库。通用操作回执与子流程共享的密钥、角色和声明身份不再由 Workflow 模块定义。Agent 的 `postgres` 工作队列消费精简存储。`postgres` 兼容组合继续包含内置 Workflow，`receipt-http` 继续启用该组合。两类部署仍使用相同数据库迁移和旧版取消证明读取。 〔[T37-05.65](../../docs/progress/evidence/orchestration-postgres-core-fb27aa00.json)〕

迁移模式在 Linux 上的隔离容器启动同版 Scheme 服务，使用只读挂载的数据库套接字直连已提升的 PostgreSQL。TLS 字节流经私有套接字与 SSH 隧道到达服务。新实例重新建立日志与授权配对，不跨进程复制池对象或 VM 引用。 〔[T37-05.72](../../docs/progress/evidence/orchestration-scheme-migrate-ce2afa0a.json)〕

服务实例独立建立 PostgreSQL 日志和实时授权读取器。接管时替换 CA 与客户端身份，重新从已提升的副本恢复原路由。客户端以原始等待记录和新 VM 的 PendingToken 验证重放。凭证不写入日志或策略快照。 〔[T37-05.71](../../docs/progress/evidence/orchestration-mtls-promotion-2cb97362.json)〕

Runtime 用借用型 `EventPolicyDomain` 比较后端对象身份，不依赖 SQL 驱动、Actor 或 VM。PostgreSQL 用同一 SQLx 连接池各克隆共享的选项对象标识本地授权域。该对象不参与序列化。服务实例各有自己的日志和授权配对，可共同使用同一可写数据库。内存与文件后端沿用现有外部授权检查。 〔[T37-05.70](../../docs/progress/evidence/orchestration-policy-domain-0fb6d92d.json)〕

`EventWritePolicy` 只描述作用域、策略修订、授权快照、能力、资源、必要操作和可选截止时间。`CapabilityAuthority::requires_atomic_event_policy` 声明事务要求，`AtomicEventStore::append_batch_if_authorized` 缺省拒绝。PostgreSQL 的受保护追加与策略发布共用租户锁。Scheme 路由登记、等待创建、终态、领取、业务结算及对账复用此接口。普通追加和外部内存授权保持原有语义。 〔[T37-05.69](../../docs/progress/evidence/orchestration-policy-cas-5101b7eb.json)〕

依赖仅位于 Durable 的 `service-mtls` 特性。每次调用使用新 TLS 1.3 连接，要求双向证书和 `parrot-durable/1`，禁用会话恢复。信任根验证证书链，客户端另外验证服务名，服务端按叶证书 DER 的 SHA-256 精确选择命名空间和处理器。Scheme 使用空外层 run 和绑定了具体 run 的 `SchemeContinuationService`，由后者核对内部流、操作和实时能力。空 run 只匹配空 run。 〔[T37-05.68](../../docs/progress/evidence/orchestration-service-mtls-5dc2ec00.json)〕

PostgreSQL 运行租约和定时器在同一事务里修改业务记录、分配订阅序号并写入事件。等待订阅流锁可能耗尽剩余有效期。写完事件后以数据库时钟复核期限，过期则回滚业务记录、订阅序号和事件。批量领取以整批最早的到期时间为准。 〔[T37-05.67](../../docs/progress/evidence/orchestration-feed-expiry-6483e3a5.json)〕

Durable 的 `receipt-http-core` 只启用 `postgres-core` 和 HTTP 客户端，适合通用签名操作查证。Agent 的 `receipt-http` 依赖前者，沿用 Provider、MCP 和专属预算。Durable 的 `receipt-http` 仍包含完整 PostgreSQL 和子流程查证。分开执行依赖审计，避免集成构建合并特性后掩盖反向依赖。 〔[T37-05.66](../../docs/progress/evidence/orchestration-http-core-61466367.json)〕

PostgreSQL 监督器按已部署节点的 kind、版本和等待策略注册应用。通知只定位持久等待，执行器的 `resolution_proof` 才能提供结果。库存节点接入没有改变 Core 或 Runtime。子流程派发和父子取消有各自的模块。PostgreSQL 构建仍依赖 Workflow Core 并包含专用查询，完全独立部署仍待验证。 〔[T37-03.56](../../docs/progress/evidence/orchestration-application-wait-c6d2918c.json)〕

Runtime 的 `CheckpointStore::inspect_dispatch` 由存储提供，只接收已接纳的命名空间、检查点修订和 fencing token。通用控制面在读取后再次检查租户权限。内存模式可绑定 Worker 队列，PostgreSQL 同时读取队列及运行租约，服务模式按需启用同一操作。 〔[T37-03.55](../../docs/progress/evidence/orchestration-inspection-efd72458.json)〕

### Parrot Adapter

`parrot-orchestration-parrot-adapter` 将 Actor 节点映射到 `BoxedActorRef`、Thread Runtime 和 Actix Runtime。该 crate 是可选依赖，轻量决策引擎可以完全不引入它。

### Scheme API 与 canonical adapter

常驻进程与故障控制器独立运行。日志将每轮 Actor、FSM 和 Scheme 组合故障与数据库延迟窗口分开计数。`4d70c0c2` 的 1,403 轮中，两个窗口内的最少运行次数分别为 4,700 和 1,300。采样只描述常驻进程。 〔[T37-09.33](../../docs/progress/evidence/orchestration-linux-soak-final-4d70c0c2-20261229.json)〕

两轮分别绑定启动记录中的源码提交、预编译制品、脚本摘要和容器身份。数据库延迟、事务中断和恢复与常驻运行重叠。 〔[T37-09.160](../../docs/progress/evidence/orchestration-linux-soak-pair-20261230.json)〕

长稳启动记录绑定主库提交、文档脚本提交、预构建二进制和脚本摘要。故障任务按测试清单核对顶层结果，专用主备控制器入口另验。 〔[T37-09.161](../../docs/progress/evidence/orchestration-linux-soak-start-d6b60963.json)〕

Windows 的三种证据分别记录 Rust 全目标类型检查、C 消费者目标格式、原生进程运行。每种证据明确绑定对应 Git 提交。 〔[T37-09.162](../../docs/progress/evidence/orchestration-windows-cross-d6b60963.json)〕

外部消费者通过 crates.io 锁定的 parrot-scheme-rust 使用 VM，宿主由当前仓库 interop/scheme 提供。在检出相邻 Scheme 源码之前核对 Cargo 编译记录，避免用同名本地包或其它桥接层代替声明的依赖。 〔[T37-09.163](../../docs/progress/evidence/orchestration-scheme-isolation-76b3c933.json)〕

共享与隔离 VM 沿用同一个执行器。脚本启动、切片、挂起、恢复和输出共用单调截止时间，过期后退役本次交互。 〔[T37-09.164](../../docs/progress/evidence/orchestration-resident-time-e7fe8f86.json)〕

`SchemeContinuationService::dispatch_once` 位于受信适配器中。使用现有 AtomicEventStore 的条件追加竞争业务操作号。续跑日志保持两条事件，领取另用独立事件流。恢复 VM 仍用原有 PendingToken 和明确的 Datum 投影，不保存 VM 句柄。 〔[T37-09.87](../../docs/progress/evidence/orchestration-scheme-dispatch-c7c244ee.json)〕

两台受信主机使用同一组命名空间和操作号争取派发权。独立业务服务记录操作号和原生投影结果，恢复者在新 VM 中使用新令牌。两个测试服务分别使用控制机上的独立文件目录，不能推导出跨机存储容灾能力。 〔[T37-09.88](../../docs/progress/evidence/orchestration-scheme-dispatch-handoff-7972de14.json)〕

WASM 客体的标准库源码路径统一映射到编译器提交目录，避免依赖构建主机是否安装 rust-src。 〔[T37-09.100](../../docs/progress/evidence/orchestration-gateway-wasm-4657e65e.json)〕

JVM 进程测试分开校验文件系统路径和传给进程的原始类路径字节。macOS 文件系统拒绝非法文件名时仍传递原始参数。 〔[T37-09.111](../../docs/progress/evidence/orchestration-matrix-path-b43b3d32.json)〕

跨语言工作区的 crawler-lab 组件与 JVM 网关固定使用同一版本的 JAR 插件，避免因 Maven 默认生命周期变化引入不同的构建依赖。 〔[T37-09.110](../../docs/progress/evidence/orchestration-jvm-jar-5ec23837.json)〕

Actor 子实例错误完成可能早于首次轮询返回。测试通过桥接通道控制完成顺序，确保覆盖未读取错误的清理路径。 〔[T37-09.109](../../docs/progress/evidence/orchestration-child-error-e64ce3de.json)〕

派生宏的文档测试在工作区通过路径引用下游 API。发布时 Cargo 忽略无版本的开发依赖，运行时依赖和功能开关保持原样。 〔[T37-09.108](../../docs/progress/evidence/orchestration-offline-macros-61129358.json)〕

FSM 外部进程测试将首次派发租约与恢复客户端分开，重启前先核对目标端派发与进入计算的次数，再验证重启后仅查账。 〔[T37-09.107](../../docs/progress/evidence/orchestration-process-receipt-e772694d.json)〕

文件后端在同步临时文件后，由执行替换的工作线程再次检查定时器和幂等租约的到期上界。已过期则保留原文件及领取记录。 〔[T37-09.106](../../docs/progress/evidence/orchestration-file-write-fencing-38e542b5.json)〕

Actor 重建测试按代分别验证创建预算。首次初始化主动失败与旧实例退出分别覆盖，生产运行时保持原有期限。 〔[T37-09.105](../../docs/progress/evidence/orchestration-actor-init-960aec71.json)〕

读取授权到期测试沿用独立 mTLS 消费者、专用路由与真实 PostgreSQL。服务端和数据库在 macOS，客户端可在 Linux 独立运行。 〔[T37-09.104](../../docs/progress/evidence/orchestration-scheme-expiry-client-886da0e3.json)〕

新路由写入确认覆盖等待记录的读取和绑定检查，读取前后均要求 read、create。恢复已有路由仍按 read 授权，失败时不推断发生了新写入。 〔[T37-09.103](../../docs/progress/evidence/orchestration-scheme-pg-expiry-6f4b549d.json)〕

续跑服务将读取和变更授权作为同一次策略检查的输入。登记路由和创建检查 read、create，完成检查 read、resolve，取消检查 read、cancel。 〔[T37-09.102](../../docs/progress/evidence/orchestration-scheme-read-expiry-ead4f788.json)〕

C 宿主把自有配置字节交给共享阻塞池，图在共享 Tokio 工作线程上构建和执行。原生回调仍由调用线程处理，拒绝回调会关闭任务。 〔[T37-09.97](../../docs/progress/evidence/orchestration-native-stack-21301f16.json)〕

本地 loader 测试通过无版本的自身路径依赖启用，不进入发布图。 〔[T37-09.98](../../docs/progress/evidence/orchestration-cold-packages-21301f16.json)〕

Windows 使用同目录原子替换。重试前检查接收端是否关闭及提交有效期。 〔[T37-05.73](../../docs/progress/evidence/orchestration-durable-replace-e47a63f0.json)〕

持久流测试为多轮通讯与日志刷盘分配同一节点时限，恢复时沿用相同定义。 〔[T37-04.22](../../docs/progress/evidence/orchestration-actor-stream-e36e662f.json)〕

发送方计算一次绝对时限，目标端从绑定的请求取得该值。存储在发布前检查有效窗口。撤回和业务回执继续按原版本和领取身份提交。 〔[T37-04.23](../../docs/progress/evidence/orchestration-actor-tell-deadline-ef0c93cb.json)〕

操作索引和生产者预留分别以预期版本 0 写入。发送端采用父请求和本地超时的较早值，接收端再与会话时限取最小值。生产者得到收紧后的绝对时间。 〔[T37-04.24](../../docs/progress/evidence/orchestration-actor-stream-admission-a1898210.json)〕

分片容量、监督和可达性由 parrot-node 控制。普通 Actor 无需编排和上层应用；Core 和通用 Runtime 不依赖 Actor 或 VM。 〔[T37-04.25](../../docs/progress/evidence/orchestration-shard-policy-a7be4e13.json)〕

适配器基于本地单调时钟、父剩余预算及绝对期限约束同一次调用。增量流服务端独立检查传入预算和最大存活时间。 〔[T37-04.26](../../docs/progress/evidence/orchestration-actor-budget-5e5427d2.json)〕

ActorAttemptServer 在受权宿主内按租户和应用隔离。Prepare 核验身份与期限并预留票据。Start 验证含输入、元数据与预算的摘要。Cancel 和 Lookup 独立处理，锁内决定状态，锁外唤醒。 〔[T37-04.28](../../docs/progress/evidence/orchestration-actor-attempt-2acb27b6.json)〕

授权期间的并发决议由两个进程复验。测试端先报告就绪，持有方读到派发权和挂起记录后才通知另一端提交版本 2。两条同步事件仅供测试使用，生产接口不依赖它们。 〔[T37-09.96](../../docs/progress/evidence/orchestration-scheme-grant-6202635d.json)〕

受控切换允许在控制器或 Linux 上恢复续跑服务，分别校验身份和策略修订。 〔[T37-09.95](../../docs/progress/evidence/orchestration-scheme-recheck-584f5e2d.json)〕

已获派发权的服务在同一份策略快照上核对 `read`、`resolve` 和本次操作，再重读原挂起记录。只有与原记录一致的 `Pending` 才可进入回调。并发终态须再次授权才可返回给查账方。 〔[T37-09.94](../../docs/progress/evidence/orchestration-scheme-callback-452db98f.json)〕

续跑服务为每次实时授权查询计算一个五秒单调时钟上限。等待查询和接纳返回值共用该时刻，返回值在到期后不可用于授权。父操作时限继续独立约束派发与查账。 〔[T37-09.159](../../docs/progress/evidence/orchestration-scheme-grant-timeout-92a6122a.json)〕

Scheme 的业务账本和 Journal 可以位于不同的数据库集群。领取和终态由 Journal 独立保存，业务系统按原操作号保存回执。提交应答丢失时保留原领取记录，只允许从可信账本读回原始凭证，再以原等待版本补写终态。两个集群独立提交，无法从一侧缺少记录推断另一侧未执行。 〔[T37-09.93](../../docs/progress/evidence/orchestration-scheme-commit-88348316.json)〕

PostgreSQL 普通事件追加在事务取得运行锁并校验租约后读取序号。条件批量追加继续比对调用者的期望序号，重复提交同一事件时按原始内容去重。Scheme 的 Journal 和业务回执分别由独立服务处理，当前验证共用一个同步复制集群。接管者在提升后的库读取同一操作号，以已确认的业务记录恢复。 〔[T37-09.92](../../docs/progress/evidence/orchestration-scheme-replica-564e19e4.json)〕

领取方与接管方使用独立路径访问同一 Journal 和业务账本。领取方单侧断链后，接管方只读查询原操作的业务回执并按版本提交。旧工作者重连时读取已提交结果，不能回收领取权或重复执行。 〔[T37-09.91](../../docs/progress/evidence/orchestration-scheme-partition-4e1e737e.json)〕

双机部署将独占派发记录和业务回执保存在两个独立进程中。工作者按原操作号查账，只有确认的业务结果才能推动等待记录从版本 1 变为版本 2。两套服务都重启后，另一台主机使用全新 VM 读取结果。 〔[T37-09.90](../../docs/progress/evidence/orchestration-scheme-service-crash-9e4fbce4.json)〕

`SchemeContinuationService::reconcile_dispatch` 只在受信适配器提供。业务账本按完整 DurableNamespace 和 operation_id 查询，回执携带原始等待及业务终态。授权和领取都通过后才调用只读查询。通用 Runtime、Scheme ABI 和 VM 不持有账本凭证。 〔[T37-09.89](../../docs/progress/evidence/orchestration-scheme-reconcile-f30656a5.json)〕

Scheme C ABI v2 沿用同一公开头文件和测试程序。Windows 以 CRT 线程完成续跑、取消和释放，Unix 使用 pthread，事件序号、所有权及令牌校验共享同一组断言。Windows 原生运行须装载当前构建生成的 DLL。 〔[T37-09.86](../../docs/progress/evidence/orchestration-windows-consumers-2bc5a5a2.json)〕

宿主可以在独立的受信事件流持久化续跑路由。每个范围与续跑号只对应一份不可改写的登记。服务重启时按可信命名空间和编号查询原始授权版本，复核当前策略后开放受限服务。登记、等待、终态分别确认。 〔[T37-09.85](../../docs/progress/evidence/orchestration-scheme-route-b9d4ccad.json)〕

`SchemeContinuationService::with_live_authority` 复用 Runtime 的 `CapabilityAuthority`、`PolicyScope` 及 Core 的 `CapabilitySet::require_scoped`。路由绑定父检查点的能力摘要和策略修订，按过程名检查读写权限。授权信息由宿主提供，既有 Scheme Wire、原生 Datum 和 PendingToken 契约不变。 〔[T37-09.84](../../docs/progress/evidence/orchestration-scheme-live-1794ee7a.json)〕

原生 C 进程加载 `parrot-orchestration-scheme-ffi`。其唯一直接依赖为启用 `native` 的 adapter。FFI 持有不透明句柄并处理外部指针，adapter 提供安全 Rust 入口。它用 `SchemeNode`、`InlineRuntime` 和原生 `Registry` 运行受信任的单节点流程。C 端只能处理授权的只读查询。VM 的 PendingToken 和调度仍由 interop/scheme 持有。进程内桥接不承诺崩溃后恢复 C 指针。见[原生契约](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md#142-native-ffi-abi)。

`parrot-orchestration-scheme-api` 只定义稳定的跨语言编排 ABI、Wire Envelope、错误、取消、
budget、capability、版本和 Unknown outcome。它不实现 Scheme Datum、HostReference、
continuation、fiber、VM template 或 resident runtime。

`parrot-orchestration-scheme-adapter` 负责实际接线，必须复用仓库已有
`interop/scheme` 的 `parrot_scheme::Datum`、`HostReference`、`CapabilityRegistry`、
`PendingToken`、`VmTemplate`/`SharedTemplate` 和 resident `SchemeActor`。当前 API 中的
`wire::SchemeWireEnvelope` v2 只承载不透明字节，旧 `SchemeDatum` 与
`InlineSchemeHost` 和 JSON 编解码仅用于兼容迁移，生产路径不得继续扩展。

Scheme adapter 提供 canonical `parrot_scheme::Context` 到 `SchemeNode` 的映射，并提供
`to_datum`/`from_datum` 的显式 tagged conversion。Workflow Activity、Decision evaluator
和 FSM action 复用同一条节点路径，把 RunContext 的 tenant、trace、deadline、取消、预算和
capability 传播到 canonical host。VM 具体实现仍由 `parrot-scheme-rust` 负责。JSON 只能作为
旧 ABI 的 debug projection。

除了无状态的 `SchemeNode`，adapter 还提供 `ResidentSchemeNode`。它持有一个共享的
`parrot_scheme::SchemeActor`，通过 `Command::Deliver` 传递 canonical `Datum`，用递增
generation 做 admission fencing。持锁后按 Actor 当前代次和节点计数器分配下一代，
拒绝溢出。取消排队调用只丢弃等待锁的 future。执行中断由 canonical host 在释放锁前
取消并移除 VM、撤销该次调用借出的 registry。这里不再排队发送 `Command::Cancel`。
异步 host 回调
使用 `complete_pending`/`fail_pending` 操作 canonical `PendingToken`，不创建第二个
continuation scheduler。`capability_reference` 和 `capability_from_reference` 只通过
`CapabilityRegistry` 验证 opaque `HostReference`，文本 token 不能伪造权限。

跨进程恢复不序列化 `PendingToken`。adapter 提供 `SchemeContinuationRecord`、
`SchemeContinuationStore`、`InMemorySchemeContinuationStore` 和
`FileSchemeContinuationStore`。基础记录保存 continuation id、run/node/step、generation、
procedure、payload digest、deadline、版本和显式 `SchemeContinuationState` projection。
外部完成先用版本 CAS 把 record 从 `Pending` 置为 `Completed`、`Failed`、`Cancelled` 或
`Unknown`，再尝试发布到当前 VM token。旧 VM 拒绝迟到完成时，Durable record 仍是权威，
v1 新 VM 可用 `replay_continuation`。v2 使用 `replay_stored_continuation` 核对绑定。两者沿用 canonical
token 的生命周期，同时没有在编排层复制 VM scheduler 或伪造 token identity。文件 store
使用 namespace 哈希目录、带 owner pid/token 的 create-new stale lock、fsync+rename 和父目录同步。
Unix 上通过 `kill(pid, 0)` 保留仍存活的 owner，只在 owner 已退出且超过 stale 阈值时回收，析构
也只删除自己 token 的 lock。跨主机部署必须换成公司 Durable Service 的同一 CAS 合同。

`DurableSchemeContinuationStore` 复用 Runtime 的 `AtomicEventStore`，可注入
`DurableServiceClient`。该接口要求后端原子完成序号校验和写入，默认的先读后写实现不具备此保证。
事件流以 application、runtime、tenant、run 和 continuation id 共同隔离，使用独立的流，
业务运行的事件游标不受影响。每次写入的 UUID 只标识尝试，对账使用业务身份。

版本 2 由 `SchemeContinuationRecord::pending_bound` 创建，绑定流程和过程的版本与源码摘要、
输入摘要、权限集合摘要、父预算快照、绝对截止时间及结果投影。宿主从受信检查点重建期望值。
工作进程用 `authorize_dispatch` 校验，`commit_continuation` 无需持有 VM token 即可写终态。
重启后只有 `replay_stored_continuation` 可以把核对后的值发布给新等待点。
`durable-service` 特性提供仅服务一个已授权操作的 `SchemeContinuationService`，
服务端会复核读写范围、记录身份和终态。生产 RPC 必须自行认证并选择对应的授权操作。
同机独立 VM 交接见 [验收记录](../../docs/progress/evidence/orchestration-scheme-handoff-9d174e0f.json)。
[双机实测](../../docs/progress/evidence/orchestration-scheme-handoff-b5038b8f.json)覆盖挂起和恢复 VM 分别位于 macOS 与 Linux 的情况。只有请求绑定与可移植终态跨机传输，宿主句柄和等待 token 均不跨进程。重复发布保护仅作用于同一 token，多个恢复者驱动后续副作用时，仍须申请运行租约并按业务键去重。

需要重建 VM 时使用 `RestartableSchemeNode`。它保存 canonical `SchemeActorConfig`、
`ActorHostBackend` 和脚本来源，提供显式 `stop`/`restart`。重启只建立新 VM，不自动重放旧
generation。观察到 VM 停止时返回 Unknown。重启与投递共用互斥锁，在重启期间排队的
调用会在获得锁后重新检查取消和 deadline。应用必须通过 operation id 对账后再决定
是否发起新 generation，避免 Scheme VM 重启把外部副作用重复执行。

Scheme 错误必须按 canonical 类型分类，不能通过错误文本猜测。`Error::OutcomeUnknown`
映射为 `NodeOutcome::Unknown`，并使用稳定的 `run_id:step_id` operation id。`Error::Deadline`
以及 VM 的 `ErrorKind::HostTimeout` 也进入 Unknown，因为调用可能已经经过 host admission。
VM 的 `ErrorKind::Cancelled`/`Interrupted` 和编排取消句柄映射为 `NodeError::Cancelled`，不会
触发节点重试。`Error::Revoked`、权限、转换、编译和其它 VM/host 错误映射为
`NodeError::NonRetryable`。Resident `SchemeActor` 的 `Status::Failed` 使用同一分类，
`Status::Busy`/`Waiting` 保持 Unknown。这样 deadline、取消和未知结果都能被 Runtime 的
事件、checkpoint 和恢复语义观察到。

### FSM 组件与 Decision Adapter

FSM 有两种合法形态。它可以作为独立的 Parrot 组件运行，也可以作为
Decision 应用的确定性和概率状态组件，通过独立的
`parrot-orchestration-fsm-adapter` 接入编排层：

```text
parrot-orchestration-core
        |
parrot-orchestration-runtime
        |
parrot-orchestration-fsm-adapter
        |
+----------------------+----------------------+
|                      |
parrot-fsm-core   parrot-fsm-actor
```

`parrot-fsm-core` 提供纯 Rust 状态机、概率分布、exact rational、belief-state、Monte Carlo、seeded/replay RNG、snapshot、CAS 和生命周期。它同时提供 `FilePersistence`，使用 per-instance OS lock、临时文件 `fsync`、原子 rename 和目录同步支持单机跨重启、跨进程恢复。`InMemoryPersistence` 只适用于 inline-dev 和单进程测试。`parrot-fsm-actor` 提供 Actor-per-Instance、Service Actor、Wire 1.0、远程访问和基础部署生命周期。

独立形态下，`parrot-fsm-core` 可以被 Parrot 服务、Workflow、Agent 或其他业务 Actor
直接使用，`parrot-fsm-actor` 可以把状态机作为独立 Actor 服务、远程 Worker 或
federation endpoint 暴露。独立 FSM 的实例、定义、版本、权限、预算、snapshot、
replay 和外部 effect 仍然必须遵守同一套生命周期与 Durable 语义。它不要求先创建
Decision run，也不把 Decision 的规则表当作自己的公共 API。

适配器暴露 `fsm.transition`、`fsm.evaluate`、`fsm.distribution`、`fsm.belief`、`fsm.simulate`、`fsm.replay` 和 `fsm.actor` 节点。每个节点固定 machine id、definition version、输入输出 Schema、预算、deadline、取消、capability、幂等键和副作用等级。启用 `actor` feature 时，`DynEngineBackend` 可以包裹 `parrot-fsm-actor::RemoteFsmClient`。FSM 的 canonical JSON 结果在 adapter 边界统一转换为稳定排序的 tagged projection，不能直接把普通 JSON 当作 orchestration value。transition/actor 的 event 由节点配置显式指定，未指定时才兼容读取 `NodeContext.input.event`。

真实 Actor 适配路径由仓库外部 consumer fixture
`integration/parrot-fsm-orchestration` 固定。fixture 只使用公开 API，启动真实
`ThreadActorSystem`，将 `FsmServiceActor` 暴露在 `/user/parrot-fsm`，通过
`RemoteFsmClient` 的 JSON 与 `+datum` Wire 调用，再由 `DynEngineBackend` 转换为
`OrchestrationValue`。它覆盖重复 event id 的幂等回放、缺失实例错误和两种 Wire 结果投影。
该证据不替代远程多进程、证书轮换、跨主机 fencing、Durable outbox 和长稳验收。

仓外 `integration/parrot-fsm-process-orchestration` 现在补充了独立进程恢复夹具。
目标进程使用 `parrot-fsm-core::FilePersistence` 写入实例 snapshot，目标被终止后由
新进程重新加载相同实例，测试同时核对 `current_state` 和 snapshot `version`，因此
event reply ledger 不再是唯一的恢复依据。重连 source 使用同一测试 CA 签发的新客户端
证书，验证远端连接可以在客户端证书滚动后重新建立。该批次只证明仓内 reference
backend、CA 域内的本地 conformance 和客户端换证流程，不证明生产 CA 分发、跨主机
密钥轮换、数据库/公司 Durable Service fencing、in-flight crash reconciliation 或
effect/outbox 恢复。收据为 `orchestration-fsm-process-durable-rotation-20261226`。

当 `FsmBackend::execute` 返回 `unknown=true` 时，`DurableFsmBackend` 保留 fencing lease，
不会自动重放操作。恢复 worker 在旧 lease 过期后可以调用
`DurableFsmBackend::reconcile`，由具体 backend 的 `FsmBackend::reconcile` 查询 operation
ledger，只在取得 terminal response 后持久化并释放唯一结果。若本轮 reconcile 仍无法证明
terminal result，适配器返回 Unknown 并释放本轮恢复 lease，下一轮可以立即再次对账，不必
被动等待本轮 TTL。`fsm.transition` 和 `fsm.actor` 在未显式配置 `event_id` 时使用
`run_id:node_id:step_id` 作为稳定 event id，配合 FSM dedup window 防止恢复重复转移。

长执行操作可以通过 `DurableFsmBackend::with_lease_ttl_ms` 启用半 TTL 自动续租。执行或
reconcile 的 future 同时驱动续租，使用同一 fencing token，在写入终态前再次 renew。
调用被丢弃时续租停止，原租约到期后再向业务账本对账。证据为 `orchestration-fsm-drop-8cc5755a`。
续租失败不会把已经完成但尚未持久化的响应伪装成成功，而是返回 Unknown，交给后续 reconcile。
未启用 TTL 时保持兼容行为。该机制只证明本地 `IdempotencyStore` 的租约不会因执行时间
超过初始 TTL 而误抢占，跨主机 PostgreSQL/company Durable Service、进程崩溃窗口和长期
reconciliation 仍需要独立证据。FSM actor 的多进程夹具已经证明 FilePersistence
snapshot 恢复和同 CA 客户端证书滚动，不能把这项 reference 证据外推为跨主机 fencing
或生产密钥生命周期完成。

`FsmNode` 在后端 admission 前检查取消句柄和父级 deadline。已取消请求返回
`NodeError::Cancelled`，已过期 deadline 返回稳定 operation id 的 `Unknown` 检查点。后端
已经接纳后的取消竞态继续按 Unknown 处理，保持与远端 FSM 和 Actor 节点相同的恢复语义。

FSM 不负责通用编排中的 Activity、Timer、WaitEvent、HumanTask、Subflow、Compensation、EventStore、LeaseStore、outbox、Provider、MCP、Session 或多媒体策略。这些职责分别属于 Runtime、Workflow 和 Agent。FSM 的 action 通过 effect intent 和 outbox 接入 Durable，不能直接把外部副作用当成状态转移的一部分。

确定性与概率 FSM 共享 `stage_fsm_transition` 和 `recover_fsm_transition`。
适配器把隔离候选的 InstanceSnapshot、TransitionResult、决策记录、操作 ID 和预算写到同一
DecisionEvaluated 事件，再与检查点和 Outbox 原子提交。发布使用 `FsmEffectPublisher`
与 `DurableFsmBackend` 的派发记录和只读对账。详见[决策引擎](../../docs/PARROT_DECISION_ENGINE.md)。

## 运行时隔离和 Agent

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_ARCHITECTURE.md)。

Runtime 提供任务作用域内的 `metrics::Metrics`，只依赖标准库和既有异步运行时。宿主按部署创建实例，在派生任务前调用 `observation::capture`。部署方负责 HTTP 路由、认证和准入，HTTP 库仅用于外部消费测试。AgentActivity 向 Provider 用量表传入共享计数器，Provider API 无需依赖编排。计量数据允许进程重启后归零。结算依赖持久化回执。 〔[T37-03.54](../../docs/progress/evidence/orchestration-metrics-da61543d.json)〕

通用 Runtime 只持有请求范围的 `observation::Observer`，不依赖 Actor 或导出协议。Parrot adapter 使用 `trace_execution`、原生 TraceContext 和 SpanGuard，在每次轮询时设置父子身份，实际发送由 parrot-app 的 TraceExporter 负责。 〔[T37-03.53](../../docs/progress/evidence/orchestration-otlp-fc944443.json)〕

内存、文件测试及独立 Actor 配置分别由 Runtime、Durable 和 Actor adapter 负责。宿主按显式 profile 选择解析类型，拒绝未知字段和后端混用。通用 HealthStatus 提供探针响应，监听地址、认证与 TLS 由服务宿主配置。 〔[T37-03.52](../../docs/progress/evidence/orchestration-profiles-52a109c3.json)〕

运行状态由持久检查点确认。`MemoryControlPlane` 的暂停、取消和恢复信号只作用于本机句柄。[T37-03.40](../../docs/progress/evidence/orchestration-control-ack-c8693cf4.json) 已区分命令接纳与运行状态。共享命令日志提供去重和回执重放。[T37-05.42](../../docs/progress/evidence/orchestration-postgres-control-337b23e1.json) 为 PostgreSQL 受管运行增加独立的持久命令表。运行租约持有者负责执行信号，数据库在检查点事务中结算回执。

开启 Durable 的 postgres 特性后，可给 InlineRuntime 注入 PostgresQueueDispatcher。
调度器只提交已登记的活动步骤，PostgresWorkerQueue 在应用和 Runtime 范围内分配领取令牌。
Worker 使用可信执行器运行原始节点，队列保存结果。图的状态归并、Schema 校验和最终检查点仍由
Runtime 负责。单节点派发见[专项测试](../../docs/progress/evidence/orchestration-worker-queue-eac1a4c2.json)。
并行分支按当前可用并发数分批执行。每轮先按声明顺序预留预算，统一提交活动节点上下文后才派发。
该轮运行期间检查点版本保持固定。需要重试的分支在同批任务结束后进入下一轮，
最终输出按原节点顺序归集。见[双分支复验](../../docs/progress/evidence/orchestration-worker-parallel-26515527.json)。

在 Worker 提交结果后、父检查点提交前退出时，恢复者显式加载 InFlight 检查点。
`ExecutionDispatcher::recover` 默认不提供回执。PostgreSQL 实现按活动步骤核验任务、派发版本和领取令牌。
Runtime 只归并与当前检查点相符的完整批次，沿用原校验、重试和条件提交路径。缺少证据时保留 Unknown。
见[本机进程退出和并行恢复](../../docs/progress/evidence/orchestration-worker-recover-28749c7e.json)。自动扫描与跨主机接管尚未验收。

控制面启动的运行在 `RunAdmission.start_digest` 保存原始请求摘要，预算结算和恢复时沿用。
启动成功检查点可在幂等回执缺失时充当恢复依据，重试必须重新通过权限、租约和请求一致性检查。
这个路径仅覆盖成功的 Start。通用命令由可选的 `with_command_journal` 在执行前登记，
执行后保存回执。命令日志按租户、应用、Runtime、命令号隔离，绑定主体、请求内容、图和策略版本。
重放返回原命令回执，运行状态由 inspect 查询。处于接纳与回执之间的操作保留未知结果。

Runtime 通过 `RuntimeRegistry` 解析：

```text
pub trait RuntimeRegistry {
    fn resolve_actor_runtime(&self, runtime_id: &str) -> Result<ActorRuntimeHandle, RuntimeError>;
}
```

共享 Runtime 适合多个应用共用 mailbox、Worker、监督和资源池。隔离依靠 `application_id`、`runtime_id`、`tenant_id`、`run_id` 和 Actor ACL。

独立 Runtime 适合独立故障域、不同资源配额、高风险流程和不同升级周期。应用代码仍然使用相同节点契约。

Runtime profile 至少包括：

- `InlineLightweight`
- `SharedParrotThread`
- `SharedParrotActix`
- `DedicatedParrot`
- `Hybrid`

### 应用边界

Workflow 的补偿执行权归 `CompensationStack`。内存与文件实现将注册项、运行范围、当前领取和完成进度放在同一记录中。只有新领取可派发，在途领取只能查询。独立状态表用于查询，不能单独授权执行。[T37-06.29](../../docs/progress/evidence/orchestration-compensation-recovery-cb7e2ba8.json) 覆盖同机恢复。

### Agent

原生媒体编码位于 `parrot-agent-providers` 的 `native-media` 特性内。Provider SPI 默认预留零字节，启用原生媒体时 Router 和 ProviderNodeAdapter 使用同一预留接口。核心图、通用运行时和默认 Provider 不新增解码依赖。网关编码仍由独立 codec 负责。 〔[T37-08.28](../../docs/progress/evidence/orchestration-native-media-d9faa3f7.json)〕

由宿主向 `PostgresProviderStreamServer` 显式传入租户专属 `ProviderStreamArchive`。归档只移出敏感正文和未确认帧。请求身份、消费位置、状态和归档摘要留在原库。归档 I/O 期间不占用数据库连接，回填后必须重新认证并接管。 〔[T37-08.27](../../docs/progress/evidence/orchestration-provider-archive-984dbbb4.json)〕

`parrot-agent-providers` 通过可选 `postgres` 特性提供 `PostgresProviderStreamServer` 和 `DurableProviderReader`。新消息 `DurableStreamCommand` 与 `DurableStreamReply` 使用独立 wire key。共享数据库按部署、租户、提供方及请求号隔离。写入者由唯一派发记录绑定，接管只替换读者，不启动第二次推理。原有 `stream_into` 保留通道交付语义。 〔[T37-08.26](../../docs/progress/evidence/orchestration-provider-stream-c7aa3d23.json)〕

`RemoteProvider` 保留聚合请求，增量调用通过 `ProviderStreamCommand` 和 `ProviderStreamReply` 完成。`ProviderStreamServer` 在现有 Actor Runtime 上托管有界会话。模型执行与邮箱分离，拉取立即返回事件或 Pending，取消无需排在模型推理之后。Provider SPI 和编排内核不引入传输依赖。 〔[T37-08.25](../../docs/progress/evidence/orchestration-actor-provider-a1ec5517.json)〕

Provider 保持独立 SPI。HTTP 网关在声明 streaming 且 GatewayCodec 提供 GatewayStreamCodec 时接受增量请求。适配器验证帧身份和顺序，Router 按累计增量计费和处理未知结果。通用编排层不依赖协议。 〔[T37-08.23](../../docs/progress/evidence/orchestration-gateway-stream-bb194b1c.json)〕

`parrot-agent-durable` 的可选 postgres 功能提供 `PostgresAgentStore`，同时实现 ChildRunStore 与 RunJournal。作用域来自宿主配置的应用、运行时和租户。AgentActivity 在媒体授权前检查作用域，并把流程版本、图、输入和元数据绑定到子运行。Journal 与关系记录分步提交，可按已完成的 Journal 补写子运行结果。通用编排内核不引入 SQL 或 Agent 依赖。

Provider SPI 区分未发出和结果未知，Router 只对前者自动切换。Agent Journal 在派发前记录供应商和步骤请求号。发生未知时，AgentActivity 保留子运行 Running，父运行按原操作号对账。Provider 回执只推进 Agent 当前节点，父运行仍需取得完整子运行结果。参见[恢复协议](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md#122-provider-router)。

Agent 自行实现 Provider、Tool、MCP、Session、Turn、多媒体、LLM Streaming 和 Agent 专用预算。Agent 可以把 Agent Run 暴露为 Workflow 的 `AgentActivity`。

## 应用、可靠性和互操作

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_ARCHITECTURE.md)。

Decision 自行实现 RuleSet、DecisionTable、Expression、Policy、冲突解决、解释、版本和确定性回放。Decision 默认使用内存节点，外部 Actor 访问必须显式声明。

Decision 可以使用 FSM 作为状态决策组件。FSM 的 definition digest、generation、decision record、概率报告和 replay record 必须进入编排事件和 checkpoint。FSM instance 不能绕过 Decision policy、Schema、tenant ACL、预算或 capability。需要 Actor 时只能通过 `parrot-orchestration-fsm-adapter` 访问共享或 dedicated Parrot Runtime。

Decision 的非确定性能力分成两层。Decision 可以提供一次性的概率策略接口，用于
带权规则选择、置信度和风险排序。它不再实现一套独立的分布、采样、belief 或
replay 引擎，而是通过 `DecisionProbabilityBackend` 调用 FSM 的概率能力。需要状态、
多步转移、belief evolution、Monte Carlo 或精确概率时，必须使用 FSM 节点。这样
Decision 保留策略、冲突、解释和版本职责，FSM 保留概率语义、随机数、预算和回放
职责。

概率 admission 同时受 `ProbabilityRequest.max_samples` 和上下文中
`BudgetSnapshot::steps_remaining()` 约束。backend 省略样本计数时按实际外层准入上限补齐，
显式超出外层预算的响应会被拒绝。父 `deadline_unix_ms` 在 backend 调用前检查，已过期时
返回带 operation id 的非重试 `OutcomeUnknown`，不会调用 FSM backend。

未来应用只需要实现 `OrchestrationApplication`、节点注册和应用级校验即可接入。

### Decision 组件分解

Decision 由可替换的小组件组成，组件之间通过 `NodeContext`、Schema、预算、取消、Trace、Event 和 Unknown 契约连接。以下组件属于本目标的强制范围，不能只停留在设计层：

`DecisionNodeExecutor` 在纯内存规则求值前检查 `CancellationHandle` 和父级
`deadline_unix_ms`。已取消请求返回结构化 `NodeError::Cancelled`，已过期父 deadline
返回带稳定 `run_id:step_id` 的 `NodeOutcome::Unknown` 检查点，避免恢复时把过期的
策略求值当成普通失败重试。回归证据为
`orchestration-decision-cancel-deadline-20261226`。

| 组件 | 职责 | Parrot 复用边界 |
|---|---|---|
| Input Adapter | 统一 OrchestrationValue、Schema、媒体引用、租户、会话和事件上下文，并保存输入摘要 | 复用 Core value、Schema、Metadata 和 Trace |
| Fact/Feature Snapshot | 固定请求事实、用户/设备/环境特征、来源、snapshot id 和版本 | 复用 Durable、Event、CAS 和 tenant capability |
| Schema and Type Checker | 校验输入、规则参数、动作和解释输出 | 复用 Core Schema，JSON Schema 只做显式 projection |
| Rule Model | RuleSet、DecisionTable、规则引用、默认规则、拒绝规则和有效期 | Decision 自己维护版本化模型 |
| Expression Evaluator | 受限 AST、三值逻辑、比较、集合、字符串、长度、时间和缺失值 | 复用预算、deadline、取消和 Unknown |
| Conflict Resolver | FirstMatch、Priority、Collect、Deny/Permit override、MostSpecific 和 ErrorOnTie | 复用 deterministic event/replay |
| Result and Action Model | decision、actions、obligations、advice、risk、confidence、explanation 和 Unknown | 动作只产生提案，副作用交给 Workflow/Actor |
| Probability and Scoring | 评分、阈值、加权选择、概率、seed、样本预算和校准信息 | 一次性概率调用 `DecisionProbabilityBackend`，多步状态复用 FSM |
| State and Temporal Rules | FSM 状态、计数器、冷却、窗口聚合、有效期和事件序列 | `TemporalStateStore` 提供 Memory/File sequence CAS，FSM 负责多步状态机，Workflow 负责长等待和人工任务 |
| Policy Lifecycle | Draft、Canary、Active、Retired、promotion、rollback、租户覆盖和 kill switch | 复用版本 admission、CAS 和审计事件 |
| Explanation and Audit | 命中规则、未命中原因、谓词结果、特征来源、冲突决议、预算和 Trace | 复用 EventStore、Metadata 和脱敏策略 |
| Replay and Diff | 输入/特征快照 replay、版本 diff、只读 shadow evaluation 和结果 diff | `RuleSet::shadow_evaluate` 禁止外部副作用，复用 Unknown 和 idempotency |
| Rollout and Experiment | 稳定 hash 分桶、实验 arm 选择、灰度和回滚 | `PolicyRollout` 与 `DecisionExperiment` 负责稳定选择，曝光记录和统计归档由 runtime/deployment 适配器负责 |
| External Fact/MCP Gateway | 受控读取、授权缓存、持久派发、只读对账和 Unknown | Decision 经 `McpFactProvider` 复用 Agent 会话，标准传输为 `StreamableHttpTransport` 或 `JsonRpcStdioTransport`。本机[缓存授权](../../docs/progress/evidence/orchestration-fact-cache-a35b6544.json)、[事实对账](../../docs/progress/evidence/orchestration-mcp-recovery-a02cb9ed.json)、[HTTP](../../docs/progress/evidence/orchestration-mcp-http-1bf7476c.json)和 [stdio](../../docs/progress/evidence/orchestration-mcp-stdio-df8bddb5.json)有独立收据 |
| Cache | 编译规则、feature snapshot 和纯函数结果缓存 | 键必须含租户、策略、输入摘要、snapshot 和执行配置 |
| Safety and Governance | 字段访问、敏感数据、审批、签名、策略发布和高风险动作拦截 | 复用 capability、HumanTask、Workflow 和审计 |
| Metrics and Health | 命中率、Unknown、冲突、预算、延迟、缓存、版本和外部事实指标 | 复用 Runtime event/trace/metrics |

每个组件都必须有单元、集成、故障、恢复、压力和 replay 证据。缺少实现或成功证据的组件保持“进行中”或“已实现待验证”，整个 Orchestration 目标不能关闭。

#### Decision Core 当前 API 映射

实现必须优先复用 `parrot-decision-core` 的稳定数据契约，不在 Runtime 或应用适配器中复制一套结果类型：

| 能力 | Core API | 关键不变量 |
|---|---|---|
| 输入适配 | `DecisionInputAdapter`、`DefaultInputAdapter`、`InputAdaptationContext` | 租户、source、request id 非空，Schema 先校验，再生成稳定 input digest |
| 事实快照 | `FactSnapshot`、`FactSnapshotStore`、`InMemoryFactSnapshotStore`、`FileFactSnapshotStore` | snapshot id/tenant/version 固定，digest 参与 replay，同 id 不同内容返回 CAS 冲突，文件实现支持重启恢复 |
| 结果与未知 | `DecisionOutcome`、`UnknownOutcome`、`ActionProposal` | 未知结果必须带 reason/retryable/explanation，副作用只能作为 action proposal |
| 评分和时间 | `ScorePolicy`、`calibrate_probabilities`、`TemporalRule`、`TemporalState` | 非法浮点、阈值、有效期、冷却和计数必须显式失败或拒绝 |
| 策略生命周期 | `DecisionPolicyRegistry::set_status`、`rollback`、`set_kill_switch`、`select` | run 固定 policy version/digest，kill switch 禁止 active/rollout |
| replay/diff/audit | `RuleSet::record`、`replay`、`diff`、`shadow_evaluate`、`RedactionPolicy`、`DecisionAuditRecord`、`EventStoreDecisionAuditSink`、`EventStoreDecisionAuditExporter`、`FileDecisionAuditPublisher`、`DurableDecisionAuditPublisher`、`DurableDecisionAuditCursorStore` | replay 比较完整结果，shadow 只读，diff 按 rule id，审计摘要脱敏后进入 `DecisionEvaluated` 事件并可按 cursor 导出；文件 publisher 提供单机 event-id 持久 admission，独立服务提供签名发布和订阅进度 CAS |
| 外部事实 | `ExternalFactProvider`、`ProviderFactGateway`、`FactRequest`、`FactCache` | capability、deadline、租户身份和幂等键先 admission，重复键复用响应，失败映射 Unknown；Memory/File cache 按 tenant/provider/fact/idempotency 隔离并按逻辑时间过期 |
| cache/governance/metrics | `DecisionCache`、`InMemoryDecisionCache`、`FileDecisionCache`、`TemporalStateStore`、`InMemoryTemporalStateStore`、`FileTemporalStateStore`、`GovernancePolicy`、`DecisionMetrics`、`DecisionHealthPolicy` | cache key 含 tenant/policy/input/snapshot，Temporal state 用 sequence CAS，内存/文件实现支持过期和按版本失效，高风险动作可要求审批，指标单调递增；health 用整数 ppm 和平均延迟输出有界 Ready/NotReady 快照，不能替代服务 liveness |

上述 API 的定向测试收据在 `docs/progress/evidence/` 中。跨进程 MCP 事实恢复使用版本 0 的派发意图与版本 1 的完成记录。工具回执协议见 [Decision 设计](../../docs/PARROT_DECISION_ENGINE.md#工具回执与故障恢复)。公司端点和跨主机验收单列。需要 FSM operation 恢复时，`DurableFsmBackend` 通过 `IdempotencyStore` fencing lease 保存成功响应并在重启后重放，active lease 返回 Unknown。文件审计 publisher 和 FSM wrapper 都是单机 reference，跨主机唯一约束仍由 PostgreSQL/company Durable Service 提供。

### 决策引擎约束

Decision Runtime 默认是确定性运行时：

- 禁止未声明的外部副作用
- 禁止隐式 Provider 调用
- 禁止未版本化动态规则
- 时间、随机数和外部状态必须显式注入
- 每次决策输出输入摘要、命中规则、解释和策略版本

Decision 的三种策略由 `parrot_decision_runtime::DecisionProfile` 提供注册键，见[图节点及恢复契约](../../docs/PARROT_DECISION_ENGINE.md#图节点注册与恢复)。通用 Runtime 无需依赖具体业务 backend。

- `DeterministicRule` 只执行版本化规则和评分，默认禁止随机选择。
- `StatelessProbabilistic` 执行有界的一次性概率策略。概率来源、seed、采样记录、
  预算和解释必须进入结果，实际分布和 replay 由 FSM backend 提供。编排调用还必须传递
  `ProbabilityRequestContext` 中的 tenant、request/trace/span、deadline、外层预算、
  idempotency key 和 replay digest。
- `StatefulFsm` 把 machine、instance、snapshot 和 transition 交给 FSM，适用于有状态
  的概率决策、belief、模拟和长流程状态演化。

如果“Decision 评级”指评分或排序，评分属于 `DeterministicRule` 的输出，不等同于
概率。概率表示不确定性或抽样分布，评分表示规则计算出的业务等级，两者必须使用
不同字段和不同审计语义。`ScorePolicy` 会拒绝非有限分数、越界概率和非有限阈值，并在 `ErrorOnTie` 下显式报告冲突。`ProbabilityResult::validate_for` 在 adapter 返回前校验 seed、样本数和 replay digest，防止远端 backend 超出父级预算或改变回放身份。

Agent 可以提供决策建议，但最终结果必须经过 Decision Runtime 的规则、Schema、权限和版本校验。

FSM backend 明确接受操作但无法确认完成时返回 `DecisionError::OutcomeUnknown`，保留
operation id 和 retryable 分类，不能把 Unknown 包装为普通 Probability 错误。Decision
节点的 Unknown 检查点使用稳定的 `run_id:step_id` operation id，等待 reconcile/resolve
后才能继续。

FSM backend 产生的完整 definition/snapshot/RNG digest 通过 `FsmResponse.replay_digest`
回传并写入 `ProbabilityResult.replay_digest`。缺少该字段的旧 backend 才允许回退到请求侧
policy replay identity。

当 Decision 的冷却、窗口或计数需要与 FSM 的实例状态共用权威存储时，使用
`parrot-orchestration-fsm-adapter::FsmTemporalStateBridge`。它实现异步
`AsyncTemporalStateStore`，把 `temporal_load` 和 `temporal_compare_and_set` 作为版本化
FSM 操作发送，沿用租户、deadline、预算、幂等键和 replay digest。FSM 返回 Unknown、取消
或格式错误时，桥接层保留结构化错误，不能把旧状态当作成功。需要同步本地测试时仍可使用
`TemporalStateStore` 的 Memory/File 实现，二者都不能被当作跨主机 Durable Service。

### 持久化

文件后端按四字段元组限定作用域。分隔符和长度可能影响旧路径时使用固定长度的 v2 键。旧目录存在歧义时拒绝操作。 〔[T37-05.60](../../docs/progress/evidence/orchestration-namespace-4e457b08.json)〕

PostgreSQL 可选接管器归 Durable 模块。它为受管运行申请租约并自动续期，从过期租约关联的检查点发现可接管任务。业务回执由原有 Dispatcher 和应用执行器核实。Runtime 保持数据库无关。[T37-05.40](../../docs/progress/evidence/orchestration-postgres-supervisor-4134ff37.json) 已验证同机进程退出后的自动接管。

和 [T37-05.39](../../docs/progress/evidence/orchestration-runtime-commit-7ec6294c-durable.json) 的 `CheckpointStore::atomic_store` 让 Runtime 发现支持事务和可读事件流的后端。MemoryAtomic、FileAtomic、FileDurableService、PostgreSQL 及 DurableServiceClient 均接入。应用通过 `OutboxProjection` 生成发送意图，投递与业务回执在提交之后处理。普通 CheckpointStore 仍只承诺检查点写入。 〔[T37-03.37](../../docs/progress/evidence/orchestration-runtime-commit-7ec6294c.json)〕

内置 CheckpointStore 在持有写锁或事务时比较 run、预期版本和 fencing token。
`RunCheckpoint::for_cas` 接受加载版本或其后继版本，统一写入后继版本，拒绝跳号和溢出。
PostgreSQL 的迁移锁与 run 写锁使用独立的 advisory lock 键空间。幂等租约和 worker 租约用
带条件的 UPSERT 竞争首行。释放 worker 租约保留计数行，下一次接管递增 fencing token。

运行级租约通过 PostgreSQL adapter 的 `acquire_run_lease` 显式启用，使用与检查点相同的事务级 advisory lock。
同一 run 的首次领取、保存、CAS 和原子提交串行化。登记后只接纳数据库中当前有效的代次，释放后仍保留登记。
事件随检查点原子写入。普通工作租约、幂等租约和运行租约均使用数据库时间。
服务层的 `RunLeaseAcquire` 和 `LeaseReleaseFenced` 通过通用 `LeaseStore` 传递，由后端提供原子保证。未实现的后端明确拒绝。共享数据库的两个服务进程已通过[提交后断连与接管](../../docs/progress/evidence/orchestration-postgres-service-e0d98471.json)。
[同步主备切换](../../docs/progress/evidence/orchestration-postgres-promotion-b5b8d874.json)另行验证了同机两个 PostgreSQL 实例。只有在备库已应用事务且旧主库确定停止的前提下，才能沿用此处的恢复保证。
共享数据库的工作进程已完成 [Mac 与 Linux 双向接管](../../docs/progress/evidence/orchestration-postgres-handoff-fbfe11cc.json)。两端通过数据库时间和同一持久化代次协调，进程身份允许复用。
数据库最终提交或自动提交写入在回执不确定时返回 Unknown。由应用依据业务键和原始请求快照只读对账。详见[故障验收](../../docs/progress/evidence/orchestration-postgres-ack-d2070a50.json)。

固定 run 的定时器查询只返回本 run 的可领取记录。调用方提供调度截止时间，数据库时钟决定领取有效期。详见[单实例高并发验收](../../docs/progress/evidence/orchestration-postgres-timer-80d43af9.json)。

Core 只定义接口：

```text
EventStore
CheckpointStore
IdempotencyStore
LeaseStore
TimerStore
```

事件至少包含 RunCreated、NodeScheduled、NodeStarted、NodeCompleted、NodeSkipped、NodeFailed、NodeWaiting、ExternalEventAccepted、TimerScheduled、RunPaused、RunResumed、RunCancelled 和 RunCompleted。

数据命名空间使用：

```text
application_id / runtime_id / tenant_id / run_id
```

副作用节点必须使用幂等键或对账协议。Checkpoint 不能把外部系统写入伪装成 exactly-once。

Runtime 已提供上述五类接口和内存实现。`DurableRuntime` 对完成结果使用幂等键，
对检查点使用 CAS，并在节点执行前记录活动节点。`parrot-orchestration-durable`
提供 JSON 文件适配器，使用临时文件加 rename 写入，可用于单进程部署和故障恢复测试。
外部结果未知时会保留 Unknown checkpoint，只有显式 `DurableRuntime::resolve` 才能继续，
不会自动重放副作用。

幂等 claim 采用 `IdempotencyLease` fencing token。`DurableRuntime` 通过
`claim_lease`、`put_lease`、`renew_lease` 和 `release_lease` 执行 admission、结果提交、续租和释放，File/Memory
实现会拒绝过期或不匹配的 token。这样旧 worker 的迟到 release/put 不会删除或覆盖新 worker
的状态。兼容性的 key-only 方法仍保留，但新后端必须把 lease token 校验放入同一事务/CAS
边界。

### 公司级 Durable Service 接入

公司公共 Durable Service 通过 `parrot-orchestration-durable::service` 提供的
`DurableServiceRequest`、`DurableServiceResponse`、`DurableServiceOperation` 和
`DurableServiceClient<T>` 接入。该层是 runtime-neutral 的 service ABI，不依赖 Actor、Provider、
MCP 或 Scheme VM。请求固定携带 protocol version、request id 和
`application_id/runtime_id/tenant_id/run_id` namespace，响应必须回传相同 request id，未知
协议版本和错误 response 必须 fail closed。

协议覆盖 `AtomicDurableStore`、Checkpoint load/save/CAS 以及 `CheckpointBindTenant` /
`CheckpointTenant` 租户准入恢复、Event cursor/batch、Outbox ack/nack、Idempotency
lease、Lease fencing 和 Timer claim/ack/nack。`CheckpointBindTenant` 只能绑定请求 namespace
中的 tenant，重复绑定不同 tenant 返回 `Conflict`，`CheckpointTenant` 必须在固定 run namespace
下返回持久绑定或 `None`。`Commit` 必须在服务端一个事务中同时校验
checkpoint CAS、event sequence、fencing token 和 outbox effect idempotency。重复 event id 或
outbox id 只有内容完全一致时才是幂等重放，内容冲突返回 `Conflict`。过期或旧 token 的
ack、nack、renew、put 和 release 返回 `Fenced`，不能被转换成成功。

确定性服务错误使用 `Store`、`Conflict` 或 `Fenced`。TCP transport 在连接、响应读取、响应
解码或 deadline 失败时返回 `DurableError::Unknown { operation_id, reason }`，保留请求可能
已经提交的可能性。未通过版本、请求 ID 或响应类型校验的回执也返回 Unknown。客户端用原请求
ID 关联日志，并核对持久化的 run、event 和 outbox 业务标识。

`TcpDurableServiceTransport` 与 `serve_tcp` 只用于可复现 consumer/conformance fixture，生产
部署应实现同一 transport trait 的认证 RPC。仓外
`integration/parrot-durable-service-orchestration` 启动独立服务进程，使用
`FileDurableServiceStore` 验证原子提交、跨租户拒绝、重启恢复、幂等租约、outbox 重投和
timer stale claim。该证据是 service contract 的可执行基线，不替代公司生产 RPC 的
TLS/mTLS、多副本、真实 PostgreSQL、跨主机故障和长稳验收。

### Scheme 双向互操作

`SchemeNode`、`ResidentSchemeNode` 和 `RestartableSchemeNode` 通过 `with_projection(input, output)`
独立指定输入与输出。默认 `Native` 保留编排值语义，需要精确分数、大整数等 Scheme 数据时显式选择
`PortableDatum`。编解码复用 interop/scheme，核心层只持有 Bytes。

### Scheme 作为宿主

`SchemeGraphHost` 允许 Scheme 使用宿主提供的节点目录声明图和条件边。宿主固定租户、应用、
Runtime、节点配置和权限。脚本使用独立授权的服务部署、启动、查询、分页读取事件和对账。
默认目录保存在内存。可选持久目录把部署记录追加到租户、应用、Runtime 独占的事件流，
把业务检查点和幂等租约交给宿主注入的存储。重启时用当前模板重建控制面和授权。
持久目录启用命令日志，活动取消句柄仍在进程内。脚本已可选择宿主绑定的真实 Thread Actor。[T37-09.79](../../docs/progress/evidence/orchestration-scheme-managed-2b6d1ef8.json) 由适配层在本机按租户、应用和执行配置绑定共享或专用 Actor 系统。共享系统留给宿主关闭，专用系统由注册表关闭。两者复用宿主 Tokio 调度器。脚本只能引用授权目录名。[T37-09.80](../../docs/progress/evidence/orchestration-scheme-remote-acb03fea.json) 受管远端绑定要求精确路径和原生 RemoteActorRef。宿主注入网关，Scheme 只使用授权别名。两端在同机独立进程经 mTLS 验证。[T37-09.82](../../docs/progress/evidence/orchestration-scheme-register-6f4bf14d.json) 脚本已能独立注册宿主批准的内存过程。Runtime 对模板追加执行器时沿用 NodeRegistry 的重复检查。Scheme 负责校验过程、版本、源码摘要和权限，使用原生 Datum 发布单节点图。

`SchemeEventSubscription` 在适配器中组合现有控制面和原子检查点。确认位置独立于业务运行，以宿主指定消费者和物理运行号隔离。读取与确认分别授权，脚本只看到原生 Datum 表示的事件编号、种类和批次凭证。已验证同机跨进程恢复。跨主机部署、生产授权和 PostgreSQL 业务事件流接入仍待验收。 〔[T37-09.83](../../docs/progress/evidence/orchestration-scheme-subscription-887060d3.json)〕

### Rust 作为宿主

Rust 可以注册 Scheme Node、调用 Scheme Procedure、使用 Scheme Procedure 作为 Activity、Rule 或业务 Transform，并接收异步回调。

跨语言边界统一使用显式 tagged value：

```text
Null Bool Integer Number Text Bytes List Map Symbol Reference Media
```

Schema 继续以 Scheme datum 作为第一性来源。JSON Schema 子集用于兼容投影和交换。

Wire Envelope 至少包含 protocol version、request ID、run ID、node ID、application ID、tenant ID、TraceContext、deadline、capability token 和 payload。

VM 调用不能阻塞 Actor mailbox。Rust 调 Scheme 和 Scheme 调 Rust 都必须支持异步 continuation、双向取消、预算传播、重入检测和 capability 校验。

### 可靠性与安全

Runtime 的 `CapabilityAuthority` 只负责读取当前授权。内存实现供嵌入式运行使用。Durable 提供 PostgreSQL 权威记录与 Worker 事务内复核。范围由应用、运行时和租户共同确定，部署权限仍是上界。执行器不能通过放宽请求或删除版本字段恢复旧权限。见 [T37-03.36](../../docs/progress/evidence/orchestration-live-policy-a1a4a57e.json) 和 [T37-05.38](../../docs/progress/evidence/orchestration-live-policy-a1a4a57e-postgres.json)。

- 节点超时不会把已接纳的 tell 当作回滚
- 运行重试和 Actor restart 使用不同错误语义
- 未知外部结果必须进入 `OutcomeUnknown`
- 运行实例状态迁移必须产生事件
- 旧 Graph 或 Flow version 不能写入新版本状态
- 运行、租户、应用和 Actor 地址都需要 ACL
- 模型输出不能绕过注册表直接执行未授权代码
- Scheme capability 只允许访问显式授予的节点和服务
- FSM 的 DiscreteUniform、Poisson、Binomial、dynamic evaluator 和 guard depth 必须受资源预算保护，超限返回结构化错误
- FSM replay 必须校验完整 definition、snapshot、RNG、draw 和 probability digest，不能只比较最终状态
- FSM action 使用 outbox/effect ledger 和 idempotency key，CAS 失败不能重复提交外部副作用
- FSM Actor 需要 deadline、取消、generation fencing、tenant ACL、Wire 深度限制和 mTLS 身份
- FSM Scheme bridge 必须拒绝负 timeout、限制文件大小、使用 bounded continuation queue，并传播 cancellation 和 Unknown outcome

### 兼容策略

现有 `parrot-agent-*` 公共 API 保持兼容。迁移通过适配器完成：

- Agent `GraphDefinition` 适配到 `FlowDefinition`
- Agent `NodeExecutor` 适配到 `MemoryNode`
- Agent `ActorNodeAdapter` 适配到通用 Actor Node
- Agent `RunActor` 逐步复用通用运行实例
- Agent Provider、MCP、Session 和多媒体仍由 Agent 自己维护

### 验收目标

Core 定义 `CapabilityPolicy`，Runtime 在准入、派发、重试和恢复时约束授权。
Workflow 子流程消耗一层委托，PostgreSQL Worker 执行前使用数据库时间核对权限，
Scheme 的 continuation 绑定完整策略摘要。见 [T37-03.35](../../docs/progress/evidence/orchestration-policy-admission-4488a3e0.json)。

`RunAdmission.operations` 分步骤保存首次派发的操作号和请求摘要。Runtime 在重试和恢复时验证绑定，
PostgreSQL 队列核对入队与回执身份。[本机证据](../../docs/progress/evidence/orchestration-operation-binding-515b820b.json) 包含重启换号的原始失败日志。

Core 的 `NodeRetryPolicy` 把重试参数和效果类别编码到节点专属 `parrot.retry.v1` 值映射。
Runtime 在失败后以 CAS 保存 RetryScheduled 和 NodeRetryScheduled，进入下一次尝试前再做预算预留和版本更新。
Workflow 的固定延迟通过同一策略执行。见[调度与恢复验证](../../docs/progress/evidence/orchestration-retry-policy-8162c018.json)。

本地派发器拥有 Tokio 异步子任务的生命周期。持有者被丢弃时中止子任务，已经派发且有操作号的异常退出保留 Unknown。
外部派发器负责恢复自己的回执。[本机中断验证](../../docs/progress/evidence/orchestration-task-owner-fa681816.json)没有覆盖远端副作用撤销。
Workflow 在应用层提供 [HeartbeatActivity](../../docs/progress/evidence/orchestration-activity-heartbeat-fa681816.json)。业务心跳与 Worker 租约独立，
按应用、运行时、租户、运行、流程版本、活动及步骤定位。补偿登记必须与该身份以及输出和尝试匹配。

最终交付必须同时满足：

- 纯内存模式可独立运行轻量 Decision 和 Workflow
- 共享 Parrot Runtime 可以承载多个应用和多个租户
- 独立 Runtime 可以实现故障域和资源隔离
- Actor 与内存节点拥有统一 Schema、事件、取消和错误语义
- 长流程可以暂停、恢复、重试和对账
- Agent、Workflow、Decision 可以相互嵌套
- Scheme 可以双向创建、调用、取消和观察所有应用
- 核心路径具备单元、集成、故障、恢复、压力、长稳和跨语言测试

## 安全和观测

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md)。

### Trace

所有 Run、Node、Actor、Provider、MCP、Scheme Procedure 和 Durable command 使用同一个 trace id。每个子调用生成 child span。只在 metadata 中传递 trace 字段不等于完成 OpenTelemetry 集成，生产 adapter 必须提供 span exporter。

Runtime 在运行、每次派发尝试和持久提交的真实 Future 边界创建观测记录。缺少作用域时直接执行。宿主从已认证远端父或独立请求根进入。默认 TokioTask 派发捕获当前上下文。只传静态操作名和结果分类，不拼接业务键、租户或错误文本。原生 SpanGuard 把完成与正常等待映射为 Ok，未知、失败和重试映射为 Error，取消映射为 Cancelled。业务判定仍以持久化记录为准。生产部署需另外核查宿主自定义 Actor 路径、跨机上下文、采样、丢失和导出重试策略。Agent 执行、MCP 事实、Scheme 直接及常驻调用的观测点已有实现，仍需独立的采集端验收。 〔[T37-03.53](../../docs/progress/evidence/orchestration-otlp-fc944443.json)〕

### Metrics

至少提供以下指标：

```text
orchestration_runs_started_total
orchestration_runs_completed_total
orchestration_runs_failed_total
orchestration_runs_unknown_total
orchestration_run_duration_ms
orchestration_node_duration_ms
orchestration_node_retries_total
orchestration_queue_depth
orchestration_active_workers
orchestration_lease_lost_total
orchestration_checkpoint_conflict_total
orchestration_event_publish_lag_ms
orchestration_timer_delivery_lag_ms
orchestration_provider_usage_tokens_total
orchestration_mcp_outcome_unknown_total
```

注册表提供九个饱和计数器、两个瞬时值和四个累积直方图。时长单位为毫秒，最大有限桶为 60000，仅桶边界使用标签。每次进入被观测的运行记一次开始。正常结束、失败和 Unknown 分开记录。等待、取消和丢弃只计入开始及耗时。节点耗时按尝试记录，只有调度器决定继续尝试才计重试。检查点冲突统计写入路径返回的 Conflict。 〔[T37-03.54](../../docs/progress/evidence/orchestration-metrics-da61543d.json)〕

事件延迟从记录时间算到 EventFeed 成功交给有界通道，补读会增加样本。定时器从到期算到 ack，拒绝变更领取记录的 ack 和 nack，提交成功才计量。PostgreSQL 取数据库时间。租约丢失采集内存队列回收及 PostgreSQL 运行租约接管。队列深度与不同活跃持有者数由宿主调用 `sample_metrics` 同时采样。一个注册表只监控一个队列。PostgreSQL 深度是未完成且未超时的无主或可重领工作量，实际派发还要复核版本、取消和授权。

Provider 只计已绑定计数器的新接纳 token 增量，恢复前累计量不重计。MCP 只计事实适配器收到的显式 OutcomeUnknown。独立 SDK、其他传输、跨进程汇总与生产采集仍需各自接入。

指标标签必须限制 cardinality。run_id、payload、prompt 和媒体 URI 不得作为默认标签。

### 审计

审计记录包含 actor、tenant、application、run、operation、policy version、capability decision、input digest、output digest、旧状态版本和新状态版本。敏感 payload 只保留加密引用。

### 安全边界

- tenant id 必须来自认证上下文，不能只接受业务 payload 中的 tenant 字段。
- MediaStore、Provider、MCP 和 Actor address 都经过 allowlist 或 capability 校验。
- Scheme procedure 注册必须绑定 namespace、version、digest 和权限声明。
- 任何用户输入、模型输出和 Scheme datum 都必须做大小、深度和节点数限制。
- 日志默认脱敏，错误消息不得包含 token、完整 prompt、媒体内容或凭证。
- 取消和 resolve command 必须校验 tenant、run id、operation id 和 command id。

## 工作者协议

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md)。

### 受管运行发现与接管

的 `PostgresRunSupervisor` 绑定应用、运行时、租户和流程版本。启动前在运行锁内确认检查点不存在，租约写入同一事务。既有普通运行不因重复启动而进入强制租约模式。已登记租约的检查点继续要求有效令牌。排队事务获取运行锁，在提交前按数据库时间复核检查点令牌，防止新控制器已领取但尚未更新检查点时旧控制器继续入队。 〔[T37-05.40](../../docs/progress/evidence/orchestration-postgres-supervisor-4134ff37.json)〕

扫描按运行号字节序分页，只选过期租约对应的 InProgress 和 InFlight。仅加载运行号和修订号，取得新租约后重新读取快照，核对版本、流程和租户。恢复通过原有 Runtime 复核权限、预算、期限及业务回执。没有凭据时保留未决状态，禁止从缺少回执推导允许重发。单页内顺序处理，游标在最后一页后回绕。长任务会延迟同一扫描器后续处理，应按租户配置多个独立控制器。单页建议从小值开始。

续租周期和单次续租超时各为租期的三分之一。失去所有权或停止控制器时丢弃恢复 Future，未确认的业务结果须对账。正常退出按世代释放。Paused 仅由 resume_paused 推进，Waiting 或 Unknown 通过 resolve 提交已核验的操作号与结果，均要求期望修订号。生产宿主负责命令认证、结果举证及跨进程取消。自动扫描没有覆盖未登记的旧运行、首个检查点前进程退出、服务主备切换及跨机网络分区。

### Worker poll

```text
pub struct WorkerDescriptor {
    pub worker_id: String,
    pub runtime_ids: BTreeSet<String>,
    pub node_kinds: BTreeSet<String>,
    pub resource_classes: BTreeSet<String>,
    pub max_concurrency: u32,
    pub version: String,
}

#[async_trait]
pub trait WorkerQueue: Send + Sync {
    async fn poll(&self, descriptor: &WorkerDescriptor, limit: usize)
        -> Result<Vec<WorkItem>, WorkerError>;
    async fn ack(&self, work_id: &str, fencing_token: u64) -> Result<(), WorkerError>;
    async fn nack(&self, work_id: &str, fencing_token: u64, reason: String)
        -> Result<(), WorkerError>;
}
```

`poll` 返回的 WorkItem 已经获得 worker lease。worker 必须在 lease ttl 的三分之一时间内续期。续期失败后立即停止执行新的副作用，并取消可以取消的在途节点。

### WorkItem

#### PostgreSQL 队列实现

1. 部署时调用 `PostgresAtomicDurableStore::migrate`。同一应用和运行环境共用一条
   orchestration_dispatch 记录，首次打开固定容量、租期和租户权重，配置漂移拒绝接入。
2. 按应用、运行环境、租户、运行号、检查点版本和步骤做唯一约束。入队对照数据库中的
   InFlight 节点及上下文。并发提交相同内容幂等，不同内容拒绝。容量统计只计当前版本、有时效的未完成项。
3. poll 锁定调度行，检查停领标志及 Worker 已占用并发量。按资源类别和节点类型筛选。
   选中租户后可连续使用权重指定的名额，随后从下一租户开始。租户内优先级降序、截止时间升序、
   插入序号升序。权重默认 1。该锁串行化同一应用和 Runtime 的领取，性能需单独实测。
4. 数据库序列生成领取令牌。租期取配置和父期限的较小值。execute_claim 校验身份、上下文和
   操作号，条件更新 started 标志。单个令牌只允许一次执行。在租期三分之一时续租，失败发出协作取消。
5. finish 重新锁定领取行与运行记录，检查当前版本、所有者、令牌、时效、事件归属和步数时间预算。
   结果相同可重放，变更结果拒绝。ack 仅确认已保存的结果。运行时随后消费结果。
6. 外部写必须提供稳定 operation_id，领取过期或运行版本前移后保留 Unknown。明确允许重复的
   任务才可省略操作号并在过期后接管。提交确认丢失时先 inspect，禁止无条件重发。
   [本机证据](../../docs/progress/evidence/orchestration-worker-queue-eac1a4c2.json) 不覆盖全量外部资源结算或远端副本故障。

#### 同批执行与重试

[回归记录](../../docs/progress/evidence/orchestration-worker-parallel-26515527.json) 中，原实现两条分支仅能领取一条。原因是首个分支派发后，
第二次预留推进检查点版本，数据库按协议拒绝旧版本。保留原有数据库版本及令牌校验。

1. Runtime 按剩余并发容量分批。在尝试开始时创建本次执行器，按稳定顺序计算每条分支的资源上限。
2. 在内存暂存活动上下文和累计额度。整轮采用一次条件提交，提交失败禁止派发。无成本分支的
   尝试编号或上下文变化同样必须保存。该轮所有成功接纳的任务共享同一版本。
3. 并发等待分支结果，已完成分支按实际用量结算。保留未决和失败尝试的预留。
   同轮结束后仅重试可重试分支。延迟取决于同轮最慢分支，所有尝试仍受原运行期限约束。
4. 恢复声明顺序后处理完成、等待、未知和失败，禁止重试引起输出错序。
   双分支测试覆盖首轮各预留一次、左侧重试一次、总调用消耗三次和最终检查点完成。

#### 父检查点写入前的控制面退出

1. 每次预留以 step id 更新 `RunAdmission.dispatch_revisions`。重试仅推进对应分支的派发版本。
   缺少此字段的历史记录只按当前版本查询，不猜测旧版本。
2. 恢复入口只接收合法 InFlight 批次。逐项比对租户、应用、运行环境、运行、图版本、步骤、
   尝试、完整节点和上下文、派发版本、结果令牌与权限。PostgreSQL 查询持有任务行共享锁，
   与结果写入互斥。缺回执或有冲突时停止归并，保留原检查点。
3. 有操作号的过期执行缺少回执时生成原操作号的 Unknown。只为有明确可重试失败回执且
   仍有预算的分支派发下一次尝试。完整批次按原顺序进入状态归并前，重新读取并比对整个检查点。
   最后由检查点 CAS 决定提交者。竞争失败的恢复者不得调用 on_abort 撤销另一实例接管的回执。
4. [本机验收](../../docs/progress/evidence/orchestration-worker-recover-28749c7e.json)覆盖单节点真实子进程退出、
   并行父 future 中断、部分回执、不同派发版本、竞争恢复和付款过期。保留[中间失败](../../docs/progress/evidence/orchestration-worker-recover-28749c7e-deadline-failure.json)。
   测试显式加载检查点。自动扫描、尚未发布的工作、跨主机恢复、数据库切主及业务确认仍须单验。

```text
pub struct WorkItem {
    pub work_id: String,
    pub tenant_id: TenantId,
    pub run_id: RunId,
    pub checkpoint_version: u64,
    pub node: NodeSpec,
    pub context: NodeContext,
    pub fencing_token: u64,
    pub lease_expires_unix_ms: u64,
}
```

worker 完成后提交 `WorkResult`：

```text
pub struct WorkResult {
    pub work_id: String,
    pub run_id: RunId,
    pub expected_checkpoint_version: u64,
    pub fencing_token: u64,
    pub outcome: NodeOutcome,
    pub events: Vec<OrchestrationEvent>,
    pub usage: BudgetDelta,
}
```

服务端只接受 checkpoint version 和 fencing token 同时匹配的 WorkResult。迟到结果返回 `StaleWorker`，不能改变 run 状态。

### Worker shutdown

同一进程在一个应用和运行环境内使用唯一 Worker ID。受管入口按并发余量领取，等待领取提交时继续推进已有任务。停机信号与业务取消分开。领取和停领使用调度行排他锁，开工使用共享锁并在锁后用 READ COMMITTED 重读标志。在途领取遇到本地停止请求时回滚。已从领取事务返回且能证明未派发的工作，按原所有者、领取令牌、版本、租期与 started 标志条件退回。通用 nack 仍拒绝外部写。已标记开工的任务缺少可信结果时保留原操作号。 〔[T37-05.57](../../docs/progress/evidence/orchestration-worker-shutdown-098ec504.json)〕

停领标志落库后发出协作取消，在父期限和节点超时内继续续租，最长等待 shutdown_grace。收到成功回执则保存实际结果。失联写入保存 Unknown。结果、确认及领取到期时间归零在同一事务完成，历史 owner 和 fence 留作核对。过期令牌不可提交，失败时不增加成功停机计数。监督器 stop 和报告通道关闭都会等待正在执行的恢复或排队启动走完原世代释放。恢复端缺少回执继续对账。主机强退仍依赖到期接管。

优雅退出顺序固定为：

1. 标记 worker Draining。
2. 停止领取新的 WorkItem。
3. 等待可取消任务结束。
4. 对不可取消的外部写任务写入 Unknown。
5. ack 已完成工作。
6. 释放 lease。
7. 上报 shutdown metric。

强制退出由 lease expiry 和 recovery worker 处理，不能依赖进程退出钩子一定执行。

## 配置与部署拓扑

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md)。

所有部署必须显式选择 profile，禁止从环境变量零散推断生产行为。

宿主根据显式 profile 分派，配置解析拒绝未知字段。内存事件容量限制为 1 至 65536，独立 Actor 默认邮箱容量限制为 1 至 1048576，二者都是新入口的分配保护。内存节点未声明类别时按 cpu-inline 一单位处理，显式类别保留权重并共享总限额。文件实例要求绝对路径和单 Worker，同一应用、Runtime、租户的文件锁由实例持有至释放。启用故障开关才能调用 fail_next_write，下一次检查点写入在创建文件前失败。旧版宿主不识别独占锁，须先退出。宿主绑定 /livez 和 /readyz，健康返回 200，不可用返回 503，其他路径返回 404。独立 Actor 排空时仅保留存活响应。文件探针检查目录可访问性及当前运行槽位，实际写入仍可能失败。 〔[T37-03.52](../../docs/progress/evidence/orchestration-profiles-52a109c3.json)〕

### inline-dev

```toml
[orchestration]
profile = "inline-dev"
event_bus_capacity = 256
max_concurrency = 32
durable = "memory"
```

适合本地开发和快速示例。允许内存 checkpoint、destructive timer 和 best-effort EventBus。

### single-process-test

```toml
[orchestration]
profile = "single-process-test"
durable = "file"
file_root = "/var/tmp/parrot-orchestration-test"
worker_count = 1
enable_fault_injection = true
```

用于故障和恢复测试。文件 adapter 必须在启动时输出 single-process warning。

### durable-production

`orchestration_starts` 保存新运行在首个检查点之前的请求。适用于生产监督器及显式启用的并发策略。升级时先迁移表和索引，排空仍可直接领租约的旧版控制器后启用新入口，防止旧版本绕过票据检查。 〔[T37-05.46](../../docs/progress/evidence/orchestration-start-queue-f53b1886.json)〕

1. 入队前校验租户、原始令牌为零、图预算上限、Schema、实时授权与节点资源。序列化原请求、有效能力和部署摘要。同一作用域和运行号的重复请求须匹配原始摘要，重试不延长期限。全局和各类别容量按待启动的运行数统计，未提交首个检查点的领取仍计入容量。
2. 按图内最小优先级数字、数据库递增位置排序。等待时限取各类最短时间，并受剩余墙钟预算和父截止时间约束。运行的绝对期限从入队开始计算。领取时重新校验内容摘要、类别、优先级、期限、部署和权限。摘要校验用于检测存储损坏，不提供来源认证。损坏时标记 Rejected 并清除请求体。
3. 持有运行锁和生产配置行锁时检查同类资源的先行票据，按现有额度规则原子领取运行租约。活跃租约占用资源。退出后由数据库时钟判定过期。领取前撤权不派发，票据保留至取消、授权恢复或过期。直接启动不能绕过同类等待者。
4. 首次检查点写入和 Queued 转 Started 同事务提交，交接前再次核对票据、租约及过期时间。取消先提交时，检查点、事件和 outbox 同时回滚。首次提交成功后，排队取消只返回当前状态，后续须使用运行控制。终态票据保留摘要和顺序并清除请求体。票据保留期、节点级队列恢复及跨机故障继续验收。

并发控制器的策略和生产配置一起固定到 `(application_id, runtime_id)`。有策略的实例不能被无策略或不同策略的实例接管。首次部署前迁移租约表，新增 `reserved_classes jsonb`，旧行默认空对象。无类别配置的旧生产命名空间仍使用原配置格式。变更策略需单独部署并排空旧运行，避免跨版本绕过。 〔[T37-05.45](../../docs/progress/evidence/orchestration-class-quota-a1cbfadf.json)〕

领取和恢复在同一事务内锁定配置和占用槽位的租约，按数据库时钟排除过期记录。每类预留的上界取图中同类节点需求之和、类限额、可用宽度和各级限额的最小值。累计跨租户用量时，一次运行的总单位再以其宽度和单运行限制为上界。遇到空或非法的在用类别记录拒绝继续。额度不足不写入租约。正常释放同时清空槽位及类别，退出后等数据库判定过期。

该方法按运行生命周期预留整张图可能用到的资源。互斥分支和串行阶段可能导致额外占用。本地节点队列按 §5.4 保存同一批次内的顺序和派发状态。运行启动次序由下述独立票据保存。跨主机分区后的远端业务仍须自行校验 fencing token，租约过期不能证明旧操作已经停止。

当前实现为 `PostgresRunSupervisor::production`。由宿主把下列配置节反序列化为 `ProductionConfig`。拒绝未知字段、非 postgres 后端、零值、租户上限大于全局上限以及续期间隔超过 TTL 三分之一。使用已迁移的 PgPool、明确的版本目录和 scoped 能力集，加载同库 PostgresCapabilityAuthority。首次启用及每轮领取均核对部署、各节点权限和租户策略。启动后按既有执行路径复核授权。 〔[T37-05.43](../../docs/progress/evidence/orchestration-production-quota-dec5e9aa.json)〕

同一 application_id 与 runtime_id 下的所有租户共享配置。首次激活只允许没有既有运行或运行租约的命名空间。已激活时只接受相同配置。旧式运行租约和没有租约的检查点写入在该命名空间被拒绝。升级前应让旧实例停止领单，保留旧运行的恢复实例，采用独立运行时 ID 启用新版。旧二进制和可直接改写数据库的调用者不能靠新库防护。

在运行锁下校验版本，随后锁定配置行和额度占用记录，按数据库时间检查有效期。生产监督器按 max_concurrency 减 active_concurrency 预留整个运行可用宽度，接管只读取已锁定修订对应的预算。worker_count 限同 owner 跨租户同时持有的运行数。max_global_concurrency 和 max_tenant_concurrency 分别限制所有租户与单租户的预留宽度。超额返回 ResourceExhausted，不创建新租约。正常结束清零，进程消失后等待过期。到期释放的是调度额度，未知业务仍须按原操作号对账。production_usage 只提供观测快照。

生产监督器将检查点 events 写成包含 cursor_v1 和 sha256 的对象。提交核对历史前缀和新增事件，收件箱仅处理新回执。事务同时写入事件、检查点与 outbox。恢复时按游标读回并验证，旧数组格式可读。旧二进制不认识对象格式，升级必须先隔离旧读写者。JSONB 会规范化负零，摘要对正负零统一编码，启用 float_roundtrip 保持其他浮点值。 〔[T37-05.44](../../docs/progress/evidence/orchestration-postgres-history-949792aa.json)〕

serve 启动时和每轮归档结束 60 秒后扫描一页，最多 64 个运行。按当前租户、流程版本及绑定运行限制范围。每个运行独立事务，取得运行锁后按数据库时间重新核对 event_cursor_retention_days、配置和状态。仅处理 Completed 且没有活动节点、有效租约、未决控制命令或缺回执审批的运行。每段最多 128 条，检查事件序号、ID、运行 ID 和全量摘要。段内容和 SHA-256 保存在 orchestration_event_segments 中。原事件行保留唯一键和段引用，归档失败回滚该运行全部改动。分页读校验段摘要和引用范围。原始事件完整性验证以检查点摘要为准。

同库归档保留全部可读历史，默认恢复和摘要计算仍需处理全部事件。§24.4 的可选外部事件归档支持旧游标。检查点及消息迁出与保留策略变更见 T37-05.51、52。合规对象锁和异地恢复仍待验收。数据库依赖的额度统计需要按实际并发规模测量锁等待及占用记录扫描开销。

```toml
[orchestration]
profile = "durable-production"
durable = "postgres"
worker_count = 8
lease_ttl_ms = 30000
lease_renew_interval_ms = 10000
event_cursor_retention_days = 7
max_global_concurrency = 2048
max_tenant_concurrency = 128
```

要求 PostgreSQL 或公司 Durable Service、CAS、fencing、outbox、cursor、timer claim 和完整 metrics。

### actor-dedicated

```toml
[orchestration]
profile = "actor-dedicated"
runtime_id = "billing-dedicated"
actor_runtime_mode = "dedicated"
mailbox_capacity = 1024
max_actor_concurrency = 256
```

独立 Runtime 必须有独立 failure domain、shutdown handler、health endpoint 和资源配额。

### 部署拓扑

### 嵌入式拓扑

适用于低延迟内存流程：

```text
Application
  + InlineRuntime
  + Memory EventBus
  + Memory Stores
```

不能把嵌入式拓扑用于需要跨进程恢复的 run。

### 单服务拓扑

```text
API -> Scheduler -> Worker
          |          |
       Durable     Actor Runtime
          |
       Outbox -> Event Consumers
```

Scheduler 和 Worker 可以同进程部署，但必须使用 DurableMultiWriter store，避免升级或崩溃丢失状态。

### 高可用拓扑

```text
Load Balancer
  + Control Plane replicas
  + Scheduler replicas
  + Worker pools by resource class
  + Durable primary/replica
  + Event publisher replicas
  + Shared or dedicated Parrot Actor Runtime
```

控制面无状态，run 真相只在 Durable。Scheduler replica 通过 lease 和 fencing 竞争，不使用进程内 mutex 作为分布式协调。

### 资源类别

建议至少划分：

- `cpu-inline`
- `actor-mailbox`
- `network-io`
- `provider-call`
- `mcp-tool`
- `scheme-vm`
- `human-task`

每类有独立并发、队列、超时和优先级，防止 Provider 或 MCP 阻塞纯内存决策。

### 运维 Runbook

### Worker lease 大量丢失

1. 查看 `orchestration_lease_lost_total` 和数据库延迟。
2. 暂停新的 admission，避免扩大 in-flight 数量。
3. 确认旧 worker 的 fencing token 不再能写入。
4. 等待 lease expiry，观察 recovery worker 重新入队。
5. 对 Unknown run 逐个执行 reconcile，不批量自动重放外部写操作。

### Timer delivery 延迟

1. 查看 timer queue depth 和 due lag。
2. 增加 timer poller，不直接删除未确认 Timer。
3. 检查 claims 是否被过期 lease 占用。
4. 运行 stale claim recovery。
5. 校验重复 delivery 由 command id 去重。

### Event publisher 中断

1. 保留 outbox，不清理 pending records。
2. 恢复 publisher 后从最小 outbox id 继续。
3. 消费者使用 event sequence 去重。
4. 对 cursor gap 触发快照加增量恢复。

### Provider 或 MCP 大面积不可用

1. Router 标记供应商为 degraded，不立即从 registry 删除。
2. 读取操作按 retry policy 退避。
3. 写操作和工具调用保持 Unknown 保护。
4. 通过 provider allowlist 或 MCP capability 暂时熔断。
5. 恢复后执行健康检查和有限流量 canary。

### Schema 或 Flow 回滚

1. 停止新版本 admission。
2. 保留已运行版本 registry entry。
3. 让旧 run 使用原 flow_version 继续。
4. 对需要迁移的 checkpoint 执行显式 migration。
5. 验证 migration digest 和 replay 结果。
