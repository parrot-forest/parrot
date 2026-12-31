# Core 与 Runtime 分层

同一张订单图可以先在单进程执行，随后把库存查询换成远程 Actor。需要保留下来的东西包括输入约束、节点身份、边的选择、合并方法和最终状态。连接、线程、队列和存储放在装配代码里。这样在没有消息系统的机器上也能复现路由错误。

## 用最小图划出边界

先运行[字符串清理示例](../api/graph.md)。让一个节点接收含空格的文本，返回清理后的结果。然后给流程输入加约束，分别传入数字和文本。保留节点调用计数。前者若在执行器内部才被拒绝，检查流程是否还在使用接受任意值的描述符、是否安装了正确的注册表。再让节点输出符合节点自己的约束，却违反流程输出约束。此时有一次业务调用，调用方仍不能发布成功事件。这两项实验把入口校验和终态校验分开。

定义由 `parrot_orchestration_core` 持有。业务实现 `parrot_orchestration_runtime::NodeExecutor`，其必需方法接受节点引用和拥有所有权的上下文。运行期还会调用默认钩子。若执行器内部自行验证值，使用 `bind_schemas` 为本次部署返回一个绑定实例。共享注册表上的原实例还可能服务旧版本，直接替换它会使同一运行的前后两步看见不同约束。

## 两条分支如何收口

把库存查询和折扣查询放在同一个前驱后，先用全部汇合。让库存立即返回，折扣等待外部事件。恢复时检查库存结果被保留，折扣只接受自己的事件。将折扣改为写入外部优惠券，写完后模拟丢失回复。此时已知库存和未知优惠券同时存在，要按步骤定位后者，不能从入口重跑。需要容忍部分查询失败时，再选择首个成功或法定数量策略。

`Any` 与 `FirstSuccessful` 的阈值都是一，但 [JoinPolicy](../../crates/parrot-orchestration/parrot-orchestration-core/src/join.rs) 只有后者和 `Quorum` 接受分支失败。测试要让第一条完成的分支失败，第二条成功。若测试始终让最快的请求成功，错误的策略选择也可能通过。自定义合并器还要固定标识、输入顺序和冲突处理，把两条分支的完成顺序颠倒再比较输出。

## 取消怎样传到业务

只实现 `execute` 时，默认 `execute_with_cancel` 会转交执行，业务函数看不到取消句柄。等待网络回复的节点应主动接入取消路径，派发前通过 `interrupted_operation_id` 提供可查询的身份。中断后由只读的 `resolution_proof` 查原操作。将写入逻辑放进查证函数，会使每次人工刷新都可能再发一次请求。有关持久化、接管和定时器的练习见[恢复专题](02-durable-recovery.md)。

## 源码定位与公开成员

按全特性库存列出，成员按名称排序，枚举顺序不代表协议编码。源码行对应 `2a107d01`。表内只列直接公开成员，完整泛型、实现和特性条件以源文件为准。

|定义与位置|字段或枚举分支|固有方法或契约方法|
|---|---|---|
|[`parrot_orchestration_core::FlowDefinition`](../../crates/parrot-orchestration/parrot-orchestration-core/src/graph.rs#L224) struct L224|`id`、`input_schema`、`nodes`、`output_schema`、`policies`、`state_schema`、`transitions`、`version`|`entry_nodes`、`node`、`validate`、`with_error_policy`|
|[`parrot_orchestration_core::NodeSpec`](../../crates/parrot-orchestration/parrot-orchestration-core/src/graph.rs#L94) struct L94|`config`、`execution`、`id`、`input_schema`、`kind`、`max_attempts`、`metadata`、`output_schema`、`required_capabilities`、`timeout_ms`、`version`|`failure_policy`、`join_policy`、`loop_policy`、`resource_request`、`retry_policy`、`with_join_policy`、`with_loop_policy`、`with_resource`、`with_retry_policy`|
|[`parrot_orchestration_core::ExecutionProfile`](../../crates/parrot-orchestration/parrot-orchestration-core/src/graph.rs#L79) enum L79|`DedicatedActorRuntime`、`Inline`、`ParrotActor`、`TokioTask`|—|
|[`parrot_orchestration_core::NodeContext`](../../crates/parrot-orchestration/parrot-orchestration-core/src/lib.rs#L245) struct L245|`application_id`、`attempt`、`budget`、`capabilities`、`deadline_unix_ms`、`flow_version`、`input`、`metadata`、`node_id`、`run_id`、`runtime_id`、`state`、`step_id`、`tenant_id`、`trace`|—|
|[`parrot_orchestration_core::NodeOutcome`](../../crates/parrot-orchestration/parrot-orchestration-core/src/lib.rs#L285) enum L285|`Cancelled`、`Completed`、`Failed`、`Suspended`、`Unknown`、`Waiting`|—|
|[`parrot_orchestration_runtime::NodeExecutor`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L243) trait L243|—|`accepted_input`、`bind_schemas`、`child_attempt`、`child_steps`、`confirm_resolution`、`confirm_stop`、`execute`、`execute_with_cancel`、`failed_child_usage`、`input_receipt_id`、`interrupted_operation_id`、`on_abort`、`on_commit`、`recover_attempt`、`reservation`、`resolution_proof`、`usage`|
|[`parrot_orchestration_runtime::NodeRegistry`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L3456) struct L3456|—|`executor_for`、`register`、`register_join_reducer`、`with_application_commands`、`with_executor`|
|[`parrot_orchestration_runtime::InlineRuntime`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L5243) struct L5243|—|`application_id`、`capabilities`、`concurrency_policy`、`deploy_flow`、`flow`、`has_ready_receipt`、`has_ready_receipt_in`、`new`、`prepare_queued_start`、`project_outbox_event`、`ready_resolution`、`ready_step_resolution`、`resume_from_checkpoint`、`resume_from_checkpoint_with_context`、`resume_from_checkpoint_with_resolution`、`resume_from_checkpoint_with_resolution_and_context`、`resume_from_checkpoint_with_step_resolution`、`resume_ready_checkpoint`、`run`、`run_metered`、`run_metered_with_failure`、`run_parallel`、`run_with_cancel`、`run_with_cancel_and_budget`、`run_with_cancel_and_budget_context`、`run_with_cancel_and_budget_context_and_checkpoint`、`run_with_checkpoint_store`、`runtime_id`、`schema_registry`、`uses_local_receipts`、`validate_checkpoint`、`validate_production`、`validate_resolution_output`、`with_additional_executor`、`with_capabilities`、`with_capability_authority`、`with_concurrency`、`with_dispatcher`、`with_event_bus`、`with_event_store`、`with_outbox_projection`、`with_schema_registry`、`with_value_limits`|
|[`parrot_orchestration_core::JoinPolicy`](../../crates/parrot-orchestration/parrot-orchestration-core/src/join.rs#L8) enum L8|`All`、`Any`、`Custom`、`FirstSuccessful`、`Quorum`|`accepts_branch_failure`、`threshold`|
|[`parrot_orchestration_core::TransitionCondition`](../../crates/parrot-orchestration/parrot-orchestration-core/src/graph.rs#L110) enum L110|`Always`、`EventAccepted`、`OnFailure`、`OutputEquals`、`OutputExists`、`Prioritized`、`RetryOnFailure`、`StateEquals`、`StateExists`|`is_failure`、`matches_success`、`predicate`|
|[`parrot_orchestration_core::StatePatch`](../../crates/parrot-orchestration/parrot-orchestration-core/src/graph.rs#L236) struct L236|`value`|—|
|[`parrot_orchestration_runtime::RunStatus`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L3640) enum L3640|`Accepted`、`Cancelled`、`Completed`、`Failed`、`Paused`、`Running`、`Unknown`、`Waiting`|—|
|[`parrot_orchestration_runtime::RunResult`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L3622) struct L3622|`events`、`output`、`run_id`、`state`、`steps`|—|
|[`parrot_orchestration_runtime::RuntimeError`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L76) enum L76|`Backpressure`、`Cancelled`、`CapabilityDenied`、`CheckpointFlowMismatch`、`Flow`、`InvalidInput`、`InvalidOutput`、`MissingExecutor`、`NoEntry`、`NodeFailed`、`NodeTimeout`、`Paused`、`ResourceExhausted`、`StepBudgetExceeded`、`Suspended`、`Unknown`、`Waiting`、`WallTimeExceeded`|—|

## 图、预算、分派与事件的设计约束

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md)。

### 稳定 ID

所有跨存储和跨语言 ID 使用 ASCII 字符串，禁止空字符串，长度上限为 256 字节。ID 只能包含字母、数字、`_`、`-`、`.`、`/` 和 `:`。

```text
pub struct RunId(String);
pub struct NodeId(String);
pub struct StepId(String);
pub struct EventId(String);
pub struct OperationId(String);
pub struct IdempotencyKey(String);
pub struct TenantId(String);
```

每个新类型提供 `parse`、`as_str`、`into_string` 和 serde 实现。内部存储统一保存字符串，避免不同 crate 自己定义校验规则。

### 图静态校验

节点元数据 `parrot.join.v1` 保存显式汇合策略。仅允许未启用循环且至少有两个前驱的节点。拒绝零票、超过前驱数的票数及直接进入汇合的重试边。旧图不声明时仍等待全部前驱。生产准入对多前驱 DAG 节点要求显式汇合，见 T37-03.49。 〔[T37-03.46](../../docs/progress/evidence/orchestration-join-policy-0105065d.json)〕

| 策略 | 选择条件 | 失败处理 |
| --- | --- | --- |
| All | 全部前驱已结束或跳过，合并实际命中的边 | 沿用普通错误路由 |
| Any | 首批有输入时选排序第一项 | 普通失败仍可终止整图 |
| Quorum | 首次达到 required 时取前 required 项 | 确认失败不计票，实际参与但票数不足时失败 |
| FirstSuccessful | 同 Quorum 一票 | 确认失败不计票 |
| Custom | 等全部前驱结束或跳过，调用版本化的纯归约器 | 报错、panic 或非法输出都在派发前失败 |

Quorum 与 FirstSuccessful 禁止直接使用失败入边。仅当源节点所有出边均通向这两类汇合时，才可单独消化明确的业务失败。取消、传输错误和 Unknown 不能当作业务失败票。全部前驱未调度时跳过汇合。未选分支继续结算，迟到输入不能再派发汇合。并行按同一批次完成后的边优先级和来源 ID 排序，串行或逐次恢复以实际逻辑批次为界。Waiting 或 Unknown 未结清时运行仍可挂起。此行为不提供按墙钟时间抢先返回和取消其他操作的保证。

`RunAdmission.joins` 固定图与被引用归约器的版本摘要。阈值达到时保存来源和输入摘要，派发时把来源、摘要和实际输入一起计算摘要。恢复时核对待处理路由、来源完成事件、入选记录和调度事件。摘要用于一致性检测，不能抵御能重写整条历史的存储方。旧图可读取缺省为 None 的字段。使用 Rust 结构体字面量的调用者须补 joins 字段。旧 Worker 不应领取声明新策略的图。

循环须启用 allow_cycles，且每条环路必须经过至少一个有 LoopPolicy 的节点。NodeSpec 的 parrot.loop.v1 保存正整数 max_iterations、全图唯一非空 counter_key 及布尔 allow_reentry。计数入口自身必须在环中。静态校验在去除入口的图上做拓扑排序，拒绝绕行环路。运行还须具备零入度起点。 〔[T37-03.45](../../docs/progress/evidence/orchestration-loop-policy-2856356f.json)〕

首次调度循环入口计一次，后续每次逻辑调度再计一次。一次调度合并多条边仍计一次。允许从同一强连通分量内回流。若再次调度包含来自分量之外的输入且 allow_reentry 为 false，则整批拒绝并记录 loop_reentry。允许重入也不重置额度。局部超限记录 loop_iterations，全局步数和时间仍优先校验。整批准入通过后才发送调度事件。重试同一步或恢复未决回执不增加次数。

RunAdmission.loops 保存完整图摘要和每个计数键的访问次数。循环图同时保存 pending_routes。恢复对照 NodeScheduled 的运行、步骤、节点与计数，活动步骤须属于对应节点的最后一次调度。缺少计数、策略变化、计数超限或路由不匹配均拒绝。旧版循环在途运行应留在旧实例，重建历史需单独验证。没有局部循环的旧检查点可以缺省该字段。直接构造 RunAdmission 的 Rust 消费者需补 loops 字段。

所有图拒绝空白节点版本和显式零超时。启用版本目录后，宿主先登记 (kind, version) 对应的 NodeContract 与执行器。登记图时检查节点标识、输入输出 Schema、执行方式、所需能力集合及重试策略的副作用分类完全一致。拒绝重复版本、未登记图和以相同版本替换图。配置在运行准入及恢复时经值限制与本部署 SchemaRegistry 校验，包括使用注册验证器的 Scheme 配置。入口图和所有分支均须通过。 〔[T37-03.44](../../docs/progress/evidence/orchestration-deployment-0df87959.json)〕

RunAdmission.deployment_digest 覆盖应用 ID、运行时 ID、完整图及按类型版本排序的被引用契约。未使用的执行器不会改变摘要。实现或回执协议改变时，宿主必须更换 implementation_id。该摘要用于一致性核对，制品真伪仍由部署方保证。严格部署与旧快照不得互相接管。Rust 构造 RunAdmission 时需提供新字段，未启用目录的旧 JSON 缺省为 None。新旧工作进程不能混用同一严格队列。

对 Idempotent、ExternalWrite、Unknown 强制要求检查点存储。先为整组就绪节点获取稳定操作号，缺失必要操作号或操作号重复时拒绝整组，不发出 NodeScheduled 或 NodeStarted。此前已提交步骤不回滚。首个派发前保存操作绑定，派发时复核。生产环境仍需校验后端能力、在线授权与租约，验证真实下游按操作号去重。

`FlowDefinition::validate` 必须在运行前完成所有静态校验：

1. Flow id、version、节点 id 和节点 version 合法。
2. 所有边引用存在节点。
3. 边的 priority 唯一且确定。
4. 默认 DAG 不允许环。允许环时必须声明 `LoopPolicy`。
5. 每个节点均可从 entry 到达，所有 terminal 节点均可结束。
6. 同一节点的输入 Schema、配置 Schema 和执行器能力匹配。
7. Join 节点必须有显式 `JoinPolicy`。
8. 副作用节点必须声明 `SideEffectPolicy` 和 idempotency key 来源。
9. Actor 节点必须声明 runtime binding。
10. 每个并行分支必须声明资源类别和最大并发需求。
11. `max_attempts`、超时和预算不能为零。
12. 图版本和所有节点版本必须可以在 Registry 中解析。

```text
pub struct TransitionSpec {
    pub id: String,
    pub from: NodeId,
    pub to: NodeId,
    pub priority: u32,
    pub condition: TransitionCondition,
    pub error_policy: EdgeErrorPolicy,
}

pub enum JoinPolicy {
    All,
    Any,
    Quorum { required: u32 },
    FirstSuccessful,
    Custom { reducer_id: String },
}

pub struct LoopPolicy {
    pub max_iterations: u32,
    pub counter_key: String,
    pub allow_reentry: bool,
}
```

### 条件、错误边和确定性

`FlowDefinition::with_error_policy(source, policy)` 每个来源仅能设置一种处置。RouteTo 创建 OnFailure 边，其余用源节点元数据 `parrot.failure.v1` 表示。重复声明、非法值或与失败边、重试边冲突时拒绝。调整策略须改变图版本并先更新所有 Worker，旧读取器可能忽略新元数据。Scheme 宿主可在受信模板中预置策略，脚本不能自行指定忽略错误。 〔[T37-03.47](../../docs/progress/evidence/orchestration-failure-policy-b59ba040.json)〕

- StopRun 显式停止，优先于汇合对失败的容忍。未声明时沿用现有错误边和汇合语义。
- Ignore 保留 NodeFailed 并结束该分支，不产生成功输出，不更新状态。只有明确业务失败或对账确认的失败能被忽略。不得用于绕过授权、传输异常、取消或已有的 Unknown。
- MarkUnknown 要求检查点存储和稳定操作号。整组就绪节点先检查操作绑定再发出调度事件。按原策略耗尽本步允许的重试后，Failed 转为待核实的 Unknown。若节点本身返回不同的未知操作号，保持最初绑定并记录差异。确认失败回执是终态，不再转为 Unknown。待确认的子任务保留资源预留，只有权威计量回执可以释放未用额度。
- 先分类未决操作再处理同组其他错误。保存预算的中间检查点同样必须保留 pending_routes、joins、loops 和派发修订。测试在资源预留后中断 future，以新 Runtime 从 InFlight 恢复。原先丢失调度状态的旧快照必须核对实际操作，不能自动补造输入和计数。

以 RFC 6901 路径访问原生 Map 和 List。空串取根值，`/` 可取空键，`~1` 和 `~0` 分别解码为斜杠和波浪号。列表下标使用无前导零的十进制 ASCII 数字。Null 视为存在，路径缺失、下标越界及穿透媒体或字节均不匹配。非法路径、空白或含控制字符的事件类型拒绝建图。派发前检查路径深度、长度、事件名长度和比较值限制。 〔[T37-03.42](../../docs/progress/evidence/orchestration-branch-conditions-489a28d0.json)〕

`NodeExecutor::accepted_input` 默认沿用旧收据接口，不推断事件类型。Workflow 的直接执行读取本步 claim，控制面恢复通过 `ResolutionReceipt::input_event_type` 提供事件类型。收据号仅用于原有接纳记录，不持久化额外正文。普通输出、手工填入的相同值或其他步骤的收据均不触发本步事件边。所有匹配的成功边均转发原输出，未匹配时保留终端结果。旧 Rust 使用方需更新枚举穷举，旧读取器不应接收含新变体的图。

既有 `TransitionSpec` 字段保持不变。调用 `with_priority(u32)` 包装原条件，重复调用更新原值。拒绝嵌套、同源重复优先级和不合法内层条件。成功、明确失败与重试分支分别按原条件选边。先排除尚未到期的重试，再选择可派发的节点。显式值小者先，未指定排在最大值之后。同级按目标节点 ID 排列。Join 输入按实际命中边的优先级及来源 ID 排列。所有匹配的成功边仍会执行。 〔[T37-03.43](../../docs/progress/evidence/orchestration-edge-priority-6c018f51.json)〕

只要图中存在显式优先级，检查点的 `RunAdmission.pending_routes` 必须存在，图入口的首份输入无需来源。恢复时校验目标、对应边、优先级、数量及顺序，DAG 还检查已完成来源和重复项。无优先级的旧图保留既有调度。旧读取器不能识别新条件，升级须先更新读取器和 Rust 穷举匹配，构造 RunAdmission 字面量的调用方须补字段。通用错误策略见本节 T37-03.47。DAG 汇合与局部循环见 §4.2。

每个源最多一条 OnFailure 边，参与目标存在性、重复边、可达性及环校验。原节点明确返回 Failed 或应用提供已核实的失败证明后，保留 NodeFailed 并向目标发送包含 node_id、step_id、code、message 的 Map。接管时使用通用 node_failed 代码。普通成功、取消和结果未知均不匹配。Rust 穷举 TransitionCondition 需要增加分支。 〔[T37-06.36](../../docs/progress/evidence/orchestration-failure-route-8ee338e1.json)〕

条件表达式保持 Core 的小集合，复杂表达式由 Decision 应用提供。Core 增加：

```text
pub enum TransitionCondition {
    Always,
    OutputEquals(OrchestrationValue),
    OutputExists,
    StateEquals { path: String, value: OrchestrationValue },
    StateExists { path: String },
    EventAccepted { event_type: String },
}

pub enum EdgeErrorPolicy {
    StopRun,
    RouteTo { node_id: NodeId },
    Ignore,
    MarkUnknown,
}
```

调度器对同一 ready set 使用以下稳定排序：

1. 显式 edge priority 升序。
2. 节点 id 字节序升序。
3. step id 字节序升序。

任何 `HashMap` 结果在进入状态、事件或输出前都必须转换为 `BTreeMap` 或显式排序列表。

### 节点副作用和重试契约

在预留预算的检查点 CAS 中写入活动步骤的 `OperationBinding`。
摘要覆盖操作号、应用、运行时、租户、运行、流程版本、步骤、节点、输入、状态及元数据。
尝试号和剩余额度会在重试时变化，不进入该摘要。恢复时换号返回原操作号的 Unknown。
显式 Idempotent、ExternalWrite 和 Unknown 的旧快照缺少凭据时拒绝自动恢复。
PostgreSQL 入队核对规范任务 ID 和路由操作号，恢复核对数据库记录。摘要只检测一致性，
存储权限和下游按操作号查询仍需由部署方实现。 〔[T37-03.34](../../docs/progress/evidence/orchestration-operation-binding-515b820b.json)〕

```text
pub enum SideEffectClass {
    Pure,
    Idempotent,
    ExternalWrite,
    ExternalRead,
    Unknown,
}

pub struct RetryPolicy {
    pub max_attempts: u32,
    pub initial_backoff_ms: u64,
    pub max_backoff_ms: u64,
    pub multiplier_milli: u32,
    pub jitter_milli: u32,
    pub retryable_codes: BTreeSet<String>,
    pub retry_budget: Option<u32>,
}

pub enum RetryDecision {
    RetryAfter { delay_ms: u64 },
    Fail,
    Unknown,
}

pub struct SideEffectPolicy {
    pub class: SideEffectClass,
    pub idempotency_key_template: Option<String>,
    pub reconcile_operation: Option<String>,
    pub on_timeout: UnknownOutcomePolicy,
}
```

重试规则：

- `Pure` 节点可以自动重试。
- `Idempotent` 节点只有在幂等键存在时自动重试。
- `ExternalWrite` 超时后必须进入 Unknown，不能直接重试。
- `Unknown` 只能通过 `resolve(operation_id, result)` 或应用级 reconcile 继续。
- 每次 retry 必须产生 `NodeRetryScheduled` 事件，包含 attempt、delay 和 error code。
- jitter 使用可注入的 deterministic seed，测试环境禁止使用不可控随机数。

### 预算模型

被取消的 Timer 和 WaitEvent 在 `orchestration_workflow_receipts` 中以 `wait_cancel` 和 step_id 登记。摘要绑定命令、租户、应用、运行时、运行、流程版本、节点、步骤、尝试号和等待键。计时器精确匹配后删除，晚到的 ack 和 nack 失败。收件箱只释放相同 EventConsumer 的未消费领取。过期命令整笔回滚。恢复时检查未决取消命令与凭据，提交时复核冲突的 NodeCompleted，失败时连同 Outbox 回滚。未决 Unknown 的原操作号和费用仍保留。重复执行迁移前先查 pg_attribute 和 to_regclass，避免已安装的索引及列仍申请强表锁。真正新增或修改数据库对象仍需安排升级窗口。 〔[T37-06.43](../../docs/progress/evidence/orchestration-wait-cancel-71e46e8c.json)〕

监督器持有租约后优先检查已提交的应用证明。存在可恢复的证明时，本轮不发外部查询。否则使用父运行 max_concurrency 限制同时在途的只读请求，最大 8 个。每次查询独立超时，验签和写入仍在父运行锁下逐份进行。某次查询出错时继续处理其余请求，首个完整证明落库后立即结束本批读取。再次检查存储，若有可用证明则通过原恢复入口结算一步，保留其他活动步骤的预留。无可恢复证明且有错误时报告首个错误。停止本地读取不证明远端操作终止。直接调用 reconcile_external_receipts 仍按顺序遍历缺失证明，失败后继续处理其他查询，最终返回首个错误，调用方应按原操作查询已提交的部分结果。 〔[T37-06.42](../../docs/progress/evidence/orchestration-parallel-settlement-b1e40882.json)〕

签名模式使用 register_signed_external_subflow 登记结果方和计费方各自的 32 字节 Ed25519 公钥。必须使用不同公钥。授权代数从 1 开始，记录与具体子流程绑定。只允许受信任管理端登记或轮换，外部请求不能自行指定可信公钥。旧无签名入口不能写入签名关系。 〔[T37-06.41](../../docs/progress/evidence/orchestration-signed-receipts-62e97442.json)〕

服务使用 ExternalReceiptStatement::signing_bytes 返回的字节签名。协议为 serde_json 编码的二元组，首项是固定域 parrot.workflow.external.v1，第二项按 Rust 类型的字段顺序序列化 query、part、issued_unix_ms、expires_unix_ms。query 包含完整运行作用域、操作号、步骤、预算版本、角色和代数。签名为 64 字节，使用 ring 验证。以数据库时钟为准，有效区间左闭右开，最长 300000 毫秒。非 Rust 服务上线前必须核对字节级兼容性。

rotate_external_signer 使用预期代数比较并更新。传 None 禁用指定角色。轮换清理该方未决证明及内容，保留另一方证明。旧请求在查询期间遇到撤权，返回后在父运行锁内重新核验，不能入账。过期证明只允许原内容重新签发。发布前两份证明均须有效，已发布的终态保持不可变。启用前升级所有读写该命名空间的进程，禁止回退到不识别签名策略的写入器。

监督器仅在显式挂接查账服务后扫描未决操作。ExternalReceiptLookup 只能读取原操作，返回 None 表示暂无回执。查询超时或取消不产生新的业务派发。数据库事务在网络等待前释放，持有的运行租约按既有机制续租。服务端认证、凭据保管和密钥分发由部署方负责。

外部子流程可在父流程启动前按节点和父状态版本显式登记。只在已提交的 Unknown 步骤上接收外部结果和实际费用。ExternalSubflowKey 绑定应用、运行时、租户、父运行、子操作号、父步骤与预算版本。受信任宿主先认证服务、查验原回执及账单归属，再调用 accept_external_subflow_part。接口不从请求正文授予权限。 〔[T37-06.40](../../docs/progress/evidence/orchestration-external-settlement-408be8eb.json)〕

在同一 PostgreSQL 父运行锁内读取活动检查点和关系记录。结果按节点输出 Schema 校验，失败和取消必须有非空原因。实际步数必须为正且不超过预留，调用、字节和费用逐项检查。首次提交的部分证据持久化后关系保持 Running，禁止通过普通 update 或 completion 覆盖。第二部分到达后把业务终态和实际用量连同唤醒回执原子提交。租约持有者按原操作号恢复并结算。重复相同分片可幂等确认，冲突拒绝。数据库提交确认丢失保留 DurableError::Unknown，只可查证并重放相同回执。

上线时先升级所有读写外部关系的进程，旧版本不认识新增 external 字段。存在外部关系的命名空间不能直接回退至旧写入器。先排空、备份并核对关系与回执。旧无计量终态保留全额预留，不回填或覆盖。

当内嵌子流程确认 NodeFailed 并给出实际计量时，使用同一次关系更新持久化 status、error、usage 与 child_steps。结果写入失败返回 Unknown。父进程在提交前退出后，从 InFlight 恢复时先匹配本步预留、操作号、父预算版本、终态与失败原因。成功仅接受相同输出，失败仅接受同一失败原因。取消且已证明未执行时可释放零用量零步数的预留。其他可结算回执必须有正步数，各维度不能超过预留。缺少计量证明保留全额。 〔[T37-06.39](../../docs/progress/evidence/orchestration-child-failure-meter-5b625146.json)〕

#### 已验证的节点预留协议

1. `RunAdmission` 保存预算、租户、权限和绝对期限。恢复可收紧权限和期限，不能切换租户。
2. 每次尝试分别取执行器预留与部署元数据的逐维最大值。并行分支共享同一账本。
   额度、溢出或 CAS 检查失败时不调用业务执行器。默认零值表示该维度没有声明计量。
3. 成功时 `usage` 不能超过预留，按差额返还。失败、取消及未知结果保守保留预留额。
   恢复不能补发已用额度。旧检查点没有原始额度时需要单独迁移策略。
4. 同一批次先提交全部正常结果及待处理操作，再调用 `on_commit`。写入失败时调用
   `on_abort`。混合结果用 `deferred_failure` 保留 Failed 或 Cancelled。
   最后一个操作对账时，先提交终态再确认回执。回执确认自身失败后的自动重试仍需实现。
5. [本机验收](../../docs/progress/evidence/orchestration-runtime-ledger-5fd5ee3a.json)只覆盖节点级计量。
   [子流程结算](../../docs/progress/evidence/orchestration-subflow-charge-ba4831ac.json)与
   [Agent 请求计量](../../docs/progress/evidence/orchestration-agent-meter-d1b28d42.json)另行验证。

预算由 Core 定义，应用可以增加专属预算，但不能绕过 Core 预算。

```text
pub struct BudgetSnapshot {
    pub max_steps: u32,
    pub consumed_steps: u32,
    pub max_wall_time_ms: u64,
    pub consumed_wall_time_ms: u64,
    pub max_concurrency: u32,
    pub active_concurrency: u32,
    pub max_bytes: u64,
    pub consumed_bytes: u64,
    pub max_external_calls: u32,
    pub consumed_external_calls: u32,
    pub max_cost_micros: u64,
    pub consumed_cost_micros: u64,
}
```

预算传播规则：

- 子运行预算是父运行剩余预算和子节点上限的交集。
- 子运行不能增加父运行的 capability 或 budget。
- 每次 reservation 先检查预算，再执行副作用。
- 取消、超时和失败都必须释放未使用的 concurrency reservation。
- budget snapshot 写入 checkpoint，恢复后不能重新获得已经消耗的额度。

### Capability 模型

[实现与验收](../../docs/progress/evidence/orchestration-policy-admission-4488a3e0.json) 将 grants、denies、policy_version 和 delegations_used 放入可选
`CapabilitySet.policy`，保留 names 作为可收窄的权限名称集合。仅使用名称检查不能证明资源授权。
部署提供受信任的策略。运行请求先筛选租户，校验版本和规则，再收窄名称。规则的资源为空时匹配任意资源，
操作须精确匹配。到期时刻即失效，deny 优先。委托增加已用深度并保留原拒绝规则。
检查点恢复重新检查部署策略。[T37-03.36](../../docs/progress/evidence/orchestration-live-policy-a1a4a57e.json) 和 [T37-05.38](../../docs/progress/evidence/orchestration-live-policy-a1a4a57e-postgres.json) 接入可注入的在线策略源。应用通过 `with_capability_authority` 启用，缺记录、版本不一致、查询超时和源故障均拒绝。读取检查点、已完成结果、控制命令回放和每次重新派发都复核。Cancel 仍按原租户约束执行。不得依靠撤权撤回已发出的写操作。

PostgreSQL 历史表按 application、runtime、tenant、revision 追加。发布和撤销在作用域独占事务锁内比较当前修订号，Worker 在共享事务锁下复核，使用默认 READ COMMITTED 和数据库时钟。首次发布期望修订号为 0。撤销追加空策略，历史非空版本不可重用。发布提交响应丢失返回 Unknown，先读当前记录确认结果。生产读写使用同一主库，禁止从延迟副本作授权决定。

Worker 的派发边界是 started 提交。提交前生效的撤权阻止执行，已开始的操作保留结果写回及确认。排队中明确拒绝的任务形成不可重试回执，查询故障回滚，未发出的输入不交给 Worker。运行中撤权、外部操作确认和公司身份变更传播仍需生产验证。

二进制编码继续使用名称序列。存在策略时，唯一记录以 0xff 和 parrot.grants.v1 加零字节开头，
后接授权元数据的 JSON 编码。旧读者无法将该标记识别为 UTF-8 权限名。Scheme 消息的 Datum 仍使用原协议。
策略不得混入普通名称序列。历史无策略的 continuation 保留原名称摘要。

Capability 从字符串集合升级为带作用域和拒绝规则的策略：

```text
pub struct CapabilityGrant {
    pub name: String,
    pub tenant_id: TenantId,
    pub resource: Option<String>,
    pub operations: BTreeSet<String>,
    pub expires_unix_ms: Option<u64>,
    pub delegation_depth: u8,
}

pub struct CapabilitySet {
    pub grants: Vec<CapabilityGrant>,
    pub denies: Vec<CapabilityGrant>,
    pub policy_version: String,
}
```

校验顺序固定为租户、过期时间、deny、grant、delegation depth。任何子调用只能收窄 grants，不能删除审计信息或重新授予父级没有的能力。

### Schema Registry 和兼容性

#### 审批与决策的绑定约束

1. 冻结受信的 Scheme 验证器，按部署传入 `Arc<SchemaRegistry>`。共享执行器通过
   `bind_schemas` 产生部署专用实例。另一次部署替换快照时重新接纳内部规则。
2. HumanTask 读取已审批结果后，先检查租户、运行号、输入及终态，再使用部署快照验证输出。
3. Decision 规则和表在构建时接纳输入描述并验证所有规则输出和默认值。适配输入需核对声明、
   租户、来源、请求号和摘要。概率入口在调用后端前复核输入。
4. 缓存命中时核对版本和结果结构，拒绝从纯决策缓存引入动作。非法命中重新求值。
   同一注册表用于记录、回放、差异、影子执行、策略发布与审计。策略摘要仅由原策略决定。
5. [外部消费者](../../docs/progress/evidence/orchestration-scheme-apps-139b5f62.json)覆盖退役后拒绝新部署且已运行快照不受影响。
   缓存输出通过 Schema 检查不能证明结果真实性，生产仍需可信存储与完整性保护。

为兼容已有序列化数据，`SchemaDescriptor` 保留 id、version、source、kind 四个字段。
部署元数据由 `RegisteredSchema` 持有，下面只列出公开字段。

```text
pub struct SchemaRef {
    pub id: String,
    pub version: u64,
    pub digest: [u8; 32],
}

pub struct RegisteredSchema {
    pub descriptor: SchemaDescriptor,
    pub identity: SchemaRef,
    pub compatibility: CompatibilityMode,
    pub references: Vec<SchemaRef>,
}

pub enum CompatibilityMode {
    Exact,
    Backward,
    Forward,
    Full,
}
```

Schema Registry 提供：

- `register(schema, mode, refs)` 和 `register_validator(validator, mode, refs)`
- `get(id, version)`
- `check_compatibility(old, new)`
- `resolve_reference(base, reference)`
- `freeze(&identity)`
- `retire(&identity)`

Scheme datum 由 Scheme VM 负责 canonical digest 和语义验证。Core 只验证 encoding、digest、大小和版本。JSON Schema 子集只支持已经定义的 keyword，遇到未支持 keyword 必须拒绝，不能静默忽略。

在 `ee0a88ea` 中，宿主负责 canonical reader、writer 和结构校验。Core 对规范化源字节计算 SHA-256，
不解析 Scheme 语法。注册后需显式冻结才可使用。依赖必须先冻结，引用包含标识、版本和摘要。
被引用版本不能退役，退役后同一注册表不能复用该身份。部署以 `Arc<SchemaRegistry>` 固定快照。
旧部署继续使用原快照，新部署需要显式加载新快照。注册表不序列化校验器，也不从检查点加载代码。

兼容性使用目标版本声明的策略。Exact 比较来源摘要、种类与引用，Backward 要求目标接受旧数据，
Forward 要求旧版本接受新数据，Full 要求双向成立。实现对整数到数值、列表、同字段记录与联合类型
作保守判断，无法证明的变更返回 false。引用用于校验依赖身份，不隐式展开业务类型。
部署方在选择版本时显式调用 `check_compatibility`。显式迁移转换数据后仍须按目标版本逐项校验。
见[结构约束、非法对账与恢复验证](../../docs/progress/evidence/orchestration-scheme-schema-ee0a88ea.json)。

### 媒体值

媒体值只允许 URI、inline bytes 或持久引用三种来源之一：

```text
pub enum MediaSource {
    Inline { bytes: Vec<u8>, checksum: [u8; 32] },
    Uri { uri: String, allowlist_id: String },
    Reference { namespace: String, key: String, checksum: [u8; 32] },
}

pub struct MediaValue {
    pub media_type: String,
    pub source: MediaSource,
    pub size_bytes: Option<u64>,
    pub duration_ms: Option<u64>,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub metadata: BTreeMap<String, String>,
}
```

跨 AgentActivity 转换必须保留 media type、source、checksum、size、duration、width、height 和 metadata。不能把引用自动转换成 allowlisted URI。转换器需要从当前 tenant 的 MediaStore 重新验证权限。

在当前 Core ABI 中，`MediaSource::Reference` 对应 `MediaValue.reference: Option<MediaReference>`，`uri`、`bytes` 和 `reference` 必须恰好设置一个。该字段是显式 tagged representation，不能通过 URI scheme 猜测。

### Runtime 目标状态机

### Run 状态

T37-03.26 要求整批派发前比较剩余步数和批次宽度，超限时写入 `step_budget` 失败检查点。
节点输出、状态补丁与流程输出失败使用 `invalid_output` 保存节点或运行号及原因。非法节点结果
调用 `on_abort`，保留其他分支的 Waiting 和 Unknown。最终输出非法时保留已提交节点，
禁止发布 RunCompleted。恢复不得重复清理或推进检查点。[定向收据](../../docs/progress/evidence/orchestration-runtime-terminal-eae8bb97.json)
仅覆盖本机内存检查点，进程退出和跨服务确认失败另验。

```text
pub enum RunStatus {
    Admitted,
    Queued,
    Running,
    Waiting,
    Suspended,
    Cancelling,
    Completed,
    Failed,
    Cancelled,
    Unknown,
}
```

合法迁移如下：

```text
Admitted -> Queued -> Running
Running -> Waiting -> Queued
Running -> Suspended -> Queued
Running -> Cancelling -> Cancelled
Running -> Completed
Running -> Failed
Running -> Unknown
Unknown -> Queued       仅允许 reconcile/resolve
Failed -> Queued        仅允许显式 retry policy
```

终态为 Completed、Failed、Cancelled。Unknown 不是终态，它是禁止自动推进的保护状态。

每次状态迁移必须原子更新 checkpoint version，并追加同一事务中的事件。重复 command 使用 command id 去重。

### Scheduler 组件

`parrot-orchestration-scheduler` 由以下组件组成：

```text
Admission API
    |
Run Queue -> Fair Dispatcher -> Worker Lease
    |                 |
Checkpoint CAS       +-> Inline Executor
    |                 +-> Actor Executor
    |                 +-> Wait Resolver
    |
Timer Poller -> Timer Claim -> Timer Delivery
External Event Inbox -> Correlation Router
Event Outbox -> Event Publisher -> Consumers
Lease Renewer -> Fencing / Recovery
```

组件职责：

- Admission API 校验 Flow、Schema、tenant、capability 和预算。
- Run Queue 按 tenant、application、priority 和 deadline 排序。
- Fair Dispatcher 以 weighted round-robin 选择 tenant，防止单租户占满 worker。
- Worker Lease 使用 fencing token，租约续期失败后停止写 checkpoint。
- Inline Executor 运行纯函数节点。
- Actor Executor 解析 runtime profile 并调用 ActorRuntimeHandle。
- Wait Resolver 处理 Timer、ExternalEvent 和 HumanTask completion。
- Event Outbox 在同一事务中写入 checkpoint 和待发布事件。
- Lease Renewer 在 worker 停止前释放租约，超时后由新 worker 接管。

### Ready queue 算法

每个 run 的 ready set 由 checkpoint 中的 pending edges 计算。调度器不能从内存缓存推断唯一真相。

```text
1. 读取 run checkpoint 和 version
2. 校验 status == Queued
3. CAS status -> Running，写入 worker_id 和 fencing_token
4. 计算可执行节点
5. 申请 concurrency 和 external-call budget
6. 按稳定排序选择节点
7. 写入 NodeScheduled 和 ActiveNode
8. 提交执行任务
9. 记录 Completed、Waiting、Failed 或 Unknown
10. 使用 CAS 写回 checkpoint
11. 释放未使用 reservation
12. 重新入队或写入终态
```

任何 CAS 冲突都丢弃本地计算结果，重新从存储读取。不能使用最后写入覆盖。

### 并发和背压

在 PostgreSQL 生产监督器同时绑定并发控制器与本地回执派发器时启用。应用和 Runtime 之外不共享租约。跨运行的启动顺序见 §25.3，进程内各控制器的实时等待次序不跨主机合并。 〔[T37-05.47](../../docs/progress/evidence/orchestration-node-queue-dd95d04c.json)〕

1. 迁移新增的 `orchestration_node_attempts`，排空旧调度进程再启用新版本。运行号、步骤、尝试号与应用、Runtime、租户组成主键。首轮整批预留后，检查点和票据同事务提交。检查点保留资源与位置，表中记录请求摘要和绝对期限。
2. 取得本地许可后核对运行修订和有效租约，原子领取一条未领取票据。已经派发的尝试不能再次领取。派发事务结束和执行器实际收到请求之间仍可能中断，此时需要原业务回执。
3. 记录完成结果时再次验证租约，保存结果和用量摘要。写回失败时不启动新尝试。恢复按原批次核验票据。只给未派发节点重新申请许可，沿用旧时限和预算。已派发无回执的节点只走已有对账路径。票据缺失或回执损坏时保留 Unknown。
4. 结算标记随同批重试检查点持久化，防止重复退还已完成分支的预算。整批离开 InFlight 时同事务移除临时尝试记录。持久回执的作用范围是本批次故障恢复。远端 Worker、实际费用对账及跨主机分区需要独立验证。

对带预留的 Unknown 普通操作和已经领取但没有本地终态的 InFlight 队列尝试，监督器在租约内按原始意图逐项核对。未领取、已完成或已结算的队列尝试不发查询。托管修订必须为正。只查缺失、过期或当前修订无法验证的角色。读取时按数据库时钟验证，外部 I/O 不持有数据库事务。查询并发度为运行并发上限限制在 1 至 8 之间。各请求独立限时。停止时丢弃未完成读取。回写前校验原操作、角色、同一交易号、费用上限与当前双签修订，事务末复验持有者世代和期限。凭证分开入库，双份有效才可由原执行器出具恢复证明。查询失败不构成重试业务操作的许可。 〔[T37-05.58](../../docs/progress/evidence/orchestration-receipt-pull-70692079.json)〕

可选 HTTP 线协议使用 `GET {base}/v1/{result|charge}/{lookup_id}/{revision}`。标识为 `serde_json::to_vec(&("parrot.operation-lookup.v1", key))` 的 SHA-256 小写十六进制，修订为十进制。服务按租户和角色认证，禁止仅凭摘要授权。生产走 HTTPS，仅本机回环支持明文测试。禁止重定向和客户端自动重试。200 返回不超过 8 MiB 的 `SignedOperationFact` JSON，202、204、404 表示暂无结果，其余状态按查询失败处理。超时取宿主上限和客户端 30 秒的较小值。生产日志应避免记录凭据、请求摘要与结果正文。

验收先确认同步副本处于恢复态且已回放相同的事件、订阅、订阅头和策略修订。双机测试断开复制隧道，确认探针写入等在 SyncRep，旧主关停前没有得到成功确认。确认旧主停止后提升副本。提交前中断保留 Pending，提交后失联只读取终态。撤权及同授权内容的新版本都拒绝恢复旧路由。接管结束再次逐项比对快照，任何新增事件均判为失败。 〔[T37-05.71](../../docs/progress/evidence/orchestration-mtls-promotion-2cb97362.json)〕

登记路由和恢复路由时核对两端的授权域及事务要求。恢复先做绑定检查，再读取内部路由，避免向误接的授权源透露记录是否存在。受保护的服务操作在授权时重新核对绑定，配对丢失则返回 Fenced。仅建立 TLS 连接不授予业务权限。共享池不能替代部署方对固定主库、受信 search_path 和数据库账号的管理。禁止按请求切换 schema、遮蔽授权表或重定向正在运行的池。 〔[T37-05.70](../../docs/progress/evidence/orchestration-policy-domain-0fb6d92d.json)〕

执行顺序为运行锁、事件 CAS、订阅写入、策略共享锁、复核、提交。发布者独占同一策略锁。若撤权先提交，写事务复核修订、授权从属关系、必要操作、资源和数据库时间，任一不符则拒绝并回滚事件、订阅及订阅头。若写事务先持有策略锁，发布等到写事务结束。策略查询和发布显式选择 READ COMMITTED，等锁后用下一条语句读取最新修订。成功完成受父截止时间约束，超时后仍允许已授权取消。业务已经派发时保留原操作号、领取标记和 OutcomeUnknown，禁止自动重派。策略锁只覆盖本库事务，外部业务副作用仍须独立核账。 〔[T37-05.69](../../docs/progress/evidence/orchestration-policy-cas-5101b7eb.json)〕

`MtlsDurableServer::serve` 按连接数限制握手、读帧、派发与写回，单连接沿用 16 MiB 帧上限和总超时。关闭时先停止准入，再等待已接收请求完成或超时。`rotate` 在单实例及其克隆间一次替换信任根、服务端身份和路由。派发前发现版本已换则拒绝，处理后发现版本改变或响应不匹配则按原请求号返回 Unknown。已交给传输层的响应无法撤回。客户端对断连、未确认握手与超时保留原请求号。凭证轮换后按业务操作号读取权威记录，不根据请求号重派。部署方须协调每个副本的更新。 〔[T37-05.68](../../docs/progress/evidence/orchestration-service-mtls-5dc2ec00.json)〕

领取定时器时收集 UPDATE RETURNING 的最早到期时间，获取运行租约时使用新代次返回的到期时间。确认、改期和释放须先锁定原记录，保存数据库中的到期时间。原记录被删除、清空或更新后仍用该时间复核。将事件 INSERT RETURNING 置于 written CTE，在外层聚合计数和读取 clock_timestamp()，同一条语句完成发布与时钟采样。事件数不符返回 Conflict，到达或超过期限返回 Fenced，两个分支都丢弃事务。多个运行共用一批领取时不能只提交已经写入的流。该检查位于发出 COMMIT 之前，提交应答丢失仍按 Unknown 对账。 〔[T37-05.67](../../docs/progress/evidence/orchestration-feed-expiry-6483e3a5.json)〕

HTTP 传输层在发出请求前检查标识为恰好 64 个小写十六进制字符，禁止隐式转换。对整包及流式响应均执行 8 MiB 累计上限，包括 JSON 空白。超过一字节即报告冲突。已声明长度但传输截断时不得接受已收到的部分 JSON。服务不可用与暂未出账分别处理。任何缺少最终证明的情况均不得由查询代码补发业务操作，结算仍由调用者核验签名、角色、版本和业务归属。 〔[T37-05.66](../../docs/progress/evidence/orchestration-http-core-61466367.json)〕

修订 0 兼容本地公钥。首次追加托管修订后，签名载荷使用 `parrot.operation-receipt.v2` 并绑定修订号。处于停用状态或持有旧修订的读写者均被拒绝。恢复相同密钥也会产生新修订。记录回执和提交检查点均先获取运行锁，再取权限共享锁。管理员仅持有权限排他锁。事务在 READ COMMITTED 下获取锁后读取当前修订。结算只检查本次消耗的预留。托管模式按当前修订再次验证双签，任何一个角色都不能用上一修订签名。最后一次数据库时钟检查要求全部凭证的有效期交集覆盖该时刻，失败则回滚本次检查点、事件与 Outbox。 〔[T37-05.56](../../docs/progress/evidence/orchestration-receipt-authority-e222c77c.json)〕

回执以应用、运行时、租户、运行、步骤和尝试为主键。签名覆盖操作号、节点与输入状态的意图摘要、交易号、业务结果或费用及有效期。提交时在运行锁内检查原绑定和预留，`InFlight` 还要求存在对应领取记录。两把 Ed25519 公钥分别验证业务事实及费用。按数据库时钟验证有效期，最长 300 秒。缺一份或任一份过期返回 `Pending`。完全相同的重投幂等，仅允许同一事实和交易号延长有效期。记录不直接变更运行。监督器按同一操作发现两份回执，恢复时复查签名与身份，运行租约和检查点 CAS 控制终态写入。已结算凭证保留用于重复投递核对，归档与回收策略仍待接入。 〔[T37-05.55](../../docs/progress/evidence/orchestration-operation-receipts-943c330f.json)〕

普通操作按已绑定意图、尝试序号、当时的预算和 `ResourceCost` 计算独立摘要。在恢复时校验摘要、队列预留及所有未决操作的合计费用、字节和调用数。只允许普通操作的子步骤数为 0，已取消且未启动的子流程可凭零用量释放。每个维度按预留减实际值退回，超额或下溢时拒绝整份变更。结算后清除该项预留，旧检查点无分配证据则不退款。摘要用于检查损坏，外部回执的身份和真实性须由受信执行器验证。 〔[T37-03.51](../../docs/progress/evidence/orchestration-operation-usage-81649581.json)〕

按步恢复时先验证操作号与原始意图。队列记录缺失、损坏或原操作无回执时，以该节点和已保存的操作号返回 Unknown，保留检查点及预留。禁止引用其他并行节点的身份。整批损坏或没有操作绑定时，运行级占位号只供诊断。 〔[T37-03.50](../../docs/progress/evidence/orchestration-runtime-missing-receipt-07c8e3f9.json)〕

通过 `node.with_resource(class, units)` 设置 `parrot.resource.v1`。类别为 1 至 128 个 ASCII 字母、数字、点、横线或下划线，单位为非零 u32。类别未配置、字段多余、需求超过任一级配置上限时拒绝。绑定控制器后每个节点均须声明资源。声明资源的图缺少控制器时禁止运行。 〔[T37-03.49](../../docs/progress/evidence/orchestration-concurrency-3a218824.json)〕

- `ConcurrencyPolicy` 在同一控制器内按全局、应用与 Runtime、租户、应用与 Runtime 下的租户运行、资源类别计数。单次运行还受父预算剩余并发数限制。五个范围在一把锁内一起申请，等待者不占用部分额度。全局与类别队列容量分别按等待节点数计，0 表示禁止等待。
- `class_limits` 的值为 `ClassPolicy`，包含 limit、queue_capacity、queue_timeout_ms、priority。优先级数值越小越先。同级按入队顺序检查，允许能满足全部条件的请求越过暂时无法满足的请求。没有跨类别抢占和防饥饿保证。等待超时包括写入检查点的时间，运行期限仍然生效。
- 首轮整组入队，超限撤销该组全部登记并返回 Backpressure。已接纳后实际派发前等待并发许可。排队超时、取消或丢弃时释放登记。排队阶段明确未派发的错误返还该次资源预留。重试重新申请。NodeStarted 在本版本记录调度器启动本次尝试，不能作为已送达远端的凭据。只有下游回执可证明实际写入。
- 变更控制器策略会改变部署摘要。恢复核对图、策略、应用、Runtime 及已绑定的目录。生产入口要求多个起点或存在多个成功出边的图使用控制器，多前驱 DAG 须显式声明汇合。同一生产命名空间的类别预留与启动票据见 §25.3。同批节点等待顺序见 §5.4，跨主机分区仍需验证。

并发限制分四层：

1. 全局 scheduler 并发。
2. Runtime profile 并发。
3. Tenant 并发。
4. Run 和 Node resource class 并发。

```text
pub struct ConcurrencyPolicy {
    pub global_limit: u32,
    pub per_runtime_limit: u32,
    pub per_tenant_limit: u32,
    pub per_run_limit: u32,
    pub class_limits: BTreeMap<String, ClassPolicy>,
    pub queue_capacity: usize,
}
```

当任一限制达到上限时，节点保持 Queued，不创建 future，不发送 Actor 消息。队列超限返回 `Backpressure`，调用者可以选择重试或转入外部队列。

#### 首轮资源准入

一个批次包括本轮所有可运行节点，尚在退避中的节点不参与。串行执行只选择本步节点。并行执行即使受父级剩余并发数限制、需要分次派发，也先对整批做以下检查。 〔[T37-03.48](../../docs/progress/evidence/orchestration-wave-admission-5ab3ce75.json)〕

1. 对每个首轮尝试创建一次子执行器，读取一次 reservation。按维度取执行器最低值与部署声明的较大值。此操作必须无外部副作用。
2. 先为所有父步骤和各分支的字节、费用、调用数扣留最低需求。显式 child_steps 为本次预留值。未指定的子运行先各留一步。按各维度剩余的自动分配者数量，循稳定顺序向上取整分配余量。
3. 不足时丢弃临时账本，还原循环和汇合状态，保留原始待处理输入。对本次额度拒绝持久化 Failed，不能出现本批 NodeScheduled、NodeStarted 或执行器调用。上一批次已提交结果仍保留。
4. 通过后，将整批活动上下文、派发修订和预留绑定到同一 InFlight 检查点。CAS 成功后按可用宽度派发。预算通过仍须逐次核查取消、期限和授权。已派发写操作依赖原操作号对账，不能把整批准入理解为跨服务事务。
5. 重新尝试独立申请预算。明确指定的子步骤额度不足时拒绝，不静默缩减。未结清回执的业务仍需保留预留。

#### 嵌套运行的步数结算

[T37-03.41](../../docs/progress/evidence/orchestration-child-steps-301b0cf7.json)、[T37-06.30](../../docs/progress/evidence/orchestration-child-steps-301b0cf7-workflow.json) 和 [T37-08.20](../../docs/progress/evidence/orchestration-child-steps-301b0cf7-agent.json) 中，父运行先从总步数扣除已用数和本轮全部父节点数。子运行从其余部分领取额度。`parrot.budget.child_steps` 为正 u32 整数上限。首轮按上文优先保留全部分支最低用量，未指定时仅分配剩余额度。显式上限仍受全局总额约束。额度不足以启动子运行时在调用前返回 StepBudgetExceeded。

预留随 InFlight 检查点保存。子运行成功后按专属回执退还未用额度，零步和超报拒绝。缺回执、Unknown、取消或失败保留预留。Workflow 的 `SubflowRecord.child_steps` 随终态写入，旧 JSON 缺字段按 None 读取。AgentActivity 使用单次尝试的内存回执，可通过下文的 Journal 恢复已提交用量。未决额度自动结算仍开放。

### 取消和超时

中，`MemoryControlPlane` 对已发出的取消和暂停信号返回 `Accepted`，检查点版本和事件序号均为零。重复命令重放原接纳结果，实际状态查询走 `inspect`。旧命令日志先验证原记录、主体、策略、指令与运行归属。在版本和事件序号均为零时，取消对应的 `Cancelled` 或暂停对应的 `Paused` 按 `Accepted` 返回，不改写日志。非零版本回执保留原状态。滚动升级期间旧读者仍可能报告请求中的目标状态，调用端应先改为查询检查点。 〔[T37-03.40](../../docs/progress/evidence/orchestration-control-ack-c8693cf4.json)〕

已为 PostgreSQL 受管运行实现跨进程命令。应用、运行时、租户、命令号构成唯一键。意图摘要覆盖流程、版本、预期修订号和完整命令信封。服务端按运行加锁，以数据库时间校验首次接纳期限。重试保留原信封，重复请求仅查询结果。取消优先于未决的暂停和恢复。每种信号同时最多一条待处理记录。 〔[T37-05.42](../../docs/progress/evidence/orchestration-postgres-control-337b23e1.json)〕

接管者在恢复前和持有租约期间读取命令。暂停状态只在存在恢复或取消命令时纳入自动扫描。检查点写入在同一事务中结算实际状态、检查点版本与事件序号，最后复查租约。旧持有者失败时回执与检查点一起回滚。恢复确认可以是 Running，取消可能得到 Completed、Waiting 或 Unknown，外部结果仍需按原操作号核对。已处于 Waiting 或 Unknown 的运行须走业务对账入口。

队列在新入队、领取、执行和续租时检查取消。执行前持有检查点共享锁，命令接纳使用排他锁。已派发后中断保留原操作号。维护任务和运行并发轮询，支持单连接池。先迁移表和索引并升级全部写入者与 Worker，再启用命令入口。降级前停止入口并结清未决命令，保留历史表。混合版本、跨机切换与生产授权仍需验证。

取消分为三层：

- `Requested` 表示客户端发起取消。
- `Propagating` 表示 Runtime 已向子节点、Actor、Provider、MCP 和 Scheme 传播。
- `Confirmed` 表示所有可取消子任务都已确认，剩余不可撤销副作用转为 Unknown。

Actor 适配器必须实现：

```text
pub trait ActorCancellation: Send + Sync {
    async fn cancel(&self, request_id: &str, reason: &str) -> Result<(), ActorAdapterError>;
}
```

取消步骤：

1. CAS `Running -> Cancelling`。
2. 向 NodeExecutor 发送 cancellation token。
3. Actor 节点发送 cancel message 或关闭 request channel。
4. Provider 和 MCP 关闭流并发送 cancel request。
5. Scheme host 取消 procedure 或 run。
6. 等待确认直到 cancellation grace period。
7. 未确认的外部写操作写入 Unknown。
8. 记录 `RunCancelled` 或 `RunUnknown`。

超时沿用同一协议。超时只代表本地等待结束，不能代表远端副作用已回滚。

### 重试算法

当前 [T37-03.33](../../docs/progress/evidence/orchestration-retry-policy-8162c018.json) 使用 `NodeSpec::max_attempts` 计入初次调用。
每步的 retry_budget 单独限制额外调用。显式 Idempotent、ExternalWrite、Unknown
要求执行器提供非空操作号。后两者禁止自动重发。未声明类别的旧图依赖原执行器的错误分类。
生产接入仍须验证跨进程幂等键不变，并提供只读对账接口。
等待阶段持久保存上次尝试、错误码、调度时间和到期时间，恢复时核对事件和策略。
使用原子后端时，重试事件与检查点同时写入，恢复不会重复发射。普通后端独立写入，恢复时按事件号幂等补写。下一次预留前检查取消和剩余期限。

```text
delay = initial_backoff_ms
repeat attempt - 1 times, stopping at the cap:
    delay = min(max_backoff_ms, ceil(delay * multiplier_milli / 1000))
jitter = 0 if jitter_milli == 0 else deterministic_hash(seed, run_id, node_id, attempt) % jitter_milli
delay = min(max_backoff_ms, delay + floor(delay * jitter / 1000))
```

重试前检查：

- 错误 code 是否在 retryable_codes。
- attempt 是否小于 max_attempts。
- retry budget 是否足够。
- 节点 side effect class 是否允许自动重试。
- run deadline 是否覆盖 delay 和下一次执行。

### 事件系统

### 事件格式

为兼容 0.1.x，以下结构的订阅字段由 `EventEnvelope` v1 承载。原恢复事件保持原格式。新增应用、Runtime、租户、检查点版本和关联摘要。每次 PostgreSQL 业务变更与事件写入共用事务。批次按运行排序更新 `orchestration_feed_heads`，依次分配从 1 开始的连续序号，整批回滚不会留下序号缺口。事件号为独立 UUID。时间采用数据库语句时间。正文不对外发送，检查点事件保存原载荷摘要，审批和补偿保存记录摘要，其他无载荷事件使用空值摘要。关联摘要绑定租户、运行及源对象标识。可用时附带尝试号、租约代次、Worker 和追踪上下文。 〔[T37-05.53](../../docs/progress/evidence/orchestration-lifecycle-feed-c4eca9f8.json)〕

`LeaseLost` 表示过期后的下一次成功接管，主动释放使用 `LeaseReleased`。`TimerDelivered` 仅在认可领取令牌并成功确认后发出。重复审批和补偿回执不重新发布。收件箱已匹配运行但领取校验失败时，保存点回滚领取，单独保存拒绝事件。跨租户请求不能写入目标运行日志。`stream_feed` 采用有界通道和轮询，每个连接至多等待一条未确认记录。确认以应用、Runtime、租户、运行、消费者为键，连续推进并核实事件号。缺口触发冲突。内存及文件的检查点事件和直接追加见下节，其他业务对象的独立变更仍需逐类接入。

在已绑定的原子存储上使用 `EventFeed`。新事件与原子提交共用内存写锁、文件运行锁或 SQL 事务。直接追加仅投递新增条目，重放保留原标识，同批同号不同内容整批拒绝。监控按当前快照完整内容和已知游标确认。逐笔消费者仅可前进一步，同一位置和事件号确认可重试。快照过期需重新读取。授权宿主应分开提供监控与业务消费者，禁止给逐笔处理器暴露快照跳转权限。 〔[T37-05.61](../../docs/progress/evidence/orchestration-shared-feed-a5e4d159.json)〕

内存和文件的 `advance_feed_snapshot` 用旧边界 CAS 设置监控前缀，保留完整原始事件。文件首次接触旧数据时持锁导入，使用导入时刻，不推断历史检查点版本。先停止旧写入进程，备份整个命名空间，升级全部读写端后再开放消费。旧写入者可能丢弃新字段。新格式检查版本、命名空间、事件内容、游标和前缀摘要，缺单个字段时拒绝。摘要只能检查损坏。旧版本回滚需恢复一致备份并重新核对消费位置。文件保留完整历史，读写成本随运行历史增长。

监督器可显式启用订阅归档。仅处理已完成、无活动节点、无未决命令或审批、无未交付 Outbox、租约已过期且恢复历史已分段的运行。锁定运行，核对部署、租户、流程版本、检查点、fencing token 与保留策略版本，再锁定订阅头。按数据库时间和运行完成时间双重检查保留期，取游标、普通事件与相应 Unknown 或审计保护期的最大值。一次最多取 128 条连续事件，首个未到期事件阻止其后所有事件迁出。 〔[T37-05.54](../../docs/progress/evidence/orchestration-feed-archive-d960de71.json)〕

对象键绑定存储地址、命名空间、运行、起始序号及内容摘要。写入、回读和校验成功后，在同一数据库事务登记分段、更新快照并删除对应在线前缀。读端使用可重复读事务拼接归档与在线数据。回填在恢复历史与检查点、Outbox 同一事务逐段验证并重建摘要，发现缺段、多段、损坏或快照不一致即回滚。保留原始事件号、头序号、消费者确认及外部不可变副本。监控显式接受快照才跳过前缀，业务按条确认。当前未覆盖活跃运行截断、跨主机消费和生产对象锁。

```text
pub struct OrchestrationEvent {
    pub event_id: EventId,
    pub run_id: RunId,
    pub sequence: u64,
    pub occurred_unix_ms: u64,
    pub event_type: EventType,
    pub step_id: Option<StepId>,
    pub node_id: Option<NodeId>,
    pub attempt: Option<u32>,
    pub worker_id: Option<String>,
    pub fencing_token: Option<u64>,
    pub trace: TraceContext,
    pub payload: Option<OrchestrationValue>,
    pub payload_digest: [u8; 32],
}
```

同一个 run 的 sequence 从 1 开始单调递增。event_id 全局唯一。payload 默认脱敏，原始媒体和高敏感内容只保存引用。

新增事件至少包括：

```text
RunAdmitted
RunQueued
RunStarted
RunPaused
RunResumed
RunCancelling
RunCancelled
RunCompleted
RunFailed
RunUnknown
NodeScheduled
NodeStarted
NodeRetryScheduled
NodeCompleted
NodeWaiting
NodeSuspended
NodeFailed
ExternalEventAccepted
ExternalEventRejected
TimerScheduled
TimerClaimed
TimerDelivered
HumanTaskCreated
HumanTaskCompleted
CompensationStarted
CompensationCompleted
CheckpointWritten
LeaseAcquired
LeaseLost
```

### 事件存储 API

```text
#[async_trait]
pub trait EventStore: Send + Sync {
    async fn append_batch(
        &self,
        run_id: &str,
        expected_sequence: u64,
        events: Vec<OrchestrationEvent>,
    ) -> Result<u64, DurableError>;

    async fn read_from(
        &self,
        run_id: &str,
        after_sequence: u64,
        limit: usize,
    ) -> Result<Vec<OrchestrationEvent>, DurableError>;

    async fn stream(&self, run_id: &str, after_sequence: u64)
        -> Result<EventCursor, DurableError>;
}
```

`append_batch` 必须在 expected_sequence 不匹配时返回 Conflict。`stream` 允许断线重连，消费者使用 sequence 继续读取。慢消费者不会丢事件，只会在服务端保留期后收到 `CursorExpired`，然后执行快照加增量恢复。

### EventBus

内存 EventBus 只用于低延迟观察，不能作为 Durable 事件源。生产订阅流程必须是：

```text
EventStore append -> Outbox record -> Publisher -> Consumer cursor
```

Publisher 以 event sequence 去重。消费者必须显式 ack。发布失败不会回滚业务 checkpoint，publisher 从 outbox 继续重试。

## 图的解释和执行顺序

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_ARCHITECTURE.md)。

`FeedService` 复用 Durable Service v1 的帧、尝试标识和传输层。认证宿主绑定一个运行及一个消费者，业务消费仅可逐条确认。单独的监控身份可确认快照。订阅端点不接受读取原始历史、检查点或写入业务状态。普通存储端点默认拒绝订阅。 〔[T37-05.62](../../docs/progress/evidence/orchestration-subscription-rpc-46b87a26.json)〕

`parrot_orchestration_runtime::feed::EventFeed` 统一内存、文件及 PostgreSQL 的业务事件读端。`EventStore` 继续提供恢复历史。两者的序号不能互换。消费者使用可信宿主选择的命名空间和名称，监控按快照接续，逐笔业务按事件号去重。原 PostgreSQL 类型路径保持可用。 〔[T37-05.61](../../docs/progress/evidence/orchestration-shared-feed-a5e4d159.json)〕

已完成运行可以独立选择归档订阅日志。`orchestration_feed_segments` 保存不可变对象的序号范围和摘要，`orchestration_feed_snapshots` 保存分类计数、各类最后一条事件和前缀摘要。监控从快照接续，业务订阅按原事件逐条恢复。头序号和各消费者位置始终留在线上。 〔[T37-05.54](../../docs/progress/evidence/orchestration-feed-archive-d960de71.json)〕

Core 新增 `EventEnvelope` 和 `EventType`。保留旧 `OrchestrationEvent` 与 `EventKind` 的序列化布局。运行时恢复日志和外部业务事件流分别编号，后者可记录无检查点变更的租约、审批、补偿和定时器操作。PostgreSQL 的 `orchestration_feed` 同时作为可重放的交付日志，独立消费者以 `orchestration_feed_acks` 记录进度。 〔[T37-05.53](../../docs/progress/evidence/orchestration-lifecycle-feed-c4eca9f8.json)〕

监督器固定保留策略及单调版本。迁出、回填和变更在同一条租户策略记录上分别获取共享锁和排他锁。撤回策略也会提升版本。读取检查点、事件段及投递回执时，数据库同时返回当前存储地址与对象引用，读取端只接受绑定地址匹配的外部对象。 〔[T37-05.52](../../docs/progress/evidence/orchestration-retention-migration-cbe17a7e.json)〕

检查点和事务 Outbox 仅迁出正文。运行主键、版本、fencing token 和投递确认保留在 PostgreSQL，归档后恢复仍使用原检查点。Outbox 键重放会校验原操作号并按数据库 JSONB 语义核实原载荷。单独调用 `OutboxStore::enqueue` 的记录没有事务运行归属，保留在线。 〔[T37-05.51](../../docs/progress/evidence/orchestration-payload-retention-1d324ce2.json)〕

`drive_subflow` 使用子图部署检查子运行。父图不在该部署内，按页核对完整摘要并保留父检查点头部。`InlineRuntime::has_ready_receipt_in` 同时读取执行器凭据与检查点库中的取消凭据。 〔[T37-05.50](../../docs/progress/evidence/orchestration-subflow-window-9d6bb584.json)〕

Runtime 的 `RecoveryHistory` 按部署图保留调度、完成、循环计数、重试与停止证据。PostgreSQL 仅在单次租约接管时持有历史摘要状态和全局长度。`CheckpointStore::verified_history_len` 缺省关闭，写入器继续使用全量检查。启用后旧证据不参与新 Outbox 投影和事件通知。 〔[T37-05.49](../../docs/progress/evidence/orchestration-recovery-window-3992d017.json)〕

`EventArchive` 是 PostgreSQL 适配器的可选存储接口，监督器按应用、Runtime 和租户固定保留策略。归档由宿主注入，逻辑名称不能选择文件路径。索引、去重键和摘要留在数据库，外部段由配置相同的读取器按需获取。Core 和 Runtime 不依赖文件或 PostgreSQL 实现。 〔[T37-05.48](../../docs/progress/evidence/orchestration-event-retention-8331ce0f.json)〕

`CheckpointStore::dispatch_queue` 为可选持久能力。`RunAdmission.dispatch_queue` 固定同一批次内节点位置、尝试号、费用预留、委托步数、等待上限与结算标记。PostgreSQL 生产监督器的本地派发路径按租约和检查点修订执行。远端 Worker 保留自己的回执来源。其他存储缺省不启用该能力。 〔[T37-05.47](../../docs/progress/evidence/orchestration-node-queue-dd95d04c.json)〕

生产启动队列由 PostgreSQL 监督器管理。通用 Runtime 的 `prepare_queued_start` 核对图、Schema、权限及部署摘要，冻结调用方的有效能力。运行启动的唯一键包含应用、Runtime、租户、运行号。首个检查点与票据交接处于同一事务，此后恢复走检查点。节点并发等待仍由进程内控制器管理。 〔[T37-05.46](../../docs/progress/evidence/orchestration-start-queue-f53b1886.json)〕

通用 Runtime 只公开只读的 `concurrency_policy()`。PostgreSQL 生产监督器在同一应用和 Runtime 下锁定该策略，在运行租约上保存 `reserved_classes`。本地队列仍按节点分配。其他后端和不同 Runtime 不共享这组数据库额度。 〔[T37-05.45](../../docs/progress/evidence/orchestration-class-quota-a1cbfadf.json)〕

受管队列由 Durable 的 `PostgresWorkerQueue::serve_worker` 执行。Runtime 公开 `NodeRegistry::executor_for`，按部署目录解析版本。停止信号仅管理本 Worker 的生命周期。监督器退出或报告接收方关闭时，已领取运行按原令牌释放，未确认写入仍需按原操作号对账。 〔[T37-05.57](../../docs/progress/evidence/orchestration-worker-shutdown-098ec504.json)〕

生产监督器按节点类型和版本选择只读查询源。SQL 存储、托管双签及租约检查属于 Durable 适配器，`OperationReceiptLookup` 由租户宿主注入。HTTP 客户端仅在 `receipt-http` 特性下存在。Core 和通用 Runtime 不依赖网络客户端。 〔[T37-05.58](../../docs/progress/evidence/orchestration-receipt-pull-70692079.json)〕

普通节点可选按应用、Runtime 和租户托管回执公钥。托管修订按期望版本追加，修订号进入双方签名。读者和检查点事务持有权限共享锁，管理员轮换或撤销时持有排他锁。未托管的修订 0 保留原本地签名格式。 〔[T37-05.56](../../docs/progress/evidence/orchestration-receipt-authority-e222c77c.json)〕

`PostgresOperationReceipts` 属于 Durable 的 PostgreSQL 适配器。受信宿主配置结果和计费两把独立 Ed25519 公钥，节点在准入时计算 `OperationReceiptKey`。独立服务返回 `SignedOperationFact`，按原操作记录并验签。监督器发现双份凭证后仍由节点的 `resolution_proof` 查询核实，Runtime 在原检查点事务内核销预留。 〔[T37-05.55](../../docs/progress/evidence/orchestration-operation-receipts-943c330f.json)〕

`OperationBinding` 可携带普通操作在本次尝试的未结算预留。业务身份跨重试保持稳定，预留摘要同时绑定尝试编号和当时的预算。子流程仍使用独立步数分配。结算随新检查点提交，不改变调用者的计费服务。 〔[T37-03.51](../../docs/progress/evidence/orchestration-operation-usage-81649581.json)〕

单步回执查询失败使用该步已校验的 `OperationBinding`。运行级结构错误仍可使用批次标识。调用者不能将运行级标识用作下游扣款或补偿凭证。 〔[T37-03.50](../../docs/progress/evidence/orchestration-runtime-missing-receipt-07c8e3f9.json)〕

Core 的 `ResourceRequest` 只描述类别与同时占用的单位数。运行时共享 `ConcurrencyController` 时统一计算五级用量。不同控制器独立计数。生产监督器仍在数据库中按运行宽度约束总量和租户。进程退出时，本地队列随进程释放。接管方须先核对在途操作。 〔[T37-03.49](../../docs/progress/evidence/orchestration-concurrency-3a218824.json)〕

Runtime 先为同一批可运行节点计算最低资源需求，再分配委托额度。并发上限只决定派发宽度。同一批的首轮操作绑定、上下文和资源预留写入同一检查点修订，后续重试另申请额度。 〔[T37-03.48](../../docs/progress/evidence/orchestration-wave-admission-5ab3ce75.json)〕

`FlowDefinition::with_error_policy` 在源节点统一选择已确认业务失败的处理方式，转发复用 `OnFailure`。Runtime 在整批派发前校验需要对账的操作号，先保留 Unknown 再处理兄弟分支的失败。预算刷新必须同时保留汇合选择、循环历史和待处理路由。 〔[T37-03.47](../../docs/progress/evidence/orchestration-failure-policy-b59ba040.json)〕

通过 `NodeSpec::with_join_policy` 指定 DAG 汇合条件。Core 只保存声明，Runtime 固定图和归约器版本，按批次、边优先级和来源 ID 选择输入。宿主把纯归约器绑定到 `NodeRegistry`，Scheme 脚本只能引用模板授权的归约器。未入选分支的费用、回执和外部操作仍须结算。 〔[T37-03.46](../../docs/progress/evidence/orchestration-join-policy-0105065d.json)〕

Core 使用 NodeSpec::with_loop_policy 声明循环入口和唯一计数键。移除所有入口后剩余图须无环。Runtime 在派发前检查整批入口额度，将图摘要、计数与输入来源同检查点一起保存。Scheme 通过原生 Datum 绑定入口，受宿主能力及预算限制。 〔[T37-03.45](../../docs/progress/evidence/orchestration-loop-policy-2856356f.json)〕

Decision Core 增加 NumericExpr、DateExpr、Comparison 和 Arithmetic。Predicate 可以对计算结果和日期作比较，或通过 RuleRef 引用同一 RuleSet 内的谓词。输入及策略共同固定逻辑时刻，状态窗口和冷却仍由 TemporalStateStore 维护。 〔[T37-10.49](../../docs/progress/evidence/orchestration-decision-expressions-5e47d675.json)〕

Decision 的共享缓存与策略部署、运行选版、事实快照和授权历史一起从 PostgreSQL 同步备库恢复。部署修订决定缓存能否复用，已有运行仍按原选版求值。通用 Runtime 无需了解缓存实现。 〔[T37-10.62](../../docs/progress/evidence/orchestration-decision-cache-handoff-0f696873.json)〕

Decision Core 用 `FactResponse::is_cacheable` 统一普通网关、内存、文件和 PostgreSQL 的成功事实判定。缓存资格还须服从提供方声明和 TTL。持久派发日志保持独立，每次请求都经过原有准入和恢复流程。 〔[T37-10.61](../../docs/progress/evidence/orchestration-decision-fact-cache-935a8014.json)〕

`PostgresFactProvider` 从请求入口开始计时，等待连接、授权、读取缓存、调用外部事实源以及二次授权和回填共享同一个截止时间。数据库时间只能缩短剩余预算。供应商调用期间释放数据库连接，返回后按原部署和权限修订核验。 〔[T37-10.60](../../docs/progress/evidence/orchestration-decision-fact-deadline-5948f48c.json)〕

`PostgresDecisionCache` 和 `PostgresFactProvider` 位于 Decision Runtime 的 `postgres` 特性内。宿主绑定已认证主体、固定资源和完整性密钥。授权记录仅追加，撤权和同权限续期都会增加修订。读者与写者在同一资源上加共享锁或排他锁。跨进程共享依赖同一个 PostgreSQL 写库，Core 不依赖数据库。 〔[T37-10.52](../../docs/progress/evidence/orchestration-decision-shared-cache-23a76084.json)〕

Decision Core 按路径惰性计算范围分界、前缀和成员桶。Runtime 的 `PostgresPolicyStore` 可在同一事务插入不可变事实快照和运行选版记录。应用负责把事实映射到规则输入。绑定记录包含原始输入与上下文，重启后 `PinnedDecision` 沿用该输入、快照和原修订生成结果和缓存键。 〔[T37-10.51](../../docs/progress/evidence/orchestration-decision-index-facts-2b252ba0.json)〕

Decision Runtime 的可选 `postgres` 功能提供 `PostgresPolicyStore`。宿主按租户、应用和策略建立作用域，每个运行在这个作用域内固定一个版本。Core 保持纯内存严格注册表，通用 Runtime 不持有策略数据库连接。持久化层只保存规则数据、策略、样例和选择依据，Scheme 验证器由受信宿主重建。 〔[T37-10.50](../../docs/progress/evidence/orchestration-decision-deploy-2ba6c8db.json)〕

Decision Core 提供 CompiledRuleSet、PolicyExample、VerifiedPolicy 和严格注册表。Decision Runtime 复用编译后的索引与已验证策略。宿主传入受信的灰度配置和冻结 Schema，通用 Runtime 无需感知策略格式。 〔[T37-10.48](../../docs/progress/evidence/orchestration-decision-compiled-b7fc0e96.json)〕

生产检查点的 events 字段保存版本化游标与有序事件摘要。事件表保留序号和唯一标识，过期的已完成运行可以改为指向同库归档段。控制命令和 Worker 可单独读元数据，恢复时重建并核验事件。通用 Runtime 的 RunCheckpoint 接口不变。 〔[T37-05.44](../../docs/progress/evidence/orchestration-postgres-history-949792aa.json)〕

PostgreSQL 生产监督器在 Durable 层装配版本目录、授权和租约。每个应用及运行时共享一份生产配置。租约记录运行所占并发额度，数据库负责统一计时和串行准入。Runtime 提供 `validate_production` 校验已部署的契约与权限，保持存储无关。 〔[T37-05.43](../../docs/progress/evidence/orchestration-production-quota-dec5e9aa.json)〕

宿主使用 `DeploymentCatalog` 注册版本化的执行器契约及已审批的图，转换为 NodeRegistry 后正常调度、恢复、对账和回执采用同一查找规则。检查点固定应用、运行时、图和引用到的节点契约。不新增 Actor、Provider 或 Scheme 依赖。 〔[T37-03.44](../../docs/progress/evidence/orchestration-deployment-0df87959.json)〕

启用显式优先级时，Core 负责校验同一来源的优先级唯一，Runtime 只对实际命中的边排序，并在检查点中保存每个待执行输入的来源。Workflow 保留重试节点的成功出边顺序，Scheme 使用同一图契约。并发执行器的完成顺序由各执行器决定。 〔[T37-03.43](../../docs/progress/evidence/orchestration-edge-priority-6c018f51.json)〕

数值比较由 Core 提供，Decision 在此基础上处理谓词的 True、False、Unknown。缺失事实与执行结果不明分别处理，前者由规则求值器判断，后者按操作号对账。 〔[T37-10.47](../../docs/progress/evidence/orchestration-predicate-truth-a0656312.json)〕

由 Core 在原生值上求值，Runtime 在正常完成和等待恢复时传入本步输出、应用补丁后的状态和本步接纳的事件类型。Workflow 负责验证事件归属与有效期，Scheme adapter 负责将有授权的图定义转换成同一条件。事件条件不会读取历史事件或匹配输出文本。 〔[T37-03.42](../../docs/progress/evidence/orchestration-branch-conditions-489a28d0.json)〕

编排层使用通用有向图。DAG 是默认模式，循环、等待事件和定时器必须显式声明并受预算约束。

```text
pub struct FlowDefinition {
    pub id: String,
    pub version: u64,
    pub input_schema: SchemaDescriptor,
    pub state_schema: SchemaDescriptor,
    pub output_schema: SchemaDescriptor,
    pub nodes: Vec<NodeSpec>,
    pub transitions: Vec<TransitionSpec>,
    pub policies: ExecutionPolicies,
}
```

`NodeSpec.kind` 使用开放字符串和注册表，不使用固定枚举。新应用可以注册新节点而不修改 Core。

节点公共属性包括：

- 输入输出 Schema
- 版本
- 配置值
- 执行 Profile
- 超时
- 重试策略
- 幂等策略
- 副作用分类
- capability 要求
- 资源和预算要求

### 节点执行

对于需要确认业务结果的单向消息，发送方与目标共用隔离的原子存储，启用 `ActorNodeAdapter::with_durable_tell`。ActorTellJournal 负责登记、领取、撤回和终态核实。业务方在自身事务里保存结果与回执。恢复时可以单独注册该日志作为只读执行器，通用 Runtime 仍只依赖 NodeExecutor 接口。普通 tell 和传输完成回执不提供这一保证。

Actor 业务恢复依赖同一版本的运行检查点、操作索引、业务事件和消费游标。PostgreSQL 同步备库提升前后须验证这些记录的一致性。外部账本独立持久化，恢复者在提升后只对原操作结算。参见生产加固设计 §9.2.4。

持久运行和凭证恢复入口将内部调度 Future 固定在堆上，限制外层 RPC 任务需要内嵌的状态大小。纯内存入口保持原实现。跨主机接管时，发起端、恢复端与目标进程各自独立，状态通过同一作用域的 Durable 服务读取。

生产者与业务账本可通过 `ActorStreamManifest` 保存每次调用的有序帧摘要和终态凭证。生产者退出后，已授权的恢复者用 `ActorStreamRecovery::reconcile` 核验原业务凭证并补记结果。成功需要消费者确认末帧，失败与取消按已确认的业务终态处理。详见生产加固设计 §9.2.2。

Actor 适配器支持把增量流的操作索引、生产记录与消费确认存入同一个命名空间。在线节点使用 `ActorNodeAdapter::with_durable_stream`，离线恢复使用 `ActorStreamRecovery`。后者实现相同的 NodeExecutor 操作身份、预留及回执查询，拒绝新派发。Runtime 无需加载 Actor 类型。详见生产加固设计 §9.2。

自动补偿通过工作流专属的 workflow.compensate_stack 节点接入 OnFailure，复用原补偿账本、领取、对账和投影。受管图中的补偿映射目标仅由补偿执行器调用，避免它们在成功路径作为入口运行。通用 Runtime 不承担业务退款职责。 〔[T37-06.38](../../docs/progress/evidence/orchestration-auto-compensation-f86a45c7.json)〕

Workflow 把显式重试策略编译为有限的节点和 RetryOnFailure 边。每个尝试对应独立的运行号、预留和终态回执。通用 Runtime 只处理原输入转发、可恢复调度时间和普通后继选择，不依赖工作流存储。 〔[T37-06.37](../../docs/progress/evidence/orchestration-child-retry-2a6cf23c.json)〕

通用图增加 OnFailure。Workflow 将 SubflowFailurePolicy::Route 表示为唯一错误边。调度器保留 NodeFailed，使用现有 Schema、预算、授权和检查点执行处理节点。 〔[T37-06.36](../../docs/progress/evidence/orchestration-failure-route-8ee338e1.json)〕

取消准入遍历整个活动集合。运行顶层 Waiting 或 Unknown 只代表某一分支。已撤销的审批使用 deferred_failure 保存结果，其他操作按原操作号继续对账，最后一个分支确认后才发布运行取消事件。 〔[T37-06.35](../../docs/progress/evidence/orchestration-mixed-cancel-3472e99e.json)〕

由 PostgreSQL 控制面在父运行锁内读取工作流绑定，并沿独立子运行关系取得后代锁。运行取消与审批人决定各自保存回执。通用运行时仅消费应用证明和用量，不依赖 Workflow 或数据库。 〔[T37-06.34](../../docs/progress/evidence/orchestration-child-cancel-40db5675.json)〕

增加通用的 `ResolutionProof::Stopped`，仅由节点执行器从应用回执生成。Runtime 二次比对原始证明，成功才应用输出和选边，失败或取消按普通终态提交。其余分支仍在等待时，将首个终止原因保存在检查点中。应用节点负责解释自身的回执格式。 〔[T37-06.33](../../docs/progress/evidence/orchestration-child-terminal-e9d07661.json)〕

分离父节点与独立子运行调度。父节点持久化启动意图后等待，子监督器按照完整部署图、运行命名空间和启动摘要确认身份，使用子运行自己的租约、检查点和事件流。通用 Runtime 只处理活动步骤预留和带计量的 ResolutionProof。工作流选择独立或内嵌模式，默认保留内嵌执行。 〔[T37-06.32](../../docs/progress/evidence/orchestration-independent-child-1df50e01.json)〕

`parrot-agent-providers` 的可选 postgres 特性提供部署级费用预留与请求账本。宿主绑定运行身份并配置额度。Router 在每次派发前提交预留，确认模型结束后才交付终帧。账本、Journal 和流式帧存储分担费用、运行结果和投递位置的恢复。账本不保存提示词、输出或媒体内容。受信业务系统负责凭证认证与旧派发者隔离。 〔[T37-08.33](../../docs/progress/evidence/orchestration-provider-billing-47cc1499.json)〕

路由层根据认证宿主传入的租户、应用、运行和实际尝试的供应商、请求的模型归属已接纳用量。根 Router 与派生视图共享预算。在同一把锁内更新总计和分项，不持锁执行网络请求。运行号和租户等业务标识不得用作公共指标标签。 〔[T37-08.32](../../docs/progress/evidence/orchestration-router-usage-2c860f16.json)〕

RunActor 在创建时保留当前 RunUsage。直接通过 handle 启动的未绑定实例也能在 Start 时取得当前计量器。后台执行和审批恢复复用运行所属计量器。独立邮箱不会自动继承发件任务的上下文。MCP 传输按应用层字节计量，持久化使用 Journal 的运行用量，分布式对账仍需以操作号查询实际账单。见 [T37-08.22](../../docs/progress/evidence/orchestration-agent-wire-meter-5786b35e.json)。

父节点和子运行共享步数上限。Runtime 派发前先为当前批次所有父节点保留位置，再为每次委托预留子步数。工作流和 Agent 使用独立的执行回执，嵌套子运行按实际总步数返回。参见[T37-03.41](../../docs/progress/evidence/orchestration-child-steps-301b0cf7.json)、[T37-06.30](../../docs/progress/evidence/orchestration-child-steps-301b0cf7-workflow.json) 和 [T37-08.20](../../docs/progress/evidence/orchestration-child-steps-301b0cf7-agent.json)。

节点输出或状态补丁不合法时，该分支不更新状态，不进入完成集，也不向下游派发。
同批其余分支继续归集结果。有未决外部操作时，检查点同时保留操作号和延迟返回的失败。
对账完毕后可重复读取同一失败。见[回归证据](../../docs/progress/evidence/orchestration-runtime-terminal-eae8bb97.json)。

```text
pub enum ExecutionProfile {
    Inline,
    TokioTask { pool: String },
    ParrotActor { runtime_id: String },
    DedicatedActorRuntime { runtime_id: String },
}

pub enum NodeOutcome {
    Completed { output: OrchestrationValue, state_patch: Option<StatePatch> },
    Waiting(WaitHandle),
    Suspended(SuspendReason),
    Failed(NodeFailure),
    Cancelled,
}
```

内存节点使用 `MemoryNode`。它支持同步纯函数、表达式和规则执行，并通过同一套
`NodeExecutor` 生命周期返回节点结果。

Actor 节点使用 `ActorNodeBinding`。适配层负责 ask、tell、stream、deadline、TraceContext、取消、tenant、capability、背压和 ActorError 转换。`with_stream_sink` 可注入宿主的 `StreamSink`，适配器按 `StreamChunk { request_id, sequence, content, is_final }` 的顺序逐个等待，并调用 `close` 或 `cancel`，因此 bounded channel、WebSocket 和 durable stream writer 都能实施真实背压。没有注入 sink 时保留聚合 `List`/`final_output` 行为。旧路径继续使用聚合 `ActorNodeStreamResponse`。`with_incremental_stream` 使用 `ActorStreamCommand` 和 `ActorStreamFrame` 逐块传输，调用方按需拉取。`ActorStreamServer` 在服务端以有界会话表限制生产器数量，按租户、应用、操作、尝试号和独立随机数隔离。启用 `parrot-orchestration-parrot-adapter/remote` feature 后，`RemoteDeliveryReceiptProvider` 复用仓库 `parrot_remote::RemoteActorRef::deliver_with_ack`。远端 tell 只有收到 peer 的 handler completion receipt 才能返回 Completed，超时、断链和 receipt 缺失保持 Unknown。ask、stream 或 tell 在已入队后观察到 `remote connection lost` 等无法区分完成状态的链路错误时也保持 Unknown，不能转成普通失败重试。`ActorNodeRequest` 在远端二进制消息中使用显式的 bincode-safe wire projection，保留整数、浮点、字节、多媒体引用和嵌套值，核心 `OrchestrationValue` 的 JSON 和 Scheme Datum 表示不变。provider 同时校验 actor path，防止 receipt 错绑到其它远端身份。adapter fixture 已在两个 `RemoteActorSystem` 节点之间通过 mem、真实 TCP、真实 QUIC 和 CA 验证的 TCP mTLS transport completion receipt。同机独立进程 TCP 断线、协作取消和任务中止见 [Actor 教程](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md#91-逐块传输)。跨主机、生产密钥与崩溃后的自动对账仍需验收。

可选的 `ActorStreamJournal` 将会话登记、分块和终帧写入共享存储。原子提交同时更新生产端检查点与事件，订阅端独立提交确认位置。重启后使用持久化的 `ActorStreamId` 和订阅名恢复。见[持久化输出与重放](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md#92-持久化输出与重放)。

同一 fixture 还验证了阻塞远端 handler 收到 `ActorCancelRequest` 后释放等待，adapter 返回 `NodeError::Cancelled`，而不是把取消误报为成功或 Unknown。该取消证据仍限于同一进程 federation。编排层的重试属于节点和运行实例语义。Parrot supervision 继续处理 Actor restart、stop、DeathWatch 和 mailbox 故障。

StreamSink 在 Actor 已返回后发生发送、最终帧或 `close` 失败时，适配器不会把它转换成普通可重试失败。因为 Actor 业务可能已经完成而宿主交付尚未确认，这些路径统一返回原 operation id 的 `NodeOutcome::Unknown`，先对账再决定是否重新建立消费会话。只有 mailbox admission 在 Actor 执行开始前明确拒绝时才保留 retryable Failed 语义。

无 completion receipt 的 direct tell 也遵守同一边界。底层 `ActorError::Timeout` 或 `TimeoutDetail` 可能发生在消息已经入队之后，适配器保留稳定 operation id 并返回 Unknown，不把它当成可重试的普通 Timeout failure。

## 运行命令与查询模型

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md)。

本节契约已在 `parrot-orchestration-runtime` 中提供。除了下列业务服务可以替换的
Durable 后端，`MemoryControlPlane` 和 `MemoryWorkerQueue` 是可执行的 conformance
实现。它们用于验证 command ledger、幂等 admission、checkpoint truth、worker fencing
和 stale worker 拒绝。生产服务不得把内存实现当成跨进程 DurableMultiWriter。

### Run admission

调度器对外提供统一的 run admission API。HTTP、Actor、Scheme 和 Rust API 都映射到同一组命令。

```text
pub struct RunRequest {
    pub request_id: String,
    pub tenant_id: TenantId,
    pub application_id: String,
    pub runtime_id: String,
    pub flow_id: FlowId,
    pub flow_version: FlowVersion,
    pub run_id: Option<RunId>,
    pub input: OrchestrationValue,
    pub metadata: Metadata,
    pub trace: TraceContext,
    pub deadline_unix_ms: Option<u64>,
    pub budget: BudgetSnapshot,
    pub capabilities: CapabilitySet,
    pub priority: i32,
    pub idempotency_key: Option<IdempotencyKey>,
}

pub struct RunAccepted {
    pub run_id: RunId,
    pub status: RunStatus,
    pub checkpoint_version: u64,
    pub event_sequence: u64,
    pub deduplicated: bool,
}
```

Admission 必须是幂等的。相同 tenant、application 和 request id 返回同一个 `RunAccepted`。相同 idempotency key 搭配不同 input digest 必须返回 `IdempotencyConflict`。

控制面重启后的租户准入不能依赖进程内 run-to-tenant map。`CheckpointStore` 需要实现 `bind_run_tenant(run_id, tenant_id)` 与 `run_tenant(run_id)`，并在创建/恢复 run 时以原子或 namespace-scoped 方式保存绑定。`MemoryCheckpointStore` 只用于进程内 conformance，File backend 需要用 fsync+rename 的 sidecar 记录，PostgreSQL/company Durable Service 直接从复合 namespace 返回 tenant。`MemoryControlPlane::with_checkpoint_store` 注入该 store 后，inspect、Cancel、Pause、Resume、Resolve 和 AcceptExternalEvent 在任何状态变更前都先读取 binding。缺失 binding 的旧 checkpoint 只能进入显式兼容模式，不能把业务 payload 中的 tenant 当作认证来源。

### Run commands

Start 使用 `parrot.start.v1` 区分摘要版本，绑定 actor、租户作用域幂等键、实际 run、应用、
Runtime、图和版本、输入、元数据、初始预算、权限和优先级。重试可使用新命令号、追踪和
传输截止时间。每次都检查当前期限，成功重放不延长原运行寿命。无显式键时使用命令号。

1. 已有成功回执时验证完成检查点及摘要，同时比对结果、状态、步数及事件。
2. 缺回执时先领取幂等租约，核对运行的租户绑定，再读取检查点。原租约仍有效时禁止抢占。
3. 只有 Completed、输出有效、无 active node 且摘要一致才能按原状态补写带租约的回执。
   原始检查点版本不变，不启动业务节点。拒绝输入、身份及预算漂移，缺摘要的历史记录另行迁移。
4. 失败、取消、等待和未知结果继续由各自的恢复协议处理。跨节点的在途命令去重仍需另验。

```text
pub enum RunCommand {
    Start(RunRequest),
    Cancel { run_id: RunId, reason: String },
    Pause { run_id: RunId, reason: String },
    Resume { run_id: RunId },
    Resolve {
        run_id: RunId,
        operation_id: OperationId,
        output: OrchestrationValue,
        idempotency_key: IdempotencyKey,
    },
    AcceptExternalEvent { run_id: RunId, event: ExternalEvent },
    CompleteHumanTask { task_id: String, decision: HumanTaskDecision },
    CompleteHumanTaskAtVersion {
        run_id: RunId,
        task_id: String,
        expected_version: u64,
        decision: HumanTaskDecision,
    },
}

pub struct CommandResult {
    pub command_id: String,
    pub run_id: RunId,
    pub status: RunStatus,
    pub checkpoint_version: u64,
    pub event_sequence: u64,
}
```

每个 command 带 command_id、tenant_id、actor_id、trace 和 deadline。command handler 先写 command ledger，再执行状态迁移。重复 command 直接返回首次结果。

内存实现按 command_id 串行处理重放，校验 tenant、actor 和命令内容。更换操作者或租户返回
`Rejected`，更换命令内容返回 `IdempotencyConflict`。启动命中已完成幂等键时，必须核对持久运行身份、
流程版本、完成状态和原始输入。新键不能重新启动具有检查点或活动句柄的运行。恢复只接受可恢复的暂停状态。
[控制面回归](../../docs/progress/evidence/orchestration-control-admission-4dc10204.json)限定于同一进程。
#### 持久化命令接纳

采用独立的原子事件流，每个命令最多两个事件。 〔[T37-03.28](../../docs/progress/evidence/orchestration-command-journal-e60bd51a.json)〕

1. 在部署时配置不可变策略版本。所有副本使用同一 AtomicEventStore。租户、应用、Runtime 和命令号决定流标识。
   主体摘要、命令摘要、策略摘要分别比较。外层 Trace 和传输期限允许变化，期限过后即使重放也拒绝。
2. 以序号 0 条件追加 CommandClaimed。每个调用使用独立 UUID，避免存储允许相同事件幂等追加时误派发。
   追加未获确认时读取当前记录。仅本调用生成的原接纳记录可继续执行。其他调用看到未决状态返回
   `ControlPlaneError::OutcomeUnknown`，禁止以超时为由重做。
3. 执行后以序号 1 条件追加 CommandSettled，摘要关联首条事件。成功回执完整保留，拒绝原因按类别保存，
   避免记录业务原文。提交未确认时读回两条事件并逐项比较。缺失或不一致时不推测业务成功。
4. 仅有接纳记录时保留未知结果。保留期至少覆盖业务重试和对账周期，不得单独清理未决记录。
   日志和外部业务提交仍有间隔。生产环境还需要对接下游凭据、审计归档和在途操作接管。

#### 应用命令的接纳与对账

[工作流命令验证](../../docs/progress/evidence/orchestration-workflow-commands-f1abfb5f.json)绑定 `f1abfb5f`。
`NodeRegistry` 持有应用命令处理器。未绑定时拒绝事件与审批。工作流的持久注册函数将相同的
收件箱与任务存储注入节点和处理器。网关必须先认证操作者与租户。通用控制面检查运行归属、
当前版本、已部署节点和检查点，应用处理器再匹配唯一的活动等待节点并复核期限。

1. 外部事件按租户、类型和业务关联键匹配。内部存储键使用 `parrot.workflow.input.v1:` 前缀，
   按字节长度编码应用、运行时、运行、步骤、节点及业务关联键。普通等待节点禁止使用该前缀。
   命令未携带事件时间，`occurred_unix_ms` 的 0 表示未知。重放必须保留来源和载荷。
2. 检查任务归属、输入、审批人、状态和版本。旧命令仅接纳初始版本，新命令包含调用方观察到的版本。
   存储通过 `complete` 进行版本比较。运行和任务取消仍需分开处理。新枚举成员要求穷举匹配的客户端增加分支。
3. 事件与审批写入前校验输出、状态和资源限制。响应返回收件时的实际运行状态、检查点版本和事件数。
   `Resolve` 才推进运行。处理器对照已批准或拒绝的记录，或按步骤领取匹配事件。输出不符时退回事件。
   部分并行等待和最后一个等待都先提交检查点，再确认事件。确认失败返回 Unknown。
4. 当前命令账本仍在进程内。文件确认和检查点提交不共享事务。生产后端须将消费记录、运行修订、
   操作号和确认意图纳入同一事务，在领取过期后按业务事件 ID 对账，再决定是否需要恢复确认。
   兼容的 `take` 实现缺少可恢复的领取协议，不能提供这个保证。

### Inspection API

```text
pub struct RunInspection {
    pub checkpoint: RunCheckpoint,
    pub active_nodes: Vec<ActiveNodeInspection>,
    pub recent_events: Vec<OrchestrationEvent>,
    pub queue_position: Option<u64>,
    pub lease: Option<LeaseSnapshot>,
    pub last_error: Option<StructuredError>,
}

#[async_trait]
pub trait OrchestrationControlPlane: Send + Sync {
    async fn submit(&self, command: RunCommand) -> Result<CommandResult, ControlPlaneError>;
    async fn inspect(&self, tenant_id: &str, run_id: &str)
        -> Result<RunInspection, ControlPlaneError>;
    async fn events(&self, tenant_id: &str, run_id: &str, after_sequence: u64,
        limit: usize) -> Result<Vec<OrchestrationEvent>, ControlPlaneError>;
}
```

`inspect` 先验证租户、运行、流程、版本和检查点，再传入应用、Runtime、租户、运行、检查点修订和原 fencing token。已绑定后端遇到过时版本或不同作用域时拒绝读取。返回前复核租户权限。只读信息不得用于续租、接管或派发。 〔[T37-03.55](../../docs/progress/evidence/orchestration-inspection-efd72458.json)〕

1. `queue_position` 是同租户待领取 Worker 工作项从 1 开始的顺位。并行运行取第一个待领取项。不含尚未建立检查点的启动请求、进程内调度票据及其他租户，未应用具体 Worker 的能力过滤。当前运行没有待领取工作或后端未绑定队列时返回 None。
2. 内存模式持有检查点读锁，取得队列锁并在同一快照读取工作项及其领取状态，按入队顺序核对租户、当前修订、活动步骤和期限。PostgreSQL 在同一条语句内验证修订、原 token、队列和租约，使用数据库时钟。按优先级降序、期限和入队号升序排列。排除已完成、过期、待取消、未到期的领取和已经绑定不可重复操作的过期领取。
3. `lease` 只展示有效运行租约。刚接管的新 token 可以高于检查点 token。释放、过期和缺少运行租约均返回 None。每个工作项的领取令牌不具备提交运行检查点的权限。
4. Durable Service 将 InspectDispatch 和 Dispatch 追加在 v1 枚举末端。升级服务端后在客户端开启 `with_dispatch_inspection()`。混合版本期间原客户端默认不发新增请求。已开启的客户端遇到错误类型或服务不可用应返回错误。

`inspect` 永远读取 Durable truth。内存缓存只用于显示队列位置和近似指标，不能返回未经过 checkpoint 验证的状态。
