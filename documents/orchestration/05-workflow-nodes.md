# Workflow 六类节点

以订货流程为例。接单后预留库存，等待到账通知，超出额度需要主管审批，仓库子流程负责发货。若履约失败，需要按已执行的预留记录释放库存。这条路径同时包含外部写入、时间推进、外部消息、人工判断、独立子运行和失败后的补救，可用来验证工作流定义是否真正展开为可执行节点。

## 先装配，再交给业务发起

从[工作流注册入口](../../crates/parrot-workflow/parrot-workflow-runtime/src/lib.rs#L1860)开始。先选活动执行器，再根据是否需要跨重启等待选择存储。只有进程内演示时，可将整个注册表和内存状态放在同一测试生命周期。验证恢复时必须销毁运行时、注册表和全部内存句柄，从持久目录或测试数据库重新打开。保留旧进程的共享对象再构建一个外壳，会掩盖大量丢失状态的问题。

### 预留库存

`ActivityNode::new` 接受业务执行器。预留的身份由租户、订单和明细行确定。保留本次实际预留的库存批次和数量，补偿时释放原批次。订单后来被编辑，不能拿新数量回推旧操作。长活动需要把存活证明与实际进度分开，心跳还在只说明工作者仍有联系，业务可能停在同一个分片。恢复前先查操作记录，再决定是否需要继续。

### 到期与到账

`TimerNode::with_timer_store` 注入时间存储，`WaitEventNode::with_inbox` 注入事件收件箱。两者可能同时就绪。先定业务规则，例如银行入账时间在截止点之前即视为按时到账。调度器先领取了计时任务，不能证明银行在截止点前没有入账。若银行时间无法验证，让订单进入核查路径，保留原事件及时间来源。模拟消息先到、计时先到、两者同刻和两者都迟到，逐次核对库存未被重复释放。

### 人工判断

通过 `HumanTaskNode::with_store` 绑定任务记录。客户端只提交它被授权处理的任务和决定。服务端根据任务记录恢复节点、运行、租户、期限和允许的输出。让两个浏览器同时打开同一审批，其中一个同意，另一个稍后拒绝。验收时要读回最终决定和后续节点调用次数。两个界面分别显示提交成功，不能证明发生了两次有效审批。

### 派发子流程

`SubflowNode` 可以注入父子关系存储、独立子运行存储和版本注册表。决定是否让子流程独立进展之后，再定义父流程取消时由谁通知、谁查终态。父流程等待超时并不说明包裹没有交给承运人。子流程升级时保留旧运行所需的版本和结果约束。父版本消费旧子结果的测试，与新订单只发往新版本的测试应分开执行。

### 失败与补偿

`CompensationNode` 绑定补救执行器。为每条补偿记录保留原操作、撤销目标和独立幂等键。若释放库存成功但写回结果失败，接管者先查释放记录。不可按当前库存总量判断是否已释放，因为同时可能有另一笔入库。补偿过程中遇到不可判定的外部结果时停止自动推进，保留后续未执行项目，待取得原操作回执后再按原策略继续。

## 验收完整订单

先跑一笔正常订单，保存每个等待点的运行号、步骤和修订。再复制相同业务输入到不同租户，故意交叉发送到账通知和审批请求。任何一条错误消息都不能推动另一租户的流程。最后让合法通知重复两次，在第一次提交后、确认通知前重启。最终应只有一次有效预留、一次有效审批和一个符合版本要求的发货结果。失败单则单独检查补偿栈、未决记录和明确终态。

## 源码定位与公开成员

按全特性库存列出，成员按名称排序，枚举顺序不代表协议编码。源码行对应 `2a107d01`。表内只列直接公开成员，完整泛型、实现和特性条件以源文件为准。

|定义与位置|字段或枚举分支|固有方法或契约方法|
|---|---|---|
|[`parrot_workflow_core::WorkflowDefinition`](../../crates/parrot-workflow/parrot-workflow-core/src/lib.rs#L1134) struct L1134|`activities`、`compensation`、`flow`、`human_tasks`、`id`、`subflows`、`timers`、`version`、`wait_events`|`lower`、`node`、`validate`、`with_subflow_failure_policy`|
|[`parrot_workflow_core::ActivitySpec`](../../crates/parrot-workflow/parrot-workflow-core/src/lib.rs#L1012) struct L1012|`compensation`、`id`、`input`、`name`、`retry_policy`|—|
|[`parrot_workflow_core::TimerSpec`](../../crates/parrot-workflow/parrot-workflow-core/src/lib.rs#L1036) struct L1036|`duration_ms`、`id`|—|
|[`parrot_workflow_core::WaitEventSpec`](../../crates/parrot-workflow/parrot-workflow-core/src/lib.rs#L1081) struct L1081|`correlation_key`、`event_type`、`id`|—|
|[`parrot_workflow_core::HumanTaskSpec`](../../crates/parrot-workflow/parrot-workflow-core/src/lib.rs#L1088) struct L1088|`assignee`、`id`、`title`|—|
|[`parrot_workflow_core::SubflowSpec`](../../crates/parrot-workflow/parrot-workflow-core/src/lib.rs#L1098) struct L1098|`id`、`input`、`workflow_id`、`workflow_version`|—|
|[`parrot_workflow_core::SubflowFailurePolicy`](../../crates/parrot-workflow/parrot-workflow-core/src/lib.rs#L1109) enum L1109|`Compensate`、`Fail`、`Retry`、`Route`|—|
|[`parrot_workflow_core::CompensationStack`](../../crates/parrot-workflow/parrot-workflow-core/src/lib.rs#L722) trait L722|—|`claim`、`clear`、`pop`、`push`、`record`、`register`、`registered`、`state_store`、`terminal_failures`、`validate_stack_context`、`verify_terminal`|
|[`parrot_workflow_runtime::WorkflowRuntime`](../../crates/parrot-workflow/parrot-workflow-runtime/src/lib.rs#L1471) struct L1471|—|`definition`、`inline_runtime`、`new`、`resolve_durable`、`run`、`run_durable`、`run_with_cancel_and_budget_context_and_checkpoint`、`run_with_cancel_and_context`、`with_schema_registry`|
|[`parrot_workflow_core::WorkflowError`](../../crates/parrot-workflow/parrot-workflow-core/src/lib.rs#L1148) enum L1148|`CompensationConflict`、`DuplicateResource`、`EmptyId`、`EmptyResource`、`Graph`、`InvalidCompensationSource`、`InvalidResourceField`、`InvalidRetryPolicy`、`InvalidSubflow`、`InvalidTimerDuration`、`VersionMismatch`、`ZeroVersion`|—|
|[`parrot_workflow_runtime::ActivityNode`](../../crates/parrot-workflow/parrot-workflow-runtime/src/lib.rs#L38) struct L38|—|`new`、`with_compensation_stack`|
|[`parrot_workflow_runtime::TimerNode`](../../crates/parrot-workflow/parrot-workflow-runtime/src/lib.rs#L318) struct L318|—|`with_timer_store`|
|[`parrot_workflow_runtime::WaitEventNode`](../../crates/parrot-workflow/parrot-workflow-runtime/src/lib.rs#L386) struct L386|`correlation_key`、`event_type`、`inbox`|`with_inbox`|
|[`parrot_workflow_runtime::HumanTaskNode`](../../crates/parrot-workflow/parrot-workflow-runtime/src/lib.rs#L594) struct L594|`store`、`task_id`|`with_store`|
|[`parrot_workflow_runtime::SubflowNode`](../../crates/parrot-workflow/parrot-workflow-runtime/src/lib.rs#L606) struct L606|—|`new`、`with_independent_store`、`with_relationship_store`、`with_version_registry`|
|[`parrot_workflow_runtime::CompensationNode`](../../crates/parrot-workflow/parrot-workflow-runtime/src/lib.rs#L1069) struct L1069|—|`new`|

## 工作流装配与控制命令

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_GUIDE.md)。

升级远端 Activity Worker 前，停止领取并等待旧实例排空。使用 `PostgresWorkerQueue::open_authorized` 与租户授权策略，按领取调用 `queue.activity_store(worker_id, item)`，将返回值封装为 `Arc` 后传给 `HeartbeatActivity::new`，两处 Worker ID 必须一致。手动领取使用 `execute_claim`，常驻消费者使用 `serve_worker_with`。构造闭包只负责校验节点和绑定执行器。普通存储拒绝对已登记操作号的队列步骤直接 Start、Heartbeat 或 Finish。本地非队列 Activity 无需改动。控制端继续使用运行作用域的存储执行超时和受信对账。 〔[T37-06.45](../../docs/progress/evidence/orchestration-worker-heartbeat-1915c44e.json)〕

`schedule` 已派发但确认丢失时，请按检查点所示 `timer_id` 查询。已到期时由调度器领取并校验归属、租约和运行版本，按该编号恢复成功后再确认领取。查不到记录时保留 Unknown，禁止用当前时间重新生成到期日并重发。 〔[T37-06.44](../../docs/progress/evidence/orchestration-timer-unknown-52194c1b.json)〕

使用同一 PostgreSQL 命名空间的监督器、TimerStore 和 PostgresExternalEventInbox。将当前检查点版本和固定命令号传给 `submit_control`。Accepted 只表示命令已提交。运行 `recover_page` 或 `serve` 后按原命令号查询，直至取得最终状态。计时器领取失效后禁止再次投递，事件取消释放领取并保留正文。缺失凭据时核查数据库，禁止伪造成功结果。 〔[T37-06.43](../../docs/progress/evidence/orchestration-wait-cancel-71e46e8c.json)〕

并行子流程需设置足够的 max_concurrency。监督器优先处理已确认回执，缺失时最多并发读取 8 份证明。某一分支仍是 Unknown 时，检查 active_nodes 中的具体步骤和剩余预留。已解决分支不会因其他服务超时而重新发起业务请求。 〔[T37-06.42](../../docs/progress/evidence/orchestration-parallel-settlement-b1e40882.json)〕

受信任管理端使用 register_signed_external_subflow 和 ExternalReceiptKeys 绑定结果方及计费方。服务实现 ExternalReceiptLookup::lookup，返回原操作的 SignedExternalReceipt 或 None。用 PostgresRunSupervisor::with_external_receipt_lookup 配置服务和单次查询超时。手动排查可读 missing_external_receipts。返回空列表也可能是角色被禁用，最终结果须查 SubflowStore 和父检查点。 〔[T37-06.41](../../docs/progress/evidence/orchestration-signed-receipts-62e97442.json)〕

调用 PostgresWorkflowStore::register_external_subflow 登记外部操作。父流程的 SubflowNode 绑定同一关系存储。确认检查点中的 Unknown 对应原操作后，用 ExternalSubflowKey 提交已认证的 ExternalSubflowPart::Result 和 Charge。两者任意顺序，缺一项保持 Running。重复提交只能沿用原值。账单缺失时按原操作查询，禁止据此重发业务请求。 〔[T37-06.40](../../docs/progress/evidence/orchestration-external-settlement-408be8eb.json)〕

子流程失败后核对 SubflowRecord 的 usage、child_steps 和 parent_budget_version。持久化关系终态必须和用量同时写入。重复读取已有失败结果会恢复计量。缺少可信计量时保留预留，禁止直接按零费用释放。 〔[T37-06.39](../../docs/progress/evidence/orchestration-child-failure-meter-5b625146.json)〕

使用 `CompensationRunner` 时为每个租户隔离存储，同时实现 `claim`、`record`、`verify_terminal`。只实现旧 push/pop 的自定义栈将拒绝执行。执行器通过 `recover_attempt` 按原步骤查询业务回执，不能在该方法里重发退款。未确认时保留 Unknown。升级前先停止旧写入者并备份。参见 [T37-06.29](../../docs/progress/evidence/orchestration-compensation-recovery-cb7e2ba8.json)。

PostgreSQL 部署启用 Durable 的 postgres 特性。对已配置命名空间的 PostgresAtomicDurableStore
执行迁移后，用同一个 store 创建 inbox 和 checkpoints。第二个参数是领取有效期，单位为毫秒。

```rust
use parrot_orchestration_durable::postgres::PostgresExternalEventInbox;
use std::sync::Arc;

store.migrate().await?;
let inbox = Arc::new(PostgresExternalEventInbox::new(store.clone(), 30_000)?);
let checkpoints = Arc::new(store);
```

把 inbox 传给 workflow_registry_with_durable_stores，运行时使用 checkpoints。工作流的领取由
检查点事务消费。手动领取仍须主动确认。收件箱按应用、Runtime 和租户隔离，同一事件号不能跨订单更换内容。

对付款等写操作实现 `NodeExecutor::interrupted_operation_id`，返回可在下游查询的稳定业务号。
检查点写入成功后由 on_commit 确认，写入失败时 on_abort 用于退回尚未确认的领取。
两个回调都应幂等。补偿入栈丢回执时先核对业务与栈记录，补齐缺失记录后再 Resolve。
没有业务号时，带补偿栈和补偿配置的活动可用运行号和步骤号定位故障，该编号不保证下游幂等。

要通过控制面处理等待中的事件和审批，请使用 `workflow_registry_with_durable_stores`，
再用 `MemoryControlPlane::new(workflow.inline_runtime().clone()).with_checkpoint_store(store)`
绑定同一份检查点存储。未经身份认证的客户端不能自行指定 `actor_id` 和 `tenant_id`。
事件关联键不得使用保留前缀 `parrot.workflow.input.v1:`。审批建议使用
`CompleteHumanTaskAtVersion`，在命令中携带运行、任务和期望版本。旧命令仅适用版本 0。
命令成功时读取返回的检查点版本。继续执行要用 `Resolve` 提交原等待键和一致的结果。
取消审批只改变任务记录，不能据此推断运行已进入取消终态。

使用持久事件收件箱时，为每个租户确定唯一的业务 `event_id`，相同事件重发要保留原始载荷。
文件收件箱每次领取都生成独立 `claim_id`。保存整张回执，在检查点成功后 `ack`，
写入失败时 `nack`。租约过期后重新领取需使用新回执。旧回执不代表新领取已完成。

用 WaitEvent 或控制面 Resolve 时，可按下列方式配置本机恢复。把 inbox 传入
`workflow_registry_with_durable_stores`，把 checkpoints 传入工作流或控制面。

```rust
use parrot_orchestration_durable::{FileCheckpointStore, FileExternalEventInbox};
use std::sync::Arc;

let root = "orders-data";
let inbox = Arc::new(FileExternalEventInbox::new(root).with_checkpoint_binding());
let checkpoints = Arc::new(FileCheckpointStore::new(root));
```

使用相同目录和命名空间。重启后访问收件箱即可按检查点恢复，业务方无需另存回执。
已消费事件使用原租户、事件号和相同内容重投时幂等，同号更改来源或内容会被拒绝。
直接调用 claim 的手工流程仍要自己处理确认。不应单独删除消费记录或裁剪检查点中的事件。
运行时按收件箱实例和完整调用上下文隔离待确认记录。重启后不能依赖进程内的待确认表。
如果检查点已提交但确认尚未落盘，恢复者应先按租户和业务事件 ID 查询消费记录，
避免事件重投重复执行付款等外部操作。

工作流与迁移注册遇到重复键会保留原对象。迁移只能修改业务数据和目标版本，
每一跳都必须保留 run id、flow id、检查点修订号和租约令牌。使用 `register_migration_for`
按工作流注册迁移边。不同工作流可以复用版本号，部署时工作流标识应与 flow id 一致。

在线迁移先暂停运行并读取落库修订，调用 `migration_plan` 固定路径，再调用 `migrate_paused`。
租期应覆盖转换和数据库事务。保存完整请求，断连后使用同一请求重试。成功后仍是暂停状态。
新执行者调用 `acquire_run_lease`，将新令牌传入 `RunContextOverrides.fencing_token`，
在目标版本调用 `resume_from_checkpoint_with_context`。文件存储尚不支持强制运行租约。

`WorkflowDefinition::lower` 会把全局 compensation 映射连接到源 Activity，并生成带目标 id
的 Compensation 节点。不存在的源节点、非 Activity 源节点和与 Activity 声明冲突的映射会
在 lowering 阶段拒绝。

Workflow 在通用图上增加 Activity、Timer、WaitEvent、HumanTask、Subflow 和 Compensation 语义。Activity 可以是内存函数、Actor 或 AgentActivity。Timer 和等待节点通过 `NodeOutcome::Waiting` 暴露明确的等待句柄。

调用 `claim_due(cutoff, owner, ttl_ms)` 时，选取到期时间不晚于 cutoff 的记录。传入未来时间可以提前选中定时器，无法让已生效的领取提前过期。领取人不能为空白，有效期须为正数并能表示绝对过期时间。实际调度使用当前时间。第三方驱动须自行实现原子领取、确认与退回，默认兼容实现仍调用旧式破坏性读取。 〔[T37-05.80](../../docs/progress/evidence/orchestration-timer-cutoff-a249823d.json)〕

声明式 `TimerSpec` 在每次进入节点时分配独立的等待键。调度器通过 `claim_due` 领取，使用 `claim.timer.timer_id` 作为恢复操作号，待结果持久化后对原领取执行 `ack`。下一轮可能已经开始，禁止用新领取替代旧领取。手写节点要在循环中采用相同行为，请将配置的 `timer_scope` 设为文本 `step`。省略该配置时沿用旧键。升级自动生成的节点须使用新流程版本，在途定时器仍由旧流程处理。 〔[T37-06.58](../../docs/progress/evidence/orchestration-timer-step-eca1c21f.json)〕

同一运行中每次审批使用独立任务号，重试保留原任务号和步骤号。调用 `open_task` 时传入原始任务、执行上下文和输出 Schema，恢复时用相同参数调用 `read_task`。使用 Scheme Schema 时，向内存、文件或 PostgreSQL 存储的 `with_schemas` 注入与部署一致的已冻结注册表。重启后重新注入。错误输出不会占用版本，可以修正后按原版本重交。

使用 `HumanTaskSpec` 时，声明中的 `id` 指向流程节点。通过 `RunContextOverrides.tenant_id` 显式传入认证租户，保存 `RuntimeError::Waiting` 返回的 `wait.key`，在审批命令中把它作为 `task_id`，在恢复命令中把它作为 `operation_id`。退回重审后从最新检查点读取新的等待键。手写节点可以在配置中设置 `task_scope` 为文本 `step` 启用同样的行为，省略该项则继续使用固定任务号。切换策略时部署新流程版本，在途流程使用原版本。 〔[T37-06.57](../../docs/progress/evidence/orchestration-declared-approval-0d5a9b15.json)〕

运行 [真实 Scheme 审批示例](../../integration/parrot-scheme-rust-orchestration/src/schemas/approval.rs) 时，宿主使用 `PortableSExpr1`，通过 `SchemeSchema::from_datum` 编译 VM 返回的订单结构。向执行器的 `with_schema_registry` 和存储的 `with_schemas` 传入同一个冻结快照。独立进程恢复前重新加载该版本的定义，使用 `ready_resolution` 读取实际回执中的结果。不可用另一个同类型订单替代。详见 [T37-09.135](../../docs/progress/evidence/orchestration-vm-approval-8e33e947.json)。

**升级前先处理旧审批。** 暂停新审批进入旧部署，完成旧待办并让相关运行离开审批等待状态，再升级所有读写进程。旧版裸文件仍能通过 `get` 和 `complete` 办理独立任务。未保存步骤号的审批无法用于工作流恢复，包括旧 PostgreSQL 审批。升级后如仍有此类等待，保留数据并在原部署核对审批、恢复原运行。不要自行补写步骤号或把独立任务作为工作流回执。见 [T37-06.56](../../docs/progress/evidence/orchestration-approval-binding-483bb000.json)。

```rust
let registry = workflow_registry(activity_executor);
let workflow = WorkflowRuntime::new(definition, registry)?;
let result = workflow.run("order-1", order_input).await?;
```

子流程显式注册到父流程的节点表中。需要恢复关系时注入 `SubflowStore`，记录 parent run、parent node、parent budget version、child run、状态、错误和结果。子流程终态通过 `SubflowCompletionCommand` 幂等写入。

```rust
let registry = workflow_registry_with_subflow(activity_executor, Arc::new(child_workflow));
```

带关系 store 的 registry 使用 `workflow_registry_with_subflow_store`。child run id 是幂等键，取消或失败会留下可审计的关系状态。

等待句柄必须写入外部持久化系统并由业务事件驱动后续恢复。Workflow runtime 提供 `ExternalEventInbox`、`HumanTaskStore`、`CompensationStack`、`CompensationStateStore` 和 `SubflowStore` 注入边界。Memory 与 `parrot-orchestration-durable` File 实现适合测试、嵌入式和单进程故障场景，生产服务应替换为带 CAS/事务的后端。Activity 完成后会按节点配置写入补偿栈，`CompensationRunner` 会记录 `Failed` 或 `ManualIntervention` 状态，WaitEvent 会按 tenant/type/correlation claim 事件，并把 `WaitHandle.key` 固定为 `node_id:event_type:correlation_key`，HumanTask 会检查 tenant、assignee/group 和 version。WaitEvent 在 checkpoint 成功提交后才 ack，checkpoint 失败会 nack，进程崩溃由 claim TTL 恢复。需要同一事务时必须使用 `AtomicDurableStore` 和 outbox effect，不能把普通跨存储组合描述为 exactly-once。Activity 需要幂等键，补偿节点需要显式声明。

```rust
let registry = workflow_registry_with_durable_stores(
    activity_executor,
    Arc::new(timer_store),
    Arc::new(MemoryExternalEventInbox::default()),
    Arc::new(MemoryHumanTaskStore::default()),
    Arc::new(MemoryCompensationStack::default()),
);
```

## 六类节点的持久化约束

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md)。

### Activity

串行化远端心跳时先取得运行锁，再锁住工作行和当前检查点。以数据库保存的任务核对完整上下文、Worker、世代、运行版本、started、未完成状态和原始操作号。复核在线授权及待处理取消，按 revision 更新 Activity，写后检查输入摘要、尝试号和父期限。事务提交前再次验证运行租约及工作租期。Heartbeat 和 Finish 必须仍在旧心跳窗口内，Start 和 Heartbeat 还须处于新窗口内。锁等待超过任一有效期限则回滚。Worker 无权使用本次领取句柄执行 Reconcile。过期回收由存储时钟判断。 〔[T37-06.45](../../docs/progress/evidence/orchestration-worker-heartbeat-1915c44e.json)〕

队列续租及首次写结果重新读取在线授权。在原授权撤销后，旧凭据不能续租或首次写结果，已经提交的同一结果仍允许幂等确认。业务心跳不能替代队列续租。外部写入失联时只允许针对原操作读回可信结果。

本机实现见[心跳与恢复](../../docs/progress/evidence/orchestration-activity-heartbeat-fa681816.json)和[补偿凭据](../../docs/progress/evidence/orchestration-compensation-proof-fa681816.json)。
`ActivityRecord::transition` 以旧 revision 为前置条件。Started 的到期时间取最后心跳加超时与父期限的较小值。
只允许当前有效尝试更新进度，详情上限为 64 KiB、4096 节点和 16 层深度。完成结果先校验值及摘要。
读回时复核作用域、尝试、时间关系、状态和摘要。摘要用于检测不一致，存储访问仍须鉴权。
ExternalWrite 禁止自动重试。只读对账得到结果后，Resolve 还要检查原操作号和持久结果。
配置补偿栈时需匹配完整步骤及补偿项。内存和文件后端支持该证明，旧栈记录仍可弹出但不能证明匹配。
出栈后进程中断、补偿执行与回执提交的持久事务仍需实现。

已验证活动和补偿图节点对中断操作号、
on_commit 和 on_abort 的转发。节点超时或派发后取消时保留原操作号。普通节点仍需主动提供该号。
配置了补偿且绑定了栈的活动缺少业务号时，使用运行号、步骤号和 compensation 后缀作为对账标识。
活动已成功而补偿栈返回错误时，返回 Unknown，禁止将错误包装成可重试的 NodeError::Failed。
见[补偿入栈失败复现](../../docs/progress/evidence/orchestration-workflow-receipts-a1dac8f9-pushfailure.json)。提交后确认失败仍向上返回错误，
须单独恢复确认。此项未验证补偿栈的跨进程原子性，也未覆盖独立 CompensationRunner 的故障接管。 〔[T37-06.23](../../docs/progress/evidence/orchestration-workflow-receipts-a1dac8f9.json)〕

Activity 需要完整生命周期：

```text
Created -> Scheduled -> Started -> Completed
                         |-> RetryScheduled
                         |-> Failed
                         |-> Unknown
                         |-> Cancelled
```

Activity 记录：activity_id、attempt、worker、heartbeat、idempotency_key、input_digest、output_digest 和 side_effect_class。

长 Activity 必须支持 heartbeat：

```text
pub trait ActivityContext {
    fn run_id(&self) -> &str;
    fn activity_id(&self) -> &str;
    fn is_cancelled(&self) -> bool;
    async fn heartbeat(&self, details: OrchestrationValue) -> Result<(), ActivityError>;
    async fn reconcile(&self, operation_id: &str) -> Result<OrchestrationValue, ActivityError>;
}
```

### Timer

Timer 节点只负责声明 Timer。Scheduler 负责 claim、delivery 和 recovery。Timer delivery 必须带 `timer_id`、run version 和 fencing token。重复 delivery 通过 command id 去重。

`TimerNode` 在派发前绑定运行号和节点号组成的 `timer_id`，用于中断与 `DurableError::Unknown`。业务恢复必须使用该键。不可用数据库内部事务号替换，也禁止将该错误交给 `executor_failed` 的重试分支。投递已确认后才能 ack，缺失证据时保留未决状态。 〔[T37-06.44](../../docs/progress/evidence/orchestration-timer-unknown-52194c1b.json)〕

### WaitEvent

文件收件箱的 publish、take、claim、ack 和 nack 共享租户锁。领取先写唯一回执再从
可用队列删除事件。过期恢复先持久化队列再删除旧回执。两份记录同时存在时，活动回执
阻止 take 和重复领取。确认及退回校验完整回执和期限。相同 ID 的待处理事件只能以相同
内容重发。已确认事件用租户和事件号去重。内存后端的记录与实例同寿命。文件后端在
`workflow-consumed` 保存完整事件和完整回执各自的 SHA-256 摘要。确认先落盘，再移除队列和
领取文件。相同确认可重放，已确认后拒绝退回，同号不同内容拒绝入队。旧版本已丢弃的回执无法补录。
历史记录的保留和清理策略仍须单独验收。见[收件箱验收](../../docs/progress/evidence/orchestration-event-consumed-a5e0d874.json)。

已验证[文件领取进程退出后的恢复](../../docs/progress/evidence/orchestration-event-recovery-4acf90c5.json)
和[同进程多应用收件箱隔离](../../docs/progress/evidence/orchestration-event-scope-53db0946.json)。
进程内待确认表只保护当前实例。未绑定检查点的手工领取仍有提交后重投窗口。

#### 绑定文件检查点的 WaitEvent

1. `FileExternalEventInbox::with_checkpoint_binding` 要求与 FileCheckpointStore 共用目录和命名空间。
   WaitEvent 和控制面 Resolve 都使用 claim_for_step，将应用、Runtime、运行、版本、节点、步骤与尝试号
   保存在领取记录中。先核验当前活动步骤。直接调用 claim 和 take 仍走手工协议。
2. 执行器及 ResolutionReceipt 用 input_receipt_id 返回非机密标识。通用 Runtime 在 NodeCompleted
   前记录无正文的 ExternalEventAccepted，包含相同运行、步骤及节点。只有持久检查点内的事件对具有确认效力。
   独立事件流不能证明检查点提交成功。
3. 控制面原样转发底层 CAS 和带令牌的 CAS。写文件时先取运行锁，再取租户收件箱锁。验证原活动步骤、
   领取期限、租户、完整输出和相邻的事件对，拒绝旧领取和重复步骤。以同一检查点替换提交完成记录与输入标识。
   后续写入必须保留含这些标识的历史。当前模式不支持独立截断检查点事件。
4. 重启后首次收件箱操作读取已提交检查点。有效证明优先于到期，自动补写消费记录。
   未提交且已过期才可重新领取。记录损坏、标识存在但步骤或输出不符时拒绝继续，保留现场。
   恢复读取检查点采用原子替换后的文件，不反向获取运行锁。此协议不覆盖异地副本和外部支付服务。
5. [外部工程实测](../../docs/progress/evidence/orchestration-event-checkpoint-9739ac43.json)覆盖节点及 Resolve 提交后退出、付款重投、迟到提交及损坏。
   [中间失败](../../docs/progress/evidence/orchestration-event-checkpoint-9739ac43-failures.json)保留初次编译失败和 250 毫秒测试租期下的检查点冲突。
   复验使用 2 秒测试租期，按实际落盘到期时间等待。

#### PostgreSQL 收件箱

1. orchestration_inbox 按应用、Runtime、租户和事件号唯一。重复提交校验完整事件摘要。
   匹配使用类型与关联键，按入队序号选可锁定的首行，跳过持锁行。并发不承诺严格先入先出。
2. 绑定步骤时先取运行锁，核验旧检查点中的应用、Runtime、流程版本、运行、节点、步骤与尝试号。
   数据库以 clock_timestamp 计算到期时间。新领取替换旧领取号，拒绝旧持有人确认、退回或提交。
3. 检查点保存、版本条件写入和聚合提交共用 consume_inputs。在运行锁内锁定领取行，
   比对旧活动步骤、事件摘要、输入与完成事件、输出、授权租户及数据库时钟，成功后清空正文和领取者。
   检查点和消费标记同一事务提交。聚合提交的事件序号冲突、租约失效或 outbox 写失败使整个事务回滚。
4. 手工领取允许直接确认。步骤领取在检查点提交前拒绝直接确认。提交后同一回执可重复确认，
   不能退回。同一事件再次发布不改变消费状态。已消费行仍保留事件类型、关联键、摘要、领取号和到期时间。
5. [本机 PostgreSQL 17.7](../../docs/progress/evidence/orchestration-postgres-inbox-e21a6c30.json)覆盖实际图、新连接池、竞争领取、
   数据库过期注入、被接管者迟到、错误事件序号回滚和提交后跳过应用确认。
   此次未切断数据库 COMMIT 的网络响应。多副本、跨机切换和外部业务幂等须单验。

外部事件写入持久 inbox：

```text
pub struct ExternalEvent {
    pub event_id: String,
    pub tenant_id: String,
    pub event_type: String,
    pub correlation_key: String,
    pub payload: OrchestrationValue,
    pub occurred_unix_ms: u64,
    pub source: String,
}
```

接收流程：

1. 根据 event_id 去重。
2. 写入 inbox。
3. WaitHandle operation key 固定为 `node_id:event_type:correlation_key`。checkpoint resolve 必须提交完整 key，不能用裸 correlation key 在多个 active wait 之间猜测目标。
4. 根据 tenant、event_type、correlation_key 查询等待中的 run，并通过 `ExternalEventInbox::claim` 原子领取。
5. 为每个匹配 run 创建 `ExternalEventAccepted` command。节点确认完成后 `ack`，失败或取消使用 `nack`，过期 claim 由 recovery worker 重投。
6. 使用 checkpoint CAS 恢复 run。claim、ack、nack 按 tenant、event id 和 claim id 幂等。
7. 无匹配 run 时保留事件直到 retention 到期。

`WaitEventNode` 在 executor 返回前只保留 claim，不确认事件。通用 runtime 成功写入节点状态、事件和 pending/terminal 变化后调用 `NodeExecutor::on_commit`，Workflow adapter 再执行 `ack`。checkpoint 写入失败时调用 `on_abort` 并执行 `nack`。worker 在两步之间崩溃时，Durable inbox 依靠 claim TTL 回收事件，因此不会因为确认窗口丢失输入。

这条顺序提供 at-least-once 输入和幂等恢复语义。`ack` 必须按 `claim_id` 幂等，事件处理必须按 `event_id` 去重。需要 checkpoint 与事件确认真正处于同一数据库事务时，部署必须使用实现 `AtomicDurableStore` 的 Workflow durable adapter，把 checkpoint、事件序列和 acknowledgement effect 放进同一事务，publisher 负责重试 effect。仅组合 `CheckpointStore` 和 `ExternalEventInbox` 不能宣称跨存储 exactly-once。

`NodeExecutor::on_commit` 和 `on_abort` 是通用生命周期钩子，不让 `parrot-orchestration-runtime` 依赖 Workflow、Actor、Provider 或 Scheme。普通节点沿用默认空实现。

### HumanTask

的 `PostgresWorkflowStore` 绑定 application、runtime、tenant、run 四项身份。审批按任务号保存初始输入、节点、流程版本、期限和输出 Schema。执行调用 open_task，恢复调用 read_task，恢复查询不得补建任务。complete_once 接受宿主认证后的操作者与稳定操作号。持有运行事务锁后按数据库时间检查首次提交期限，并核对 ACL、版本和输出。相同操作号、操作者及决策可重读已提交记录，冲突操作或跨任务复用操作号会回滚。直接 create 使用未绑定节点的 Any 描述，禁止用来替代工作流节点准入。 〔[T37-06.31](../../docs/progress/evidence/orchestration-workflow-postgres-9f6c2968.json)〕

记录表与回执表同事务提交。读取核对身份、修订和完整性摘要。丢失审批回执时拒绝再决策，见[故障复现](../../docs/progress/evidence/orchestration-workflow-postgres-9f6c2968-repro.log)。监督器只筛选可产生输出的终态，检查点租约与节点回执都通过才推进。取消、无结果及失败仍需独立终态处理。

```text
pub enum HumanTaskStatus {
    Created,
    Assigned,
    InProgress,
    Approved,
    Rejected,
    Expired,
    Cancelled,
}

pub struct HumanTaskRecord {
    pub task_id: String,
    pub run_id: RunId,
    pub tenant_id: TenantId,
    pub assignee: String,
    pub candidate_groups: Vec<String>,
    pub title: String,
    pub input: OrchestrationValue,
    pub status: HumanTaskStatus,
    pub due_unix_ms: Option<u64>,
    pub version: u64,
}
```

完成任务时校验操作者 ACL、task version、tenant、approval payload Schema 和 idempotency key。审批写操作必须先记录任务事件，再恢复 Workflow。

恢复读取必须在解释状态前校验任务号、租户、运行与原始输入。只有 Approved 和 Rejected
可以带结果，二者都必须有结果且满足节点输出 Schema。其余状态携带结果属于损坏记录。
冲突或损坏返回不可重试错误，禁止向当前运行暴露另一任务的状态或结果。
[读取保护回归](../../docs/progress/evidence/orchestration-human-task-scope-4fa64ba9.json)不覆盖控制面写入链路。

### Subflow

交付 Retry。限制为无环图，总尝试次数含首次为 2 至 64，且不得超过图步数。固定退避小于图总时限，子节点本地最大尝试数为一。首次保留原节点号，其余使用 `{id}::retry::{attempt}`。拒绝已有同名节点、相互冲突的失败边、跳号和多前驱重试目标。 〔[T37-06.37](../../docs/progress/evidence/orchestration-child-retry-2a6cf23c.json)〕

确认失败后在检查点中记录 NodeFailed、NodeRetryScheduled 和原输入，保留时间戳、目标及尝试号。恢复复核前序失败、时间差、次数和输入数量。退避受取消、暂停和运行期限约束。成功后跳过未用尝试，只向普通后继发送一次结果。取消与 Unknown 不触发新尝试。Rust 穷举匹配 TransitionCondition 和 SubflowFailurePolicy 需增加对应分支。

已交付 Fail 和 Route。内嵌子流程通过 run_metered_with_failure 返回失败时的实际使用量。独立子运行从终态回执恢复计量。缺少可信计量时保留预扣。该版本未覆盖 Retry 和 Compensate。 〔[T37-06.36](../../docs/progress/evidence/orchestration-failure-route-8ee338e1.json)〕

1. 先按子运行号读取关系。核对父运行、父节点、子运行和预算版本，已有记录可在目标版本退役后读取。
2. 未命中时解析目标，再调用 `SubflowStore::claim_start`。只有返回创建成功的调用方能启动。
   Memory 使用同一写锁，File 使用按子运行号区分的文件锁。读取未命中本身不授予启动权。
3. 运行时在同一账本锁内按维度预留。显式元数据限定分配量，零表示禁止该项消费。未指定的维度
   临时预留当前全部余额，并行子流程需要显式切分额度。成功后只扣子运行的增量。
4. 成功结果和 `usage` 同写一个关系记录。相同终态重放幂等，冲突命令或预算版本不匹配必须拒绝。
   旧记录缺少用量时保留全额预留。未确认的完成写入、运行中的子流程和丢失结果返回 Unknown。
5. PostgreSQL 受管父流程已支持按成功回执自动唤醒及 InFlight 查询。独立模式在 `1df50e01` 由 [T37-06.32](../../docs/progress/evidence/orchestration-independent-child-1df50e01.json) 验证。子流程终止向上传播由 [T37-06.33](../../docs/progress/evidence/orchestration-child-terminal-e9d07661.json) 验证。向下取消由 [T37-06.34](../../docs/progress/evidence/orchestration-child-cancel-40db5675.json) 覆盖独立子流程和审批等待。混合未知分支见 [T37-06.35](../../docs/progress/evidence/orchestration-mixed-cancel-3472e99e.json)。Timer 和 WaitEvent 取消见 T37-06.43。跨机接管及缺少业务回执时的费用对账仍待完成。

检查全部 active_nodes，要求至少一个受管审批或独立子流程等待，其他分支可处于 Unknown。等待键及操作号必须非空且互不重复。取消不改写 Unknown 的业务结果。仅有未知结果时继续按原操作对账。首次批次和恢复均延迟提交 RunCancelled，保留已保存的首个失败原因。最后一次确认前命令保持 Accepted，存在旧取消事件时不重复发布。

等待态接受取消时，同一事务核对活动步骤、租户、版本、输入和父子关系并逐层取得子运行锁，使用派生命令号和启动摘要写入子命令。运行锁也保护首次检查点。尚未启动的子运行在版本 1 核对摘要，禁止异名或缺少绑定的启动，收到取消后在派发前提交取消终态。只有零步、零资源、没有 NodeStarted 且有取消证明时归还全部预留。旧回执缺失计量时仍保留扣款。

审批撤销通过 RunCancelledTask 保存命令号与操作号，复用工作流记录摘要和不可变回执。已提交的审批结果优先。运行取消与审批决定共用运行锁且不冒用审批人身份。InFlight 操作收到取消后仍可能进入 Unknown。此时父命令保留 Accepted，必须按原操作查询，真实结果由子检查点向上传递。直接遇到未知终态不伪造取消。升级前先部署支持新回执的读取端，命令号前缀 `parrot:subflow-cancel:` 保留给内部派生操作。

监督器按租户、运行、活动节点和操作号发现已写入的终态回执。旧版失败和取消回执的 resumable 为 false，扫描仅对 subflow 兼容这一差异。审批仍须检查可恢复标记。Runtime 识别 Stopped 后再次核对原因和计量，不能通过外部成功输出来覆盖。失败不应用输出、不走普通边，写入 NodeFailed。取消沿用 RunCancelled。并行分支保留未决操作和原始失败，待全部回执确认后提交终态。使用有步数且用量完整的回执结算，缺失计量证据时保留预扣。升级须先更新读取端，Rust 穷举匹配 ResolutionProof 时需要处理 Stopped。

独立模式将 SubflowStart 与父子关系写入同一条受保护记录。启动意图保留父 NodeContext、子图和输入。只有父检查点同一活动节点进入 Waiting 或 Unknown 后才能调度。扫描按父运行号、子运行号排序分页，排除已有回执的记录，由完整部署图筛选候选。子运行继承父级初始状态、元数据、租户、截止时间、追踪和委托权限。监督器从父预算余额派生子运行限额，按目标图限制缩小步数和时长。子运行使用独立租约，恢复前核对启动摘要及有效权限。完成后按已用量减去起点写入回执。子运行成功但父回执缺失时只补写原结果。

RunAdmission.child_reservations 按父步骤保存预留的字节、外部调用、费用和子步骤数。恢复先核对活动上下文限额差值及全部预留之和。带用量的结果校验通过后，按维度归还未使用部分并删除该步骤预留，后续等待节点持有自己的份额。旧检查点没有该字段时按空表处理，缺失证据保留全部扣款。Rust 代码直接构造 RunAdmission 时需要补上该字段。

子流程运行使用独立 child run id，但保存 parent_run_id、parent_node_id、parent_budget_version 和 parent_trace。父流程等待 child completion event，不直接把 child `run()` 当作普通 future。

父流程取消时向 child 发送 cancel command。child 失败时根据 `SubflowFailurePolicy` 选择 fail、retry、compensate 或 route。

### Compensation

Compensate 在子流程确认失败后启动专用栈执行器。自动补偿图移除未接边的映射目标，拒绝把同一补偿目标同时用作普通图节点。Activity 持有同一补偿栈，执行前要求显式租户。默认内存装配使用共享栈和状态存储，PostgreSQL 栈默认提供同库投影。其他实现可通过 with_state_store 注入状态存储。 〔[T37-06.38](../../docs/progress/evidence/orchestration-auto-compensation-f86a45c7.json)〕

首次执行保存 Pending 和原始失败。Stop 在首次失败后停止，Continue 继续处理剩余登记项，ManualIntervention 保存人工处理状态。即使全部退款成功，父流程仍保留子流程失败。补偿错误附加在原始失败之后。未知操作保留在账本，运行层按步骤绑定 compensation-stack 操作号。宿主使用原上下文和策略重新调用 CompensationRunner::run，已经领取的操作只通过 recover_attempt 查证。终态投影和可恢复回执在 PostgreSQL 同一事务写入，监督器重新核对作用域、原始错误和封存账本后提交父流程失败。不得用任意成功输出清除未知状态。

的内存与文件实现使用单条 `CompensationLedger`，首次领取时固定应用、运行时、租户、运行号、流程版本和失败策略。原注册列表转为只读。当前序号等于确认数加一，步骤号为 `{run_id}:compensate:{序号}`。执行前保存领取，确认时比较完整领取和记录中的栈项。只有 Completed 成功，Failed 按策略记录，等待、挂起、取消及 Unknown 不推进序号。收到 Unknown 时保留操作号。重建后仅调用 `recover_attempt` 查询已有步骤，缺回执保留 Unknown。未派发前进程退出也可能缺回执，需人工对账。 〔[T37-06.29](../../docs/progress/evidence/orchestration-compensation-recovery-cb7e2ba8.json)〕

旧数组在首次领取时迁移。旧 Running、Failed 记录缺少账本时拒绝启动，旧 ManualIntervention 保留只读兼容。新格式禁止旧执行器操作和破坏性清栈。迁移前须停止旧消费者并备份数据。独立状态投影可能落后，不能与其他业务库视为同一事务。PostgreSQL 现在用同一运行锁保护补偿账本和状态投影。领取仅允许一个首次派发者，后续调用按原操作查询。状态投影可落后于账本，终态保存需核对确认数、失败列表和策略。实际下游按操作号验证及跨机接管仍开放。

Workflow runtime 维护已完成 Activity 的补偿栈：

```text
pub struct CompensationEntry {
    pub source_activity_id: String,
    pub compensation_node_id: String,
    pub input: OrchestrationValue,
    pub completed_sequence: u64,
}
```

补偿默认逆序执行。每个补偿节点拥有独立 idempotency key。补偿失败进入 `CompensationFailed`，不能覆盖原始失败原因。策略由 WorkflowDefinition 声明：stop、continue、manual intervention。

`WorkflowDefinition::lower` 还负责把 `WorkflowDefinition.compensation` 的
`activity_id -> compensation_node_id` 映射写入源 Activity 的节点配置。映射源必须是
Activity，已存在的 Activity compensation 配置必须与映射一致，否则 lowering 失败。目标
会生成或复用 `COMPENSATION` 节点，避免只生成孤立补偿节点而没有 Activity LIFO entry 的
真实连接。

### Workflow 迁移

部署迁移使用 `register_migration_for(workflow_id, migration)`。工作流标识须与 checkpoint 的
flow_id 对应。源版本和路径内每个目标版本须已部署，逐跳调用目标运行时的 `validate_checkpoint`。
检查输入、状态、活动节点、完成和待执行节点、终态输出。部分 Join 的剩余输入待上游齐备后再合并校验。
旧 `register_migration` 仅保留给没有部署版本且没有具名迁移边的离线转换。

版本与迁移边都采用仅空位可写的注册操作。先在读锁内固定最短路径及迁移实现，再释放锁
运行用户代码。任何一步修改 run id、flow id、检查点版本或 fencing token 都会被拒绝。
见[重复注册与身份篡改回归](../../docs/progress/evidence/orchestration-workflow-migration-19fa7e38.json)。
这些检查覆盖注册表与纯迁移函数。[持久迁移验收](../../docs/progress/evidence/orchestration-workflow-migrate-f685d950.json)
另行覆盖 PostgreSQL 17.7 和两个独立的 TCP 服务进程。

迁移包含 graph version、state schema version、node mapping 和 migration digest。迁移过程：

1. 暂停 run 并获取 lease。
2. 校验源版本和目标版本存在。
3. 执行 state migration。
4. 迁移 pending node id 和 wait handle。
5. 运行目标版本静态校验。
6. 写入 MigrationApplied 事件和新 checkpoint。
7. 失败时保留原 checkpoint，不覆盖源版本。

迁移器必须是幂等的，重复执行同一 migration id 返回已完成结果。

#### 在线迁移协议

1. 调用方等待持久检查点进入 `Paused`。未完成的外部派发必须先进入可对账状态。
   同时保留 workflow id、run id、tenant、migration id、源检查点修订及整个计划。
2. 受信部署通过 `WorkflowCheckpointMigration::artifact_digest` 提供制品 SHA-256，
   通过 `node_mapping` 声明改名，未改名的节点沿用原名。注册表不加载用户上传的代码。
   `migration_plan` 固定显式无环路径、图定义、状态 Schema 版本、迁移制品摘要和节点映射。
   图摘要使用当前 Rust 实现的 serde_json 序列化字节，跨版本恢复应保留原计划并核对部署。
3. `migrate_paused` 在读取业务状态前核对租户。拒绝未暂停、过期修订、伪造计划、
   未部署版本和工作流与图标识不一致。取得强制运行租约后重新读取，检查事件历史前缀、
   源检查点和逐跳目标。转换函数运行在阻塞线程池，必须是纯函数，允许在失败后重算。
4. 禁止变更运行身份、计步、已完成节点、历史事件、租约和修订。按映射核对每个待执行节点
   的输入数量。等待操作保留上下文和权限，未知操作保留原操作号。逐跳执行目标 Schema 校验。
5. 在同一个事务中按检查点修订及事件序号 CAS，补齐历史快照中尚未持久化的事件后缀，
   追加 `MigrationApplied` 并提交新检查点。已存事件和快照有分歧时拒绝写入。
   所用 PostgreSQL 后端在事务末尾检查运行租约，失效时回滚整个事务。
6. 相同请求通过检查点和事件存储双重核对重放回执，不依赖原注册表。同号异参返回冲突。
   `Store(Unknown)` 应以相同请求对账。`Release` 携带成功回执，代表提交成功但释放失败。
   租约有效期间不要开启新的副作用。迁移后保持暂停，接管者重新取得运行租约再恢复执行。

目前调用方先认证操作者，再传入租户和执行者。租期必须覆盖转换和写入，超时由存储拒绝提交。
尚未验证公司身份服务、跨副本迁移，也未将历史事件快照迁到纯游标模型。

## 订单审批和付款回执

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md)。

配置隔离 PostgreSQL 的 `PARROT_ORCHESTRATION_DATABASE_URL`，运行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres wait_cancel:: -- --nocapture`。确认数据库实际连接且 9 项通过。暂停成功事件提交，先用独立连接接受取消，再放行提交。旧检查点不变，发货 Outbox 为空。恢复后只产生一次 RunCancelled。并行支付 Unknown 的用例须先对账，再取得取消终态。 〔[T37-06.43](../../docs/progress/evidence/orchestration-wait-cancel-71e46e8c.json)〕

在已配置隔离 PostgreSQL 的环境中执行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres -- committed_sibling_precedes stalled_first_receipt rejected_first_receipt`。两个子流程各有两步，父流程并发预算设为 2。先让一个计费端挂起或拒绝，恢复后仅余一个未决步骤。补齐最后一份费用后，应为 6 步、2 次外部调用、46 字节、80 微单位。 〔[T37-06.42](../../docs/progress/evidence/orchestration-parallel-settlement-b1e40882.json)〕

配置隔离的 PARROT_ORCHESTRATION_DATABASE_URL 后执行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres workflow::external::signed:: -- --nocapture`。查看 supervisors_query_once_under_lease_and_resume_the_parent，两个监督器只请求一次 Charge。再看 revoke_unsettled_proof_and_reauthorize_only_the_missing_role，结果方代数从 1 经禁用变为 2，重新授权后为 3，已验证费用继续保留。测试的固定私钥仅用于复现，生产端只配置公钥。 〔[T37-06.41](../../docs/progress/evidence/orchestration-signed-receipts-62e97442.json)〕

配置隔离的 PARROT_ORCHESTRATION_DATABASE_URL 后执行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres workflow::external:: -- --nocapture`。检查 either_arrival_order_survives_process_exit 在首份回执后退出，父检查点保持不变。第二份回执到达后恢复，父子合计 3 步、1 次外部调用、23 字节和 40 微单位。competing_bills_cannot_replace_the_first_committed_amount 并发提交 40 和 80，最终只记录胜出金额。 〔[T37-06.40](../../docs/progress/evidence/orchestration-external-settlement-408be8eb.json)〕

执行 `cargo test --locked -p parrot-workflow-runtime --lib failed_child_metering`。父流程预算为 10 步，子流程模拟付款被拒后，第一次提交父结果失败。恢复后得到 caught，父节点、付款和错误处理共 3 步，外部调用 1 次、10 字节、费用 20 微单位。再次读取同一子运行，调用数应保持 1。配置隔离 PostgreSQL 后运行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres workflow::failed_child_metering`，确认新连接读回相同费用。 〔[T37-06.39](../../docs/progress/evidence/orchestration-child-failure-meter-5b625146.json)〕

运行以下命令复现 [T37-06.29](../../docs/progress/evidence/orchestration-compensation-recovery-cb7e2ba8.json) 的补偿场景。文件用例先登记释放库存，再登记退款。子进程写完模拟退款后以 79 退出。接管者只查询退款回执，然后释放库存。重复读取后副作用文件仍只有 refund、release 两行，换租户读取必须失败。

```sh
cargo test --locked -p parrot-workflow-runtime --lib compensation_tests
cargo test --locked -p parrot-orchestration-durable --test compensation_recovery
```

在隔离 PostgreSQL 数据库上运行付款事件测试。先设置连接串，避免无数据库时提前返回。

```sh
: "${PARROT_ORCHESTRATION_DATABASE_URL:?set an isolated PostgreSQL test database}"
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres inbox:: -- --nocapture
```

观察四项结果。WaitEvent 图只消费一次，换连接池后重投仍无法领取。两个竞争者只有一人能领到事件。
提交错误事件序号时，原检查点、事件表和未消费正文均保留。另一个用例强制领取过期并转交，
旧持有人的提交必须被拒绝。参见[验收记录](../../docs/progress/evidence/orchestration-postgres-inbox-e21a6c30.json)。

在仓库根目录运行检查点绑定的付款恢复示例。测试使用临时目录与模拟付款，不需外部数据库。

```sh
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test workflow_commands checkpointed_payment -- --nocapture
```

直接执行和控制面 Resolve 分别在保存付款结果后以 78 退出。父进程等到实际领取期限过去，
重开收件箱并重投。检查没有第二次领取，最终输出为 settled，付款只完成一次。
再观察第三项测试，跨订单提交、替换付款内容、旧持有人迟到时均不能推进检查点。
见[实测日志](../../docs/progress/evidence/orchestration-event-checkpoint-9739ac43.json)。

先运行不接触真实资金的付款故障示例。

```sh
cargo test --locked -p parrot-workflow-runtime --lib payment_ -- --nocapture
```

将最大尝试次数设为 2。模拟付款超时、派发后取消和补偿入栈失败时只允许一次 dispatch，
按原操作号查询 Unknown。检查点写入失败应出现 abort，提交成功应出现 commit。
若确认回执丢失，先检查保存结果，切勿重复发起付款。另一个用例验证补偿对账编号随步骤变化。
参见[测试证据](../../docs/progress/evidence/orchestration-workflow-receipts-a1dac8f9.json)。

### 暂停运行并升级到新版本

使用独立测试库，在环境中设置 `PARROT_ORCHESTRATION_DATABASE_URL`。未设置数据库时测试夹具可以提前返回，
必须先核对连接和库内审计记录。以下用例需要 PostgreSQL，CI 使用版本 17。

```sh
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres migration:: -- --nocapture
```

查看 `crates/parrot-orchestration/parrot-orchestration-durable/tests/postgres/migration.rs`。
先注册 1、2、3 三个部署及两条转换边，执行版本 1 并等待暂停检查点落库。
以 `migration_plan("flow", &[1, 2, 3])` 固定路径。成功时修订只递增一次，恢复版本 3 后得到 `v3`。
断连用例中首个服务提交后退出 72，第二个服务读到原回执，两个迁移器各调用一次。
失败用例覆盖丢失输入、错误 Schema、历史篡改、租约失效、跨租户和竞争写入。

### 通过控制面收件和审批

从仓库根目录运行以下消费工程。

```sh
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test workflow_commands
```

1. 使用 `workflow_registry_with_durable_stores` 组装节点，调用带租户上下文和检查点的工作流入口，记录 `Waiting` 返回的操作键。
2. 绑定相同的文件存储。用不同控制面并发提交版本 0 的批准与拒绝，只有一个调用可以改变任务。核对审批后的任务版本为 1。
3. 重建控制面。用原操作键和错误结果执行 `Resolve` 应失败。换为审批记录中的结果，运行完成。
4. 再让两个订单使用同一个关联键等待。对第一个订单发送 `AcceptExternalEvent`，相同内容允许重发，换载荷或在另一订单消费会失败。
5. 对原订单执行 `Resolve` 后检查终态，第二个订单仍在等待。这个用例覆盖同一台机器上的独立实例。下一节单独验证进程退出。

### 订单已提交但付款回执丢失

从仓库根目录运行外部应用的进程恢复用例。

```sh
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test workflow_restart
```

测试父进程只管理临时目录和退出码。五个子进程分别建立新的 WorkflowRuntime 和文件存储。

| 进程 | 执行 | 验收条件 |
| --- | --- | --- |
| start | 启动订单并等待付款 | 收到 Waiting，磁盘保存对应节点上下文 |
| payment | 从检查点获取等待键和租户，重复投递一次付款 | 领取一张回执，保存原始操作键和完整回执 |
| commit | 按付款事件 ID 作为幂等键恢复，执行发货节点 | 检查点已完成，确认收件箱前故意以 71 退出 |
| recover | 重放同一个付款事件，确认原回执 | 终态与历史事件一致，检查点修订号不增加 |
| recover | 再次重放、重复确认 | 发货节点和流程各只有一条完成事件，收件箱无可领取事件 |

这里的发货节点只回传状态，适合验证编排执行次数。真实物流调用还须向下游传递业务幂等键。
用例中的回执保存在独立文件中，覆盖提交后、回执有效期内的进程退出。断电、回执到期后
重新领取及多机事务需要独立验收。

Workflow 节点只表达流程语义。Activity 的实际工作可以来自内存函数、Actor 或 AgentActivity。

```rust
let child = Arc::new(WorkflowRuntime::new(child_definition, workflow_registry(activity.clone()))?);
let registry = workflow_registry_with_subflow(activity, child);
let workflow = WorkflowRuntime::new(parent_definition, registry)?;
```

需要持久化 parent/child 关系时，创建 `MemorySubflowStore`、`FileSubflowStore` 或公司的 Durable 实现，并使用 `workflow_registry_with_subflow_store`。每个 child run id 只会 admission 一次，完成、失败和取消都会通过 `SubflowCompletionCommand` 更新关系记录。

`TimerNode`、`WaitEventNode` 和 `HumanTaskNode` 返回 `NodeOutcome::Waiting`。生产 registry 可以注入 `ExternalEventInbox`、`HumanTaskStore`、`CompensationStack` 和 `CompensationStateStore`。事件 inbox 按 event id 去重，再按 tenant、event type 和 correlation key 使用 `claim/ack/nack`。WaitEvent 先保留 claim，runtime 成功写入 checkpoint 后才调用 `ack`，checkpoint 失败走 `nack`。File inbox 会保存 claim 文件，worker 崩溃或 claim 过期后重新开放事件，避免普通 `take` 的删除窗口。HumanTask 完成需要 tenant、assignee/group 和 expected version。Activity 成功后把补偿 entry 写入 LIFO 栈，`CompensationRunner` 会将失败原因和 `ManualIntervention` 状态写入 state store，进程重启后可以继续审计和恢复。跨存储 exactly-once 需要支持 `AtomicDurableStore` 的事务 adapter，普通 Memory/File 组合提供的是可恢复的 at-least-once 语义。

```rust
let inbox = Arc::new(MemoryExternalEventInbox::default());
let human_tasks = Arc::new(MemoryHumanTaskStore::default());
let compensation = Arc::new(MemoryCompensationStack::default());
let registry = workflow_registry_with_durable_stores(
    activity.clone(),
    Arc::new(timer_store),
    inbox.clone(),
    human_tasks.clone(),
    compensation,
);
inbox.publish(ExternalEvent {
    event_id: "event-1".into(),
    tenant_id: "tenant-a".into(),
    event_type: "order.paid".into(),
    correlation_key: "order-1".into(),
    payload: OrchestrationValue::text("paid"),
    occurred_unix_ms: 1,
    source: "payments".into(),
}).await?;
```

## 分支、重试及补偿的接入条件

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_GUIDE.md)。

使用 `SubflowFailurePolicy::Compensate { policy: CompensationFailurePolicy::Stop }` 自动补偿，按 Activity 声明补偿映射。通过 `run_with_cancel_and_context` 提供租户，持久化场景让 Activity 和 CompensationRunner 使用同一栈。退款未知时按原上下文、原策略运行对账，只有确认后才能继续。示例及限制见 [T37-06.38](../../docs/progress/evidence/orchestration-auto-compensation-f86a45c7.json)。

通过 `with_subflow_failure_policy` 传入 `SubflowFailurePolicy::Retry { max_attempts: 3, backoff_ms: 250, safety: SubflowRetrySafety::ReadOnly }`。写操作仅在下游提供幂等保证时使用 Idempotent，并传入稳定业务键。子运行从 `parrot.workflow.retry.business_key` 读取业务键，结合租户和业务操作标识去重。运行号随尝试变化，不可作为跨尝试去重键。 〔[T37-06.37](../../docs/progress/evidence/orchestration-child-retry-2a6cf23c.json)〕

子流程默认失败终止。部署前调用 `definition.with_subflow_failure_policy("order", SubflowFailurePolicy::Route { node_id: "recover".into() })?`，目标输入须接受错误 Map。相同配置幂等，冲突目标拒绝。见 [T37-06.36](../../docs/progress/evidence/orchestration-failure-route-8ee338e1.json)。

独立子运行进入 Failed 或 Cancelled 后，继续运行父监督器的 `serve` 或 `recover_page`，从父检查点读取终态。手动 `resolve` 只接受已确认的成功输出。若另有未决操作，父检查点仍可能显示 Waiting 或 Unknown，需按原操作号完成对账。父向子取消见 [T37-06.34](../../docs/progress/evidence/orchestration-child-cancel-40db5675.json)。宿主鉴权后对父存储调用 `submit_control`，传入流程身份、检查点版本、唯一命令号和 Cancel。保持父子监督器运行。重查时重放原始请求和原始版本，Accepted 仅表示已接纳，需等最终回执。子流程已完成时允许返回 Completed。等待态接受已绑定的审批、独立子流程、PostgreSQL Timer 和 WaitEvent，与 Unknown 并存时可先撤销受管等待，再按原操作号对账。命令保持 Accepted 直到剩余结果确认，不能依据取消请求推断付款未发生。见 [T37-06.35](../../docs/progress/evidence/orchestration-mixed-cancel-3472e99e.json)。见 [T37-06.33](../../docs/progress/evidence/orchestration-child-terminal-e9d07661.json)。

独立子流程使用 SubflowNode::with_independent_store。父运行与子运行部署在同一 PostgreSQL 数据库和 application、runtime、tenant 下，分别绑定自己的 run id。使用按运行绑定的审批等存储时，两个 PostgresRunSupervisor 都要调用 for_run。父服务运行 serve，子服务运行 serve_subflows。也可使用 recover_subflow_page 按页调度或 drive_subflow 处理已知关系。子服务部署图必须与持久化的目标版本匹配。等待审批时无需启动第二个子运行。见 [T37-06.32](../../docs/progress/evidence/orchestration-independent-child-1df50e01.json)。
