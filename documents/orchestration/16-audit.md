# 代码一致性审计

本次文档按主仓 `2a107d01` 核对。索引来自 `9809ebe6`，两次提交之间的 crates 与 interop 目录无差异。下表列出容易误用的说法以及本手册实际采用的修正。后附第三方评审保留原来的时间语境，其中已经完成、待补和实验结论均指对应批次。判断今天能否上线还要复跑当前候选。

## 逐项裁定和修订位置

|容易混淆的说法|源码裁定|应用改法|
|---|---|---|
|执行器和上下文都在 Core|上下文与结果在 Core，执行器在 Runtime|按[图执行专题](01-core-runtime.md)拆分导入|
|所有节点已经响应取消|默认带取消的方法直接委托普通执行|远端调用单独处理取消和派发中断|
|任意汇合就是首个成功|两者的容错策略不同|让第一条分支失败再验收|
|Agent 与编排使用相同运行状态|编排另有 Accepted、Waiting 和 Unknown，Agent 有 Created|保存原始枚举，在应用层显式转换|
|定时器到期扫描即完成|领取、推进和确认有各自失败窗口|使用[领取协议](02-durable-recovery.md)，保留原始凭据|
|回执能直接表达所有失败|投递状态只有接纳、完成和未知|错误由调用结果及业务凭据解释|
|流式接口都会逐条返回|Provider 默认 stream 收集向量|逐块接收使用 stream_into|
|只要超时就更换供应商重试|retryable 只认明确未派发|观察过输出后先对账|
|任意多媒体均可双向生成|能力位分别表示各种输入，另有文本输出|逐项校验输入，额外输出按供应商合同处理|
|工作流登记一个活动即可恢复全部等待|定时器、事件、审批和子运行各有存储|逐项注入并执行重开测试|
|首条命中先按优先级排序|声明顺序和最高优先级是不同策略|按[规则专题](06-decision-rules.md)构建双命中样本|
|状态机必须作为决策附属模块|独立组件可以直接运行，桥接另有后端契约|避免要求纯状态机引入决策服务|
|v2 信封把身份放在顶层|身份位于 header，解码还接收期望流程版本|导入 wire 模块而非旧兼容类型|
|载荷摘要可以替代授权|协议源码明确限定为损坏检测|宿主在调用和恢复时重新授权|

## 怎么复查这份记录

运行下面的差异检查。在新的提交上，若出现任何源码差异，用当前工具重新生成库存并复核相关章节的公开成员。对于旧消费端，另外编译其固定锁文件并尝试读取历史样本。源码相同仅支持接口定位的一致性判断，无法说明某个发行包已经发布或某个测试环境已经验收。

```sh
git diff --exit-code 9809ebe6 2a107d01 -- crates interop
npm run build --prefix documents/tools
npm test --prefix documents/tools
```

分级沿用[稳定性指南](09-migration.md)。业务可直接采用有明确兼容边界的门面。图、节点、Provider 和规则定义先固定版本。存储后端、运行时装配和原生桥接留在可替换的模块。迁移兼容层不作为新集成的默认依赖。

## 源码定位与公开成员

按全特性库存列出，成员按名称排序，枚举顺序不代表协议编码。源码行对应 `2a107d01`。表内只列直接公开成员，完整泛型、实现和特性条件以源文件为准。

|定义与位置|字段或枚举分支|固有方法或契约方法|
|---|---|---|
|[`parrot_orchestration_runtime::NodeExecutor`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L243) trait L243|—|`accepted_input`、`bind_schemas`、`child_attempt`、`child_steps`、`confirm_resolution`、`confirm_stop`、`execute`、`execute_with_cancel`、`failed_child_usage`、`input_receipt_id`、`interrupted_operation_id`、`on_abort`、`on_commit`、`recover_attempt`、`reservation`、`resolution_proof`、`usage`|
|[`parrot_orchestration_core::NodeOutcome`](../../crates/parrot-orchestration/parrot-orchestration-core/src/lib.rs#L285) enum L285|`Cancelled`、`Completed`、`Failed`、`Suspended`、`Unknown`、`Waiting`|—|
|[`parrot_orchestration_runtime::RunStatus`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L3640) enum L3640|`Accepted`、`Cancelled`、`Completed`、`Failed`、`Paused`、`Running`、`Unknown`、`Waiting`|—|
|[`parrot_agent_provider_api::ProviderEvent`](../../crates/parrot-agent/parrot-agent-provider-api/src/lib.rs#L245) enum L245|`Completed`、`Delta`、`Usage`|—|
|[`parrot_agent_provider_api::ProviderCapabilities`](../../crates/parrot-agent/parrot-agent-provider-api/src/lib.rs#L177) struct L177|`audio_input`、`file_input`、`image_input`、`streaming`、`structured_output`、`text_input`、`text_output`、`tool_calling`、`video_input`|`supports_parts`|
|[`parrot_orchestration_parrot_adapter::ActorCallMode`](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/lib.rs#L492) enum L492|`Ask`、`Stream`、`Tell`|—|
|[`parrot_orchestration_parrot_adapter::DeliveryReceiptStatus`](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/lib.rs#L375) enum L375|`Accepted`、`Completed`、`Unknown`|—|
|[`parrot_orchestration_fsm_adapter::FsmRequest`](../../crates/parrot-orchestration/parrot-orchestration-fsm-adapter/src/lib.rs#L557) struct L557|`budget`、`deadline_unix_ms`、`definition_version`、`idempotency_key`、`input`、`instance_id`、`machine_id`、`metadata`、`operation`、`span_id`、`tenant_id`、`trace_id`|—|
|[`parrot_orchestration_scheme_api::wire::SchemeWireEnvelope`](../../crates/parrot-orchestration/parrot-orchestration-scheme-api/src/wire.rs#L46) struct L46|`header`、`payload`、`payload_digest`、`protocol_version`|`decode`、`encode`、`new`|

## 原评审裁定与缺陷证据

> 历史评审，结论仅对应各自标注的批次。参见[原始资料](../../docs/PARROT_ORCHESTRATION_THIRD_PARTY_REVIEW.md)。

### 文档目的

本文逐条复核外部评审意见，并将意见分成四类：

- **采纳**：代码或设计确实存在问题，进入修复计划和验收门禁。
- **部分采纳**：问题方向正确，但评审把当前实现、生产蓝图或测试证据混在了一起，需要修正表述。
- **已记录但未落地**：生产加固设计已经写明解决方案，当前代码尚未实现，不能因此标记完成。
- **不采纳**：结论与当前代码不符，或只是没有证据而不是已证实缺陷。

本文不把主观成熟度评分当作验收结果。生产判定只使用可复现的代码证据、测试证据和发布门禁。

### 总体裁定

三方评审的总体方向是正确的。当前代码是可运行的分层原型，已经具备 Core、Inline Runtime、基础 Durable、Actor Adapter、Workflow、Decision、AgentActivity 和 Scheme API 的最小闭环，但还不能称为生产级平台。

评审中最重要的有效结论如下：

1. 生产加固文档中的分布式 CAS、跨进程 fencing、数据库事务 outbox、StreamSink、Schema compatibility 和真实 Scheme HostReference 全链路仍是生产门禁。当前已经有内存/文件后端和 canonical adapter 的可运行实现，但不能把这些局部证据扩展成分布式生产保证。
2. Runtime 的 `state_schema` 校验对象错误。初始输入应只校验 `input_schema`，状态初始化和每次 `StatePatch` 应校验 `state_schema`。
3. 并行节点已经把完成兄弟结果并入等待检查点，并支持多个 active node。仍需要跨进程崩溃恢复和多 worker CAS 证据，才能关闭生产门禁。
4. Runtime 已有 `ExecutionDispatcher` 和 Tokio task admission。Actor profile 的真实 RuntimeRegistry/远端 runtime 解析仍由宿主注入，默认 dispatcher 不会凭 profile 自动创建 Actor。
5. Durable 文件实现已经加入 owner/PID/租约、stale recovery、fsync、namespace、Timer claim/ack/nack、Event cursor、append batch、outbox、fencing API 和 `FileAtomicDurableStore`。文件后端仍明确是单进程/单写者实现，不能替代数据库或公司 Durable Service。当前已新增 VM-neutral `DurableServiceRequest`/`Response`、`DurableServiceClient`、`StoreBackedDurableService` 和独立 TCP consumer fixture，服务协议、重启恢复、CAS/fencing、outbox、idempotency lease 和 timer claim 已有进程证据。[PostgreSQL 单机故障复验](../../docs/progress/evidence/orchestration-postgres-run-fceea788.json)覆盖运行租约接管和晚到写入。[同机双服务进程](../../docs/progress/evidence/orchestration-postgres-service-e0d98471.json)已验证 PostgreSQL 提交后丢回复和只读对账。[同机同步主备提升](../../docs/progress/evidence/orchestration-postgres-promotion-b5b8d874.json)已复验。[原生 PostgreSQL 回执丢失](../../docs/progress/evidence/orchestration-postgres-ack-d2070a50.json)已复验，[两主机共享数据库接管](../../docs/progress/evidence/orchestration-postgres-handoff-fbfe11cc.json)已验证，真实公司 RPC 和网络分区仍开放。
6. AgentActivity 已要求 tenant media policy，控制键包含 run/node/step，预算采用剩余量计算，future drop 会取消子 Agent 并释放 active 标记。Journal runner 已提供可恢复 child-run 协议，`MediaStore::authorize_uri` 已提供 canonical checksum/ACL 接口，真实外部 MediaStore 仍待验证。
7. Decision 已实现声明顺序 `FirstMatch`、谓词节点/深度预算、解释输出、一次求值和策略版本 replay。解释输出的审计事件摘要和敏感输入脱敏仍需应用层接入。
8. Workflow 已有 Activity、Timer、WaitEvent、HumanTask、Subflow、Compensation 的 lowering 和基础节点执行。Memory/File 补偿栈、HumanTask ACL、WaitEvent inbox、`CompensationStateStore` 失败状态和 `SubflowCompletionCommand` 已有实现与定向测试，真实跨进程事务仍是待验证能力。
9. Runtime 和 Agent adapter 已使用 `CancellationHandle::cancelled()` 的原子观察协议。取消与 deadline 同时到达、future drop 和远端取消的故障矩阵仍需补齐。
10. Actor adapter 已将节点 deadline 与 adapter timeout 取最小值，tell delivery 超时返回 `Unknown`，取消会发送协作式 cancel message。新增 `ActorFailureCode`/`classify_actor_error` 和 `DeliveryReceiptProvider` 作为适配器侧结构化分类与 receipt contract，mem/TCP/QUIC/CA 验证的 TCP mTLS receipt fixture 已通过，独立进程 federation、重连、远端取消和崩溃恢复仍需验证。
11. Scheme adapter 已直接使用 `parrot_scheme::Datum`、canonical `Context`、CapabilityRegistry、HostReference、SharedTemplate 和 resident runtime。JSON 仅保留 FSM/显式交换 projection。HostReference/PendingToken/云端 SchemeActor 的完整双向链路仍需端到端证据。
12. 现有定向测试覆盖成功路径、并行等待、取消、压力和 Scheme consumer。崩溃恢复、stale claim 的真实进程矩阵、Thread mailbox backpressure、Journal child-run 恢复、跨平台和长稳仍需要对抗性测试。

当前结论是：**定向测试通过，生产交付阻塞项仍然开放**。没有成功证据的能力继续标记为“已实现待验证”，不会因为本轮定向测试通过而改为“生产完成”。

### 本轮复核后的状态更新

本轮已经直接修复并验证以下评审意见：

1. Runtime 增加 `ExecutionDispatcher`，`ExecutionProfile` 不再是无效字段。默认 dispatcher 对 Tokio task 和 Actor profile 做 admission，宿主可注入共享或 dedicated runtime 解析器。
2. Durable 增加 Timer claim/ack/nack、stale idempotency claim recovery、文件 fsync、namespace 构造器、EventCursor 分页、append batch、OutboxStore 和 Lease fencing token。
3. Decision 的 FirstMatch 现在按声明顺序短路，谓词有节点和深度预算，节点执行器可输出解释，DecisionRecord 支持策略版本严格 replay。
4. Workflow 增加资源 lowering，Subflow 继承父级上下文、deadline、取消和预算。
5. 新增 `parrot-orchestration-scheme-adapter`，直接复用 `interop/scheme` 的 canonical Context/Datum/CapabilityRegistry/HostReference/PendingToken/SharedTemplate/SchemeActor，外部 fixture 已切换为共享 host consumer 测试。
6. Runtime 已补齐公共 control-plane/worker contract。`MemoryControlPlane` 执行 command ledger、幂等 admission、checkpoint inspection 和取消，`MemoryWorkerQueue` 执行 fencing、ack/nack 和 stale worker 拒绝。Scheme adapter 已补齐 `ResidentSchemeNode` 和 `PendingToken` completion helper，不再只是类型链接。

这些修复只关闭了对应的代码缺口，不能替代分布式 Durable、真实网络、FSM、跨平台、故障注入、长稳和 workspace 级证据。剩余意见继续按原章节保持开放。

### 评审意见逐条裁定

### 成熟度评分和阶段判断

外部评审给出的 Core 6.5、Runtime 5.0、Durable 4.0 等数字可以作为评审者的相对印象，不能作为本项目的正式质量指标。数字没有公开权重、样本、性能基线和故障注入结果，因此不直接采纳。

“当前是原型骨架，低于生产标准”的判断采纳。原因是代码中存在已确认的状态校验、恢复、资源隔离和应用语义缺口，且生产加固文档明确把这些内容放在后续阶段。

### 基线文档和代码漂移

| 评审意见 | 裁定 | 证据和采纳方式 |
|---|---|---|
| Core 零 Actor、Provider、MCP、Scheme VM 依赖 | 已实现 | `parrot-orchestration-core` 当前依赖边界符合设计，保持为硬门禁。 |
| `DurableRuntime` 对检查点使用 CAS | 已修复，分布式证据待验证 | `persist_checkpoint` 使用 expected checkpoint revision 和 `compare_and_set_fenced`。`RunContextOverrides.fencing_token` 可由 worker 注入，Memory/File store 都拒绝版本冲突和过期 fencing token。真实跨进程 worker 接管仍待验证。 |
| Durable 数据没有 `application/runtime/tenant/run` 命名空间 | 已修复，后端接入待验证 | `DurableNamespace` 提供稳定复合 key，FileCheckpoint/Event/Idempotency/Lease/Outbox/Timer store 提供 `new_scoped`。PostgreSQL 复合主键和固定 run 的 timer 隔离已实测，见 `orchestration-postgres-live-db6b657e`。公司 RPC 待验。 |
| 恢复没有校验 flow id 和 flow version | 已修复 | `InlineRuntime::run_internal` 在恢复 admission 处强制比较 checkpoint 与当前 flow 的 id/version，并有 `CheckpointFlowMismatch` 测试路径。 |
| 并行 Join 输出顺序按完成顺序变化 | 不采纳原始结论，采纳相关恢复缺口 | 当前 `join_all` 返回顺序与 jobs 顺序一致，`combine_terminal` 还按节点 id 排序，因此最终聚合输出已有稳定排序。真正的问题是某个并行结果在 `Waiting`、`Unknown` 或失败分支之前尚未处理时，检查点只保存当前 active node，可能丢失已完成兄弟节点。 |
| `ExecutionProfile` 和 Runtime Profile 只是死字段 | 已部分修复 | `ExecutionDispatcher` 已接入 `Inline`、带 pool admission 的 `TokioTask`、以及带 runtime id admission 的 Actor profiles。默认调度器仅检查 Actor ID 非空。[T37-09.79](../../docs/progress/evidence/orchestration-scheme-managed-2b6d1ef8.json) 的宿主可用 ActorRuntimeRegistry 绑定本机实例，普通执行器仍由宿主负责核验。 |
| Decision 输出没有输入摘要、解释和策略版本 | 已修复，审计摘要待验证 | `FirstMatch`、谓词预算、`DecisionExplanation`、policy version replay 和可选 explanation output 已有实现和测试。输入摘要脱敏、事件落库和 explanation digest 仍需由应用事件 sink 接入。 |
| Workflow 五个领域字段完全未读取 | 已部分修复 | `WorkflowDefinition::lower` 将 Activity、Timer、WaitEvent、HumanTask、Subflow、Compensation 生成节点配置，WorkflowRuntime 使用 lowering 后的 flow。补偿栈和外部等待 store 仍是待验证能力。 |
| AgentActivity 支持可恢复 Agent 且不绕过 allowlist | 已部分修复 | URI 必须通过 tenant media policy，控制键含 run/node/step，剩余预算单调递减，future drop 会取消 child Agent。Journal-specific durable child-run API、checksum/size ACL 和跨恢复验证仍未完成。 |
| Scheme 可以动态创建 Flow、注册节点和绑定 Actor | 不采纳为当前实现结论，采纳为文档漂移 | 当前 `InlineSchemeHost` 绑定一个已构造的 `InlineRuntime`，支持运行、观察、取消和 Rust Procedure 注册，但没有完整的 Scheme Flow builder、Actor binding 或外部节点注册协议。架构文档必须把这些能力标为目标，而不是当前已交付能力。 |
| 教程和指南示例可直接编译 | 部分采纳 | Rust integration fixture 和主要 crate examples 已纳入定向门禁，CI 直接运行 Scheme consumer。完整文档编译、所有教程片段和跨平台示例仍需单独门禁。 |

### P0/P1 缺陷复核

关于缺少业务事件的意见在 PostgreSQL 路径分项采纳。测试已覆盖真实审批竞争、补偿恢复、租约接管和定时器投递。订阅在未确认时按原事件号重投，业务处理仍需幂等。内存 EventBus 的通知不能替代持久确认。其他后端及生产跨主机验证继续开放。 〔[T37-05.53](../../docs/progress/evidence/orchestration-lifecycle-feed-c4eca9f8.json)〕

已在回环服务验证订阅权限与持久确认。主动伪造另一租户、跳号、夹带正文及错配确认均触发 Unknown。测试覆盖进程重启和本机两个连接池，尚未证明公司网关身份与租户绑定、真实撤权或数据库分区期间的接管。 〔[T37-05.62](../../docs/progress/evidence/orchestration-subscription-rpc-46b87a26.json)〕

复核暴露出目录作用域与运行键混淆，曾导致外部 Scheme 8 项失败。现保留目录中内部恢复流的原始读写语义，拒绝通过绑定运行的订阅接口读取其他键。文件记录采用精确浮点往返并校验版本。外部 Scheme 43 项已恢复通过。跨主机授权和企业传输另验。 〔[T37-05.61](../../docs/progress/evidence/orchestration-shared-feed-a5e4d159.json)〕

已在已完成运行覆盖订阅日志保留、过期快照和逐条补读。快照是监控摘要，无法替代每笔扣费或补偿的回执。外部对象写入后回读失败不会删除线上记录。跨机消费及对象服务容灾仍需独立证据。 〔[T37-05.54](../../docs/progress/evidence/orchestration-feed-archive-d960de71.json)〕

首次[地址切换测试](../../docs/progress/evidence/orchestration-retention-migration-cbe17a7e-initial.log)发现旧目录保留有效副本时，旧客户端仍可读取。修复后同时检查数据库中的逻辑存储名，覆盖事件、检查点及 Outbox。旧客户端使用已撤销存储名时拒绝读取。旧版本二进制不会进行新检查，部署仍须先排空旧进程。 〔[T37-05.52](../../docs/progress/evidence/orchestration-retention-migration-cbe17a7e.json)〕

检查点及已确认事务消息的保留和回填已在 PostgreSQL 单机复验。覆盖重复确认、同键不同正文、回读失败、损坏、旧游标、并发归档、审批阻断和子运行结算。独立入队和缺少来源的历史消息不会被推断归属。生产对象锁、跨主机存储容灾和旧程序回退仍待验收。 〔[T37-05.51](../../docs/progress/evidence/orchestration-payload-retention-1d324ce2.json)〕

[原始失败](../../docs/progress/evidence/orchestration-subflow-window-9d6bb584-initial.log)显示严格部署拒绝没有操作号的定时器，子流程扫描遗漏数据库取消凭据。两项均已修复。父子任一历史损坏都会阻止回执结算。 〔[T37-05.50](../../docs/progress/evidence/orchestration-subflow-window-9d6bb584.json)〕

历史过长导致恢复重复加载的问题已在 PostgreSQL 监督器接管路径提供按页方案。首次[进程退出测试](../../docs/progress/evidence/orchestration-recovery-window-3992d017-crash-initial.log)返回 Unknown，原因是复核时完整历史与精简证据直接比较。现在复核会重新分页验证摘要、长度、版本和相同证据。旧正文篡改、缺页和截断拒绝恢复。尚未测量生产内存峰值。 〔[T37-05.49](../../docs/progress/evidence/orchestration-recovery-window-3992d017.json)〕

对保留策略只声明字段的意见部分关闭。已验证单机 PostgreSQL 事件正文外移、跨段分页、租户策略冲突、未决审批保护、损坏拒绝和重试。文件后端通过仅创建和校验拒绝覆盖，宿主管理员仍可删改文件。正文清理与回填见 T37-05.51。生产对象锁、异地恢复及旧程序回退未验证。 〔[T37-05.48](../../docs/progress/evidence/orchestration-event-retention-8331ce0f.json)〕

原来仅靠 InFlight 无法区分已派发节点与等待许可的节点。生产本地派发现在分别保存领取和结果证据。新增重试退出测试[复现重复退款](../../docs/progress/evidence/orchestration-node-queue-dd95d04c-meter.log)，总费用应为 6，错误恢复为 3。结算标记与同批重试检查点一起保存，五轮专项复验通过。跨主机业务副作用仍依赖下游回执。 〔[T37-05.47](../../docs/progress/evidence/orchestration-node-queue-dd95d04c.json)〕

启动前的恢复缺口已在 PostgreSQL 生产适配器补齐。测试覆盖重启、跨租户顺序、额度竞争、撤权、损坏记录隔离、取消和超时。已领取但未提交首个检查点时仍由启动票据负责，首次提交以后由运行检查点负责。节点级排队和跨主机分区保留独立验收。 〔[T37-05.46](../../docs/progress/evidence/orchestration-start-queue-f53b1886.json)〕

在[原反例](../../docs/progress/evidence/orchestration-class-quota-a1cbfadf-regression.log)中，两个独立控制器各授予同一类别的最后一个单位，第二个运行错误完成。现已把类别预留和有效租约绑定。整图预留可能使分阶段流程的并发低于节点实时调度。分布式排队、故障分区和跨主机恢复仍需验收。 〔[T37-05.45](../../docs/progress/evidence/orchestration-class-quota-a1cbfadf.json)〕

采纳终态写入失败后仍需核实结果与用量的意见。已复现父运行找不到已完成 Journal、拒绝错误输出时提前修改子记录、允许调高 Journal 预算三项问题。修复后在恢复前核对作用域、请求摘要、输出和预算。单机 PostgreSQL 进程退出测试核对了一次业务写入。跨主机的父流程、真实模型扣费与取消冲突仍开放。 〔[T37-08.24](../../docs/progress/evidence/orchestration-agent-receipt-07950da7.json)〕

已复现[停领后仍付款和租约未释放](../../docs/progress/evidence/orchestration-worker-shutdown-098ec504-shutdownBefore.log)，另一个[中间回归](../../docs/progress/evidence/orchestration-worker-shutdown-098ec504-duplicate.log)显示领取事务等待期间同一任务退回两次。修复后受管领取事务在停机时回滚，已开工的写任务保留业务回执或原号 Unknown。单机数据库九项各五轮通过。暂无生产多机及远端账务证据。 〔[T37-05.57](../../docs/progress/evidence/orchestration-worker-shutdown-098ec504.json)〕

普通节点原来依赖两份回执主动写入本地库，缺一份时监督器没有主动查账入口。新增租户托管签名与只读查询，覆盖竞争接管、进程退出、超时、撤权、丢租和错单拒绝。未接入企业服务时不能推断真实扣款已经成功。 〔[T37-05.58](../../docs/progress/evidence/orchestration-receipt-pull-70692079.json)〕

故障注入已证明，验签与持久提交之间的延迟可使已过期回执错误推进到 Completed。检查点写入现在复核有效期，托管模式还复核当前修订的双签。独立进程撤权和续签恢复已通过。时间判定点为数据库事务的最后一条校验语句，未承诺提交响应到达时仍处于签名窗口内。 〔[T37-05.56](../../docs/progress/evidence/orchestration-receipt-authority-e222c77c.json)〕

普通操作已能在业务写入但本地派发结果丢失时，核对业务和计费两方的独立签名。测试拒绝跨租户、错尝试、角色混用、交易冲突、金额越界、篡改及替换公钥。覆盖同机进程退出与竞争接管。公司级退款系统、线上密钥生命周期和跨机事务仍缺生产证据。 〔[T37-05.55](../../docs/progress/evidence/orchestration-operation-receipts-943c330f.json)〕

已复现普通节点没有子步骤却被按子流程校验，合法的零步用量回执遭拒。修复后成功、失败和取消都能按原操作预留结算。旧记录、超额、跨步骤错配和过期检查点已有定向验证。真实企业回执的可信性仍由宿主证明。 〔[T37-03.51](../../docs/progress/evidence/orchestration-operation-usage-81649581.json)〕

已复现并修复第二个并行节点未获回执时误报首节点与运行级占位号。错误指向已核验的原操作。此项只证明定位正确与不重复执行。外部交易结果仍须独立查证。 〔[T37-03.50](../../docs/progress/evidence/orchestration-runtime-missing-receipt-07c8e3f9.json)〕

验证跨 Runtime 和租户的进程内共享限额，队列超限时不发生部分派发。任务丢弃、过期、取消和配置变更均有回归用例。数据库专项验证生产并行图必须使用控制器。跨主机类别隔离与远端副作用仍需独立验收。 〔[T37-03.49](../../docs/progress/evidence/orchestration-concurrency-3a218824.json)〕

在[修复前的四项失败](../../docs/progress/evidence/orchestration-wave-admission-5ab3ce75-preflight.log)中，只剩两次额度时三个分支已派发两个。另有自动分配的子运行占用后续分支最低字节额度。修复后验证整批拒绝、单次报价、同一修订的有效预留、失败重放及循环和汇合状态保存。 〔[T37-03.48](../../docs/progress/evidence/orchestration-wave-admission-5ab3ce75.json)〕

发现[两项派发中断失败](../../docs/progress/evidence/orchestration-failure-policy-b59ba040-flush.log)。资源刷新重建 RunAdmission 时丢失了 joins 和 loops，导致中断后拒绝恢复。补齐字段保留并覆盖显式失败策略、并行失败与对账、预算保留和已确认失败终态。单机中断测试不覆盖多主机接管。 〔[T37-03.47](../../docs/progress/evidence/orchestration-failure-policy-b59ba040.json)〕

修复[入选输入摘要被改写后仍可恢复](../../docs/progress/evidence/orchestration-join-policy-0105065d-forged.log)和[条件分支全部跳过时误判票数不足](../../docs/progress/evidence/orchestration-join-policy-0105065d-scheme-before.log)。Rust 与真实 VM 各连续五轮通过。按批次固定入选值，未决分支保持原操作号继续对账。跨主机副作用和生产账单尚未验证。 〔[T37-03.46](../../docs/progress/evidence/orchestration-join-policy-0105065d.json)〕

闭环缺少局部预算的问题已有静态及运行时防护。[初次反例](../../docs/progress/evidence/orchestration-loop-policy-2856356f-boundary.log)证实仅核对步骤号存在会允许等待节点冒用起点的步骤号。恢复现按节点核对最近一次调度。五轮 Runtime 和 Scheme VM 已通过。旧数据迁移及多主机切换仍需独立验收。 〔[T37-03.45](../../docs/progress/evidence/orchestration-loop-policy-2856356f.json)〕

初版[日期测试](../../docs/progress/evidence/orchestration-decision-expressions-5e47d675-window-expectation.log)错误地要求非法输入访问整个窗口，已按实际短路分别断言两步与四步预算。[扩大浮点测试](../../docs/progress/evidence/orchestration-decision-expressions-5e47d675-roundtrip.log)发现 5.757930830206806e-61 读回后发生变化。Decision Core 已显式启用精确往返解析，4096 个生成样本及固定策略摘要通过。 〔[T37-10.49](../../docs/progress/evidence/orchestration-decision-expressions-5e47d675.json)〕

规则索引与发布前样例已在真实 Decision 节点和 Scheme 订单 Schema 下验证。八个线程竞争同一版本仅有一个成功。覆盖七种策略、缺失值和预算边界。其他谓词、企业签名服务和跨主机切换仍需补齐。 〔[T37-10.48](../../docs/progress/evidence/orchestration-decision-compiled-b7fc0e96.json)〕

跨主机证据覆盖 PostgreSQL 共享决策缓存与事实缓存的已提交状态。四轮测试分别交换客户端角色，始终由 macOS 主库向 Linux 备库复制。事实源采用计数替身。生产身份轮换、企业服务、自动隔离和选主、反向切换及长稳仍待验。 〔[T37-10.62](../../docs/progress/evidence/orchestration-decision-cache-handoff-0f696873.json)〕

复现普通网关把 Unknown 和缺失结果写入缓存、接受无效来源或数值、内存和文件可读未来记录，以及 MCP 恢复连接后仍命中旧 Unknown 等问题。新测试还覆盖两个请求交错完成时保留首个有效结果，以及外部缓存返回旧数据时的命中统计。持久操作仍按日志对账。 〔[T37-10.61](../../docs/progress/evidence/orchestration-decision-fact-cache-935a8014.json)〕

旧版进连接池和回填时可超出请求期限，缓存等锁后仍可交付过期命中或派发一次外部请求。四项问题已在隔离 PostgreSQL 库复现。修复后还验证了更短的会话超时、调用方剩余预算和供应商超时。进程内提供方用于统计调用，真实企业服务仍须独立验收。 〔[T37-10.60](../../docs/progress/evidence/orchestration-decision-fact-deadline-5948f48c.json)〕

已证实连接默认 `REPEATABLE READ` 时，等锁前建立的快照可能让已撤权的读者继续读取缓存。保留了修复前的失败日志。现在事务显式选择 `READ COMMITTED`，在拿到锁后的独立语句重新读取授权。单机 PostgreSQL 专项每轮 13 项，连续五轮通过。生产权限服务撤销、主备切换和真实外部事实仍需验收。 〔[T37-10.52](../../docs/progress/evidence/orchestration-decision-shared-cache-23a76084.json)〕

范围与集合等索引的结果、解释和预算已与遍历对照。数据库准入可原子保存策略选择、输入及不可变事实快照。仅选版入口不能恢复已绑定事实的运行。并发回滚和独立进程恢复已通过，生产数据库分区、缓存撤权与外部事实权限仍开放。 〔[T37-10.51](../../docs/progress/evidence/orchestration-decision-index-facts-2b252ba0.json)〕

持久选版已接入 PostgreSQL。两个发布者竞争同一修订时只有一个提交，12 个并发准入者得到同一条运行选择。真实数据库与独立进程已验证，公钥来自测试配置。 〔[T37-10.50](../../docs/progress/evidence/orchestration-decision-deploy-2ba6c8db.json)〕

检查点重复存储问题在 PostgreSQL 生产模式得到部分解决。控制命令和 Worker 可只读元数据。归档和分页已验证。首次测试发现 JSONB 数字规范化导致正常历史被误判为 Conflict，统一零值编码并启用精确解析后通过。运行时全历史内存、跨机与外部存储证据仍有缺口。 〔[T37-05.44](../../docs/progress/evidence/orchestration-postgres-history-949792aa.json)〕

生产配置及并发额度已通过真实 PostgreSQL 的连接池竞争、撤权、暂停接管和进程退出验证。[初版两项死锁](../../docs/progress/evidence/orchestration-production-quota-dec5e9aa-postgres-before.log)发生在迁移持有租约表锁后申请收件箱表锁，业务事务按相反次序取锁。[独立复现](../../docs/progress/evidence/orchestration-production-quota-dec5e9aa-blocked.log)证实重复执行 ADD COLUMN IF NOT EXISTS 仍阻塞已有写事务。升级操作现置于收件箱建表之后，先查系统目录再决定是否需要 DDL。独立旧表升级、重复迁移和业务写锁共存均通过。跨机多副本仍需独立验收。 〔[T37-05.43](../../docs/progress/evidence/orchestration-production-quota-dec5e9aa.json)〕

复核发现整批写入的第二个操作缺少操作号时，第一个节点已经写入。[原始失败](../../docs/progress/evidence/orchestration-deployment-0df87959-repro.log)记录一次调用。修复后，缺失或重复操作号均在派发前拒绝，检查调用数与调度事件。双连接池验收还验证旧式注册表及替换实现均不能消费暂停命令，原部署随后可恢复。该证据不覆盖旧二进制读取新快照、跨主机切换和真实写入方去重。 〔[T37-03.44](../../docs/progress/evidence/orchestration-deployment-0df87959.json)〕

[修复前的三个失败](../../docs/progress/evidence/orchestration-predicate-truth-a0656312-repro.log)表明缺少 risk 时取反可误放行，且超过 2 的 53 次方后整数排序与 JSON 上限检查可误判。三值短路、数值双向比较、旧缓存隔离和回放差异均已加入回归。仍需验证完整表达式矩阵、版本升级及跨副本缓存一致性。 〔[T37-10.47](../../docs/progress/evidence/orchestration-predicate-truth-a0656312.json)〕

将并发完成、就绪调度和汇合输入分别断言。额外覆盖实际未选中的高优先级边、等待后恢复、错误优先级、来源缺失及数量不符。DAG 的显式汇合见 T37-03.46。 〔[T37-03.43](../../docs/progress/evidence/orchestration-edge-priority-6c018f51.json)〕

复现撤权后旧 Worker 仍可续租和首次提交结果，以及等待数据库锁时用新心跳期限掩盖旧期限过期。修复后重新验证授权，迟到写入回滚，已确认结果仍可幂等确认。见[撤权失败记录](../../docs/progress/evidence/orchestration-worker-heartbeat-1915c44e-repro.log)及[心跳过期失败记录](../../docs/progress/evidence/orchestration-worker-heartbeat-1915c44e-late-before.log)。 〔[T37-06.45](../../docs/progress/evidence/orchestration-worker-heartbeat-1915c44e.json)〕

[修复前](../../docs/progress/evidence/orchestration-timer-unknown-52194c1b-initial.log)定时器已写入，确认丢失后仍调用三次调度，最终报告冲突。现在按原定时器编号保留 Unknown。此处使用故障注入存储，实际数据库提交阶段断网仍需独立证明。 〔[T37-06.44](../../docs/progress/evidence/orchestration-timer-unknown-52194c1b.json)〕

计时器、收件箱和混合等待原先会[拒绝取消](../../docs/progress/evidence/orchestration-wait-cancel-71e46e8c-cancel-initial.log)。修复后首次[并发回归](../../docs/progress/evidence/orchestration-wait-cancel-71e46e8c-postgres-initial.log)发生数据库死锁和 Worker 失租。[持锁专项](../../docs/progress/evidence/orchestration-wait-cancel-71e46e8c-migration-initial.log)确认已安装的重复迁移仍阻塞业务写入。改为先查目录，未更改租期。完整数据库连续五轮通过。 〔[T37-06.43](../../docs/progress/evidence/orchestration-wait-cancel-71e46e8c.json)〕

新增复现表明单个服务超时会阻塞同运行已确认的其他回执。两个活动步骤测试覆盖本地回执优先、首个查账挂起以及首个服务拒绝。通过资源占用断言验证只读请求并发和结束后释放，最终两步各结算一次。 〔[T37-06.42](../../docs/progress/evidence/orchestration-parallel-settlement-b1e40882.json)〕

已测试拒绝未签名、角色混用、改写费用、错步骤、错密钥、过期和超长有效期。查账期间轮换密钥后旧回复被拒绝。两个监督器并发时只读取一次缺失的费用并恢复一次。使用本机 PostgreSQL、测试密钥和只读服务替身，真实企业服务及双机仍需验收。 〔[T37-06.41](../../docs/progress/evidence/orchestration-signed-receipts-62e97442.json)〕

验证真实 PostgreSQL 两连接池在不同金额竞争时仅接受一个金额。第一份回执提交后进程退出，再打开原记录可依据第二份回执完成。成功、失败和取消均按实际费用结算。计量来自测试宿主，生产端账单真实性仍需证明。 〔[T37-06.40](../../docs/progress/evidence/orchestration-external-settlement-408be8eb.json)〕

子流程失败计量原来只在内存中传递，恢复时只结算成功回执。故障注入确认这会耗尽错误处理节点的步数。现在验证父检查点失败后恢复与相同子运行重放只执行一次，数据库重连拒绝变更用量和错误父预算版本。 〔[T37-06.39](../../docs/progress/evidence/orchestration-child-failure-meter-5b625146.json)〕

复查发现两个可复现的派发错误。嵌套在 Data 中的媒体被转换为文本，网关也允许 `parrot.tenant_id` 与绑定租户冲突。`d9faa3f7` 在发起 HTTP 前拒绝两种请求，保留修复前失败日志。容器检查和线上的字节一致性只有本机证据，真实多媒体模型、认证和计费仍需独立验收。 〔[T37-08.28](../../docs/progress/evidence/orchestration-native-media-d9faa3f7.json)〕

模型失联后保留期缺少执行入口的问题已在 `984dbbb4` 补充。单机测试验证归档故障不丢在线数据、接管或同一读者重读时跳过旧快照、恢复后拒绝旧读者。归档替身无法证明生产存储具备加密、容灾和对象锁能力。 〔[T37-08.27](../../docs/progress/evidence/orchestration-provider-archive-984dbbb4.json)〕

默认内存会话仍只缓存上一帧。显式持久流已有同机进程退出、真实 Actor、TCP 丢确认、并发准入、撤权和损坏帧验证。只确认已持久化输出的接管能力。未对接支持上游生成续传的服务，不能推断真实账单或多机网络分区已验收。 〔[T37-08.26](../../docs/progress/evidence/orchestration-provider-stream-c7aa3d23.json)〕

Actor 路径已验证流式首块、背压、身份核对、取消和丢失回执补读。服务端测试提供方的聚合调用会直接失败，避免用整包伪造增量结果。外部真实模型断线、生产授权与跨副本账单仍待验证。 〔[T37-08.25](../../docs/progress/evidence/orchestration-actor-provider-a1ec5517.json)〕

普通网关保持兼容。新增协议用真实回环 HTTP 阻塞终态，直到消费者收到首块。12 种异常均未泄露成功终态，备用供应商调用为零。接收端丢弃只能证明本地断开，无法证明远端停止计费。 〔[T37-08.23](../../docs/progress/evidence/orchestration-gateway-stream-bb194b1c.json)〕

采用真实 VM 执行 Scheme 建图和启动，测试节点由 Rust 提供。另以文件和 PostgreSQL 实测 Workflow 收件。验证事件判断仅取当前步骤的已接纳记录，正常完成与等待恢复采用同一分支逻辑。独立部署、跨主机权限与完整应用链路仍待验收。 〔[T37-03.42](../../docs/progress/evidence/orchestration-branch-conditions-489a28d0.json)〕

自动补偿避免了映射目标作为图入口运行。测试确认正常业务零退款，失败后逆序执行，未知退款仅派发一次，宿主按原操作对账后监督器恢复父流程。原始错误保留。独立企业服务的实际退款次数仍需验证。 〔[T37-06.38](../../docs/progress/evidence/orchestration-auto-compensation-f86a45c7.json)〕

确认失败后使用新的尝试运行号，保留旧记录。支付结果未知时仍只有一次调用，等待期间取消不生成子运行。租约过期后从原计划时间接管，避免重复等待。调用方声明的业务幂等性需要下游实际兑现。 〔[T37-06.37](../../docs/progress/evidence/orchestration-child-retry-2a6cf23c.json)〕

执行器派发后返回 NodeFailed 计一步。接管用例确认处理节点只执行一次，失败源保留真实失败事件。 〔[T37-06.36](../../docs/progress/evidence/orchestration-failure-route-8ee338e1.json)〕

修复了混合审批和未知支付时的命令冲突，以及支付尚未对账时提前发布 RunCancelled 的问题。模拟支付仅执行一次，完成对账后保留付款事实，运行最终取消。 〔[T37-06.35](../../docs/progress/evidence/orchestration-mixed-cancel-3472e99e.json)〕

已解决同机 PostgreSQL 独立子运行和审批等待的主动取消。父命令接纳后需等待已确认回执，原操作已派发时继续对账。模拟支付仅调用一次。混合未知分支、外部真实账单与跨机故障仍需验收。 〔[T37-06.34](../../docs/progress/evidence/orchestration-child-cancel-40db5675.json)〕

修复独立子运行已经失败或取消而父运行无人唤醒的问题。[修复前记录](../../docs/progress/evidence/orchestration-child-terminal-e9d07661-reproduction.log)显示两类回执都没有被恢复扫描发现。修复后拒绝伪造成功结果，兼容旧可恢复标记并保留同批支付的未知状态。该版本的向下取消缺口由后续小步处理。 〔[T37-06.33](../../docs/progress/evidence/orchestration-child-terminal-e9d07661.json)〕

发现并修复[恢复前计量错误](../../docs/progress/evidence/orchestration-independent-child-1df50e01-repro.log)。旧版只在子运行直接返回时归还预留，异步回执恢复后错误保留全额。现按活动步骤记录四维预留，超额拒绝、旧记录保守保留，正常重放只结算一次。独立调度验收包含并发 Worker、拒绝伪造回执、常驻发现和跨连接恢复。 〔[T37-06.32](../../docs/progress/evidence/orchestration-independent-child-1df50e01.json)〕

补齐共享审批、补偿和子流程成功回执。中间实现曾在删除审批回执后重新显示待审批，见[故障复现](../../docs/progress/evidence/orchestration-workflow-postgres-9f6c2968-repro.log)。现将命名空间、对象、修订、正文和事件一起校验，缺失或被替换时拒绝读取。摘要用于检测损坏，生产签名和服务身份验证仍待验收。 〔[T37-06.31](../../docs/progress/evidence/orchestration-workflow-postgres-9f6c2968.json)〕

[修复前的三项失败](../../docs/progress/evidence/orchestration-agent-wire-meter-5786b35e-repro.log)表明只验证直接调用不能覆盖后台任务。限额一次时 Provider 被调用两次，HTTP 和 stdio 在零字节预算下也未提前拒绝。`5786b35e` 的 [T37-08.22](../../docs/progress/evidence/orchestration-agent-wire-meter-5786b35e.json) 已补验证。后续 [T37-08.29](../../docs/progress/evidence/orchestration-mcp-session-meter-38d70367.json) 在共享 stdio 和 HTTP 中独立计量服务端回调与迟到回复，补齐 SSE 续读预算。开发期间[半帧回归](../../docs/progress/evidence/orchestration-mcp-session-meter-38d70367-partial.log) 发现未启用共享计量的连接延后检查字节预算，已恢复逐块扣减。第三方独立任务、跨主机 Worker 和真实费用仍需单独验收。

PostgreSQL 多连接池和独立进程已验证请求唯一性、预算预留、流式累计值、凭证唯一性及并发对账。测试账单由受控替身返回。生产授权、真实供应商收费、旧实例外部隔离和跨机分区均保留开放。 〔[T37-08.33](../../docs/progress/evidence/orchestration-provider-billing-47cc1499.json)〕

检查发现共享 Router 的原有合计无法区分运行和模型。新增宿主显式绑定的五维分账，保留原有未绑定调用。该结果只覆盖本地预算和用量记录，生产账单真实性仍需对接实际网关核实。 〔[T37-08.32](../../docs/progress/evidence/orchestration-router-usage-2c860f16.json)〕

采纳远端执行和计费一致性意见。队列完成回包不能单独证明子运行结果与用量。现有测试覆盖缺 Journal、并发分账和 Journal 提交后进程退出。费用写入测试表，只能证明本机模拟业务执行次数。远端网关真实费用、跨机切换、授权轮换与旧 Worker 拒写仍需独立验收。 〔[T37-08.31](../../docs/progress/evidence/orchestration-agent-worker-97b9a996.json)〕

补齐共享连接的持久预留。首次[检查点回滚反例](../../docs/progress/evidence/orchestration-mcp-ledger-f6556410-rollback.log) 表明只核对检查点对应的单条事件会漏掉后续连接。现要求检查点对应审计流末尾，缺失检查点但仍有事件时拒绝创建新预算。测试只能发现两种存储视图之间的差异，同时回滚两者的场景仍需外部可信证据。 〔[T37-08.30](../../docs/progress/evidence/orchestration-mcp-ledger-f6556410.json)〕

复现 PostgreSQL 在 Journal 已提交而子账本仍为 Running 时恢复输出却缺失用量。现已覆盖接管者补写及下一次读取，模拟收费次数保持一。独立任务计量及真实服务对账仍开放。 〔[T37-08.21](../../docs/progress/evidence/orchestration-agent-meter-replay-97c332df.json)〕

[T37-03.41](../../docs/progress/evidence/orchestration-child-steps-301b0cf7.json)、[T37-06.30](../../docs/progress/evidence/orchestration-child-steps-301b0cf7-workflow.json) 和 [T37-08.20](../../docs/progress/evidence/orchestration-child-steps-301b0cf7-agent.json) 修复父流程只计活动自身步数的问题。两步额度曾放行三步订单，Agent 父账本曾只计一步。现已验证派发前预留和成功回执结算。缺回执保留预留，跨进程用量与企业费用结算需继续验收。

复现本机命令已接纳时提前向 Scheme 报告已取消或已暂停。修复后付款结果仍可对账，旧日志按原记录验证并兼容读取。[T37-05.42](../../docs/progress/evidence/orchestration-postgres-control-337b23e1.json) 覆盖 PostgreSQL 独立连接池和控制进程退出接管。跨主机、生产身份和真实下游撤销继续按 P0 验收。 〔[T37-03.40](../../docs/progress/evidence/orchestration-control-ack-c8693cf4.json)〕

### 已确认并必须止血

复现并修复旧控制器在检查点版本未改变时仍可入队的缺陷。新增接管逻辑在开发中暴露重复启动误登记普通运行和默认栈溢出，已分别通过运行锁内版本判断和装箱执行 Future 修复。保留[原始失败日志](../../docs/progress/evidence/orchestration-postgres-supervisor-4134ff37-failures.json)。单机证据不覆盖主机失联与数据库主备切换。 〔[T37-05.40](../../docs/progress/evidence/orchestration-postgres-supervisor-4134ff37.json)〕

和 [T37-05.39](../../docs/progress/evidence/orchestration-runtime-commit-7ec6294c-durable.json) 确认原通用执行器即使使用事务后端也可能只写检查点，成功运行的五条事件在持久日志中全部缺失。已接通原子提交、冲突回滚、未知提交处理和历史补写，真实多主机确认与控制面分页仍需独立验证。 〔[T37-03.37](../../docs/progress/evidence/orchestration-runtime-commit-7ec6294c.json)〕

和 [T37-05.38](../../docs/progress/evidence/orchestration-live-policy-a1a4a57e-postgres.json) 复现未发布授权快照可入队和已完成结果绕过在线复核。已增加读取、重试、领取和执行前校验。撤销后保留取消及已开始操作的回执确认，未验证公司身份源传播延迟和跨主机故障。 〔[T37-03.36](../../docs/progress/evidence/orchestration-live-policy-a1a4a57e.json)〕

新增复核发现旧补偿循环在取消检查前 pop 且只处理 Rust Err，导致 Failed、Unknown 等节点结果误判。[T37-06.29](../../docs/progress/evidence/orchestration-compensation-recovery-cb7e2ba8.json) 已验证修复及文件同机恢复。另有终态跨租户读取回归，见[原始失败](../../docs/progress/evidence/orchestration-compensation-recovery-cb7e2ba8-failures.json)。独立数据库服务和多主机仍需验收。

#### A. 状态 Schema 校验错误

当前 `run_internal` 只在 admission 处校验 `input_schema`，使用 `RunContextOverrides.initial_state` 初始化状态，并在恢复和 `StatePatch` 应用后校验 `state_schema`。输入和状态结构不同的流程已有定向测试。

采纳方案：

1. `input_schema` 只校验 admission input。
2. `RunState::new` 使用独立的 state initializer，或明确声明 input/state 同构。
3. 每次 `StatePatch`、resolution 和 checkpoint restore 都校验 `state_schema`。
4. 增加 input schema 与 state schema 不同的成功和失败测试。

#### B. 并行 Waiting/Unknown 检查点丢失兄弟节点

当前并行执行先写入所有 active nodes，再归并全部结果。Completed 兄弟会先更新 pending、terminal、state 和 completed_nodes，最终 Waiting/Unknown checkpoint 保留所有未完成 active nodes。resolution 按 operation id 或 wait key 定位 active node。

采纳方案：

- Checkpoint status 改为支持多个 active node 和每个节点的 outcome state。
- 所有并行结果先归并成一个 `JoinBatch`，再决定 Completed、Waiting、Unknown 或 Failed。
- `resolve` 必须按 `operation_id` 或 wait key 定位目标 active node，不能使用 `active_nodes.first()`。
- 兄弟节点已完成的 output、state patch、pending edge 和 event 必须与等待节点在同一 CAS 事务中保存。

#### C. Runtime profile 没有接入调度

`ExecutionProfile` 已通过 `ExecutionDispatcher` 进入实际执行路径。TokioTask 会做 pool 名称 admission，Actor profiles 会做 runtime id admission。真实 Actor runtime handle 仍由宿主 dispatcher 注入。

采纳方案：

- 引入 `ExecutionDispatcher`，输入 node、profile、context 和已注册 executor。
- `Inline` 只能运行非阻塞 executor。
- `TokioTask` 必须绑定有界 pool 名称和 CPU/IO 配额。
- `ParrotActor` 和 `DedicatedActorRuntime` 必须通过 `RuntimeRegistry` 解析 handle。
- profile 与 executor 能力不匹配时拒绝 admission，不静默回退到 Inline。

#### D. Durable 文件存储恢复安全

文件存储现在写入带 owner/PID/token/lease expiry 的 lock 和 claim，使用 data fsync、rename 后 directory fsync，并提供 `claim_due -> ack/nack`。旧 `due` 保留为 deprecated compatibility API，生产调用路径不得使用它。

采纳方案：

- lock 和 claim 写入 owner、PID、创建时间、lease expiry 和随机 token。
- 启动或定期 recovery 只回收已经过 grace period 且 owner 进程不存在的记录。
- 文件写入执行 data fsync，目录 rename 后执行 directory fsync，明确标记平台差异。
- Timer 改为 `claim -> deliver -> ack`，失败使用 `nack` 和退避，不再使用破坏性的 `due` 作为生产 API。
- 文件后端继续限制为 `single-process-test` 或明确的 `durable-single-writer` profile，不能作为多 worker 生产后端。

#### E. AgentActivity 安全和生命周期

已修复的边界和仍开放的验证项包括：

- URI 必须先通过 tenant media policy，转换器不会在没有 policy 结果时伪造 allowlist。
- 剩余预算使用 `checked_sub` 后通过 `None` 表示未限制，必须区分“未提供预算”和“预算已耗尽”。
- 控制键使用 `(run_id, node_id, step_id)`，同一 run 的并行 Activity 不再共用 active slot。
- `ActivityGuard` 在 future drop 时取消 Agent child 并释放 active 标记，审计状态仍保留。
- Journal-specific child-run admission 已增加 `ChildRunStore` Memory/File 契约并接入 AgentActivity，真实进程恢复和 effect reconciliation 仍需验证。

采纳方案：

- URI 只允许来自当前 tenant 的 MediaStore 验证结果，转换器不能伪造 allowlist。
- 预算使用显式 `RemainingBudget`，父预算不足直接返回 exhausted。
- 控制键使用 `(parent_run_id, node_id, attempt)` 或独立 child run id。
- 使用 RAII guard 和 finally path 清理控制记录，保留审计摘要但释放 active slot。
- 为 Journal runner 增加 context/admission API，或者在 adapter 中建立可持久化的 child run 命令，不允许绕过 Journal。

#### F. Decision 语义和解释

`RuleSet::evaluate_with` 对 `FirstMatch` 保留声明顺序，谓词递归受节点和深度预算限制，`Collect` 复用一次求值结果，`DecisionNodeExecutor` 可选择输出 explanation。

采纳方案：

- `FirstMatch` 使用 RuleSet 声明顺序。
- `HighestPriority` 使用 priority，再用显式 tie policy 处理相同优先级。
- `Collect` 复用一次求值结果，禁止二次执行可能含动态 evaluator 的谓词。
- predicate evaluation 使用显式 stack 或 depth/node budget。
- 节点输出和 `DecisionEvaluated` 事件保留 input digest、evaluated rule ids、matched rules、policy version、conflict strategy 和 explanation digest。

#### G. Workflow lowering、Subflow 和补偿

[收件箱回归](../../docs/progress/evidence/orchestration-event-consumed-a5e0d874.json)证实原实现允许领取中或确认后重投。
[进程退出复验](../../docs/progress/evidence/orchestration-event-checkpoint-9739ac43.json)进一步复现检查点提交后、确认前退出导致重复付款事件。
已完成文件后端绑定和控制面 CAS 转发。显式绑定时由服务端记录恢复。
[PostgreSQL 收件箱](../../docs/progress/evidence/orchestration-postgres-inbox-e21a6c30.json)已验证单机事务回滚及重复投递。生产多副本与远端下游仍需独立证明。

[补充复核](../../docs/progress/evidence/orchestration-workflow-receipts-a1dac8f9.json)发现 Activity 包装器丢失底层执行器操作号和确认回调，
且补偿入栈失败可能导致活动重新执行。现已通过本机模拟付款回归。真实业务去重、补偿修复和持久确认仍须独立验收。

[子流程结算与启动权](../../docs/progress/evidence/orchestration-subflow-charge-ba4831ac.json)复现了父子流程共享一次调用额度却均成功的缺陷。
已验证三维扣账、重复读取、退役版本对账和文件存储的并发领取。跨主机接管及补偿中断仍待验收。

Workflow 领域资源已经通过 `WorkflowDefinition::lower` 编译为带配置的 Flow 节点，`SubflowNode` 传播 tenant、trace、deadline、budget 和 cancellation。当前已增加 `CompensationStack`、`CompensationStateStore`、`ExternalEventInbox`、`HumanTaskStore`、`SubflowStore` 和 `SubflowCompletionCommand` 的注入边界，Memory/File 实现覆盖 Activity LIFO compensation、失败状态、WaitEvent/HumanTask claim 和 parent/child completion。外部数据库后端和跨进程事务仍待验证。

采纳方案：

- 增加 `WorkflowLowering`，将领域资源解析成带 resource id、retry、compensation、wait policy 和 schema 的 NodeSpec。`WorkflowDefinition::lower` 已提供这一编译入口。
- Activity 完成后把 compensation entry 写入注入的 durable compensation stack，内存实现按逆序保存。补偿执行器和失败状态需要外部 Durable runner 接线。
- Subflow 使用 child run admission 和 parent-child relationship，不把 child future 当成普通内存调用。
- Waiting、cancel、failure 和 Unknown 必须由父子命令协议传播。
- Timer 已使用 claim/ack/nack。WaitEvent/HumanTask 已提供 inbox/store claim 和版本、租户、ACL 检查，外部 store 的 resolve command 与跨进程恢复仍需接线。

#### H. 事件、检查点和失败状态

[混合终态回归](../../docs/progress/evidence/orchestration-runtime-ledger-5fd5ee3a.json)复现了分支失败在逐个对账后丢失。

补充裁定见[三条失败复现及复验](../../docs/progress/evidence/orchestration-runtime-terminal-eae8bb97.json)。即使执行器正常返回，输出校验仍可能绕过同批
对账。T37-03.26 已修复该分支及两条运行级失败路径。跨进程命令与提交后确认仍待验收。

本次普通 DAG 返回 `no runnable node remains`，没有复现成功误报。修复后保留原失败或取消，
并在确认成功回执前保存同批未知操作。跨服务回执过期、独立事件游标及全量异常分支的终态一致性仍开放。

当前 checkpoint 仍保留兼容性的事件快照，同时 EventStore 已提供 cursor、append batch 和 `append_batch_if`。Runtime 不再由 DurableRuntime 在完成后重复追加事件，`NodeOutcome::Cancelled` 也会落 `RunCancelled`。Runtime 还提供 `AtomicDurableStore` 与 `MemoryAtomicDurableStore`，可执行验证 checkpoint、event sequence、fencing 和 outbox effect 在单次 commit 中保持一致。生产实现仍需把 checkpoint event snapshot 降为 cursor，并由数据库/company adapter 证明跨进程事务提交。

采纳方案：

- checkpoint 只保存 event cursor、last sequence 和必要快照，事件正文由 EventStore append-only 保存。
- 提供 `append_batch` 或事务接口，一次提交 checkpoint、事件和 effect intent。
- 明确 EventStore 的唯一写入责任，移除执行期和完成后的双写。
- 所有 terminal path 都写入结构化事件，区分 failed、cancelled、waiting、unknown 和 timeout。
- 增加长流程事件写入基准，防止 O(N²) checkpoint 放大。

### 需要验证后再定性

#### I. Thread mailbox full 的错误分类

当前 adapter 对已知 Actix mailbox admission 文本会映射为可重试 `NodeError::Failed`，并通过 `ActorFailureCode::MailboxFull` 暴露稳定分类。Thread mailbox 的具体错误如果落在 `ActorError::InternalError`，确实可能被归为不可重试，但当前评审没有给出 Thread mailbox full 的可复现收据。现有测试覆盖真实 Thread ask 和 Actix backpressure，没有覆盖 Thread full 场景。

采纳方式是增加结构化 `MailboxAdmissionError::Full`，并增加 Thread/Actix 双矩阵测试。在复现之前，将它登记为“高优先级未验证风险”，不写成已确认 bug。

#### J. Actor cancellation 和 tell timeout

将 Actor 回执场景从文件服务重启扩展至 PostgreSQL 同步备库提升。直接核对运行、事件和 Outbox，复核版本、业务事件及游标。已覆盖结算前后两种时点、双向客户端交接。仍未验证数据库跨主机网络分区和真实业务凭证。 〔[T37-04.21](../../docs/progress/evidence/orchestration-actor-pg-promotion-11d910c2.json)〕

取消与确认的竞态成立。保留[原始两项失败](../../docs/progress/evidence/orchestration-actor-sink-679362a8-cancel-repro.log)与[跨机栈溢出](../../docs/progress/evidence/orchestration-actor-sink-679362a8-stack-repro.log)。修复后同一订阅可在另一主机补发未确认的末帧。下游仍需幂等，跨主机数据库分区和生产账本另验。 〔[T37-04.15](../../docs/progress/evidence/orchestration-actor-sink-679362a8.json)〕

直接超时曾仅有错误分类测试。已用独立 consumer 验证两类错误、原操作号、业务记录及取消通知。真实远端另用持久 tell 覆盖已写账本但未返回回执的超时窗口，未证明企业账本认证与生产证书轮换。 〔[T37-04.16](../../docs/progress/evidence/orchestration-actor-tell-timeout-85efd7f7.json)〕

初次 Linux 双机验证在第五轮暴露线程栈溢出。持久入口减少 Future 嵌套后，默认线程栈下两组各八轮通过，消费确认、失败和取消均可跨客户端恢复。发起和恢复在两台机器上交替，文件服务仍为单机。 〔[T37-04.20](../../docs/progress/evidence/orchestration-actor-receipt-handoff-1dbf9125.json)〕

部分流现可依据可信业务回执补记终态。恢复校验调用身份、完整有序前缀和凭证内容。仅有若干帧不能证明业务成功。已验证同机进程退出和并发恢复者，生产账本与多副本仍开放。 〔[T37-04.19](../../docs/progress/evidence/orchestration-actor-stream-receipt-d98d4f5c.json)〕

已补充可选业务回执协议。目标端需要显式接入领取和结算。真实 TCP 进程写入测试账本后退出，独立恢复者仅凭检查点、日志和原交易凭证完成运行。仅有传输确认时仍为 Unknown。未领取可撤回，已领取的终态须由业务确认。旧 tell 保留原有语义。跨机分区、生产身份和真实副作用对账仍开放。 〔[T37-04.18](../../docs/progress/evidence/orchestration-actor-tell-ddaf51af.json)〕

首次真实 Thread Actor 回归发现聚合流取消时丢失操作号、tell 超时未通知目标。已修复并恢复显式取消消息的原有原因。真实 TCP 目标离线后，已完成生产的流可补读并继续原运行。没有终帧的业务结果、跨机取消终态和多副本回执继续开放。 〔[T37-04.17](../../docs/progress/evidence/orchestration-actor-bound-stream-9b906ed6.json)〕

`ActorNodeAdapter` 现在依赖 Runtime 的 cancellation select，并发送带 operation id 的协作式 `ActorCancelRequest`。已接纳的 tell 可能在观察者超时后继续生效，重试仍有重复副作用风险，因此 tell receipt 超时、ask/stream exchange 超时和远端取消无法确认时都必须走 Unknown/reconcile。

已采纳的 contract 区分 admission、accepted、completed 和 unknown。请求携带稳定 operation id 和 tenant/application 作用域的幂等 key，只有明确的 mailbox admission/backpressure 才允许自动重试。adapter 已将显式 timeout 与 `NodeContext` deadline 取最小值，节点配置不能延长父级 deadline。mem/TCP/QUIC/CA 验证的 TCP mTLS receipt 场景已通过，真实远端 cancel、独立进程 receipt federation、重连和崩溃恢复仍需要独立 transport/conformance 验收。

#### K. Runtime cancellation race

`CancellationHandle` 先通过 `is_cancelled` 检查，再创建 `watch` receiver 并等待 `changed()`。取消发生在两个操作之间时，receiver 可能不会再收到变化通知，节点执行会挂到 timeout。这是可复现的竞态，不是单纯测试缺口。

修复要求是使用 `wait_for(|cancelled| *cancelled)`、原子 cancellation token 或等价协议，使“已取消”和“即将取消”都能唤醒当前及后续等待者。测试必须覆盖取消发生在 admission 前、subscribe 前、执行中、重试边界和 deadline 同时到达的情况。

#### L. Schema/Media 缺口

[审批和决策复验](../../docs/progress/evidence/orchestration-scheme-apps-139b5f62.json)确认合法 Scheme 订单曾被审批节点误拒。
修复后应用内部使用已冻结的受信注册表。原始反例和复验日志均保留，跨主机重建仍需单独验收。

Core 已经校验非有限数字、媒体 URI/bytes/reference 三选一、深度、节点数和编码大小，不能把它描述成“完全没有校验”。真正需要补齐的是 Media 的 tenant ACL、checksum、size、duration、external reference 语义，以及 JSON Projection 对 Media、Bytes、Reference 和 Scheme datum 的显式 tagged 表示。`MediaReference` 已进入 Core，并在 Agent、Scheme、FSM 转换中保持显式字段。

### 不直接采纳或需要降级表述

#### L. “并行最终输出一定按完成波次排列”

这个结论不符合当前 `combine_terminal` 的实现，因为最终 terminal 会按 node id 排序，`join_all` 也按 futures 输入顺序返回。应改写为“并行等待/未知结果的检查点可能丢兄弟节点”，这才是需要修复的缺陷。

#### M. “Scheme Datum 完全是假实现”

编排 API 保持 VM-neutral，canonical adapter 使用 `parrot_scheme::Datum` 和显式 tagged conversion。FSM adapter 的 JSON 仍是显式 projection，不能作为 Scheme Datum。当前 adapter 已打通 Context/Datum/CapabilityRegistry/HostReference 类型边界，新增显式 PortableDatum，使用 canonical codec 保留精确有理数和大整数。见 `orchestration-scheme-exact-4b748ecf`。同机跨进程精确结果恢复通过，跨主机恢复仍待验证。

#### N. “每次调用新线程和 Tokio Runtime”

当前外部 integration fixture 使用共享 host context、共享 Tokio runtime 和 CI manifest 直接运行，没有 per-call OS thread。不能把旧快照中的线程模型继续作为当前代码结论。

#### O. “所有 Scheme 双向测试都绕过 API”

外部 fixture 已经覆盖 canonical Datum roundtrip、Rust runtime -> `SchemeNode` -> Scheme source、取消、consumer boundary，以及由真实 VM 产生的 `PendingToken` 经 adapter 完成和重复完成拒绝。同机跨进程终态恢复已通过 `orchestration-scheme-process-2e563fcd`。HostReference 不跨进程传递，同机独立 VM 经受限服务交接通过，跨主机联邦仍开放。

### 已在现有文档中的内容

以下内容已经有代码或接口骨架，但证据等级不同。带“已实现待验证”的条目不能作为生产完成声明：

- **已实现待验证**：checkpoint CAS/fencing API、租约、namespace、stale recovery、fsync、Timer claim/ack/nack、Event cursor、append batch、outbox、idempotency、Unknown outcome、Decision replay、Workflow lowering、AgentActivity cancellation 和 canonical Scheme adapter。
- **已补齐本地实现，生产证据仍待验证**：Workflow compensation stack/state、WaitEvent inbox、HumanTask tenant/ACL/version store、Subflow completion command、Agent Journal child-run API、tenant-aware MediaStore authorization、受限 Decision expression predicates 和 Actor delivery receipt contract 已有 Memory/File 或 adapter 实现与定向测试。`WorkflowDefinition::lower` 现在把全局 Activity-to-compensation 映射真正写回源 Activity，拒绝非 Activity source 和配置冲突，避免 lowering 只生成孤立补偿节点。真实 Durable Service、进程恢复、外部 MediaStore ACL 和远端 receipt federation 仍未证明。
- **已实现待验证**：company Durable Service 的 VM-neutral service ABI、客户端 trait adapter、TCP conformance harness 和 File reference backend 已交付，独立 consumer 已验证事务边界、namespace、CAS/fencing、outbox、idempotency、timer、重启恢复和提交后丢回复时的 Unknown 和重启对账。公司 RPC 的事务 outbox、跨主机 worker fencing、多副本和跨主机故障仍未证明。对应收据为 `orchestration-durable-lost-reply-bd32048c`。
- **已补齐 adapter 层，生产远端边界仍开放**：`ActorNodeAdapter::with_stream_sink` 已提供带 request identity、单调 sequence、`is_final`、`close` 和 `cancel` 的有序背压 sink，并有真实 Thread mailbox 的顺序、拒绝、取消回调和严格 Clippy 证据。底层 Actor wire 目前仍以 `ActorNodeStreamResponse` envelope 返回，跨进程增量 chunk federation、证书轮换和 SchemeActor federation 的完整生产接线仍未证明。
- **本机已验证，生产环境仍开放**。独立 mTLS 进程在概率计算前或结果提交后退出的[对账验证](../../docs/progress/evidence/orchestration-decision-fsm-recovery-7ad875cf.json)、调度中断后 [Actor 操作号与取消](../../docs/progress/evidence/orchestration-actor-dispatch-2f97bd8c.json)、[Decision 图节点恢复](../../docs/progress/evidence/orchestration-decision-graph-45403fc9.json)和[编排与 FSM Core 双 Wasm 编译](../../docs/progress/evidence/orchestration-fsm-wasm-c5290871.json)已有可复现记录。文件账本的同机并发不能证明跨主机 fencing。Wasm 编译不能证明宿主运行。离线归档不能证明正式发布。跨主机、生产凭据与 24 小时长稳继续作为独立验收项。
- [完整工作区验收](../../docs/progress/evidence/orchestration-workspace-macos-c5290871.json)和 15 项附加检查已在本机通过。远程 CI、生产凭据、跨主机容灾、长稳和发布仍待验证。

这些内容必须按上面的证据等级写入交付说明。任何没有成功证据的能力都保持“已实现待验证”，不能写成生产完成。

### 之前文档没有明确写出的新增事项

本轮评审补充以下设计要求：

1. 输入 Schema 和状态 Schema 必须有不同的 admission/apply/restore 校验点。
2. 并行 checkpoint 必须是 join batch，支持多个 active node 和按 operation id resolution。
3. `ExecutionProfile` 必须有实际 dispatch contract，不能只是 NodeSpec 字段。
4. AgentActivity 控制键、超时清理和 Journal runner 兼容必须进入 API 设计。
5. Decision `FirstMatch` 必须保留声明顺序，谓词必须有深度和节点预算。
6. WorkflowDefinition 必须有 lowering 阶段，资源声明不能停留在 validate-only。
7. EventStore 和 checkpoint 必须拆开，禁止全量历史事件嵌入 checkpoint。
8. 外部 Scheme fixture 必须使用可发现的依赖路径、共享 runtime 和 CI 实际执行，不得依赖个人绝对路径或只在本地运行。
9. Thread 和 Actix 的 mailbox admission 错误必须有结构化错误类型，不能依赖文本匹配。
10. 测试矩阵必须包含对抗性故障场景，而不仅是成功路径和单线程压力。
11. 公司级 Durable Service 必须有稳定的 VM-neutral 请求/响应 ABI，不能让 runtime 直接依赖具体 SQL 或公司 SDK。服务端需要把 checkpoint、event 和 outbox intent 放在同一事务，并把响应前断连保守地归类为 Unknown。

### 证据和测试状态

**MCP 证据范围修正**

旧 HTTP 和 stdio 测试覆盖 Parrot 类型化枚举，无法据此断定标准 JSON-RPC 互通。现保留旧接口，增加两种显式传输。独立回环服务核对原始 JSON、初始化、会话头、通知、回调和续读。Python 子进程故意倒序响应，验证请求与回复关联。独立恢复测试验证派发后丢回复时业务调用一次、只读查询一次、第三次离线重放。证据见[缓存授权](../../docs/progress/evidence/orchestration-fact-cache-a35b6544.json)、[事实对账](../../docs/progress/evidence/orchestration-mcp-recovery-a02cb9ed.json)、[HTTP](../../docs/progress/evidence/orchestration-mcp-http-1bf7476c.json)和 [stdio](../../docs/progress/evidence/orchestration-mcp-stdio-df8bddb5.json)。通用 MCP 工具没有统一的业务回执协议，只有实现约定的工具对可以开启持久对账。跨主机与生产身份系统仍须另验。

FSM 的 action 与检查点非原子风险成立。适配器已提供纯意图、同一 Durable 事务、受限发布和
只读对账路径。[本机验证](../../docs/progress/evidence/orchestration-fsm-effects-32789806.json)
覆盖 CAS 落败、回执错配、Unknown 与新进程恢复。旧 handler 要主动迁移，直接执行 I/O 的
action 不受该路径保护。跨机故障及真实业务系统对账继续开放。

本次定向测试命令如下：

```sh
cargo test --offline \
  -p parrot-orchestration-core \
  -p parrot-orchestration-runtime \
  -p parrot-orchestration-durable \
  -p parrot-orchestration-parrot-adapter \
  -p parrot-orchestration-agent-adapter \
  -p parrot-orchestration-scheme-api \
  -p parrot-decision-core \
  -p parrot-decision-runtime \
  -p parrot-workflow-core \
  -p parrot-workflow-runtime \
  --all-targets --no-fail-fast
```

结果是相关 crate 的单元、集成、场景和压力测试全部通过。外部 fixture 也通过：

```sh
cargo test --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --locked
```

独立 fixture 已通过 11 项测试，adapter 通过 16 项。CI 直接执行同一 manifest。
`orchestration-scheme-durable-f0a52d16` 补充了同机独立 Durable Service 进程、丢回执、重启和新 VM 重放的证据。
后续[双机实测](../../docs/progress/evidence/orchestration-scheme-handoff-b5038b8f.json)验证了两个方向的 VM 等待点恢复。未验证公司端点认证、生产服务部署或存储主机故障。

**补充裁定**。早期 `complete_pending` 在恢复时始终走 Native。即使调用方已显式发送精确有理数，
新 VM 也会取得字节向量。该缺口成立。v2 将结果投影绑定到受信 Pending，复用
`parrot_scheme` 规范编解码，并在同一入口校验部署、权限、预算和代次。v1 只保持 Native 语义，
不猜测历史字节串的含义。新增受限服务端、无 token 的 worker 提交与新 token 恢复，
没有引入另一套 Datum 或 continuation scheduler。
[验证记录](../../docs/progress/evidence/orchestration-scheme-handoff-9d174e0f.json)
覆盖单机多进程与服务重启。跨主机身份、传输认证和网络分区继续作为独立验收条件。

本轮测试没有证明以下能力：真实崩溃后 stale lock 恢复、Timer claim/ack、并行 Waiting 兄弟保留、跨进程 CAS、Thread mailbox full、AgentActivity future drop 清理、Journal Agent 子运行恢复、SchemeNode 真实 Scheme Procedure、Wasm durable、完整工作区和长稳压力。

完整 workspace 命令曾进入 `parrot-node` 测试二进制链接阶段，但因本机磁盘空间耗尽而失败，原始错误为
`ld: write() failed, errno=28 (No space left on device)`。该结果不能作为代码通过证据，清理构建产物后保留为环境门禁失败。

### Scheme 架构裁定：评审核心批评成立

新增 C 消费者，依赖检查限定 FFI 只接入 canonical adapter。精确分数通过真实 Scheme 运算返回，跨运行代答、越权读取和过期完成被拒绝。旧版重复实现问题的后续回归应同时检查依赖树和独立进程。当前 C 测试未证明跨平台布局、跨机持久续执行和生产认证。 〔[T37-09.78](../../docs/progress/evidence/orchestration-scheme-native-a0fde8af.json)〕

这一项必须直接定性。评审关于“`parrot-orchestration-scheme-api` 和
`integration/parrot-scheme-rust-orchestration` 重复造轮子且明显降级”的核心批评成立。
这不是措辞问题，也不是仅仅因为 fixture 写得简单。当前实现确实在编排仓库中重新定义了
`SchemeDatum`，用 JSON 编解码 `OrchestrationValue`，由 `InlineSchemeHost` 自己管理 run、event
和 active call，并在外部 fixture 中按调用创建 Tokio runtime 和 OS thread。仓库已有的
`interop/scheme` 已经提供 `parrot_scheme::Datum`、`HostReference`、`CapabilityRegistry`、
`PendingToken`、`VmTemplate`、共享模板、resident runtime、权限生命周期和有界 continuation。
两套语义并存会带来编码不一致、句柄安全不一致、取消和恢复不一致，以及维护者必须同时修复两套
运行时的问题。

### 哪些批评成立

| 评审判断 | 裁定 | 处理 |
|---|---|---|
| 编排 Scheme API 重复定义 Datum 和 JSON payload | **成立** | `SchemeDatum` 只能作为过渡 opaque envelope，禁止继续扩展为第二套 datum 语义。生产 adapter 必须直接复用 `parrot_scheme::Datum` 和 canonical codec。 |
| `InlineSchemeHost` 重复维护 VM 生命周期、active call 和异步状态 | **成立** | 这些职责迁移到 `interop/scheme` 的 resident runtime、`PendingToken` 和 `CapabilityRegistry`。编排层只保留 run/node/event 上下文。 |
| 常驻 VM 被取消后能否继续使用 | **需按接纳状态区分** | 等锁时取消不改变 VM。进入执行后丢弃 future 会由 canonical host 清理 VM 和能力，恢复需要显式重启。见[修复前后三条反例](../../docs/progress/evidence/orchestration-scheme-resident-632b0074.json)。 |
| 代次能否作为操作身份的一部分 | **不采纳** | generation 只防止旧投递。业务操作跨 VM 重启、重试仍使用同一个对账键。见[跨重启回归](../../docs/progress/evidence/orchestration-scheme-identity-3d8e07a0.json)。 |
| 外部 integration fixture 每次调用新建线程和 Tokio runtime | **历史快照成立，当前已修复** | 当前 fixture 使用共享 host context 和 CI manifest，未发现 per-call OS thread/Tokio runtime。 |
| 当前测试覆盖了完整 Rust -> Scheme -> orchestration -> Scheme -> Rust | **不成立** | 现有测试证明了 API fixture 的生命周期和独立 VM 调用，但没有证明真实 `SchemeNode` 由 canonical Scheme Procedure 执行，也没有证明 HostReference 和 PendingToken 贯穿编排边界。 |
| VM 无关的编排 ABI 本身没有存在价值 | **不成立** | Run、NodeContext、flow version、tenant、capability、budget、deadline、cancellation、event 和 Unknown outcome 是编排专属契约，不能把这些字段直接塞进 `interop/scheme` 的通用 host API。问题是实现层重复了 VM 语义，而不是编排 ABI 的边界不应存在。 |

### 最终职责边界

保留 `parrot-orchestration-scheme-api`，但收窄它的职责。它只定义以下稳定、VM 无关的编排协议：

- Run admission、resume、cancel、observe 和 resolve。
- `NodeContext`，包括 run/node、flow version、tenant、trace、deadline、capability、budget 和 cancellation。
- 编排事件、错误分类、未知结果和版本/digest 传播。
- Scheme Procedure 作为内存节点、Activity、Decision evaluator 或 FSM action 的调用描述。

它不得继续定义或实现以下能力：

- Scheme `Datum` 的第二套编码、JSON 作为 authoritative payload、Scheme symbol/exact rational 的替代表示。
- `HostReference` 的指针/句柄语义、capability registry、VM template、fiber、resident VM、PendingToken 或 continuation scheduler。
- 每次调用创建的独立 Tokio runtime、OS thread、无界 pending channel 或自有 VM 生命周期。

新增 `parrot-orchestration-scheme-adapter` 作为实际接线层。依赖方向固定为：

```text
parrot-orchestration-scheme-api
        ^
parrot-orchestration-scheme-adapter
        ^
interop/scheme (parrot_scheme)
        ^
parrot-scheme-rust
```

adapter 负责把编排上下文映射为 canonical Scheme host context，把 `Scheme Procedure` 映射为
`NodeExecutor`，并复用 `Datum`、`HostReference`、`CapabilityRegistry`、`PendingToken`、
`VmTemplate`/`SharedTemplate` 和 resident `SchemeActor`。adapter 不复制 VM 实现，也不在
`parrot-orchestration-core` 或通用 Runtime 中引入 Scheme 依赖。

### 迁移和兼容策略

1. 当前 `InlineSchemeHost` 保留在兼容层，只用于旧调用方迁移和单元测试，并标记 deprecated。canonical adapter 是新代码入口。
2. 新代码不得依赖 `InlineSchemeHost` 作为生产 host，不得把 JSON bytes 当作 authoritative Scheme datum。
3. adapter 已实现 canonical Datum/Context/HostReference 边界，`SchemeNode` 已迁移到 canonical Context。Workflow Activity、Decision evaluator 和 FSM action 的真实 Scheme Procedure 组合测试仍在迁移计划中。
4. 旧 `SchemeDatum` 只能通过显式 `Projection` 转换进入 canonical Datum。无法无损转换时返回 `SchemaConversionFailed`，禁止静默转成字符串或 `f64`。
5. integration fixture 已改为外部 consumer，使用仓库相对路径和 published `parrot-scheme-rust` API、共享 Tokio runtime，CI 的 `scheme-contracts` job 直接执行其 manifest。
6. 迁移完成后删除 orchestration API 中的 JSON decode/encode、active-call 自管表和 per-call runtime。删除前必须有双读单写兼容窗口和跨版本测试。

### 当前状态

新增授权字段曾破坏 bincode 位置编码，造成外部 Actor 和 Scheme 解码失败。
修复后对旧消息进行字节比较，对新消息验证旧端拒绝。另一次 FSM 对账测试把新旧租约都设为
2 毫秒，现将过期执行者和接管者的提交期限分开测试，未修改生产租约行为。
见[历史失败](../../docs/progress/evidence/orchestration-policy-admission-4488a3e0-failures.json)和[同版复验](../../docs/progress/evidence/orchestration-policy-admission-4488a3e0.json)。

跨进程重试的操作号校验曾只比较同一新执行器的两次计算，换号后仍能通过。
[T37-03.34](../../docs/progress/evidence/orchestration-operation-binding-515b820b.json) 已复现并改为与首次派发的持久记录比较。
此证据覆盖模拟业务入口与真实单机 PostgreSQL，不覆盖真实支付服务去重。

新增两项复现。Workflow 指定 80 毫秒后曾在约 28 微秒时重试，修复后由
[T37-03.33](../../docs/progress/evidence/orchestration-retry-policy-8162c018.json) 覆盖。子进程在退避期间退出曾导致新进程获取文件锁超时，
现由 [T37-05.37](../../docs/progress/evidence/orchestration-durable-lock-8162c018.json) 验证本地系统锁释放与旧标记拒绝。

本轮补充三项可复现问题。父 future 被丢弃后后台任务仍写入，付款任务异常退出会重复执行，
见[任务持有者修复](../../docs/progress/evidence/orchestration-task-owner-fa681816.json)。活动完成记录的错误摘要曾被接收，见[损坏记录拒绝](../../docs/progress/evidence/orchestration-activity-heartbeat-fa681816.json)。
补偿入栈失败后，Resolve 曾仅凭调用方的结果放行，见[步骤登记证明](../../docs/progress/evidence/orchestration-compensation-proof-fa681816.json)。
各报告保留修复前失败及复验日志。跨服务对账和补偿出栈中断仍待验收。

上述裁定是新的生产目标和架构门禁。当前状态为：

- 编排 core/runtime 仍保持 VM 无关，这一点继续成立。
- [v2 接线验证](../../docs/progress/evidence/orchestration-scheme-wire-9998cd1e.json)确认默认 API 不再编译旧宿主，`InlineSchemeHost` 和 v1 JSON 仅在 `compatibility` 下提供。宿主控制、原生 Schema 和跨机权限重授分别验收。
- canonical adapter 已交付，SchemeNode 和 ResidentSchemeNode 使用 `parrot_scheme::Context`、`Datum`、`SchemeActor`，并提供 `complete_pending`/`fail_pending`。新增 `SchemeContinuationRecord`/`SchemeContinuationStore` 只保存 VM-neutral 元数据和显式 projection，不序列化 `PendingToken`，并通过 Memory/File CAS、fsync、重启恢复和 terminal regression 测试。外部 consumer fixture 和 resident actor 单测通过。同机跨进程交接已验证。完整 SchemeActor 权限重授、公司 RPC 与跨主机联邦 仍为“已实现待验证”。
- 外部 fixture 路径可复现，CI `scheme-contracts` job 已直接运行。跨平台矩阵和完整 workspace 仍未证明。

## 外部消费者核对

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/API-PACKAGE-MATRIX.md)。

T33-02 · [当前候选四格证据](../../docs/progress/evidence/api-matrix-d66f2fc5.json) · [双引擎混用](../../docs/ACTOR-COEXISTENCE.md)

### R5 当前候选四格复验

候选 `d66f2fc5f35e73fc67968515a7150c0ded116f9d` 在同一 Linux x86_64
验证容器中完成标准 Tokio 与项目 Tokio 的 Debug、Release 四组独立消费者矩阵。
每组包含 19 个消费阶段、150 个具名测试和 12 个归档摘要校验，全部退出码为 0。
四份原始报告和固定摘要见聚合证据
[`api-matrix-d66f2fc5.json`](../../docs/progress/evidence/api-matrix-d66f2fc5.json)。

| Tokio | Debug | Release |
|---|---:|---:|
| 标准注册表 Tokio 1.54.2 | 19 阶段 / 150 测试 | 19 阶段 / 150 测试 |
| 项目路径 Tokio 1.53.3 | 19 阶段 / 150 测试 | 19 阶段 / 150 测试 |

验证容器使用固定的远程 Cargo 缓存并保持网络隔离。该批只认证 Linux 功能和消费
兼容性，不能替代 macOS、五名首次使用者计时、24/72 小时稳定性或最终发布签核。

### 首批 Linux 验证

e8818171 在仓外用 Git 归档打包 12 个 crate。四组的源提交、发行锁、归档摘要、消费者源码、清单与实际测试名称一致。已发布和候选都叫 0.1.0，靠归档摘要区分。独立消费者固定声明，切换依赖源以演练升级。项目 Tokio 为路径依赖 1.53.3，标准版来自注册表 1.54.2。逐个检查消费者锁中的来源和归档摘要，拒绝意外引入 Scheme。

| Tokio | debug 执行次数 | release 执行次数 |
|---|---:|---:|
| 标准 | 126 | 126 |
| 项目 | 126 | 126 |

每组 15 种组合。已发布、候选默认和关闭新特性三个阶段各 18 项本地契约，API 无 Wire、remote、remote-protobuf 分别 1、2、3 项。仅方法宏、仅 legacy、二者同时打开各 18 项。旧源码、别名、穷尽匹配、默认期限、生命周期与测试清单均保持一致。首批 rollback 表示关闭候选特性，未切回旧归档。

在仓外副本运行 `python3 -B scripts/check_actor_coexistence.py`。同名引用出现 E0428。取消默认期限使指定测试超时失败。删除或忽略该测试时 Cargo 报告三个通过，检查器均报告缺少 same_actor_default_wait_changes_on_dynamic_bridge。恢复后四项全部通过。

以 `python3 -B scripts/check_api_packages.py --runtime standard --profile debug --output /work/releases/新文件.json` 为例，每次使用新路径。切换 project、release 重跑其他组合。首次联网准备可加 --fetch。四组逐例数据和完整命令见上方证据。托管流水线和 macOS 未在本轮执行，五名首次使用者计时保留外部验收。性能、稳定性和长稳测试按计划后置，不把当前功能矩阵当作性能承诺。

## 行为验收边界

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/API-FUNCTIONAL-GATES.md)。

本文把 API 与 Scheme 融合在功能阶段的六个门禁固定下来。它们是 `debug` 分支合并到 `master` 前的必要条件。性能、长稳、跨平台发布和 crates.io 发布属于后续阶段，不能替代这些门禁。当前集成候选 `30bd05b5` 已在指定验证机完成同版复验。

### 门禁矩阵

| 门禁 | 功能范围 | 主要任务 | 最低退出条件 | 当前证据 |
|---|---|---|---|---|
| H0 | 稳定入口、单包导入、依赖别名、包外消费 | T29-02、T29-03 | 稳定 facade、期限类型和完整 showcase 在独立包外编译运行 | `h0-h5-functional-30bd05b5-20261224` |
| H1 | `#[actor]`、`#[tell]`、`#[ask]` 与派生、手写、动态 API 共存 | T34-01、T34-02、T34-04 | Thread 和 Actix 中各轨道可同时运行，旧代码无需修改 | `h0-h5-functional-30bd05b5-20261224` |
| H2 | 创建接纳、初始就绪、上下文、停止、排空、代次隔离 | T30、T34-03 | 生命周期事件可区分，旧上下文不能影响新代次，清理结果可观察 | `h0-h5-functional-30bd05b5-20261224` |
| H3 | tell/ask 语义、期限、背压、取消、结构化错误和重试边界 | T31 | tell 只承诺接纳，ask 返回类型化结果，故障可按阶段和类别处理 | `h0-h5-functional-30bd05b5-20261224` |
| H4 | Scheme 主控调用 Rust 函数、异步服务和 Actor，Rust 调用 Scheme 过程 | T35-01 至 T35-04 | 注册、授权、类型转换、初始化和生命周期均受控，默认 Rust 路径不引入 VM | `h0-h5-functional-30bd05b5-20261224` |
| H5 | Scheme/Rust 多层回调、取消、撤权、租户隔离、排空、升级回退 | T35-05、T35-06 | 环路拒绝、预算单调收紧、旧代次拒绝写入、资源归零、旧 API 保持可用 | `h0-h5-functional-30bd05b5-20261224` |

### 功能验收命令

以下命令在指定远程验证机的 `debug` 工作树执行。每条命令都必须绑定当前候选提交，并记录实际退出码。

```sh
cargo test --locked -p parrot-api --lib stable::tests
cargo check --locked -p parrot-actor --features actor-macros --example api_showcase
cargo run --locked -p parrot-actor --features actor-macros --example api_showcase
cargo test --locked -p parrot-actor --features actor-macros --test method_actor --test method_lifecycle
cargo test --locked --manifest-path interop/scheme/Cargo.toml --tests
```

H0-H5 全部通过只表示功能候选可以进入 `master` 收口。它不表示满足性能阈值、长稳时长、Darwin 重新执行、发行包审计或 crates.io 发布门禁。

### 当前候选复核

当前候选的 Agent 九包、showcase、全场景示例、真实 Parrot mailbox Actor 图、稳定 API、方法式 Actor、Scheme/Rust 互操作、格式、文档、CLI 和严格 Clippy 原始日志见 [同版功能收据](../../docs/progress/evidence/h0-h5-functional-30bd05b5-20261224.json) 及其原始日志。历史失败和旧候选收据继续保留，不能覆盖当前批次。该批次只裁定功能范围，性能、长稳、Darwin、T29-04.03 外部计时、T33-04.03 最终逐条签核和 crates.io 发布仍开放。
