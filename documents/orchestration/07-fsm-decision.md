# 独立 FSM 与决策适配

一个订单从创建到付款再到发货，状态机可以独立持有订单状态。另一个应用只想知道在当前状态下延迟发货的可能性，可以通过编排适配器读取计算结果，再由 Decision 选择是否转人工。两个应用的状态写权、预算和审计责任分别确定。使用状态机不需要先建立一套规则服务。

## 先验证确定性，再引入随机变量

从[确定性订单](../../crates/parrot-fsm/parrot-fsm/examples/deterministic_order.rs)读出初始状态、输入事件及预期终态。给不允许的状态发送同一事件，检查状态和动作次数。接着读[多随机变量示例](../../crates/parrot-fsm/parrot-fsm/examples/probabilistic_multi_rv_risk.rs)。用两个相关变量计算联合风险时，先画出依赖，再定义条件分布。只有明确假定独立时才可直接相乘边际概率。

例如订单来自两个仓库。东仓占六成，延迟概率十分之一，西仓占四成，延迟概率四分之一。总延迟概率为百分之十六。若已知来自东仓，只能使用条件概率百分之十。先用手算值核对分布，再测试采样频率。把一次延迟样本当作百分之百风险，或者把总体风险重复用于已知仓库，都会使规则解释失真。

## 适配时保留哪些身份

[请求定义](../../crates/parrot-orchestration/parrot-orchestration-fsm-adapter/src/lib.rs#L557)分别存放机器、定义版本和实例。以订单号标识实例，以发布版本绑定定义。租户、调用链、截止时间、预算及幂等键从已验证的上游取得。操作枚举声明了七种请求形态，具体后端需要逐一确认支持范围。只提供求值的后端遇到状态写入请求应明确拒绝。

针对实际转移，让存储成功后丢失回执。接管者按原键查询原转移，检查状态只增加一次、外发意图未重复。针对分布计算，把同一请求在固定模型上重放，比较概率质量和误差范围。针对模拟，保留随机源、样本量与停止规则。针对 Actor，把目标实例重启再重复相同事件，检查恢复后去重证据仍在。上述四种测试回答的问题不同，不能只提交一个随机种子作为全部证明。

## 源码定位与公开成员

按全特性库存列出，成员按名称排序，枚举顺序不代表协议编码。源码行对应 `2a107d01`。表内只列直接公开成员，完整泛型、实现和特性条件以源文件为准。

|定义与位置|字段或枚举分支|固有方法或契约方法|
|---|---|---|
|[`parrot_orchestration_fsm_adapter::FsmOperation`](../../crates/parrot-orchestration/parrot-orchestration-fsm-adapter/src/lib.rs#L546) enum L546|`Actor`、`Belief`、`Distribution`、`Evaluate`、`Replay`、`Simulate`、`Transition`|—|
|[`parrot_orchestration_fsm_adapter::FsmRequest`](../../crates/parrot-orchestration/parrot-orchestration-fsm-adapter/src/lib.rs#L557) struct L557|`budget`、`deadline_unix_ms`、`definition_version`、`idempotency_key`、`input`、`instance_id`、`machine_id`、`metadata`、`operation`、`span_id`、`tenant_id`、`trace_id`|—|
|[`parrot_orchestration_fsm_adapter::FsmResponse`](../../crates/parrot-orchestration/parrot-orchestration-fsm-adapter/src/lib.rs#L573) struct L573|`operation_id`、`output`、`replay_digest`、`samples`、`seed`、`unknown`|—|
|[`parrot_orchestration_fsm_adapter::FsmNode`](../../crates/parrot-orchestration/parrot-orchestration-fsm-adapter/src/lib.rs#L1649) struct L1649|—|`new`|
|[`parrot_orchestration_fsm_adapter::FsmAdapterError`](../../crates/parrot-orchestration/parrot-orchestration-fsm-adapter/src/lib.rs#L1223) enum L1223|`Backend`、`Cancelled`、`Configuration`、`Conversion`|—|
|[`parrot_orchestration_fsm_adapter::FsmBackend`](../../crates/parrot-orchestration/parrot-orchestration-fsm-adapter/src/lib.rs#L1239) trait L1239|—|`execute`、`load_temporal`、`reconcile`|
|[`parrot_orchestration_fsm_adapter::FsmProbabilityBackend`](../../crates/parrot-orchestration/parrot-orchestration-fsm-adapter/src/lib.rs#L45) struct L45|—|`new`|
|[`parrot_orchestration_fsm_adapter::FsmTemporalStateBridge`](../../crates/parrot-orchestration/parrot-orchestration-fsm-adapter/src/lib.rs#L70) struct L70|—|`compare_and_set`、`load`、`new`、`reconcile_compare_and_set`|
|[`parrot_orchestration_fsm_adapter::FsmTransitionReceipt`](../../crates/parrot-orchestration/parrot-orchestration-fsm-adapter/src/effects.rs#L247) struct L247|`budget`、`operation_ids`、`result`、`snapshot`|—|
|[`parrot_orchestration_fsm_adapter::DynEngineBackend`](../../crates/parrot-orchestration/parrot-orchestration-fsm-adapter/src/lib.rs#L1290) struct L1290|—|`new`|

## 决策后端、概率回执与时间窗口

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/PARROT_DECISION_ENGINE.md)。

`parrot-orchestration-fsm-adapter::FsmProbabilityBackend` 是 Decision 唯一的概率 backend 适配层。它把 policy id/version、machine id、definition version、seed、sample budget、tenant、request id、trace/span、outer budget、deadline、idempotency key、replay digest 和 Unknown 状态交给 `FsmBackend`。旧的 `evaluate_probability` 仍然使用兼容默认上下文，新编排调用应使用 `evaluate_probability_with_context`。Decision 不实现第二套随机采样或状态机。

`FsmTemporalStateBridge` 复用同一 FSM backend 的 instance 和 CAS。由于编排层 `OrchestrationValue::Integer` 的 wire 表示是有符号 `i64`，expected sequence、sequence、count 和 `last_event_at` 在编码前必须显式检查 `u64 <= i64::MAX`。超出范围的状态属于结构化 Temporal admission 错误，不能通过 `as i64` 回绕后调用 backend。该边界由[Temporal 整数入场收据](../../docs/progress/evidence/orchestration-fsm-temporal-integer-admission-20261227.json)固定。

Decision 审计事件的 `logical_time` 也遵守同一 wire 范围。`EventStoreDecisionAuditSink` 在构造 `DecisionEvaluated` payload 前拒绝超过 `i64::MAX` 的值，避免把审计时间编码为负数或错误的回绕值。拒绝发生在 EventStore admission 之前，回归见[审计时间入场收据](../../docs/progress/evidence/orchestration-decision-audit-logical-time-admission-20261227.json)。

适配器在调用 backend 前先检查父 deadline。已过期请求返回 `DecisionError::OutcomeUnknown`
并保留稳定 operation id，`retryable` 为 `false`，backend 不会收到该请求。样本准入取
`min(request.max_samples, context.budget.steps_remaining())`，backend 省略 `samples` 时
默认到这个准入上限，显式超出的响应被拒绝，保证概率调用不能绕过外层编排预算。

`DecisionNodeExecutor::evaluate_probability_with_context` 在预算检查之前还校验策略的
`input_schema`，并要求 `ProbabilityRequestContext` 具有非空 tenant、request、trace 和 span
身份。空的幂等键或重放摘要同样被拒绝，backend 不会收到这类请求。这样概率结果的 Unknown
对账、审计记录和 replay digest 都绑定到明确的原始调用，不会因为无身份上下文而跨租户复用。
该 admission 回归见 `orchestration-decision-probability-admission-20261227`。

### 精确分布与真实 Actor

`FsmProbabilityBackend` 调用 `FsmOperation::Distribution`。使用 `DynEngineBackend` 时，Decision 输入是一个 Map，必填 `state` 和 `event`，其值为非空文本。可选 `input` 和 `context` 是 Map，缺省为空。可选 `inference_budget` 只覆盖明确提供的字段。兼容字段 `budget` 不能和它同时出现。普通 FSM 节点仍从配置读取状态、事件、上下文和预算，从节点输入读取业务字段。两种入口都在 Actor 适配器完成类型转换。

联合状态上限同时受 `max_samples`、编排剩余步骤、FSM 推断预算和目标端配额约束。一次事件的直接计算与后续自动迁移共享上限，belief 推演的不同状态和事件也共享同一个总额。服务端同时处理 `maxRvSupport`、`expandAutoSteps` 和 `maxAutoIterations`。旧服务仅理解部分字段，依赖这些限制的部署应同步升级。

精确路径按实际 `joint_states_evaluated` 回填 `samples`，seed 保留为调用身份，精确分布计算不抽样。客户端校验来源状态、事件、评估数和概率质量。精确分数要求分母为正、分子不超过分母，且能无损投影为有符号整数。精确分布的有理数之和必须等于 1。近似分布按绝对误差 1e-9 校验。重放摘要包含租户、机器标识、声明的定义版本、策略元数据、参数、预算与结果，前缀为 `fsm-distribution:v1:`。该摘要不能代替服务端对实际加载版本的证明。

[进程复验](../../docs/progress/evidence/orchestration-decision-fsm-probability-d32f8a0b.json)覆盖独立 mTLS 服务重启、清空网关缓存后重算、断网后重新打开幂等账本、同键策略版本变化拒绝。

### 图节点注册与恢复

`parrot_decision_runtime::DecisionProfile::node_kind()` 给出注册键。按下表将执行器写入 `NodeRegistry`。绑定概率后端后，已有规则节点仍执行确定性规则。

| Profile | 注册键 | 执行器 | 输入与输出 |
| --- | --- | --- | --- |
| `DeterministicRule` | `decision.rule` | `DecisionNodeExecutor` | 按规则表求值，可含解释 |
| `StatelessProbabilistic` | `decision.probability` | 绑定概率 backend 的 `DecisionNodeExecutor` | 原始节点输入交给概率后端，输出带计费和回放字段的 Map |
| `StatefulFsm` | `fsm.actor` | `FsmNode` | 使用 FSM 操作信封、实例和事件标识 |

概率节点版本匹配规则版本，配置 Map 只接受 `policy_id`、能表示为 `u32` 的正整数 `max_samples` 和可选的非负整数 `seed`。负数、零、超过 `u32::MAX` 的整数以及其它值类型在 backend 派发前都返回 `invalid probability max_samples`，不会被静默转换为零，也不会产生后端调用。样本预算受父级剩余步骤限制，传给后端的截止时间取父级、节点超时和剩余墙钟预算的最早值。结果字段为 `distribution`、`seed`、`samples`、`probability_digest`、`policy_id`、`policy_version`。输出 Schema 应覆盖整个 Map。回归见[严格样本入场收据](../../docs/progress/evidence/orchestration-decision-probability-max-samples-20261227.json)。

[图节点验收](../../docs/progress/evidence/orchestration-decision-graph-45403fc9.json)使用真实 InlineRuntime、内存检查点和可控测试后端。中断或回执未知时读取持久化的 ActiveNode，调用 `DecisionNodeExecutor::reconcile_probability_node`。新时限仅用于查询。校验节点身份、策略版本、原操作号和结果后，将返回值和操作号交给 `resume_from_checkpoint_with_resolution`。未确认时保留检查点。独立 mTLS 进程的验证见下节。

### 概率回执丢失与对账

调用方持久化原始 `ProbabilityRequest`、租户、request id、幂等键、策略版本、种子、预算、重放身份及绑定的机器与定义版本。收到 `OutcomeUnknown` 时只调 `DecisionProbabilityBackend::reconcile_probability_with_context`。可以换追踪号，并为查询设置有效的新时限。保留请求身份和原入场预算。禁止把未查到回执解释为未执行。

| 情形 | 客户端行为 | 服务端约束 |
| --- | --- | --- |
| 无本地派发意图、原租约仍有效或未实现对账 | 保持 Unknown | 不触发引擎 |
| 原租约到期且派发意图匹配 | 取得恢复租约并查询业务账本 | 根据认证上下文授权租户并核对机器与定义版本，只调用 `DurableFsmBackend::lookup_terminal` |
| 无结果、结果未知、回执缺号或错号 | 保留原操作号，释放本次查询租约，可继续对账 | 不发起计算，不写查询结果 |
| 完成且回执匹配 | 校验显式种子、样本数、重放摘要和输出格式，持有有效令牌才能提交 | 同租户、同操作、同请求摘要，返回原回执 |
| 同键改变输入或策略版本 | 拒绝，不复用其他请求的结果 | 保持原账本 |
| 客户端已提交终态 | 重开文件账本后可离线重放 | 无须联网 |

[在途故障验收](../../docs/progress/evidence/orchestration-decision-fsm-recovery-7ad875cf.json)覆盖本机独立进程的两种故障。服务端持久化派发意图后、计算前退出，客户端只能得到 Unknown。服务端提交完成后、发送回执前退出，两名并发恢复者中至少一名取得终态，服务端只收到一次查询。两种情形均只有一次执行派发。仍需跨主机 fencing 和真实业务授权验证。

#### 跨主机恢复概率计算

在 Linux 与 macOS 检出相同提交。Linux 主机需支持 SSH 本地套接字转发、Docker 和 Python 3.10 以上版本。先在 Linux 构建，再在本机传入 Linux 测试程序的绝对路径。

```sh
cargo test --locked --manifest-path integration/parrot-fsm-process-orchestration/Cargo.toml --lib --no-run
python3 -B tools/orchestration_handoff.py --case fsm --host "$HOST" --port "$PORT" --image "$IMAGE" --remote-bin "$FSM_TEST" --cycles 4
```

每轮生成独立的临时 CA，派发与接管使用不同的客户端证书。远端只接收该角色的客户端凭据与 CA 证书，写入容器内存目录。目标私钥留在本机。两个连接分别用于 FSM 的双向 TLS 及 Durable 服务，后者由 SSH 隔离。
控制器等待 61 秒，覆盖 60 秒幂等租约，在原文件目录重启两个服务。接管端先检查普通重试仍然返回 Unknown，再检查策略版本不一致时拒绝对账。随后以新 trace 查询原操作。

[概率 FSM 双机验收](../../docs/progress/evidence/orchestration-fsm-handoff-a96b1a48.json)中，4 轮调用次序均为 dispatch、entered、lookup。目标提交后以 72 退出时，新主机得到原样本数 1、种子 41 和重放摘要，断开 FSM 连接后仍可从客户端幂等服务读取结果。计算前以 71 退出时，目标无终态，接管者保留 Unknown。此处验证两客户端主机轮换及原机重启，生产 CA、存储多副本和业务授权仍需另验。

FSM backend 明确返回 `unknown=true` 时，适配器返回结构化 `DecisionError::OutcomeUnknown`，其中保留 retryable 标志和 operation id，不能降级为普通 `DecisionError::Probability`。节点执行器把规则冲突、预算耗尽、Schema 不匹配和 backend Unknown 统一写成 `NodeOutcome::Unknown` 检查点，operation id 固定为 `run_id:step_id`，Runtime 不得自动重试或伪装成成功。

如果 FSM backend 能生成完整的 definition/snapshot/RNG 记录摘要，应通过
`FsmResponse.replay_digest` 返回。Decision 优先使用这个摘要生成
`ProbabilityResult.replay_digest`，只有兼容 backend 未提供时才使用请求侧 replay identity。

FSM 节点收到 backend 的 `Cancelled` 必须映射为编排层的 `NodeError::Cancelled`，不能降级为普通 executor failure。这样 Runtime 不会因为取消触发重试，也不会把主动取消误写成 Unknown。backend 明确接受操作但无法确认完成时才返回 `FsmResponse { unknown: true }`，由节点保留 operation id 并进入 Unknown 检查点。

如果调用方 cancellation 在 backend future 仍在途时胜出，适配器无法证明请求从未被接纳，必须返回稳定 operation id 的 `NodeOutcome::Unknown`，由恢复流程先 reconcile 再决定新 generation。只有 backend 在接纳前明确返回 `FsmAdapterError::Cancelled` 时才返回 `NodeError::Cancelled`。

需要恢复和幂等时，用 `DurableFsmBackend` 包裹具体 `FsmBackend`，并注入编排层的
`IdempotencyStore`。它按 tenant、machine 和 operation key 建立 fencing lease，成功响应以
明确的 bytes projection 保存并在重启后重放。已有 worker 持有 lease 时返回 Unknown，backend
已经接受但仍未知的初次响应不会释放 lease，从而避免恢复期间重复外部 effect。恢复 worker
的 `reconcile` 在本轮仍为 Unknown 时会释放自己的恢复 lease，让下一轮对账可以继续推进。

调用后端前，`DurableFsmBackend` 先以独立的 fencing lease 落盘 `fsm-intent:v1` 记录。
摘要包含命名空间、租户、机器、定义版本、操作、实例、幂等键、输入和 metadata。
trace/span、请求时限和剩余预算允许变化。业务参数必须放在输入或 metadata 中，
不得把会影响执行结果的随机种子藏在追踪字段中。

- 已有执行记录但无结果时，后续 execute 即使等到租约过期也只返回 Unknown。
  调用 reconcile 查询外部账本，只有已知终态可提交。实际未执行但无法确认的请求也需要对账。
- 不同输入复用幂等键时拒绝。旧版已有终态但缺少执行摘要时，读取返回 Unknown。
  迁移前停止旧写入方并核对历史操作，未确认前不得换键重发。保留期需覆盖执行记录和结果，
  不允许单独清理其中一项或在同一命名空间混跑旧版 worker。
- 存储必须提供非空令牌和原子 claim/put，外部后端也需要业务幂等账本。
  单机验证不覆盖多机分区、外部效果与 outbox 的事务提交。
长执行 operation 可以配置半 TTL 自动续租，并在 terminal response 提交前再次执行 fencing
renew。续租失败时保留 Unknown，不能把未写入 durable store 的结果报告为成功。
执行与对账调用直接驱动续租。中断 future 时停止续租，原租约自然到期。

[原始失败](../../docs/progress/evidence/orchestration-workspace-fsm-lease-9176496c-fail.json)发生在 10 ms 的测试租约下。旧场景在调用开始后固定等待 15 ms，不能证明持有者已经入场或仍在执行。现使用后端信号同步，测试租约为 1 秒。持有者执行期间跨过最初到期点，再直接检查存储层不能授予第二份租约，随后通过第二个客户端验证 Unknown。释放后验证终态、执行次数和重放一致性。反向场景刻意阻塞续租超过租期，要求返回 Unknown 且没有终态写入。测试参数不改变生产配置。见 [20 轮复验](../../docs/progress/evidence/orchestration-fsm-lease-abce55d8.json)。
接管后调用 `FsmBackend::reconcile` 查询业务账本，缺少终态时继续保留 Unknown。
持久化结果写入失败也返回 Unknown，禁止将其作为普通失败重发。见[中断后恢复测试](../../docs/progress/evidence/orchestration-fsm-drop-8cc5755a.json)。
该 wrapper 不替代
FSM 自身的 snapshot persistence，也不把 JSON projection 变成权威 FSM Datum。跨主机部署必须
把 `IdempotencyStore` 映射到 PostgreSQL 或公司 Durable Service，并补充崩溃窗口和 fencing 证据。

仓外 `integration/parrot-fsm-process-orchestration` 已补充独立目标进程的 conformance。
目标使用 `parrot-fsm-core::FilePersistence` 保存实例 snapshot，重启后核对恢复的
`current_state` 和 `version`，并由新 source 使用同一 CA 签发的新客户端证书重新建立
mTLS 连接。收据为 `orchestration-fsm-process-durable-rotation-20261226`。这只证明仓内
reference backend 的状态恢复和客户端换证流程，不关闭生产跨主机 fencing、in-flight
crash reconciliation、effect/outbox 或 CA/KMS 密钥生命周期门禁。

使用 `FsmOperation::Distribution` 做一次性概率策略。需要 transition、belief、simulate 或 replay 时使用 FSM 节点，并保留 definition digest、snapshot version、RNG record 和 operation id。

### 时序状态在多个进程间恢复

#### FSM 读取、重试与查账

Decision 的 FSM 时序桥接器区分实时状态查询和有副作用的 CAS。实时读取走 `FsmBackend::load_temporal`，Durable 后端直接读取底层状态，不把快照存成永久回执。独立写入各有操作号，显式重试由调用方绑定原操作号。

1. 用 `FsmTemporalStateBridge::load` 读取当前状态，在副本上调用 `TemporalRule::apply`。拒绝时不更新。冷却时间使用受检时间差，时间倒退或剩余等待超出时间戳范围时仍然拒绝。
2. 需要幂等恢复时使用显式上下文，在派发前持久化租户、请求号、状态键、预期序号、拟提交状态、重放摘要和本次写入独有的 `idempotency_key`。同一次重试不得变更这些字段。策略默认上下文的固定键不适合连续提交不同版本。
3. 调用 `compare_and_set`。返回 false 时重新读取快照，不沿用失败的写入键提交新提案。无上下文的 `AsyncTemporalStateStore` 每次写入均使用新的操作号，适合独立竞争者。需要在崩溃后查账的宿主应在写入前选用显式上下文。
4. 回执不确定时用原始参数调用 `reconcile_compare_and_set(key, expected_sequence, &state, &context)`。允许在派发期限之后查询原账本。缺失、错误归属或格式不符时保持未知，禁止重复派发。后端需实现只读 `reconcile` 或有可验证的持久化回执。

原生时序 CAS 已完成 macOS arm64 和 Linux x86_64 客户端之间的双向接管验证。服务端与账本按原目录重启。客户端等待真实租约过期后切换编码，重试仍保留原意图，变更拟提交的计数会被拒绝。只读查账在两轮提交后找回回执，在两轮提交前保留未知结果，每轮只收到一次转换请求。 〔[T37-10.59](../../docs/progress/evidence/orchestration-decision-temporal-handoff-0ea1a705.json)〕

复验使用 `tools/orchestration_handoff.py --case fsm-temporal`。两端使用同一提交构建的独立进程测试程序，远端容器需包含 Python 3。完整命令见编排教程。该测试覆盖客户端换机和目标进程重启，存储服务切换与生产证书轮换须分别验收。

父截止时间包括时序读写后端和客户端账本等待。调用方丢弃 Future 时，阻塞线程在下一次远端操作前检查接收端。已发送的转换仍可能提交。原操作号、租户、机器版本、状态键、预期序号和拟提交内容必须在首次尝试前固定，接管时可以更新追踪标识。 〔[T37-10.58](../../docs/progress/evidence/orchestration-decision-temporal-process-3e6170fd.json)〕

同机独立进程验收使用双向 TLS。目标进程在提交前退出时，查不到回执，状态仍为空，保留未知结果。提交后退出时，新进程从原快照读取回执，客户端写入文件账本后仍可离线核对。两种场景都检查目标仅收到一次转换请求。运行 `cargo test --locked --manifest-path integration/parrot-fsm-process-orchestration/Cargo.toml temporal_process` 复验。

使用真实 Actor 时，服务端启用 `parrot-orchestration-fsm-adapter/actor`，通过 `temporal_machine("windows")` 构建专用状态机。默认内存模式适合短生命周期。重启恢复应在构建前调用 `.persistence(Arc::new(FilePersistence::new(root)))`，同一机器重启时复用目录。将编译后的机器定义版本交给客户端，普通订单状态机无法直接替代该定义。 〔[T37-10.57](../../docs/progress/evidence/orchestration-decision-temporal-actor-cc43d8bf.json)〕

客户端用 `DynEngineBackend::new(Arc::new(client))` 封装对应的 `RemoteFsmClient`，交给 `FsmTemporalStateBridge`。首次读为空时以预期序号 0 提交序号 1。冲突返回 `false`，重新读取并计算下一次独立更新。回执丢失时保留旧操作号和拟提交内容，只调用 `reconcile_compare_and_set`。默认原生去重窗口为每实例 256 条，回执被淘汰或请求内容不同都不能确认成功。需要更长追溯期时在前端配置持久化的 `DurableFsmBackend`，并保留原意图和结果。未确认的请求禁止换号重发。

执行 `cargo test --locked -p parrot-orchestration-fsm-adapter --lib -- temporal_tests::`。观察 16 个写入者竞争序号 0，只有一个成功。打开文件账本重试同一写入后，过期上下文只能通过查账读取原回执，业务执行计数仍为 1。更换租户时无法取得该回执。 〔[T37-10.56](../../docs/progress/evidence/orchestration-decision-temporal-cas-29e23ed7.json)〕

`TemporalRule::apply` 在 sequence 或 count 溢出时返回错误，三个状态字段均保持原值。
用读出的 sequence 执行 CAS，只接受精确加一。竞争失败后重新加载最新状态并再次评估规则。
本地文件实现和事实快照、缓存共用按键的操作系统文件锁，等待约 5 秒后报错。
进程崩溃时系统释放描述符。请保留 `.lck` 文件，避免正在等待的写入者与后来的进程锁到不同文件。

升级前先停止同一目录下的旧版写入者，核对旧 `.lock` 的所有者已退出后再归档旧锁。
遇到遗留标记时新版拒绝写入。禁止混跑两代文件锁。跨主机部署需使用支持共享 CAS 的后端。

执行 `cargo test --locked -p parrot-decision-core temporal_state_process_recovery_and_contention`
可复验持锁退出、8 个子进程争抢同一版本及状态重新加载。见[同机验收记录](../../docs/progress/evidence/orchestration-decision-temporal-process-4daa73a7.json)。

#### 两台主机接管同一时序窗口

`DurableTemporalStateStore::new(store, tenant, scope)` 实现 `AsyncTemporalStateStore`。底层必须同时实现 `CheckpointStore` 和 `AtomicDurableStore`，并按应用、运行时和租户授权，允许多个 run ID。scope 可以选用稳定的策略标识和窗口版本。键由租户、scope、业务键三元组规范编码后取摘要，命名空间与审计游标隔离。

1. 用 `load` 读取时序状态。只有不存在时才用默认状态，损坏的内容、版本或 fencing token 必须报错。
2. 在读到的副本上调用 `TemporalRule::apply`。拒绝时不要写入。允许时传入旧序号和新状态执行 `compare_and_set`。新序号必须精确加一，范围为 1 到 i64::MAX。
3. 成功后才使用新状态。返回 false 时先重读再判断。遇到 `OutcomeUnknown` 保留请求 ID，先只读对账。相同的计数不能证明某一业务请求已提交，需要业务幂等账本确认归属。不要直接重新执行动作。

两端编译独立工程中的 contract 测试，远端需将 Linux 可执行文件置于 Docker 可读路径。在本地仓库根目录执行：

```sh
python3 tools/orchestration_handoff.py --case temporal --cycles 8 \
  --host "$SSH_HOST" --remote-bin "$REMOTE_CONTRACT" --image "$RUST_IMAGE"
```

[双机记录](../../docs/progress/evidence/orchestration-temporal-handoff-7334f091.json)覆盖提交后丢回执、服务重启、旧版本拒绝、冷却时间 49/50 ms 边界和两个请求竞争同一序号。两台主机轮流接管，竞争请求从恢复端发起。验证环境使用一个本地文件服务及 SSH 转发。多副本切换、公司 RPC 和业务身份对账仍需独立验证。

## 绑定状态组件

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_GUIDE.md)。

FSM 通过 `parrot-orchestration-fsm-adapter` 接入 Decision。推荐依赖方向如下：

```text
parrot-orchestration-core
        |
parrot-orchestration-runtime
        |
parrot-orchestration-fsm-adapter
        |
parrot-fsm-core / parrot-fsm-actor
```

纯规则和轻量状态机使用 `parrot-fsm-core` 的内存节点。需要 mailbox、监督、远程 Worker 或 federation 时使用 `parrot-fsm-actor`，并通过共享或 dedicated Parrot Runtime 选择故障域。

FSM 也可以脱离 Decision 作为独立 Parrot 组件使用。此时业务 Actor、Workflow、Agent
或 Scheme 宿主直接调用 FSM 的 definition、instance、transition、distribution、
belief、simulate、replay 和 lifecycle API。独立运行不改变 tenant、capability、
budget、deadline、generation、幂等和 Durable 约束。

FSM 节点类型包括：

- `fsm.transition` 执行状态转移并提交 snapshot。
- `fsm.evaluate` 只评估规则，不改变状态。
- `fsm.distribution` 返回单步精确或近似概率。
- `fsm.belief` 对事件序列执行 belief-state 推演。
- `fsm.simulate` 执行有界 Monte Carlo。
- `fsm.replay` 验证完整 DecisionRecord。
- `fsm.actor` 通过 Actor adapter 访问远程 FSM。

节点输入和输出统一使用 `OrchestrationValue` 和 `SchemaDescriptor`。FSM 的 `ContextMap` 只作为适配层内部表示。Media、Bytes、Reference 和 Symbol 必须使用 tagged value 或 external reference，禁止隐式变成字符串。Scheme datum 是第一性 Schema，JSON Schema 子集只用于兼容交换。

生产使用时必须同时配置 machine id、definition version、generation、预算、deadline、取消、tenant、capability 和 idempotency key。FSM action 先写 effect intent，再由 Durable outbox 执行。CAS 冲突、Actor 超时和外部未知结果都不能自动重放副作用。

新 action 实现使用 `FsmEffectIntent::action_output`。给父上下文授予具体动作权限，在候选上调用
`stage_fsm_transition`，把返回的事务交给 AtomicDurableStore。若提交成功，再通过
`FsmEffectPublisher` 发布并核对回执。恢复用 `recover_fsm_transition`，下游必须提供
按 operation id 的只读查询。参阅 [Decision 运行说明](../../docs/PARROT_DECISION_ENGINE.md)。

`FsmNode` 在后端 admission 前检查取消句柄和父级 deadline。已取消请求返回
`NodeError::Cancelled`，已过期 deadline 返回稳定 operation id 的 `Unknown` 检查点。后端
已经接纳后的取消竞态仍按 Unknown 处理，并由 `DurableFsmBackend::reconcile` 对账。回归
证据为 `orchestration-fsm-cancel-deadline-admission-20261226`。

FSM 的概率和资源边界需要特别设置。完整整数区间、极大 Poisson lambda、极大 Binomial n、NaN evaluator、过深 guard 和过大 inference support 都必须返回预算错误。Replay 必须校验 definition digest、snapshot version、RNG、seed、draw 数量和 probability digest。

适配器的最小节点接入使用 `FsmNode::new(Arc<dyn FsmBackend>)`。后端可以由
`FnFsmBackend` 包装 `parrot-fsm-core::StateMachineEngine`，也可以在启用 `actor`
feature 后包装 `parrot-fsm-actor::DynFsmEngine`。节点配置至少包含
`operation`、`machine_id` 和 `definition_version`，适配器会自动加入 run、trace、tenant、
deadline、budget 和 idempotency key。未知结果返回 `NodeOutcome::Unknown`，不会自动重试。

仓库提供独立的真实 Actor consumer fixture，位于
`integration/parrot-fsm-orchestration`。它启动 `ThreadActorSystem` 和
`FsmServiceActor`，再经 `RemoteFsmClient`、`DynEngineBackend` 和 `FsmNode` 执行 JSON
与 `+datum` 请求，并验证重复 event id、结果投影和缺失实例错误。运行方式如下：

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 RUSTFLAGS='-C debuginfo=0' \
  cargo test --manifest-path integration/parrot-fsm-orchestration/Cargo.toml \
  --locked --all-targets --no-fail-fast
```

这个 fixture 证明本机真实 Actor 路径。`integration/parrot-fsm-process-orchestration`
进一步启动独立目标进程，使用真实 TCP mTLS，重启后重新加载
`parrot-fsm-core::FilePersistence` snapshot，并让重连 source 使用同一 CA 签发的新
客户端证书。它核对恢复后的 `current_state` 和 `version`，同时验证 event-id reply
ledger 的幂等回放。该夹具证明仓内 reference backend 的多进程恢复和客户端证书滚动，
不证明生产 CA 分发、跨主机 fencing、in-flight crash reconciliation、Durable outbox
或长稳门禁。CI 的 `fsm-orchestration-contracts` job 会在 Linux 和 macOS 运行测试及
严格 Clippy，生产发布仍需独立 federation、Durable Service 和故障注入门禁。

`+datum` Wire 不得丢失 exact rational。远程调用必须带 request id、trace、deadline、取消、tenant、capability、generation 和 replay nonce。Federation 的生产验收要使用独立进程和真实网络，进程内 duplex 只适合 codec 测试。

Scheme bridge 必须拒绝负 timeout，限制加载文件大小，使用 bounded continuation queue，并传播取消和 Unknown outcome。固定 30 秒超时不能替代调用方 budget。

Decision 的概率能力采用单一概率语义。普通 Decision 仍以确定性规则、评分、排序和
解释为默认。需要一次性带权选择时使用 `StatelessProbabilistic` profile，由
`DecisionProbabilityBackend` 调用 FSM 的有界分布和 seeded/replay RNG。需要状态转移、
belief、Monte Carlo 或精确概率时使用 `StatefulFsm` profile。Decision 不维护第二套
分布实现，避免权重、seed、replay 和预算在两个引擎之间产生差异。

代码层面通过 `DecisionNodeExecutor::with_probability_backend` 绑定
`parrot-orchestration-fsm-adapter::FsmProbabilityBackend`。编排调用应使用
`evaluate_probability_with_context`，把 tenant、request id、trace/span、deadline、外层
budget、幂等键和 replay digest 一起传给 FSM。backend Unknown 会返回带 operation id 的
`DecisionError::OutcomeUnknown`，节点 Unknown 会固定为 `run_id:step_id`，这两种情况都
必须等待 reconcile/resolve，不能自动重试。

概率对账使用 `DecisionProbabilityBackend::reconcile_probability_with_context`。保持原始请求、租户、预算、版本、种子与操作号，按[概率对账矩阵](../../docs/PARROT_DECISION_ENGINE.md#概率回执丢失与对账)处理结果。未确认终态时，`retryable` 仅允许再次查询。

图内调用请选择 [DecisionProfile 和注册键](../../docs/PARROT_DECISION_ENGINE.md#图节点注册与恢复)，按 `decision.probability` 注册执行器。恢复时使用检查点里的 ActiveNode 调用 `reconcile_probability_node`。

### FSM Core 的 WebAssembly 编译

在仓库根目录使用已安装对应目标的 Rust 工具链运行：

```sh
cargo check --locked --target wasm32-unknown-unknown -p parrot-fsm-core -p parrot-orchestration-core
cargo check --locked --target wasm32-wasip1 -p parrot-fsm-core -p parrot-orchestration-core
```

`wasm32-unknown-unknown` 上的 `OsRng` 通过 `getrandom/js` 取得宿主随机数，浏览器需提供 Web Crypto 和相应的 JavaScript 绑定。WASI 使用原有系统接口。不要用固定种子代替生产随机源。无 JavaScript 的裸 Wasm 引擎、系统时钟、文件锁和并行模拟在目标宿主上的实际行为需单独验收。

评分或评级是确定性业务结果，概率是分布或不确定性结果。应分别记录 `score`/`rating`
和 `distribution`/`sample`，不能把评分字段当作概率字段恢复。

### Durable 幂等结果的保留期

`DurableRuntime` 在重放结果前先读取原始运行的检查点，校验运行 ID、流程 ID 与版本。
请确保检查点的保留时间覆盖关联的幂等键。只有缓存结果而找不到检查点时，运行时无法
验证结果归属，会返回 `NodeFailed`。流程或版本不一致时返回 `CheckpointFlowMismatch`。
同版本同幂等键的重试仍复用原始运行结果。部分恢复产生的快照不能充当最终输出。

启用自动续租后，丢弃调用 future 会停止后台续租，剩余租期内其他执行者仍需等待。
租约过期只允许重新竞争所有权。产生外部副作用的未决节点仍须先对账。

## 组件边界与验收设计

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md)。

Parrot FSM 是 Decision 应用的确定性和概率状态组件。它负责状态转移、概率分支、精确概率推演、随机采样、确定性回放和状态机生命周期。它不承担通用编排 Runtime 的职责，也不替代 Workflow 的 Activity、Timer、WaitEvent、HumanTask、Subflow 或 Compensation。

编排层采用以下依赖方向：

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

`parrot-orchestration-fsm-adapter` 是唯一允许 Decision 应用直接依赖 FSM 的适配层。应用代码不能直接把 FSM persistence、Actor registry 或 Wire codec 当作编排公共 API。这样可以保持 FSM 的独立演进，也可以让同一个 Decision 节点在纯内存、共享 Actor Runtime 和 dedicated Actor Runtime 中运行。

#### FSM 作为独立 Parrot 组件

FSM 不依赖 Decision 才能运行。独立形态由 `parrot-fsm-core` 和可选的
`parrot-fsm-actor` 组成，可被 Parrot 服务、Workflow、Agent、其他业务 Actor 或
Scheme 宿主直接调用。它可以提供 Actor-per-Instance、聚合 Service Actor、远程
Worker 和 federation endpoint。独立 FSM 的公共操作包括 definition publish、
instance create、transition、evaluate、distribution、belief、simulate、replay、
snapshot、pause、restore 和 lifecycle admin。

独立形态仍然必须固定 machine id、definition version、generation、tenant、capability、
budget、deadline、cancellation 和 idempotency key。生产副作用必须经过 effect intent、
outbox 和 effect ledger。直接使用 `InMemoryPersistence` 只允许开发和单进程测试，不能
作为独立生产服务的恢复依据。

#### Decision 的概率规则边界

Decision 需要一个面向业务的非确定性策略入口，但不应再实现第二套概率引擎。Decision
的概率策略分为三个 profile：

| Profile | Decision 负责 | FSM 负责 |
|---|---|---|
| `DeterministicRule` | 规则、评分、排序、冲突和解释 | 不参与随机选择 |
| `StatelessProbabilistic` | 声明候选、权重、策略版本和业务解释 | 分布、seed、采样、预算和 replay |
| `StatefulFsm` | policy admission、权限、输入输出 Schema 和应用组合 | 状态转移、belief、simulation、snapshot 和概率回放 |

Decision Runtime 对外可以暴露以下稳定接口，具体概率实现只能来自注册的 backend：

```text
pub trait DecisionProbabilityBackend: Send + Sync {
    async fn evaluate(
        &self,
        policy: ProbabilisticDecisionPolicy,
        input: OrchestrationValue,
        ctx: DecisionContext,
    ) -> Result<ProbabilisticDecisionResult, DecisionError>;
}
```

默认 backend 通过 `parrot-orchestration-fsm-adapter` 调用 `parrot-fsm-core` 的有界
概率能力。若只需要一次性带权选择，adapter 可以创建 ephemeral、无持久状态的 FSM
评估；若需要多步状态、belief 或 simulation，则必须绑定真实 FSM instance。Decision
不能隐藏系统随机数、无版本概率表或绕过 FSM replay contract。

评分、评级和概率必须分开建模。评分是确定性业务输出，使用 `score`、`rank` 和
`rating_level` 等字段。概率使用 `distribution`、`sample`、`seed`、`draws` 和
`probability_digest` 等字段。两者不能互相转换后继续用于审计或恢复。

FSM 适配器至少提供以下节点类型：

| 节点 | 作用 | 默认执行 Profile |
|---|---|---|
| `fsm.transition` | 创建实例、输入事件、执行一次或多次状态转移 | `Inline` |
| `fsm.evaluate` | 只评估可用规则和决策，不提交状态 | `Inline` |
| `fsm.distribution` | 返回一个事件的精确或近似下一状态分布 | `Inline` |
| `fsm.belief` | 对事件序列执行 belief-state 推演 | `TokioTask` 或受控 CPU pool |
| `fsm.simulate` | 执行有界 Monte Carlo 计划 | 受控 CPU pool |
| `fsm.replay` | 使用完整 DecisionRecord 做只读回放 | `Inline` |
| `fsm.actor` | 通过 `parrot-fsm-actor` 访问远程或 Actor-hosted FSM | `ParrotActor` |

每个节点必须声明 input schema、output schema、FSM machine id、definition version policy、timeout、预算、capability、幂等策略和副作用等级。节点输出必须包含 `machine_id`、`definition_version`、`instance_id`、`snapshot_version`、`transition_id`、`decision_record` 或 `belief_report`，不能只返回最终状态字符串。

取消竞态必须按接纳不确定性处理。`FsmNode` 的后端 future 被取消时，适配器不能仅凭
future 被 drop 就断言 FSM 没有接纳请求。取消句柄赢过在途 backend 时返回稳定 operation id
的 `NodeOutcome::Unknown`，恢复逻辑先 reconcile FSM instance，再决定是否建立新的
generation。只有后端在接纳前明确返回 `FsmAdapterError::Cancelled` 时，才映射为
`NodeError::Cancelled`。这条边界由 `orchestration-fsm-cancellation-r2-20261225` 回归固定。

本机真实 Actor 路径由外部 consumer fixture
`integration/parrot-fsm-orchestration` 验证。fixture 启动 `ThreadActorSystem` 和
`FsmServiceActor`，通过 `RemoteFsmClient` 的 JSON/`+datum` Wire 进入 `DynEngineBackend`，
覆盖 tagged projection、重复 event 幂等和缺失实例错误。该门禁不替代独立远程进程、
TLS/mTLS、断线重连、跨主机 fencing、Durable effect/outbox 或长稳验收。

### FSM 能力和边界

当前 FSM 能力包括：

- 确定性快路径和按 priority 排序的 transition rule。
- Bernoulli、Categorical、DiscreteUniform、Binomial、Geometric、Poisson、Uniform、Normal、Exponential、Beta、Conditional 和 Dynamic distribution。
- 多随机变量依赖 DAG、逻辑 guard、分支权重、remainder policy 和 context binding。
- exact rational、step distribution、belief evolution、Monte Carlo、seeded RNG、derived RNG 和 replay RNG。
- instance snapshot、CAS、event id 去重、pause、restore、reopen、timeout、entry、exit、during、transition action 和 fail-stop diagnostics。
- Actor-per-instance、聚合 Service Actor、JSON/Wire 1.0、`+datum`、远程客户端和基础 admin lifecycle。
- L0/L1 Scheme DSL、Scheme SPI、Scheme host library、异步 continuation 和远程 FSM reference。

FSM 明确缺少以下通用编排能力，这些能力必须由 Orchestration、Workflow 或 Agent 提供：

- 通用图调度、并行 Join、节点级 stream、WaitEvent、HumanTask、Subflow 和 Compensation。
- EventStore、CheckpointStore、LeaseStore、TimerStore、outbox、worker lease 和未知结果对账。
- Provider、MCP、Session、LLM streaming、工具审批、文本/语音/图片/视频消息策略。
- 多租户身份、跨节点认证、服务发现、生产级 deployment record 和跨版本 migration。

FSM 不能直接替代 LangGraph、Temporal 或 Agent runtime。它的优势是 Parrot 原生 Actor 适配、Rust 类型安全、精确概率和 Scheme 双向互操作。它在编排平台中承担 Decision 的状态决策职责。

### 值、Schema 和版本转换

FSM 核心使用 `FsmContext`、`ContextMap` 和 `InputMap`。编排层使用 `OrchestrationValue` 和统一 `SchemaDescriptor`。适配器必须建立显式转换表：

| OrchestrationValue | FSM 表示 | 处理规则 |
|---|---|---|
| Null、Bool、Integer、Number、Text | JSON scalar 或 `RvValue` | 保持类型和数值范围，拒绝非有限浮点 |
| List、Map | `serde_json::Value` | 限制最大深度、元素数和字符串长度 |
| Bytes | Byte array 或受控 external reference | 不能隐式转换成 UTF-8 文本 |
| Media | URI、metadata 和受控摘要 | FSM Core 不读取媒体内容，媒体访问由 Agent capability 控制 |
| Reference、Symbol | 显式 tagged object | 禁止通过字符串猜测引用类型 |

Scheme datum 是第一性 Schema 来源，JSON Schema 子集只作为兼容投影。JSON 投影必须记录 source schema digest，并保留 tagged value 信息。`+datum` Wire 转换不得把 exact rational 静默转换成 `f64`。无法无损转换时返回 `SchemaConversionFailed`，不能返回近似成功。

FSM instance 必须固定 `machine_id` 和 `definition_version`。编排 run admission 时选择 definition version，恢复、重试、回放和补偿只能使用同一版本。FSM definition 替换需要新的 generation，不能通过覆盖 machine id 让旧 run 看到新定义。

### FSM Core 正确性和资源安全加固

下列项目是 FSM 进入生产 profile 的强制修复项：

| 风险 | 解决方案 | 必测场景 |
|---|---|---|
| 完整 `i64` 区间的 DiscreteUniform 转换为 `usize` | 使用 `u128` support 计算，超过执行预算立即返回 `InferenceBudgetExceeded`，禁止 `usize` 截断和枚举 | `i64::MIN..=i64::MAX`、32 位平台、Wire 请求 |
| Poisson 极大 lambda | 增加 `max_lambda` 和 CPU budget，采样前校验，超限返回结构化错误 | lambda 边界、并发恶意请求、取消 |
| Binomial 极大 n | 增加 `max_trials`，Monte Carlo 与 exact inference 使用统一预算 | `u32::MAX`、预算耗尽、重试 |
| relative weight 语义不一致 | `Weight` 永远按 eligible branch 归一化，`Prob` 才按绝对质量处理，Fail/Stay/Fallback 明确剩余质量 | 权重 `1,1`、guard 过滤、零权重、总和超限 |
| 动态 evaluator 返回 NaN 或无穷 | 所有 evaluator 出口统一执行 finite、非负和上限校验 | 自定义 evaluator、Scheme evaluator、Wire |
| Replay 校验不完整 | DecisionRecord 增加 machine、definition、snapshot、event、rng、seed、draw count、draw kind、probability digest，逐字段校验 | 过期 record、篡改 record、缺失 draw、不同 definition |
| action 与 checkpoint 非原子 | 外部副作用改用 outbox/effect ledger。action 只产生 effect intent，提交成功后由 publisher 执行。执行结果使用 idempotency key | CAS 失败、publisher 重启、重复执行、未知结果 |
| action callback 阻塞 | Core action contract 增加 deadline、取消和 side-effect class。阻塞工作移到受控 pool | 慢 action、取消竞争、超时 |

FSM 的 `PersistenceProvider` 只能作为单实例 snapshot SPI。`parrot-fsm-core::FilePersistence` 是可复现的本机基线，使用 per-instance OS `flock`、临时文件 `fsync`、原子 rename、目录同步和严格 `version` CAS，进程退出时由内核释放锁，支持单机跨重启和多个 worker 进程的恢复。`InMemoryPersistence` 仅允许 `inline-dev` 和 `single-process-test` profile。生产适配仍必须把 snapshot、decision、effect intent 和运行事件映射到 Orchestration Durable 层，FilePersistence 不能替代 PostgreSQL/company service 的跨主机事务和备份策略。

#### 事务化 action 接入

`FsmEffectIntent::action_output` 生成带版本前缀的 FSM 输出。普通业务输出保持原样，
`parrot-fsm-effect:v1:` 前缀为受信 action 保留。禁用动态透传不受信的同前缀输出。
应用在隔离候选上完成转换，禁止先把候选独立发布至共享状态或调用外部系统。
`stage_fsm_transition` 取得候选事务所有权。转换失败、重复、无转换、快照版本或目标状态不符、
上下文与检查点不符、过期、缺少对应的 `fsm.effect.<action>`、外调或字节预算不足均拒绝。
一次性构造成功后，由调用方提交同一个 `DurableCommitRequest`。不得拆成 save、append 和 enqueue。

事件标识取 application/runtime/tenant、run、flow version、node、step、machine、
definition version、instance、snapshot version 组成的有序元组摘要。每条意图的业务操作 ID
再绑定输出中的意图顺序。每次重试沿用同一身份。检查点与事件流保存相同的
`DecisionEvaluated`，包含快照、完整转换结果及 RNG decisions、操作 ID 清单、计费后预算。
恢复使用 `recover_fsm_transition` 从已授权的受信事件流取回记录。CAS 失败丢弃候选。
提交回执未知时用同一业务作用域查询检查点和事件流，未确认之前不执行任何外部动作。

`FsmEffectPublisher` 绑定租户和动作。多动作共用 Outbox 时由宿主按可信配置分派，
只把匹配的记录传入对应 publisher。派发前先持久化请求摘要并持有带 fencing 的结果租约。
目标只接收已授权的 tagged payload，必须以 operation id 幂等处理并提供只读对账。
发布后校验回执身份，再写终态，最后由 OutboxDrainer 确认记录。错配回执不缓存为成功。
新动作的结果键使用定长摘要，避免文件后端编码超过单个文件名长度限制，旧 FSM 键保持原格式。

| 故障点 | 恢复动作 |
|---|---|
| CAS 冲突或 fencing 拒绝 | 只允许已提交的一方出现在 Outbox 中 |
| 派发意图已持久化，业务结果未确认 | 保留 Unknown。租约到期后只读查询业务系统，未确认则保留待发项 |
| 结果已写，进程在 ack 前退出 | 恢复终态并补 ack，禁止再次调用外部动作 |
| 动作未获授权、租户错配或新派发超时 | 拒绝派发，等待宿主治理。不得自动提权或扩展 deadline |

[本机收据](../../docs/progress/evidence/orchestration-fsm-effects-32789806.json)
验证内存和文件账本。跨机事务隔离、真实下游身份和长期对账另列。

### Actor、远程和生命周期加固

`parrot-fsm-actor` 适配必须通过 `ActorRuntimeHandle` 调用。现有同步 `FsmWireTransport` 只能作为测试兼容层，生产接口必须提供：

```text
#[async_trait]
pub trait FsmTransport: Send + Sync {
    async fn call(&self, request: FsmRequest, ctx: CallContext)
        -> Result<FsmReply, FsmTransportError>;
    async fn cancel(&self, request_id: &str, reason: &str) -> Result<(), FsmTransportError>;
}
```

请求必须包含 request id、run id、tenant id、machine id、definition generation、deadline、cancellation token、trace context、capability token 和 idempotency key。回复必须区分 completed、rejected、timed out、cancelled、unknown 和 transport failure。

Service Actor 的 FSM 计算不能在 mailbox future 内同步执行。`FsmServiceActor` 将 Wire/FSM
dispatch 放入 Tokio `spawn_blocking`，并在 blocking worker 内保留 trace span，join failure
转为结构化 Actor 错误。重计算必须进入受控 CPU pool，并把 deadline、取消和预算传入 worker。
Actor timer 必须使用与 Core 相同的 `Clock`，不能混用不可控的系统时间。该本机门禁由
`orchestration-fsm-actor-dispatch-20261225` 固定，跨进程调度、远端取消和长稳仍需独立验收。

`DrainGate` 必须支持 `begin_drain`、`finish_drain` 和 generation。组件 drain 只能影响目标 component，不能永久关闭整个 service。deploy、replace、stop 使用 generation fencing，旧 component 不能注销新 component。Admin deployment record、definition digest、phase、generation、lease 和 recovery state 必须持久化。

共享 Actor Runtime 和 dedicated Runtime 都要经过同一个 adapter。Dedicated Runtime 必须具有独立 mailbox、supervision tree、CPU budget、failure domain 和 shutdown barrier。

### Wire 和 Federation 安全

Wire 1.0 继续支持 JSON 和 `+datum`，但生产 envelope 必须增加：

- caller identity、tenant、application、capability token 和 authorization digest。
- request id、correlation id、deadline、cancellation id、trace parent 和 definition generation。
- payload schema digest、maximum depth、maximum string length、maximum collection size 和 maximum total nodes。
- replay nonce、idempotency key 和 response outcome。

`allowed_machines` 只能作为额外白名单，不能作为唯一认证机制。网络层使用 Parrot transport 的 mTLS 或等价身份绑定。每个 tenant 独立 quota，模拟、精确推演和 instance mutation 使用不同预算。解析失败、权限失败、预算失败和未知结果必须使用稳定错误码。

Federation 验收必须包含真实独立进程、重启、半连接、网络断开、重复 frame、TLS/mTLS、迟到回复和跨版本 negotiation。`tokio::io::duplex` 只允许作为 codec 单元测试，不能作为跨节点生产证据。

### Scheme 双向桥接加固

原生数值路径只接收 i64 精确整数和有限的 Inexact 值，拒绝分数、超范围整数、复数和非有限值。
显式 PortableDatum 路径复用 `render_portable_sexpr` 和 `parse_portable_sexpr`。写入前执行反向解析及 Datum 相等检查，
超过 canonical reader 数值位数、深度、语法节点数或 wire 字节限制时拒绝投影。读取只解析一个纯数据表达式，不执行动态源码。
证据 `orchestration-scheme-exact-4b748ecf` 覆盖 SchemeNode 端到端精确计算。常驻节点及重启节点共用实现，精确数值远端恢复仍待独立验证。

三方评审确认，当前 orchestration Scheme 层存在重复实现和能力降级。生产方案必须把
`interop/scheme` 作为唯一 canonical Scheme host。`parrot-orchestration-scheme-api` 只定义
编排专属的 VM 无关 ABI，`parrot-orchestration-scheme-adapter` 才能依赖
`parrot_scheme` 和 `parrot-scheme-rust` 完成接线。`parrot-orchestration-core`、通用 Runtime
和 Durable 层继续完全不依赖 Scheme VM。

adapter 必须直接复用以下既有能力：

| 编排需求 | canonical 能力 | adapter 责任 |
|---|---|---|
| Scheme 值和精确类型 | `parrot_scheme::Datum`、datum bridge | 只做 `OrchestrationValue` 与 tagged Datum 的显式投影，记录 schema digest，禁止 JSON authoritative payload |
| 不可伪造的 host handle | `HostReference`、`HostType`、`CapabilityRegistry` | 把 run/node/actor/media/continuation handle 绑定到 scope、tenant 和 generation |
| 异步暂停与恢复 | `PendingToken`、resident runtime | 将 token 绑定 request、deadline、budget、capability、flow/procedure version，并接入 Durable continuation store。token 本身不序列化，store 只保存 VM-neutral record 和显式结果 projection |
| VM 生命周期与复用 | `VmTemplate`、`SharedTemplate`、`SchemeActor` | 复用共享模板和 resident worker，禁止每个 call 创建 OS thread/Tokio runtime |
| 权限、文件和资源限制 | canonical host policy、bounded queue、drain lease | 只授予父调用 capability 的交集，并把编排预算和取消传播到 host context |

`parrot-orchestration-scheme-api` 明确不再拥有 `SchemeDatum` 编解码、VM active-call 表、fiber
调度、continuation worker 或 runtime 创建逻辑。现有 `InlineSchemeHost` 作为过渡兼容层保留，标记
deprecated，生产路径不得使用。

FSM Scheme bridge 必须遵守：

1. 所有 timeout 和 completion delay 先解析为有符号整数，负值直接拒绝。
2. `fsm-load-file` 使用 open-after-check、文件大小上限、扩展名白名单和 no-follow policy，避免 TOCTOU。
3. pending continuation 绑定 request id、deadline、budget、capability 和 cancellation token。
4. 不使用无界 pending channel，使用 bounded queue 并在 VM 和 worker 之间传播背压。
5. 30 秒不能作为固定全局超时，超时由调用方预算和 Flow policy 决定。
6. `spawn_blocking` 任务必须登记 operation id。取消后不再提交结果，无法取消的外部操作进入 Unknown。
7. HostReference 只在 scope 内有效，revoke、VM 重启和 generation change 后全部失效。
8. Rust -> Scheme -> Rust 的错误必须保留 error kind、procedure、request id、trace 和 retryability。

Scheme exact rational、Symbol、Bytes、Media 和 Reference 使用 tagged datum。任何有损 JSON bridge 都必须显式标记为 approximate，并禁止用于 replay 或审计结果。

### Admin、Durable 和恢复语义

FSM adapter 不能把本地 snapshot 当作完整 Durable。每个 FSM transition 至少产生：

```text
FsmDecisionEvaluated
FsmEffectIntentCreated
FsmSnapshotCommitted
FsmEffectCompleted
FsmEffectUnknown
FsmTimeoutAccepted
FsmReplayVerified
```

`FsmSnapshotCommitted` 使用 Orchestration Checkpoint CAS 和 fencing token。外部 action 只在 effect intent commit 后由 outbox publisher 执行。publisher 结果为 success、failed 或 unknown。unknown 结果必须阻止自动重放，等待 `resolve(operation_id, outcome)`。

恢复流程如下：

1. 通过 run lease 获取 fencing token。
2. 读取最新 checkpoint 和 event cursor。
3. 校验 machine id、definition digest、generation 和 schema digest。
4. 恢复 FSM snapshot 和未完成 effect intent。
5. 对已完成 idempotency key 返回历史结果。
6. 对 unknown effect 保持暂停，等待显式对账。
7. 继续执行后写入新的 checkpoint、event sequence 和 audit record。

### FSM 测试和验收矩阵

FSM 适配必须加入现有生产化测试矩阵：

| 类别 | 验收内容 |
|---|---|
| Core 单元 | 规则、guard、概率、exact rational、distribution、版本 digest、资源预算 |
| Core 边界 | 全整数区间、NaN、无穷、极大 lambda、极大 n、深 guard、零分支 |
| Decision 集成 | FSM node、RuleSet、policy version、explanation、schema conversion |
| Durable | snapshot CAS、event cursor、effect outbox、unknown、recovery、generation fencing |
| Actor | Thread、Actix、shared、dedicated、ask、tell、stream、cancel、deadline、drain |
| Federation | 独立进程、真实网络、TLS/mTLS、断连、重启、重复 frame、迟到回复 |
| Wire 安全 | tenant ACL、capability、深度限制、quota、replay nonce、idempotency |
| Scheme | 双向调用、continuation、取消、负 timeout、文件限制、exact datum、VM 重启 |
| 平台 | Linux、macOS、Windows native、wasm32-unknown-unknown、wasm32-wasip1 |
| 性能 | deterministic p50/p99、probabilistic、exact inference、Monte Carlo、并发和长稳 |

没有成功证据的 FSM 能力保持“已实现待验证”。通过 Core 定向测试不能替代完整工作区、跨进程 federation、跨语言、压力和发布门禁。

### 发布和文档门禁

FSM crate 必须加入 release inventory、独立 Cargo package 验证、锁文件验证、依赖顺序验证和 crates.io 发布计划。至少包含：

```text
parrot-fsm-core
parrot-fsm-actor
parrot-fsm
parrot-fsm-scheme 或独立 integration package
parrot-orchestration-fsm-adapter
```

发布前必须通过：

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --all-targets --locked --no-fail-fast
cargo doc --workspace --no-deps
cargo package --workspace --locked --no-verify
cargo test --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --locked
```

README、架构文档、使用指南、示例命令和技术设计链接必须在 CI 中执行路径检查。FSM 的 README 不能引用不存在的设计文档。任何发布失败必须保留原始日志、commit、环境和 archive checksum。

## 状态转移的数学模型

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/TECH_DESIGN_11_确定性与概率融合状态机架构与接口设计.md)。

### 确定性状态机默认模型（对标 `merak-fsm`）

一个确定性状态机定义为冻结元组 $M_{\text{det}} = (S, s_0, F, E, T, A_S, \text{ver})$：

- $S$：有限状态集合（支持任意实现 `StateKey` trait 的 Rust `enum` 或字符串 `StateId`；强类型 `enum` 为 Rust 默认推荐，动态字符串 ID 供配置 DSL 与跨语言 Wire 使用）。
- $s_0 \in S$：唯一初始状态；$F \subseteq S$：终态集合（允许多个终态，进入终态后实例自动标记 `COMPLETED`，拒绝后续 `fire` 直至显式 `reopen`）。
- $A_S(s)$：每个状态绑定的生命周期动作列表：`entry`、`exit`、`during`（自环/同态停留可选执行），以及可选 `timeout: Duration` 与 `completion_delay: Duration`。
- $T$：确定性转移规则集合，每条转移包含 `id`、`from`、`to`、`trigger`（`Event(name)` / `Auto` / `Timeout` / `AnyEvent`）、`priority`（数值越小或越大需统一约定，本设计**明确约定：数值越大优先级越高，与 `merak-fsm` 保持一致**，同优先级按声明顺序确定性打破平局）、可选确定性 `guard`、以及有序 `actions`。
- **执行语义**：当收到事件 $e$ 时，按 `(current_state, trigger)` 预索引查找候选规则，按优先级依次求值确定性 `guard`，首个为 `true` 的规则胜出；若无匹配则保持当前状态（`transitioned = false`）。确定性状态下**完全不构造随机域，不调用 RNG**。

### 随机变量模型与条件依赖 DAG（`RandomVarSpec`）

为支持丰富且可验证的概率建模，状态机（或单个转移组）可声明命名随机变量集合 $\mathcal{V} = \{V_1, \dots, V_m\}$，构成有向无环图 $G_{\text{rv}} = (\mathcal{V}, E_{\text{rv}})$。

#### 支持的分布族（`DistributionSpec`）

| 类别 | 分布类型 | 实现值类型 (`RvValue`) | 精确推演支持 | 典型场景 |
| :--- | :--- | :--- | :--- | :--- |
| **离散 · 布尔** | `Bernoulli { p: Prob }` | `Bool(bool)` | 精确（支持有理数） | 抽检命中、故障注入、二选一开关 |
| **离散 · 多分类** | `Categorical { outcomes: Vec<(OutcomeKey, Weight)> }` | `Symbol(String)` | 精确（支持有理数） | 多版本灰度分流、离散风险等级 `low/med/high` |
| **离散 · 计数/整数** | `DiscreteUniform { low: i64, high: i64 }` | `Int(i64)` | 精确（有界区间内） | 随机重试槽位、骰子/抽签 |
| **离散 · 计数** | `Binomial { n: u32, p: Prob }` | `Int(i64)` | 精确（$n \le B_{\text{binom}}$） | 批量试验成功次数 |
| **离散 · 计数** | `Geometric { p: Prob }` / `Poisson { lambda: f64 }` | `Int(i64)` | 截断或蒙特卡洛 | 到达次数、首次成功等待 |
| **连续 · 区间** | `Uniform { min: f64, max: f64 }` | `Float(f64)` | 蒙特卡洛（单变量区间阈值可解析） | 随机退避抖动、置信度采样 |
| **连续 · 统计** | `Normal { mean: f64, stddev: f64 }` / `Exponential { rate: f64 }` / `Beta { alpha: f64, beta: f64 }` | `Float(f64)` | 蒙特卡洛 | 延迟/负载模型、贝叶斯 Thompson 采样 |
| **条件依赖** | `Conditional { given: VarId, branches: Vec<(RvPredicate, DistributionSpec)>, default: Box<DistributionSpec> }` | 依分支输出类型一致 | 若分支均离散则精确 | 贝叶斯网络：给定风控等级后采样人工复核延迟/通过率 |
| **动态上下文** | `Dynamic { evaluator: String, value_kind: RvKind, depends_on: Vec<VarId> }` | 声明的 `RvKind` | 仅当 `evaluator` 报告离散分布时精确，否则蒙特卡洛 | 由 Rust 回调或 Scheme 函数根据 `ctx` + 上游 RV 动态计算分布参数 |

#### 精确概率与权重表示（`Prob` / `Weight`）

为避免浮点精度误差（如 `0.1 + 0.2 != 0.3`）破坏严格概率校验，并与 Scheme 原生精确有理数（`1/3`, `3/10`）无损互通：

```text
/// 精确或浮点非负权重
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Weight {
    /// 精确有理数 num / den（den > 0, num >= 0），与 Scheme exact rational 无损互转
    Rational { num: u64, den: u64 },
    /// 有限非负浮点数（构建期拒绝 NaN / Inf / 负数）
    Float(f64),
}

/// 概率值 p ∈ [0, 1]（构建期强制校验 0 <= p <= 1）
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Prob {
    Rational { num: u64, den: u64 },
    Float(f64),
}
```

#### 随机变量作用域

- **机器级随机变量（Machine-Scoped RV）**：在 `StateMachineBuilder` 顶层声明，供状态机内任意转移组引用。每次微步（单个 `fire` 或单个 `AUTO` 步）内新建独立 `TrialScope`，仅对当前候选转移实际引用（及其上游依赖）的 RV 按拓扑序采样。
- **转移组级随机变量（Group-Scoped RV）**：仅在特定 `(from, trigger)` 转移组内可见，避免命名污染；同名遮蔽在构建期禁止（Fail-Fast）。
- **跨步持久化变量**：若业务需要把某次采样结果保留到后续状态，可在转移 `Action` 中将 `TrialScope` 的实现值写入上下文 `ctx`（或通过声明 `bind_to_context: Some("risk_level")` 自动写入 `ctx`），保证状态机的马尔可夫快照自包含。

### 单次微步共享采样域（`TrialScope`）与一致性保证

**核心问题**：假设状态 `Review` 收到事件 `submit` 时，有两条多随机变量逻辑规则：
- 规则 1（优先级 20）：`high_risk ∧ channel_congested` → `ManualAudit`
- 规则 2（优先级 10）：`high_risk ∧ ¬channel_congested` → `AutoChallenge`
- 规则 3（优先级 0）：`¬high_risk` → `Approved`

如果每条规则独立采样 `high_risk` 和 `channel_congested`，那么当规则 1 抽到 `(high_risk=true, congested=false)` 未命中后，规则 2 重新抽样可能抽到 `high_risk=false`，导致概率之和偏离 $1$ 且违反排中律！

**解决方案 — `TrialScope` 单微步缓存采样**：

```mermaid
flowchart LR
    E["事件 e 到达状态 s"] --> D{"event_id\n已去重命中?"}
    D -- 是 --> RET["直接返回已存\nTransitionResult + DecisionRecord\n(绝不重新采样)"]
    D -- 否 --> FAST{"当前转移组\n纯确定性?"}
    FAST -- 是 --> DET["Fast Path:\n零 TrialScope / 零 RNG\n直接求值确定性守卫"]
    FAST -- 否 --> TS["创建本微步 TrialScope(rng, step_idx)"]
    TS --> EVAL["按优先级依次求值候选规则 GuardExpr"]
    EVAL --> LAZY{"引用 RV X_i\n尚未采样?"}
    LAZY -- 是 --> TOPO["按 DAG 拓扑序先采 X_i 上游依赖\n再采 X_i 并写入 TrialScope.realizations"]
    LAZY -- 否 --> CACHE["直接复用 TrialScope.realizations[X_i]"]
    TOPO --> CACHE
    CACHE --> DEC["首个命中规则胜出\n固化 DecisionRecord"]
    DEC --> ACT["执行 exit → transition → entry\n提交快照 + DecisionRecord"]
```

**数学性质保证**：
1. 在同一个 `TrialScope` 中，每个变量 $X_i$ 的实现值 $x_i$ 是唯一确定的函数求值结果，因此对任意逻辑组合表达式 $\phi_1(\mathbf{X}), \phi_2(\mathbf{X})$，布尔代数恒等式（交换律、结合律、分配律、德摩根律、排中律 $P(\phi) + P(\neg \phi) = 1$）严格成立。
2. 当候选规则按优先级 $R_1 \succ R_2 \succ \dots \succ R_k$ 依次求值时，第 $j$ 条规则实际被选中的事件精确等价于：
   $$E_j = \phi_j(\mathbf{X}) \land \bigwedge_{i=1}^{j-1} \neg \phi_i(\mathbf{X})$$
   显然 $\{E_1, \dots, E_k\}$ 两两互斥，且“停留在原状态”的概率精确为 $1 - \sum_{j=1}^k P(E_j)$。这同时让**精确信念状态推演引擎**与**单路径采样执行引擎**在数学上 100% 同构！
3. **惰性采样顺序确定性**：为保证同一逻辑表达式在 `DerivedDeterministicSource` 下不受短路求值顺序影响，每个变量 $X_i$ 的随机数生成器子流由 `(instance_id, version, event_id, step_index, var_id)` **按变量名独立派生**（Keyed Substream），而不是共享一个线性 PRNG 游标！因此无论惰性短路跳过哪些未访问变量，已访问变量 $X_i$ 的采样值始终完全稳定且可独立复现。

### 多随机变量逻辑组合代数（`GuardExpr`）

`GuardExpr` 是连接确定性守卫、随机变量谓词与布尔/阈值逻辑组合的统一不可变 AST：

```text
/// 统一守卫表达式 AST（确定性谓词 + 多随机变量谓词 + 逻辑组合子）
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum GuardExpr {
    // --- 常量与确定性谓词（与 merak-fsm 规则引擎完全对齐）---
    Always,
    Never,
    CtxExists(String),
    CtxEq { key: String, value: Value },
    CtxCmp { key: String, op: CmpOp, value: Value },
    CtxIn { key: String, values: Vec<Value> },
    PayloadEq { key: String, value: Value },
    PayloadCmp { key: String, op: CmpOp, value: Value },
    /// 调用已注册的 Rust / Scheme ConditionEvaluator
    Custom { name: String, params: BTreeMap<String, Value> },

    // --- 随机变量谓词 ---
    /// Bernoulli 随机变量为真（等价于 RvEq(var, Bool(true))）
    RvBool(VarId),
    /// 随机变量等于指定离散值（Symbol / Int / Bool）
    RvEq { var: VarId, value: RvValue },
    /// 随机变量属于离散集合
    RvIn { var: VarId, values: Vec<RvValue> },
    /// 随机变量与常量数值比较（<, <=, >, >=, ==, !=）
    RvCmp { var: VarId, op: CmpOp, threshold: RvNumber },
    /// 连续或整数随机变量落入区间 [low, high]（可配置开闭区间）
    RvBetween { var: VarId, low: RvNumber, high: RvNumber, inclusive_low: bool, inclusive_high: bool },
    /// 随机变量与上下文动态字段比较（如 latency_sample > ctx.sla_ms）
    RvCmpCtx { var: VarId, op: CmpOp, ctx_key: String },
    /// 两个随机变量之间直接比较（如 bid_a > bid_b，天然共享 TrialScope）
    RvCmpRv { left: VarId, op: CmpOp, right: VarId },

    // --- 多随机变量 / 混合逻辑组合子 ---
    And(Vec<GuardExpr>),
    Or(Vec<GuardExpr>),
    Not(Box<GuardExpr>),
    Xor(Box<GuardExpr>, Box<GuardExpr>),
    /// 逻辑蕴含：a -> b，等价于 (¬a) ∨ b
    Implies(Box<GuardExpr>, Box<GuardExpr>),
    /// k-of-n 阈值表决：子表达式中至少 k 个为真（支持多因子多数决/风控投票）
    AtLeast { k: usize, exprs: Vec<GuardExpr> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CmpOp { Eq, Ne, Lt, Le, Gt, Ge }
```

**典型多随机变量组合示例**：
- **双因子与门 + 确定性上下文混合**：`ctx.amount >= 10000 ∧ fraud_flag ∧ (channel_risk == "high" ∨ latency_ms > ctx.sla_ms)`
- **3 取 2 多数决（Quorum）**：`AtLeast(2, [model_a_alert, model_b_alert, sensor_anomaly > 2.5])`
- **双随机变量竞态比较**：`variant_a_score > variant_b_score ∧ ¬cooldown_active`（无需把两个分布硬编码成单一分叉，直接在 `TrialScope` 中独立/条件采样后比较）

### 两种表达形态的统一：`PriorityRuleSet` 与 `StochasticBranchGroup`

用户在不同业务场景下对概率转移有两种自然表达习惯，本设计同时提供两者并在编译期统一降级（Lower）为 `CompiledTransitionGroup`：

#### 形态 A：直接概率分支组（`StochasticBranchGroup`）
适用于“在状态 $s$ 收到事件 $e$ 后，按概率/权重直接分流到多个目标状态”的场景（典型马尔可夫转移、灰度路由、故障注入）：

- 每个分支声明：`target: S`、`weight: BranchWeight`（静态 `Weight` 或动态 `DynamicWeight(evaluator_name)`）、可选前置确定性/RV `guard: Option<GuardExpr>`、以及分支专属 `actions`。
- 当部分分支的前置 `guard` 为 `false`（不可用）或总概率和 $\sum p_i < 1$ 时，由显式策略 `RemainderPolicy` 决定语义（**绝不静默吞掉概率质量**）：
  - `RemainderPolicy::Renormalize`（默认用于权重型分流）：仅在所有 `guard == true` 的可用分支之间按权重重新归一化；若无可用分支则保持原状态（可配置是否失败）。
  - `RemainderPolicy::Stay`（默认用于显式概率和 $\le 1$ 场景）：剩余概率 $1 - \sum_{\text{eligible}} p_i$ 对应“停留在当前状态”（`transitioned = false`）。
  - `RemainderPolicy::Fallback(S)`：剩余概率质量自动流向指定兜底状态。
  - `RemainderPolicy::Fail`：若可用分支权重之和为 0 或未覆盖总概率 1，直接报错终止（用于严格概率守恒校验）。
- **形式化等价性**：编译器可将 `StochasticBranchGroup` 自动视作一个匿名的条件 `Categorical` 随机变量（其活跃分支集合取决于各分支的 `guard`），从而与形态 B 共享完全一致的 `TrialScope`、`DecisionRecord`、精确分布推演与仿真引擎！

#### 形态 B：优先级多随机变量逻辑规则集（`PriorityRuleSet`）
适用于多个独立/相关随机变量经过复杂逻辑组合决定转移目标的场景：
- 同一 `(from, trigger)` 下配置多条标准转移，每条转移携带任意 `GuardExpr` 与 `priority`。
- 编译期验证规则涉及的所有 `VarId` 均已声明且类型匹配（例如 `RvBool` 只能作用于 `Bool` 型 RV，`RvCmp` 只能作用于数值型 RV）。
- 同一 `(from, trigger)` 允许**同时存在**高优先级确定性熔断规则（如 `ctx.force_reject == true → Rejected`）与低优先级概率分支组或随机逻辑规则，按 `priority` 统一排序裁决。

### 构建期静态校验规则（`DefinitionValidator`）

在 `.build()` 时执行全量静态检查，任何违规直接返回结构化 `ValidationReport`（包含 `errors` 与非致命 `warnings`）：

| 类别 | 校验项 | 级别 |
| :--- | :--- | :--- |
| **基础结构** | `machine_id` 非空；`initial_state` 存在；所有转移 `from`/`to` 均已声明；状态/转移 ID 无重复；不可达状态检查 | Error（不可达为 Warning 或可配置 Error） |
| **确定性兼容** | `AUTO` 转移无静态确定性环（纯 `AUTO` 无退出条件）；概率 `AUTO` 链提示最大微步数上限；所有 `Custom` guard/action/distribution evaluator 已注册 | Error / Warning |
| **RV DAG 完整性** | 所有 `GuardExpr` 与 `Conditional`/`Dynamic` 引用的 `VarId` 均已声明；RV 依赖图无环（Kahn 拓扑排序）；`RvKind` 类型检查（禁止把 `Symbol` RV 传给 `RvCmp` 或 `RvBool`） | Error |
| **分布参数合法性** | `Bernoulli.p ∈ [0, 1]`；`Categorical` 至少 1 项且权重非负、总和 $> 0$；`Normal.stddev > 0`；`Beta.alpha/beta > 0`；`Uniform.min < max`；拒绝 `NaN`/`Inf` | Error |
| **概率分支组守恒** | 当策略为 `Stay` / `Fallback` / `Fail` 且分支使用显式 `Prob` 时，静态校验 $\sum p_i \le 1$（`Fail` 要求精确等于 1，误差容限可配置或使用有理数零误差校验） | Error |
| **逻辑组合健全性** | `AtLeast { k, exprs }` 满足 `1 <= k <= exprs.len()`；AST 深度不超过 `max_expr_depth`（默认 32）；单组引用 RV 数量不超过 `max_rvs_per_step`（默认 64） | Error |
| **规则遮蔽诊断** | 同一 `(from, trigger)` 下高优先级存在无条件 `Always` 确定性规则导致低优先级规则永不可达 | Warning（严格模式可升级为 Error） |

---

### 幂等性、随机源、审计存证与可重放性

概率状态机进入生产环境的最大风险是**重试导致结果漂移**与**线上偶发路径无法复现**。本节定义强一致的随机源、幂等与存证契约。

### `RandomSource` 抽象与四种实现

```text
/// 采样坐标：唯一标识一次微步中某个随机变量的抽样请求
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DrawCoordinate {
    pub machine_id: String,
    pub definition_version: String,
    pub instance_id: String,
    pub snapshot_version: u64,
    pub event_id: Option<String>,
    pub step_index: u32,
    pub var_id: VarId,
}

/// 可插拔随机源（线程安全、无全局可变锁竞争）
pub trait RandomSource: Send + Sync {
    /// 随机源标识（写入 DecisionRecord 供审计）
    fn kind(&self) -> &'static str;

    /// 为指定采样坐标生成一个独立的 RNG 流（输出 32 字节种子或 u64 序列）
    /// 关键设计：按 DrawCoordinate 隔离，消除短路求值对其他 RV 采样的干扰
    fn substream(&self, coord: &DrawCoordinate) -> Box<dyn RngCore + Send>;

    /// 可选：当处于回放模式时，直接返回记录好的精确实现值，跳过数学分布抽样
    fn replay_value(&self, _coord: &DrawCoordinate) -> Option<RvValue> {
        None
    }

    /// 可选：回放模式下的指纹校验
    fn seed_fingerprint(&self, coord: &DrawCoordinate) -> Option<String> {
        let _ = coord;
        None
    }
}
```

内置四种 `RandomSource` 实现：

| 实现 | 机制 | 适用场景 |
| :--- | :--- | :--- |
| **`CsprngSource`**（生产默认） | 使用操作系统熵源为每次 `TrialScope` 生成 256-bit `trial_nonce`，再以 `BLAKE3(trial_nonce ‖ coord)` 派生各 RV 的 ChaCha20 子流，并将 `trial_nonce` 的哈希/原值记录到 `DecisionRecord` | 生产环境真随机（兼具密码学不可预测性与事后精确重放） |
| **`DerivedDeterministicSource`** | 给定集群密钥/盐 `salt`，按 `BLAKE3(salt ‖ machine_id ‖ def_ver ‖ instance_id ‖ version ‖ event_id ‖ step_index ‖ var_id)` 确定性派生 ChaCha20 子流 | 灰度分流一致性、分布式无状态复现、确定性集成测试 |
| **`SeededSource(u64)`** | 固定 64-bit 种子 + 坐标哈希派生 ChaCha20 子流 | 单元测试、蒙特卡洛可复现仿真 |
| **`ReplaySource(DecisionRecord)`** | 从历史 `DecisionRecord` 逐变量直接注入原 `RvValue`（并校验 `definition_version` 与 `var_id` 一致性） | 线上故障离线 100% 比特级复盘与回归测试 |

### `DecisionRecord` 存证结构

每当一个微步发生过随机采样（纯确定性微步为 `None`，零存储开销），引擎生成不可变 `DecisionRecord` 随 `TransitionRecord` 一起持久化并随 `TransitionResult` 返回：

```text
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DecisionRecord {
    pub step_index: u32,
    pub rng_kind: String,
    /// 可选的 trial_nonce 或派生种子指纹（脱敏/可重放）
    pub seed_fingerprint: Option<String>,
    /// 按拓扑序记录本微步实际采样的所有随机变量及其分布快照与实现值
    pub realizations: Vec<RealizedDraw>,
    /// 若命中 StochasticBranchGroup，记录各可用分支归一化后的实际概率分布
    pub normalized_branches: Option<Vec<EvaluatedBranch>>,
    /// 按优先级记录的候选规则求值轨迹（便于排障）
    pub rule_trace: Vec<RuleEvalTrace>,
    /// 最终选中的转移 ID（None 表示停留原状态）
    pub chosen_transition_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RealizedDraw {
    pub var_id: VarId,
    pub distribution_summary: String,
    pub value: RvValue,
    /// 该单次实现值的点概率（离散分布）或概率密度（连续分布，可选）
    pub probability_mass: Option<f64>,
}
```

### 幂等性、版本 CAS 与持久化契约

完整对齐 `merak-fsm/docs/PERSISTENCE.md` 契约，并针对概率场景增加一条铁律：

1. **操作执行序**：`acquire_instance_lock(id)` → `load_snapshot(id)` → **检查 `event_id` 去重窗口** → （若未命中）检查实例状态/终态 → 构造 `TrialScope` 采样并路由 → 执行 `exit → transition → entry` 动作（fail-stop）→ 更新历史/去重窗口（写入 `DecisionRecord`）→ `compare_and_set(expected_version, new_snapshot)` → 释放锁。
2. **重放零抖动**：只要 `event_id` 在有界去重窗口内（默认最近 256 条，可配置），重试直接返回缓存的 `TransitionResult`（含 `duplicate = true` 与原始 `DecisionRecord`），不会再次采样，也不会重复触发动作。
3. **动作失败的确定性诊断**：若采样选定了转移 $s_1 \to s_2$，并在 `transition` 或 `entry` 阶段某个 `Action` 失败：
   - 立即 fail-stop，停止后续动作；
   - 实例状态标记为 `InstanceStatus::Failed`，保留本次 `DecisionRecord`、`failed_phase`、`completed_actions`、`partial_outputs`、`context_delta` 和 `failure_reason`，通过 CAS 落盘；
   - 运维或上层流程可准确审计“当时随机选了哪条路径、为何在哪个动作失败”，并决定人工介入或 `reopen`。
4. **跨进程安全**：`PersistenceProvider` 抽象提供 `load`、`create_if_absent`、`compare_and_set`、`with_instance_lock`、`find_by_machine_and_status`，支持内存实现（内置 `InMemoryPersistence`）及数据库/Redis/Fencing Token 外部实现。

---

### 双模式引擎：单路径执行 vs 精确推演与蒙特卡洛仿真

同一份编译冻结的 `CompiledMachine<S>` 可同时服务三类能力，确保**线上执行逻辑与离线概率分析逻辑同源同构**，绝不出现“仿真代码一套、线上业务另一套”的漂移。

### 模式一：单路径采样执行（Execution Engine）

与 `merak-fsm` 的 `StateMachineEngine` 完全对齐，完整覆盖：
- 实例管理：`create`、`create_from`、`get_instance`、`has_running_instance`、`pause`、`restore`（暂停期间自动平移 `deadline`）、`reopen`（终态/失败态显式重启）、`delete`。
- 事件触发：`fire(id, event, input)`、`fire_with_id(id, event_id, event, input)`、`fire_with_rng(...)`（临时注入自定义/种子/重放随机源）、`evaluate(id, input)`（触发无事件条件评估）。
- 超时处理：`handle_timeout(id, expected_version, expected_state)` — 带版本与状态双陈旧守卫，避免竞态误触发超时转移。
- `AUTO` 链式微步：进入新状态后自动迭代求值 `Trigger::Auto` 转移（含概率 `AUTO` 转移），受 `max_auto_steps`（默认 128）保护防止无限循环；每个 `AUTO` 微步拥有独立 `step_index` 与 `TrialScope`，并记入 `TransitionResult.steps`。

### 模式二：精确信念状态分布推演（Exact Belief-State Inference）

对于**离散 RV DAG** + **纯 AST `GuardExpr`**（及可选的纯只读确定性 `ConditionEvaluator`），引擎无需执行任何副作用 `Action`，可直接计算精确的转移概率分布！

#### 算法机制
1. **依赖裁剪**：提取 `(state, event)` 下所有候选规则实际引用的 RV 子集及其上游 DAG 祖先 $\mathcal{V}_{\text{active}}$。
2. **上下文固定**：在给定 `ctx` 与 `input` 下，将所有确定性谓词预求值为常量 `true`/`false`，化简 `GuardExpr` AST（常量折叠）。
3. **联合分布精确求值**：
   - 预算检查：计算 $\prod_{V \in \mathcal{V}_{\text{active}}} |\text{Dom}(V)|$，若不超过 `ExactInferenceBudget.max_joint_states`（默认 `65_536`），执行按拓扑序的**分支剪枝联合枚举 / 因子消元（Variable Elimination）**；
   - 对每个原子联合赋值 $\mathbf{x}$，评估优先规则列表确定唯一目标状态 $s' = \text{route}(\mathbf{x})$，将精确概率 $P(\mathbf{x})$ 累加至目标状态 $s'$（以及“停留原态”桶）；
   - 当全部参与分布均采用 `Weight::Rational` / `Prob::Rational` 时，全程使用 `Ratio<i128>` 运算，输出**零浮点误差的精确分数概率**！
4. **多步信念状态演进（Belief-State Evolution）**：
   给定初始状态分布向量 $\pi_0 \in \Delta(S)$ 与事件序列 $[e_1, e_2, \dots, e_T]$（在静态上下文或无上下文修改的马尔可夫近似下）：
   $$\pi_{t}(s') = \sum_{s \in S} \pi_{t-1}(s) \cdot P(s \to s' \mid e_t, \text{ctx})$$
   若包含有界概率 `AUTO` 转移，每步内部执行吸收闭包迭代直至概率残余小于 $\epsilon$ 或达到 `max_auto_steps`。

### 模式三：并行蒙特卡洛仿真（Monte Carlo Simulation）

当状态机满足以下任意条件时，自动或显式使用蒙特卡洛仿真器 `simulate`：
- 包含连续随机变量（`Normal` / `Beta` / `Uniform` / `Exponential` 等）；
- 离散 RV 联合空间超过精确枚举预算；
- 包含依赖 `ctx` 动态演化的复杂 `Dynamic` 分布或带上下文读写的仿真动作（可配置 `SimActionMode::DryRunNoActions` 或 `SimActionMode::PureContextActions`）。

**输出报告 (`SimulationReport<S>`)**：
- `trials: usize`、`seed: u64`、`elapsed_ms: u64`；
- `final_state_distribution: BTreeMap<S, StateEstimate>`：每个状态的命中次数、点估计概率 $\hat{p}$、以及 95% **Wilson Score 置信区间** `[ci_low, ci_high]`；
- `absorbing_probabilities`：到达各终态的概率与平均步数（均值、P50、P95、P99）；
- `transition_frequencies`：各转移 ID 被选中的频次热力图；
- `sample_traces: Vec<SimulatedTrace<S>>`：可选保留前 $K$ 条完整决策轨迹（含 `DecisionRecord`）用于可视化检查。

---

## 状态机专项测试设计

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/TEST_PLAN_11_ParrotFSM全面质量保证与测试计划.md)。

**关联设计**：[TECH_DESIGN_11_确定性与概率融合状态机架构与接口设计.md](../../docs/TECH_DESIGN_11_确定性与概率融合状态机架构与接口设计.md)
**覆盖范围**：`parrot-fsm-core`、`parrot-fsm-actor`、`parrot-fsm`、`parrot-fsm-scheme`
**日期**：2026-12-25

---

### 质量目标与退出门禁（Exit Criteria）

| 维度 | 硬性门禁 |
| :--- | :--- |
| **设计一致性** | `TECH_DESIGN_11` 全部承诺特性（确定性默认快路径、Group-Scoped & Machine-Scoped RV DAG、多 RV 逻辑组合、`TrialScope`、4 种 `RemainderPolicy`、`PureContextActions` + P50/P95/P99 分位数、指标与漂移监听、Actor 自动超时定时器、Wire 1.0 JSON/`+datum` 全 11 类消息、跨节点 `parrot-remote` 联邦、Scheme L0/L1 DSL + SPI + `(parrot fsm)` 全 18 个原语 + `HostReference` 不可伪造句柄 + `PendingToken` 异步调用）100% 实现 |
| **编译质量** | 全部 4 个 crate 与全部示例、测试在 `--offline` 下 **0 error、0 warning** |
| **测试通过率** | 单元测试 + 统计验证 + 边界/异常 + 集成/跨节点 + 场景 + 安全负向测试 **100% 通过** |
| **数学与统计正确性** | 离散精确推演误差为 **0（精确有理数）**；所有 10 类分布的大样本统计均值/方差与理论值误差 `< 3σ`；蒙特卡洛 95% Wilson CI 覆盖精确解析解 |
| **性能达标（`--release` 实测）** | 对标 §9.2 预算：纯确定性 `fire` P99 `< 2 µs`（单线程内存持久）、4-RV 概率 `fire` P99 `< 15 µs`、10-RV（1024 联合态）精确推演 `< 1 ms`、10,000 次并行蒙特卡洛仿真 `< 50 ms`；并输出确定性 vs 概率、串行 vs 并行、Scheme SharedTemplate vs Isolated 实测对比数据 |

---

### 六维测试矩阵

### 单元测试（Unit Tests — `parrot-fsm-core/tests/unit_and_math_tests.rs`）

| 编号 | 测试项 | 验证点 |
| :--- | :--- | :--- |
| **U-01** | `Rational` / `Prob` / `Weight` / `ExactProb` 精确有理数算术 | GCD 约分、`checked_add`/`sub`/`mul`/`div`/`pow`、极深链 `u128` 溢出平滑降级 `Approx` 且 `exact == false`、`0/1` 与 `1/1` 边界 |
| **U-02** | 全部 10 类概率分布统计验证 | `Bernoulli`、`Categorical`、`DiscreteUniform`、`Binomial(n,p)`、`Geometric(p)`、`Poisson(λ)`、`Uniform(a,b)`、`Normal(μ,σ)`、`Exponential(λ)`、`Beta(α,β)` 各抽样 20,000 次验证均值、方差与值域落在理论 `±3σ` 内 |
| **U-03** | `GuardExpr` 全逻辑组合子真值表穷举 | `And`、`Or`、`Not`、`Xor`、`Implies`、`AtLeast(k, n)`、`CtxExists`/`CtxEq`/`CtxCmp`/`CtxIn`/`PayloadEq`/`PayloadCmp`/`RvBool`/`RvEq`/`RvIn`/`RvCmp`/`RvBetween`/`RvCmpCtx`/`RvCmpRv`/`Custom` 穷举校验 |
| **U-04** | `TrialScope` 共享采样与按坐标子流隔离 | 证明短路求值跳过未访问 RV 时，已访问 RV 在 `DerivedDeterministicSource` 下采样值 100% 不变；证明同微步多个竞争规则对同一 RV 永不重抽 |
| **U-05** | `Group-Scoped RV` 局部作用域与遮蔽拦截 | 转移组局部声明 RV 在组内可参与多 RV 逻辑组合及精确推演；局部 RV 与机器级 RV 同名遮蔽时构建期 Fail-Fast 报错 `SHADOWED_RV_ID` |
| **U-06** | 生命周期动作顺序与各阶段 Fail-Stop | 严格验证 `exit → transition → entry` 执行序、停留/自环 `during_actions`、`exit` / `transition` / `entry` / `during` 四个阶段 fail-stop 均正确置 `Failed` 并落盘 `FailureDiagnostics`（含 `completed_actions`、`partial_outputs`、`context_delta`、`decision`） |
| **U-07** | `Trigger::AnyEvent` 与自定义强类型 `FsmContext` | 验证 `AnyEvent` 通配事件优先级裁决；验证非 `ContextMap` 的自定义 Rust struct 实现 `FsmContext` 完整驱动引擎 |
| **U-08** | `MetricsExecutionListener` 与分布漂移监控 | 验证过渡计数（det/prob/stay/failed）、延迟直方图记录、RV 采样数统计及分支实际命中率统计 |

### 边界与异常测试（Boundary & Negative Tests — `parrot-fsm-core/tests/boundary_tests.rs`）

| 编号 | 测试项 | 验证点 |
| :--- | :--- | :--- |
| **B-01** | `DefinitionValidator` 全量错误与告警 | 覆盖：`EMPTY_MACHINE_ID`、`NO_STATES`、`DUPLICATE_STATE`、`MISSING_INITIAL_STATE`、`RV_DEPENDENCY_CYCLE`、`UNDECLARED_RV_DEP`、`SHADOWED_RV_ID`、`INVALID_DISTRIBUTION`（NaN/Inf/负权重/stddev≤0）、`PROBABILITY_SUM_EXCEEDS_ONE`、`PROBABILITY_NOT_CONSERVED`、`INVALID_GUARD`（类型错配、`AtLeast` k=0/k>n）、`GUARD_DEPTH_EXCEEDED`、`MAX_RVS_PER_STEP_EXCEEDED`、`AUTO_CYCLE`、`SHADOWED_RULE`（Warning）、`UNREACHABLE_STATE`（Warning）、缺失 Handler/Evaluator |
| **B-02** | `ExecutionOptions` 有界队列与循环熔断 | `max_history=3`、`max_outputs=3`、`max_dedup_window=2` 严格淘汰最旧记录不泄漏内存；有条件 `AUTO` 死循环触发 `MaxAutoStepsExceeded` |
| **B-03** | 实例状态机与持久化异常 | `InstanceAlreadyExists`、`InstanceNotFound`、`StateNotFound`、`InstancePaused`、`TerminalState`、`InstanceFailed`、`DefinitionMismatch`、`VersionConflict`（注入模拟 CAS 冲突 Persistence）、`ReplayMismatch`、`InferenceBudgetExceeded`、`InferenceUnsupported` |
| **B-04** | `PersistenceProvider::find_by_machine_and_status` 与 `delete` | 多机器多状态实例按 `(machine_id, status)` 精准过滤与删除隔离 |
| **B-05** | `SimulationPlan::RepeatUntilTerminal` 与 `PureContextActions` | 吸收马尔可夫链（含重试自环）验证到达各终态概率、吸收步数 P50/P95/P99；验证 `PureContextActions` 下多步上下文递增驱动状态转移（如累计失败次数达阈值熔断） |
| **B-06** | 并发压力与反重入隔离 | 16 线程并发同 `event_id` 永不双掷 RNG；32 线程并发操作不同实例零死锁；`ActionHandler` / `ConditionEvaluator` 回调内重入 `fire`/`pause` 均被 `ReentrantMutation` 拦截 |

### 集成测试（Integration Tests — `parrot-fsm-actor/tests/` & `interop/fsm-scheme/tests/`）

| 编号 | 测试项 | 验证点 |
| :--- | :--- | :--- |
| **I-01** | `FsmInstanceActor` 自动超时定时器与取消 | 进入带 `timeout(50ms)` 状态后**无需外部轮询**自动触发 `HandleTimeout` 迁移；提前收到业务事件迁移或 `Pause` 时自动取消旧定时器（等待超时后验证绝不误触发） |
| **I-02** | Wire 1.0 全部 11 类消息（JSON + `+datum` 双协议） | 逐一覆盖 `Create`、`Get`、`Fire`（csprng/derived/seeded）、`Evaluate`、`Timeout`、`Pause`、`Restore`、`Reopen`、`Distribution`（单步 + `evolve_belief`）、`Simulate`、`Replay` 的 JSON 与 `+datum` 双向编解码 |
| **I-03** | Wire 1.0 安全防护与配额 | `allowed_machines` 拒绝返回 `403`；超 1 MiB 载荷返回 `400`；`trials > max_sim_trials` / `events.len() > max_horizon` 返回 `409`；`DrainGate` 排空返回 `503`；`correlationId` & `replyTo` 异步回包透传；`TraceContext` 透传到 `ActionContext` |
| **I-04** | 跨两节点真实 `parrot-remote` Wire 1.0 联邦互通 | 启动 Node A（客户端）与 Node B（托管 `/user/parrot-fsm`），经 `parrot-remote` 内存传输层真实发送 Wire 1.0 `+datum` 与 JSON 帧完成跨节点创建、触发、精确分布推演与仿真 |
| **I-05** | `parrot-fsm-scheme` 方向一：L0 `.sexp` / L1 `.ss` + 3 类 Scheme SPI | L0 确定性 + 多 RV + 局部 RV；L1 可编程函数复用；`SchemeConditionEvaluator`、`SchemeActionHandler`、`SchemeDistributionEvaluator` 联合工作 |
| **I-06** | `parrot-fsm-scheme` 方向二：`(parrot fsm)` 全 18 个原语 + `HostReference` + `PendingToken` | 验证 `fsm-define`、`fsm-load-file`、`fsm-lookup-engine`、`fsm-register-action!`、`fsm-register-condition!`、`fsm-register-distribution!`、`fsm-engine?`、`fsm-deterministic?`、`fsm-create`/`create-from`、`fsm-instance`、`fsm-fire`/`fire-id`/`fire-seeded`、`fsm-evaluate`、`fsm-handle-timeout`、`fsm-pause`/`restore`/`reopen`、`fsm-distribution`、`fsm-evolve-belief`、`fsm-simulate`、`fsm-replay`、`fsm-remote-ref`；验证在真实 `SchemeActor` 中通过 `PendingToken` 异步挂起恢复调用 `(parrot fsm)` 与 `(parrot actor)` 联合编排 |

### 端到端业务场景测试（Scenario Tests）

| 编号 | 业务场景 | 关键能力组合 |
| :--- | :--- | :--- |
| **S-01** | 电商确定性履约订单流 | 确定性默认 API、Fast Path、超时自动取消、幂等支付重试、库存失败 fail-stop 诊断与 `reopen` 人工恢复 |
| **S-02** | 多因子风控贝叶斯决策与合规审计 | 条件依赖 RV DAG + `AtLeast(2, 3)` 多数决 + 高优确定性黑名单熔断 + `StochasticBranchGroup(Stay)` + 精确分数推演 vs 万次蒙特卡洛误差 `< 3σ` + 线上决策 `replay_step` 比特级复盘 |
| **S-03** | 多步退避重试吸收马尔可夫链（`PureContextActions`） | 结合 `PureContextActions` 累计重试次数 + 动态权重衰减 + `RepeatUntilTerminal` 仿真输出吸收率与 P50/P95/P99 重试次数 |
| **S-04** | 纯 Scheme 宿主联邦编排全链路 | Scheme 宿主加载 `.sexp` 状态机 + 精确分数校验分布 + 驱动远端 `/user/parrot-fsm`（`fsm-remote-ref` 经 Wire 1.0 `+datum`）+ 根据结果向 `(parrot actor)` 派发下游消息 |

### 安全与负向防护测试（Security Tests）

| 编号 | 攻击面 | 预期防护 |
| :--- | :--- | :--- |
| **SEC-01** | Scheme L1 沙箱 I/O / 文件系统逃逸 | `open-input-file` / `(rnrs io simple)` 被 `EngineSecurityPolicy::restricted_pure()` 拒绝 |
| **SEC-02** | 防宏走私（Macro Smuggling） | 在 L1 `.ss` / Scheme SPI 中尝试通过 `define-syntax` / `syntax-rules` 挟带或展开非法原语被拒绝 |
| **SEC-03** | 无限递归 / 内存炸弹 DoS | `(let loop () (loop))` 被 VM 指令步预算熔断，返回结构化错误不挂死宿主线程 |
| **SEC-04** | 伪造不透明句柄 | 传入字符串 `"fsm-engine#1"` 或假造引用调用 `(fsm-fire ...)` 被 `HostReference` 类型校验拒绝 |
| **SEC-05** | `fsm-load-file` 路径穿越 | 传入 `"../../etc/passwd"` 或白名单目录外绝对路径被路径沙箱拒绝 |
| **SEC-06** | 回调重入死锁攻击 | Rust 侧 `ActionHandler` 重入触发 `ReentrantMutation`；Scheme SPI 物理无 `fsm-fire` 原语直接编译/绑定失败 |

### 性能测试与横向对比（Performance & Comparison — `--release`）

在 `cargo test --release --offline ... -- --nocapture` 中运行可复现的微基准与对比套件，测量并校验以下 6 组指标：

1. **确定性 Fast Path vs 概率路径延迟对比**：纯确定性 `fire`（目标 P99 `< 2 µs`）vs 4-RV 多逻辑组合概率 `fire`（目标 P99 `< 15 µs`）。
2. **精确信念状态推演延迟**：10 个独立离散 Bernoulli RV（$2^{10} = 1024$ 联合态）精确有理数推演（目标 `< 1 ms`）。
3. **蒙特卡洛并行加速对比**：10,000 次试验串行（`parallel = false`）vs Rayon 并行（`parallel = true`，目标 `< 50 ms`），输出实测加速比。
4. **精确推演 vs 蒙特卡洛精度收敛对比**：比较 $N = 1{,}000 / 10{,}000 / 50{,}000$ 次仿真最大绝对误差与理论精确解收敛趋势。
5. **Scheme `SharedTemplate` vs `Isolated` 性能对比**：比较 `SchemeConditionEvaluator` / `SchemeActionHandler` 复用共享模板与冷启动孤立 VM 的单次调用延迟对比。
6. **Actor 吞吐基准**：`FsmInstanceActor` 与 `/user/parrot-fsm` `FsmServiceActor`（JSON vs `+datum`）每秒处理吞吐对比。
