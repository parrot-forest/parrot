# Decision 规则与审计

给同一个订单配置两条都能命中的规则。第一条把高价值订单送人工复核，第二条允许老客户快速通过，第二条的优先级更高。这是检验策略语义最短的样本。选择 `FirstMatch` 时看声明顺序，换成 `HighestPriority` 后再看优先级。把规则反序并重复执行。若两种策略都跟随同一排序变化，应先排查配置加载器是否把有序数组转成了映射。

## 如何组织一次可复核的判断

从 [RuleSet 的求值入口](../../crates/parrot-decision/parrot-decision-core/src/lib.rs#L2772) 开始。保留规则标识、版本、原始声明顺序和调用的冲突策略。构建阶段就检查缺失字段和不兼容的值类型。运行阶段区分字段明确为假、字段缺失、事实提供方暂不可用。对涉及放行的策略，约定事实不足时转复核。将事实服务超时自动置为否，可能绕过一条原本应该拦截的规则。

对谓词求值设置预算。给复杂表达式准备刚好够用、少一次和远小于需求三组输入，保存错误和解释输出。不要用总规则数估算每次求值的成本，一条组合表达式就可能需要多次比较。业务界面显示命中的理由和最终选择，审计端保留影响裁定的版本和证据。面向普通调用方的解释必须去掉敏感原文。

## 在何处使用时间、事实和概率

观察过去十分钟的失败次数，需要按主体隔离时间窗口，规定重复事件和迟到事件的处理。给窗口边界前后各发一次，重复其中一次，再从保存的状态重启。若窗口状态来自独立后端，重放应使用当时可见的事实快照。外部 MCP 查询同样应记录请求身份、工具版本、计量和结果摘要，离线核对时关闭外网以发现隐式重新查询。

风险阈值属于策略。计算从当前状态抵达某个风险状态的概率，可以委托[独立状态机](07-fsm-decision.md)。记录计算方式、模型版本和输入，区分本次抽样结果与整个分布。即使分布相同，两次抽样也可能不同。影子策略只记录建议差异，不能与主策略同时触发实际扣款。

## 源码定位与公开成员

按全特性库存列出，成员按名称排序，枚举顺序不代表协议编码。源码行对应 `2a107d01`。表内只列直接公开成员，完整泛型、实现和特性条件以源文件为准。

|定义与位置|字段或枚举分支|固有方法或契约方法|
|---|---|---|
|[`parrot_decision_core::RuleSet`](../../crates/parrot-decision/parrot-decision-core/src/lib.rs#L115) struct L115|`default_output`、`id`、`input_schema`、`output_schema`、`rules`、`version`|`canonical_digest`、`canonical_digest_with_registry`、`diff`、`diff_with_registry`、`evaluate`、`evaluate_registered`、`evaluate_with`、`evaluate_with_budget`、`record`、`record_with_registry`、`replay`、`replay_with_registry`、`shadow_evaluate`、`shadow_with_registry`、`validate`、`validate_with_registry`|
|[`parrot_decision_core::Rule`](../../crates/parrot-decision/parrot-decision-core/src/lib.rs#L85) struct L85|`id`、`output`、`predicate`、`priority`|—|
|[`parrot_decision_core::DecisionExplanation`](../../crates/parrot-decision/parrot-decision-core/src/lib.rs#L131) struct L131|`evaluated_rules`、`matched`、`policy_version`|—|
|[`parrot_decision_core::DecisionError`](../../crates/parrot-decision/parrot-decision-core/src/lib.rs#L2403) enum L2403|`Conflict`、`DuplicateRule`、`DuplicateTableColumn`、`DuplicateTableRow`、`EmptyId`、`EmptyRuleId`、`EmptyTableColumn`、`EmptyTableRowId`、`EmptyVersion`、`InvalidCache`、`InvalidInput`、`InvalidOutput`、`InvalidScore`、`OutcomeUnknown`、`PolicyConflict`、`PolicyNotFound`、`PredicateBudgetExceeded`、`Probability`、`ReplayMismatch`、`Snapshot`、`SnapshotCas`、`TableRowWidth`、`Temporal`|—|
|[`parrot_decision_core::DecisionResult`](../../crates/parrot-decision/parrot-decision-core/src/lib.rs#L138) struct L138|`explanation`、`output`|—|
|[`parrot_decision_core::ConflictStrategy`](../../crates/parrot-decision/parrot-decision-core/src/lib.rs#L2392) enum L2392|`Collect`、`DenyOverrides`、`ErrorOnTie`、`FirstMatch`、`HighestPriority`、`MostSpecific`、`PermitOverrides`|—|
|[`parrot_decision_core::TemporalRule`](../../crates/parrot-decision/parrot-decision-core/src/lib.rs#L839) struct L839|`cooldown_ms`、`max_count`、`valid_from`、`valid_until`|`admit`、`apply`、`validate`|
|[`parrot_decision_core::DecisionProbabilityBackend`](../../crates/parrot-decision/parrot-decision-core/src/lib.rs#L2362) trait L2362|—|`evaluate_probability`、`evaluate_probability_with_context`、`reconcile_probability_with_context`|
|[`parrot_decision_core::FactRequest`](../../crates/parrot-decision/parrot-decision-core/src/lib.rs#L1191) struct L1191|`deadline`、`fact_name`、`idempotency_key`、`now_unix_ms`、`provider`、`request_id`、`required_capability`、`tenant_id`|—|
|[`parrot_decision_core::FactSnapshot`](../../crates/parrot-decision/parrot-decision-core/src/lib.rs#L461) struct L461|`digest`、`facts`、`logical_time`、`snapshot_id`、`sources`、`tenant_id`、`version`|`canonical_digest`、`get`、`new`、`validate`|
|[`parrot_decision_core::DecisionPolicyRegistry`](../../crates/parrot-decision/parrot-decision-core/src/lib.rs#L2028) struct L2028|—|`active`、`admit_verified`、`get`、`is_killed`、`production`、`register`、`register_verified`、`register_with_registry`、`rollback`、`select`、`set_kill_switch`、`set_status`|
|[`parrot_decision_runtime::DecisionNodeExecutor`](../../crates/parrot-decision/parrot-decision-runtime/src/lib.rs#L1628) struct L1628|—|`adapt_input`、`cache_key`、`evaluate`、`evaluate_cached`、`evaluate_input`、`evaluate_outcome`、`evaluate_probability`、`evaluate_probability_with_context`、`from_table`、`from_table_with_registry`、`from_verified`、`new`、`new_with_registry`、`reconcile_probability_node`、`rules`、`strategy`、`with_explanation_output`、`with_metrics`、`with_probability_backend`、`with_strategy`|
|[`parrot_decision_runtime::EventStoreDecisionAuditSink`](../../crates/parrot-decision/parrot-decision-runtime/src/lib.rs#L67) struct L67|—|`new`|

## 选择决策组件与输入合同

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/PARROT_DECISION_ENGINE.md)。

本文件是 Parrot Orchestration Decision 应用的集中入口。Decision 是编排层之上的平级应用，复用 Core、Runtime、Durable、Actor、Workflow 和 FSM 的公开契约，不把 Provider、MCP、Actor runtime 或 Scheme VM 依赖带入 `parrot-decision-core`。

### 目标和边界

Decision 负责版本化规则、受限表达式、冲突消解、结果解释、概率策略入口、事实快照、策略生命周期、灰度选择、缓存、治理和指标。节点副作用只形成 `ActionProposal`，由 Workflow、Actor 或 AgentActivity 执行。长等待、人工审批、补偿和流程恢复属于 Workflow。多步状态、belief、精确概率和随机采样属于 FSM。

Decision 的权威值是 `OrchestrationValue`。JSON Schema 只能通过 `SchemaSource::JsonProjection` 做显式 projection，不能替换 Parrot/Scheme 第一性 Schema 或 Datum。

### API 结构

| 组件 | 主要 API | 必须保证 |
|---|---|---|
| Input Adapter | `DecisionInputAdapter`、`DefaultInputAdapter`、`InputAdaptationContext` | 先 schema 校验，再生成稳定 input digest，租户/source/request id 不能为空 |
| Fact/Feature Snapshot | `FactSnapshot`、`FactSnapshotStore`、`InMemoryFactSnapshotStore`、`FileFactSnapshotStore` | snapshot id、tenant、version、source、digest 固定，同 id 不同内容返回 CAS 冲突，文件实现支持重启恢复 |
| Schema Checker | `SchemaChecker` | 输入、输出和 action arguments 分别校验，失败属于结构化错误 |
| Rule Model | `RuleSet`、`Rule`、`DecisionTable` | canonical digest、声明顺序、版本和默认结果稳定 |
| Expression | `Predicate`、`evaluate_with_budget` | 受深度、节点数和 Schema 限制，不执行网络、Rust、Scheme 或副作用 |
| Conflict Resolver | `ConflictStrategy` | `FirstMatch`、priority、`Collect`、`ErrorOnTie`、`DenyOverrides`、`PermitOverrides`、`MostSpecific` 显式选择 |
| Result/Unknown | `DecisionOutcome`、`UnknownOutcome`、`ActionProposal` | Unknown 带 reason/retryable/explanation，动作只是幂等提案 |
| Probability/Scoring | `DecisionProbabilityBackend`、`ProbabilityRequestContext`、`ScorePolicy`、`ScoringResult`、`calibrate_probabilities` | seed、sample budget、tenant/request/trace、deadline、outer budget 和 replay digest 由 FSM backend 提供，评分和概率分开记录；结果同时保留 `selected` 与声明顺序的 `selected_candidates` |
| Temporal/State | `TemporalRule`、`TemporalState` | valid window、cooldown、max count 和 sequence 显式传入 |
| Policy lifecycle | `DecisionPolicyRegistry` | Draft/Canary/Active/Retired、promotion、rollback、稳定 rollout 和 kill switch |
| Replay/Diff/Audit | `DecisionRecord`、`RuleSet::replay`、`RuleSet::diff`、`DecisionAuditRecord`、`RedactionPolicy`、`DecisionAuditSink`、`EventStoreDecisionAuditSink`、`EventStoreDecisionAuditExporter`、`FileDecisionAuditPublisher` | replay 比较完整结果，审计只保存脱敏后的 digest 并写入/分页导出 `DecisionEvaluated` 事件；文件 publisher 提供单机跨进程持久 event-id admission |
| External facts | `ExternalFactProvider`、`ProviderFactGateway`、`FactRequest`、`McpFactProvider` | capability、deadline、tenant、request id 和幂等键 admission，失败统一映射 Unknown；MCP 复用 Agent `McpSession` |
| Cache | `DecisionCache`、`InMemoryDecisionCache`、`FileDecisionCache`、`DecisionNodeExecutor::evaluate_cached` | key 包含 tenant、policy、input digest、snapshot digest，过期和按版本失效，文件实现使用 fsync+rename |
| Governance | `GovernancePolicy`、`GovernanceDecision` | action allowlist、高风险审批和拒绝原因可审计 |
| Metrics | `DecisionMetrics`、`DecisionMetricsSnapshot` | evaluation、Unknown、cache、conflict、budget、external Unknown 和 latency 单调计数 |

### 不变量边界

公开的实验分桶、策略 rollout 和 Workflow checkpoint migration 路径不能把已校验的内部不变量当成 panic 前提。摘要长度、权重区间、分桶命中和迁移边查找即使按正常流程不可能失败，也必须在实现层转换为稳定的 `DecisionError` 或 `WorkflowMigrationError`。这样损坏状态、未来版本漂移或并发恢复中的异常不会终止 runtime 进程，调用方可以按错误类别保留检查点、告警或拒绝恢复。

### 组件清单与边界

下面的清单是 Decision 应用的稳定组件边界。每个组件都必须通过
`OrchestrationValue`、Schema、预算、取消、Trace、Event 和 Unknown 契约连接，组件不能
通过隐式全局状态互相调用。当前代码已经提供的组件标记为“已实现待验证”，缺少跨进程、
远端或发布证据的能力仍然保持进行中。

| 组件 | 责任 | 当前实现与验收边界 |
|---|---|---|
| Ingress/Input Adapter | 固定 tenant、source、request、logical time，校验输入并生成 digest | `DefaultInputAdapter` 已实现。跨服务身份签名仍由部署适配器负责 |
| Feature/Fact Snapshot | 固定事实来源、版本、digest，恢复时阻止事实漂移 | `FactSnapshotStore` 的 Memory/File、CAS 和恢复已实现待验证。公司级 Durable Service 仍开放 |
| Schema/Type Checker | 分离 input、output、action arguments 的结构校验 | `SchemaChecker` 已实现，JSON Schema 只作为显式 projection |
| Rule Model/DecisionTable | 声明规则、表格 lowering、默认结果和 policy digest | `RuleSet`、`DecisionTable` 已实现并有 lowering 回归。策略构建期会校验每条规则、表格行和默认结果的 `output_schema`，非法输出在注册、digest、cache admission 前失败，不等到求值时才暴露 |
| Expression Evaluator | 提供纯数据谓词，限制深度、节点数和比较类型 | `Predicate` 已实现。不得执行网络、Provider、Rust 或 Scheme |
| Conflict Resolver | 处理 FirstMatch、优先级、Collect、Deny/Permit override 和 ErrorOnTie | `ConflictStrategy` 已实现。FirstMatch 必须保持声明顺序 |
| Result/Action/Unknown | 返回结果、解释、动作提案和可对账 Unknown | `DecisionOutcome`、`ActionProposal`、`UnknownOutcome` 已实现，动作不在 Decision 内执行 |
| Probability/Scoring | 区分评分、评级和概率分布，校验有限值、阈值和样本预算 | `ScorePolicy`、校准 API 和 FSM probability backend 已通过本机真实 Actor 复验，跨主机故障仍待验证。评分同分按 `FirstMatch` 保持声明顺序，`Collect` 返回全部最高分候选并将 `selected` 置空，`ErrorOnTie` 拒绝并列 |
| Temporal/State | 管理窗口、冷却、计数和 sequence CAS | `TemporalRule`、Memory/File store 与 FSM bridge 已实现待验证 |
| Policy Lifecycle | 管理 Draft、Canary、Active、Retired、promotion、rollback 和 kill switch | `DecisionPolicyRegistry` 已实现。运行中的 policy version/digest 必须固定 |
| Rollout/Experiment | 对 tenant、application 或稳定百分比分桶，保存选择结果 | `PolicyRollout`、`DecisionExperiment` 已实现稳定选择。实验统计、自动 promotion 和跨进程曝光归档仍由部署适配器负责 |
| External Fact/MCP Gateway | 读取外部事实并传播 capability、deadline、幂等键和 Unknown | 普通缓存、原子派发、只读对账、跨进程重放及标准 JSON-RPC 已在本机验证，公司环境仍待验收 |
| Cache | 缓存 Decision、Fact 和 Snapshot，隔离 tenant、policy、input 和版本并支持过期 | Memory/File 已做定向测试。PostgreSQL 共享决策和事实缓存已验证跨主机提升、撤权和重放，生产身份服务、自动选主和回切待验。 |
| Safety/Governance | allowlist、风险分级、审批要求、拒绝原因和脱敏 | `GovernancePolicy`、`RedactionPolicy` 已实现，审批执行由 Workflow/HumanTask 或 Actor 负责 |
| Replay/Diff/Audit | 只读 replay、版本 diff、shadow compare、摘要审计和可重放 exporter | `DecisionRecord`、`diff`、`RuleSet::shadow_evaluate`、EventStore sink/exporter 已实现待验证，外部签名和合规归档仍开放 |
| Metrics/Health | 统计评估、Unknown、冲突、预算、缓存和延迟，暴露健康快照 | `DecisionMetrics` 已实现单调计数。服务级 liveness/readiness、告警和 SLO 聚合属于部署层，不由 core 伪造 |

Rollout/Experiment 的边界必须保持明确。稳定分桶、实验 arm 选择和只读 shadow compare 是
Decision core 的职责。实验样本收集、统计显著性、自动 promotion、跨进程曝光归档和服务
健康检查需要独立的 runtime/deployment 组件，不能改变 replay 所使用的固定 policy version。

### 策略构建期 Schema admission

`RuleSet::validate` 和 `DecisionTable::validate` 是策略进入 registry、canonical digest、
cache 或 runtime 之前的唯一结构 admission。两者都会验证 `output_schema` 能接受每条规则
的输出以及 `default_output`。DecisionTable 还会对每一行的输出执行相同校验，因此 table
lowering 不会把非法值隐藏到生成的 `Predicate::All` 中。求值阶段仍会再次校验输入和最终输出，
用于防止反序列化、版本漂移或自定义存储返回损坏策略。

该约束只检查 Decision 自己拥有的值和 Schema。它不会把 JSON Schema 提升为权威类型，也不
执行 Provider、MCP、Scheme 或副作用。`SchemaSource::JsonProjection` 仍是显式投影，
Parrot/Scheme 第一性 Schema 和 Datum 的所有权保持在对应宿主层。

回归 `policy_validation_rejects_outputs_that_do_not_match_the_declared_schema` 覆盖规则输出、
默认输出和 DecisionTable 行输出三条 admission 路径。失败统一返回 `DecisionError::InvalidOutput`，
调用方应拒绝注册并保留原始策略版本，不得自动替换默认值。

Core 的 JSON Schema projection 也在策略 admission 之前执行严格的子集检查。未知关键字、重复
`required` 名称、空 `enum` 和 `minimum` 大于 `maximum` 的定义直接拒绝。运行时对于
`additionalProperties: false` 且未声明 `properties` 的对象只接受空 Map。整数值会按有限数值
边界检查小数 `minimum`/`maximum`，不再把这类约束静默当成缺失。JSON projection 仍只是一种
显式互操作表示，Scheme/Parrot 第一性 Schema 负责更精确的数值和媒体类型约束。

## 规则、时序、外部事实与审计链

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/PARROT_DECISION_ENGINE.md)。

`ScorePolicy::evaluate` 先按输入声明顺序建立候选索引，再应用 threshold，最后计算最高分集合。`ScoringResult.selected_candidates` 是该集合的稳定索引列表，即使策略不是 `Collect` 也会填充，保证审计和 replay 可以重建当时的并列候选。`selected` 表示最终单一选择，仅在策略需要单一结果时填充。

- `FirstMatch`、`HighestPriority` 和 `MostSpecific` 选择 `selected_candidates[0]`，输入顺序决定相同分数时的结果。
- `Collect` 在有并列时返回 `selected = None`，调用方必须消费完整的 `selected_candidates`，不能自行把第一个候选当作唯一决定。
- `ErrorOnTie` 在最高分候选超过一个时返回 `DecisionError::Conflict`，不会生成部分结果。
- `DenyOverrides` 与 `PermitOverrides` 仍由规则命中结果决定最终单一输出。它们的评分投影也保留候选索引，供解释和审计使用。

`ScoringResult::validate` 拒绝越界候选索引、`selected` 不属于候选集合、非有限 score/probability 和超出 `[0, 1]` 的概率。因而持久化或跨进程传输的评分结果在进入 Runtime、审计或 replay 前必须再次验证。`selected_candidates` 是结果契约的一部分，旧消费者反序列化缺失字段时按空列表兼容，但新 producer 必须始终写出它。

### FSM action 的事务边界

在 `parrot-orchestration-fsm-adapter` 使用 `FsmEffectIntent`，让真实 FSM action 返回
`action_output()`，把业务动作和显式 OrchestrationValue 参数放入候选转换。选择该路径的
handler 必须是纯函数，旧 handler 中直接调用的外部服务要移到受控 publisher 后端。
纯计算、评分、分布查询和模拟都不经过发布器。

1. 在隔离的候选 FSM 上计算转换。授权方给父上下文授予具体的 `fsm.effect.<action>`。
2. 把待提交的 DurableCommitRequest、NodeContext、InstanceSnapshot 和 TransitionResult 交给
   `stage_fsm_transition`。同一个 CAS 写入检查点、DecisionEvaluated 事件和 Outbox。
   冲突时丢弃候选，重新加载已提交事件，用 `recover_fsm_transition` 取回快照、完整决策、
   已扣减预算和 operation id。调用方必须继承这份剩余预算。
3. 为每种授权动作选择 `FsmEffectPublisher` 和持久化 IdempotencyStore。下游实现
   `FsmBackend::execute` 与只读 `reconcile`。必须回传请求的幂等键作为 operation id。
   调用发生后进程崩溃时，恢复者只查询账本。只有确认终态才 ack，未确认时不得重做。

示例和故障注入在 `crates/parrot-orchestration/parrot-orchestration-fsm-adapter/src/effects/tests.rs`。
[本机收据](../../docs/progress/evidence/orchestration-fsm-effects-32789806.json)
包含真实文件账本跨进程恢复，仍须独立验证公司服务与跨主机故障。

### 运行路径

### 事实绑定与索引

对含外部事实的运行，宿主先把已授权事实投影到输入，再用 `PostgresPolicyStore::admit_with_facts` 原子绑定选版、输入及事实快照。`recover_with_facts` 只读取原始记录。对照测试包含范围边界、混合数字类型、成员集合、字符前缀、缺失路径以及七种冲突策略。复现命令及存储保护要求见[使用指南](../../docs/PARROT_ORCHESTRATION_GUIDE.md)与[教程](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md)。 〔[T37-10.51](../../docs/progress/evidence/orchestration-decision-index-facts-2b252ba0.json)〕

### PostgreSQL 策略热更新

在 Decision Runtime 启用 `postgres`，迁移 `postgres_policy::POLICY_SCHEMA`，由宿主注入授权租户、公钥表和 Schema 注册表。使用 `PostgresPolicyStore::publish` 提交签名计划及不可变版本包。新运行通过 `admit` 记录选版，恢复通过 `recover` 复核历史事件。二者返回的 `PinnedPolicy::executor` 固定已验证规则。停用开关阻止后续准入和恢复，已运行的节点由宿主取消。生产密钥管理和主备提升仍需验证。详见[配置与回滚指南](../../docs/PARROT_ORCHESTRATION_GUIDE.md)。 〔[T37-10.50](../../docs/progress/evidence/orchestration-decision-deploy-2ba6c8db.json)〕

### 内存策略热更新

同一策略 ID 至多有一个 Active 版本。版本号是业务标识，允许使用 v9、v10、日期或自定义名称。
注册表不依赖字符串排序选择当前版本。将已有版本提升为 Active 前先在写锁内确认目标存在，
然后在同一临界区内更新目标并退役原 Active 版本。`rollback` 复用同一条路径。
目标不存在时保留原状态，其他策略 ID 和非目标的 Canary、Draft 版本不受影响。

一次评估只获取一份 `RegisteredPolicy` 快照，以同一份规则、版本和摘要执行、解释和记录。
历史决策通过对应版本回放，在新版本上回放旧记录应返回 `ReplayMismatch`。
验收用例使用四个读取线程和一个写入线程，每轮 512 次版本切换和 2,048 次读取回放。
连续 20 轮通过，证据见 `orchestration-decision-rollout-459bd7b2`。该验收仅覆盖单进程策略注册表。

1. Ingress 通过 `DefaultInputAdapter` 生成 `DecisionInput`。
2. 外部事实经 `ProviderFactGateway` 获取并写入 `FactSnapshot`。
3. `DecisionNodeExecutor::evaluate_cached` 按固定 key 查缓存，未命中后执行 RuleSet。
4. 结果封装为 `DecisionOutcome`，解释、Unknown 和 ActionProposal 一起进入事件和审计边界。
5. ActionProposal 先经 `GovernancePolicy::authorize`，再交给 Workflow、Actor 或 AgentActivity。
6. 恢复时使用原 policy version、input digest、snapshot digest、idempotency key 和 replay record，不重新读取漂移的外部事实。

### MCP 外部事实适配

### 外部结果和计量

普通事实缓存仅用于允许重复读取的来源。调用方再次发起相同读取时，之前的未知或缺失结果不会遮住恢复后的有效值。网关不自动补发业务操作。带派发日志的提供方必须关闭普通缓存，始终按原操作号查询。 〔[T37-10.61](../../docs/progress/evidence/orchestration-decision-fact-cache-935a8014.json)〕

- `FactResponse::is_cacheable()` 要求存在通过默认值限制的值、没有 Unknown、来源版本非空白且至多 256 字节，不含控制字符。显式 `Some(Null)` 是存在的值。仅有无效值时返回不可自动重试的 `SchemaMismatch`。来源明确返回 Unknown 时保留其原因、重试属性和操作号。
- 内存和文件缓存用请求逻辑时刻作为起点，到期时刻不含在有效期内。并发未命中仍可触发多次只读调用。相同响应不会刷新有效期，冲突响应将保留首个仍然有效的答案，迟到调用返回携带原幂等键的 `ExternalOutcomeUnknown`。自定义缓存也应在写锁内检查冲突，并返回 `DecisionError::OutcomeUnknown`。
- 升级前停止旧版写者。有效的旧文件仍可使用，旧版未知、缺失、无效记录按未命中处理。时间回拨时不读未来记录。显式配置短期缓存的宿主应隔离不同保留策略的文件目录。清理旧格式前保留业务日志和待对账凭证。

供应商返回 `DecisionError::OutcomeUnknown` 时，网关保留其 `retryable`、原因和操作 ID。升级时注意 `UnknownReason` 增加了 `ExternalOutcomeUnknown { provider, operation_id }`。穷举匹配的调用方需要增加分支，先升级接收者再升级写入者。对账使用原请求身份及操作号；缺失操作号时保留未知并查询业务账本。禁止据此生成新请求再次执行。输入或输出错误返回不可重试的 SchemaMismatch，不回显供应商携带的私有字段。

用 `ProviderFactGateway::with_metrics` 接入共享计数器，调用 `DecisionMetrics::external_snapshot()` 获取调用完成次数、未知次数、累计微秒、缓存命中和未命中。仅统计实际返回的 provider future，取消后丢弃的 future 不计完成次数。鉴权拒绝和过期请求发生在查缓存之前。命中不增加调用次数，绕过普通缓存的 journal provider 不增加缓存计数。外部调用包含 provider 内部对账和重放，不能据此推算远端工具实际执行次数。[双平台验收](../../docs/progress/evidence/orchestration-fact-outcome-420e0483.json)记录本机与 Linux 定向验证及外部 MCP 工程。

`parrot-orchestration-agent-adapter::McpFactProvider<T>` 是 MCP 到 Decision `ExternalFactProvider` 的唯一仓内适配入口。它持有共享的 `Arc<tokio::sync::Mutex<McpSession<T>>>`，因此复用 Agent 已有的初始化、能力协商、工具响应校验、Memory/Actor/stdio/Streamable HTTP/SSE transport、重连和 outcome-unknown 语义。Decision 不复制 MCP JSON-RPC 或 transport 实现。

创建 provider 时固定 MCP provider 名称。每个 `FactRequest` 必须匹配该名称，且 `fact_name` 作为 MCP tool name。租户、请求 id、deadline、当前逻辑时间、所需 capability 和幂等键会作为结构化 `AgentValue::Map` 参数传给 MCP 工具。调用前检查过期 deadline，调用期间使用剩余墙钟预算。超时、取消、断连、丢回复、未初始化、协议错误和工具错误分别映射成带 `UnknownReason`、`retryable` 和解释的 `FactResponse`，不把未知结果伪装成空事实。

MCP `ToolResult.structured` 使用 `AgentValue` 直接转换到 `OrchestrationValue`，保留整数、浮点、bytes、media、list 和 map。没有 structured 字段时才回退到 `ContentPart` 的文本、数据或媒体列表。这个回退仍然是显式值转换，不能把 JSON 当作 Decision 的权威 Datum。建议将 `McpFactProvider` 再包在 `ProviderFactGateway` 外层，以获得 capability allowlist、幂等响应缓存和统一的网关 admission。

最小接入形式如下：

```rust
let session = Arc::new(tokio::sync::Mutex::new(McpSession::new(transport)));
session.lock().await.initialize("2025-06-18", McpCapabilities::default()).await?;
let provider = Arc::new(McpFactProvider::new(session, "customer-facts"));
let gateway = ProviderFactGateway::new(provider, ["facts.read".to_owned()]);
```

`McpFactProvider` 的定向 conformance 收据是 `orchestration-decision-mcp-adapter-20261225`。该收据覆盖结构化结果、上下文参数、能力拒绝、断连 Unknown 和内容回退。它不覆盖远端持久化 session、跨进程恢复、公司 Durable Service 或完整 workspace 门禁。

### 工具回执与故障恢复

普通模式适用于允许重复读取的事实。网关依次检查请求、授权和 TTL，缓存键含租户、供应商、事实名、所需权限和幂等键。文件命中还会复核记录身份。缓存过期按未命中处理，读者不删除可能被并发替换的文件。多个客户端可同时首次读取，回填冲突处理见外部结果和计量。

有外部副作用或需要跨进程对账时，使用 `with_durable_recovery(events, scope, fact, capability, status_tool)`，其中 `events` 实现 `AtomicEventStore`。该模式禁用网关缓存。每次调用都先检查身份和权限，再以账本为准。原始工具与只读状态工具必须不同，路由由可信部署配置提供，禁止由规则输入任意指定。

| 操作流状态 | 准入条件和处理 | 恢复结果 |
|---|---|---|
| 空 | 以版本 0 原子写入派发意图，仅写入成功的调用方可派发原工具 | 竞争失败重读，写入回执不明时保留 Unknown |
| 有派发意图 | 核对命名空间、权限、状态工具和原请求。不论之前有无收到网络回复，仅调用状态工具 | 未查到、未完成、超时均保留 Unknown |
| 取得完成回执 | 以版本 1 写入终态，若竞争则重读并比较完整结果 | 同值复用，冲突或身份不符停止自动处理 |
| 已完成 | 校验记录与当前请求绑定，回放持久值和来源版本 | 可离线执行，无需重新初始化 MCP |

操作编号按完整的应用、运行时、租户、运行标识、供应商、事实名和幂等键派生。更换权限或状态工具不会产生新操作。请求体另外携带本次 `request_id` 和固定的 `original_request_id`。服务端必须按 `operation_id` 去重并提供只读查询，两个工具均应回显该字段。成功回执的 `structuredContent` 还必须包含 `status="completed"`、非空 `source_version` 和可验证的 `value`。JSON 中的 `$bytes`、`$ref` 等键只表示普通数据。

在写入意图后、网络派发前退出也会进入待查状态。此时 `pending` 和 `not_found` 只允许再次查询。只有外部系统能证明执行结果后才可解除不确定性。生产接入时必须约定对账保留期并审计人工处置，禁止删除意图或换键重发。单机证据见[缓存授权](../../docs/progress/evidence/orchestration-fact-cache-a35b6544.json)、[事实对账](../../docs/progress/evidence/orchestration-mcp-recovery-a02cb9ed.json)、[HTTP](../../docs/progress/evidence/orchestration-mcp-http-1bf7476c.json)和 [stdio](../../docs/progress/evidence/orchestration-mcp-stdio-df8bddb5.json)。

#### 跨机查询与离线恢复

在 Linux 验证机上编译独立测试程序，将它的绝对路径作为本机第二条命令的 `MCP_TEST`。两端使用同一源码和锁文件，测试机需支持 SSH 本地套接字转发和带 Python 3.10 以上版本的 Docker 镜像。

```sh
cargo test --locked --manifest-path integration/parrot-mcp-orchestration/Cargo.toml --lib --no-run
python3 -B tools/orchestration_handoff.py --case mcp --host "$HOST" --port "$PORT" --image "$IMAGE" --remote-bin "$MCP_TEST" --cycles 6
```

消费者分别在两台机器上运行。每个阶段都独立启动 Durable 服务，使用同一应用、运行时、租户和日志目录。

1. 初始客户端通过 Streamable HTTP 完成 JSON-RPC 握手，派发 `customer_profile`。服务端接受操作后断开连接，客户端保留 Unknown。
2. 另一台机器从日志加载原操作号，使用新的请求号调用 `profile_status`。服务端逐项核对租户、原请求号和操作号，必须没有第二次业务调用。
3. 关闭 MCP 服务。原主机上的新进程从 Durable 服务读取 `profile-v3`，确认分数为 7 且输入中的 `$bytes` 保持普通字段。离线指无需连接 MCP，仍然需要日志。

[MCP 双机验收](../../docs/progress/evidence/orchestration-mcp-handoff-b599de94.json)覆盖两个方向各 3 轮。测试使用隔离的 SSH 通道及单机文件后端，公司网关凭据轮换、存储副本切换及生产长稳仍待验证。

### 持久化 cache 与事实快照

### PostgreSQL 共享缓存和撤权

用同一写库验证了独立进程共享、失效和撤权。宿主先认证主体，按租户、应用和策略建立 `PostgresPolicyStore`。授予 `CacheResource::Decision` 指定的版本，或 `CacheResource::Fact` 指定的提供方、事实和权限。授权修订从 1 开始，缺失或禁用时拒绝访问。更新时检查预期修订并删除旧缓存。读取权限表的数据库角色不能修改授权，管理员仅可追加新修订。所有策略库事务明确使用 `READ COMMITTED`，在等待部署和授权锁后用下一条查询读取当前修订。 〔[T37-10.52](../../docs/progress/evidence/orchestration-decision-shared-cache-23a76084.json)〕

`PostgresDecisionCache::evaluate` 在同一事务恢复已绑定的运行并验证签名、停用开关和版本。缓存键包含策略包摘要、原输入、事实快照相关摘要及 TTL。读取时还要核对主体、修订、到期时间和完整性标签。TTL 为 0 时每次重新计算。管理员可通过更新修订使同一授权下的全部旧条目失效。

`PostgresFactProvider` 在调用前后分别验证授权，期间不占用连接。允许缓存的纯读取可按幂等键共用结果。并发未命中仍可能产生多次读取，调用方须保证同一幂等键只表示同一次业务操作。禁止外层网关跳过授权检查，持久派发类提供方可以拒绝缓存。调用途中发生撤权再授权、回填冲突或结果无法确认时，按原操作号对账。完整性标签不保护正文机密性，生产使用前需接入存储加密、密钥管理及身份服务。

#### 验证主备切换后的缓存和选版

在仓库根目录用 `python3 -B tools/orchestration_queue_failover.py --case decision-cache --local-only` 启动临时 PostgreSQL 主备。要求 PostgreSQL 17 工具在 PATH 上，使用普通用户执行。第一轮在两类缓存有效时切换，第二轮在撤权提交后切换。控制器确认同步复制采用 `remote_apply`，在备库提升前后对比部署、策略包、选版、事实快照、授权历史和缓存。 〔[T37-10.62](../../docs/progress/evidence/orchestration-decision-cache-handoff-0f696873.json)〕

| 独立进程 | 预期结果 | 事实源调用次数 |
|---|---|---:|
| `owner` | 部署修订 1，固定运行选中策略版本 2，按授权修订 1 填充两类缓存。第二轮在切换前撤权 | 1 |
| `takeover` | 第一轮命中两类缓存后撤权。两轮都以修订 2 拒绝读取，缓存为空 | 0 |
| `stale` | 持修订 1 更新授权返回冲突，数据库快照保持不变 | 0 |
| `renew` | 按修订 2 重新授权得到修订 3。首次读取重新填充，复读命中，然后发布部署修订 2 | 1 |
| `replay` | 部署变更后重新填充两类缓存。旧运行沿用原输入、快照和策略版本 2，新运行选择策略版本 1 | 1 |

另有四轮跨主机验证，主库始终位于 macOS arm64，备库位于 Linux x86_64。两种场景分别交换客户端角色。控制器确认复制中断时探测写入未获确认，停主后提升备库。计数来自进程内事实源替身。企业事实源、真实身份服务、自动隔离和选主、反向切换、持续负载仍需单独验收。

### 缓存键升级和冲突隔离

两个执行器可以共享缓存。假设第一条规则给出 `a`，第二条优先级更高且给出 `b`，两条规则都匹配。先运行 `FirstMatch` 会缓存 `a`，再运行 `HighestPriority` 必须得到 `b`。旧实现的键只包含策略 ID 和版本，第二次错误返回了 `a`。修复与复现见[验收记录](../../docs/progress/evidence/orchestration-decision-cache-2b4267c8.json)。

调用 `DecisionNodeExecutor::cache_key(&input, snapshot)` 获取与 `evaluate_cached` 相同的键。租户、策略 ID、版本及可选快照摘要保持独立字段。键内的 `input_digest` 现在是固定域 `parrot.decision.cache.v3`、规范规则摘要、冲突策略和原输入摘要组成的元组的 SHA-256。序列化使用 Serde JSON，与现有 Decision digest 契约一致。审计继续用原始 `DecisionInput.digest`。旧缓存条目自然失效，可按策略 ID 和版本清理。滚动升级期间应先隔离仍运行旧代码的实例，防止旧实例继续命中旧键。

缺失字段比较得到 Unknown，取反后仍为 Unknown。显式检查缺失应使用 Not(Exists)。规则仅在 True 时命中，默认结果由策略定义。改用三值逻辑和精确数字排序后，升级前应固定旧策略和输入，重放差异按 ReplayMismatch 处理。旧版 v2 缓存不再命中。 〔[T37-10.47](../../docs/progress/evidence/orchestration-predicate-truth-a0656312.json)〕

读取缓存前核验租户、来源和请求 ID 非空，输入 Schema 与规则一致、值有效且摘要可重算。提供快照时还要核对租户、身份、版本、事实名和摘要。自定义 adapter 需要保持与 `DefaultInputAdapter` 相同的规范摘要。校验失败返回不可重试的 `Unknown(SchemaMismatch)`，不读写缓存。快照仅用于固定缓存上下文，规则使用的事实需由调用方显式并入输入。摘要校验不能证明签发者身份。

### 指标口径

用 `with_metrics(Arc<DecisionMetrics>)` 显式指定聚合范围。纯规则求值、失败、冲突、谓词预算耗尽和累计毫秒在真正执行时各计一次。命中已缓存的 Unknown 只增加命中数，过期重算记一次未命中和一次执行。绑定失败发生在查询前。计数器饱和于 `u64::MAX`。并发读取是各计数器的瞬时观测，精确对账需等执行结束。此处不统计远端 FSM 调用和 MCP 往返。

`DecisionMetrics::health(&DecisionHealthPolicy)` 在同一快照上计算 `DecisionHealthSnapshot`。未知、冲突、预算和外部未知率用整数 parts-per-million，延迟用累计值除以完成数，避免浮点和高 cardinality 标签。返回 `Ready` 或带固定原因列表的 `NotReady`，没有评估或外部调用时对应比率为零。该结果只表达 Decision 组件 readiness，不替代服务 liveness、数据库连接检查或告警系统。策略阈值必须按部署 profile 配置并记录版本，不能从业务输入覆盖。

### 文件存储与恢复

`FileDecisionCache` 和 `FileFactSnapshotStore` 是不依赖 Actor 的本地持久化实现，适合单机生产部署、开发环境和跨进程 conformance。两者都接收根目录和可选 namespace，namespace 会被哈希为路径片段，避免租户或应用输入形成路径穿越。

`FileDecisionCache::put` 先把 JSON record 写入唯一临时文件，执行 `sync_all`，再 rename 到 digest 文件，并同步父目录。`get` 对损坏记录按 cache miss 处理，过期记录会删除。`invalidate_policy` 只删除完全匹配 policy id/version 的记录，避免错误清空其它策略版本。同步 trait 在异步服务中应由受控 blocking pool 承载。

`FileFactSnapshotStore::put_if_absent` 对每个 snapshot id 建立跨进程 lock，读取已有记录并比较 digest。同 id 同 digest 返回已有记录，同 id 不同 digest 返回 `SnapshotCas`。写入和恢复都会重新计算 canonical digest，防止部分写入或篡改内容进入 replay。数据库或公司级 Durable adapter 应保持相同 CAS、namespace、digest 和恢复语义。

文件型实现的定向证据是 `orchestration-decision-file-stores-20261225`。它覆盖新实例读取、过期、按版本失效、snapshot CAS 和 digest 校验。跨主机锁服务、数据库事务、故障注入、压力、长稳和发布门禁仍需独立证据。

### EventStore 审计 sink

末页的 `next = None` 表示当前快照已读完。使用 `export_page_with_cursor_store` 时，持久游标
仍推进至原偏移加本页读取的事件总数，包含跳过的非审计事件。空页和零条查询不改变进度。
跨 run 或偏移跳跃的响应在发布前被拒绝。收据见 `orchestration-decision-audit-position-8783d198`。

`parrot-decision-runtime::EventStoreDecisionAuditSink` 把 `DecisionAuditRecord` 写入通用 `EventStore`，使用 `EventKind::DecisionEvaluated`。事件 id 绑定 run id、step id、trace id、policy id 和 logical time。相同评估在恢复或重试时再次写入，会被支持 event id 去重的 store 视为同一事件。

事件 payload 只包含 tenant、trace、policy/version/digest、input/snapshot/output digest、脱敏字段列表和 logical time。它不写入原始输入、原始输出或动作参数，因此不会绕过 `RedactionPolicy`。`DecisionAuditSink` 是 runtime adapter 的异步边界，core 只保留 `DecisionAuditRecord`，公司级 EventStore 可以直接实现同一事件契约。

定向收据为 `orchestration-decision-audit-eventstore-20261225`。该收据验证本地 EventStore 的重复去重和 digest-only payload，不代表数据库事务、分布式 cursor、outbox exporter 或发布完成。

`EventStoreDecisionAuditExporter::export_page` 接收 run id、可选 `EventCursor` 和页大小，只消费 `DecisionEvaluated` 事件。它严格重建 `DecisionAuditRecord`，把 event id 一并交给 `DecisionAuditPublisher`，并返回下一 cursor。publisher 失败时不返回新的确认 cursor，调用方必须用原 cursor 重试。publisher 以 event id 做幂等，避免网络重试造成重复外部审计记录。

生产适配器可以实现 `DecisionAuditCursorStore`，用数据库行版本或公司 Durable Service CAS 保存每个 run 的 cursor，再调用 `export_page_with_cursor_store`。该方法先加载 cursor，所有 publisher 调用成功后才 CAS 推进。发布失败不会推进，多个 exporter 竞争时只有一个 CAS 成功，另一个必须重新加载 cursor。`MemoryDecisionAuditCursorStore` 只用于单进程和 conformance 测试。`FileDecisionAuditCursorStore` 提供单机跨进程的重启安全实现，按 run id 建立十六进制文件名，使用包含 owner PID、token 和创建时间的 create-new lock。Unix 上活跃 owner 不会因 stale threshold 被抢占，死亡 owner 超时后才可回收，旧 guard 只有在 token 仍匹配时才会删除 lock。它还使用 fsync+rename、父目录同步和完整 cursor CAS，会拒绝路径穿越、损坏 JSON、错误 run id 和旧 cursor 覆盖，删除 cursor 也经过同一 CAS 边界。EventStore 的 `DecisionEvaluated` 事件本身充当可重放 outbox，外部 publisher 必须以 event id 幂等。

Exporter 的定向收据为 `orchestration-decision-audit-exporter-20261225`。`IdempotentDecisionAuditPublisher` 提供按 event id 的内存成功去重和冲突拒绝。`FileDecisionAuditPublisher` 提供单机跨进程的持久唯一约束。它把 event id 无歧义编码为十六进制文件名，在包含 owner PID、token 和创建时间的 per-event `create_new` lock 下写入临时文件，执行 `fsync` 后原子 rename，并同步父目录。相同 event id、相同 `DecisionAuditRecord` 和相同签名的重试返回成功。记录或签名不一致、路径穿越、损坏 JSON 和锁等待超时都会失败。Unix 上陈旧锁只有在 owner 进程不存在且超过配置的 stale-lock 时间后才回收，旧 guard 不能删除 token 已变更的 replacement lock，无法解析的锁不会仅凭 mtime 被回收。该实现仍是单机 reference backend，跨主机唯一约束必须由 PostgreSQL/company Durable Service 提供。

文件发布器可以和 `SigningDecisionAuditPublisher` 组合，先由 `HmacSha256DecisionAuditSigner` 或公司 KMS signer 生成签名，再由文件发布器原子保存。收据 `orchestration-decision-file-audit-publisher-20261226` 和 `orchestration-decision-audit-lock-fencing-20261226` 覆盖重启恢复、相同事件重试、并发 admission、签名冲突、损坏记录拒绝以及活跃 owner、死亡 owner 和 replacement lock fencing。它不证明外部审计服务、跨主机锁、KMS 密钥轮换或合规归档完成。

`FileDecisionAuditCursorStore` 的收据为 `orchestration-decision-file-audit-cursor-20261226`，覆盖新实例重启读取、旧 cursor CAS 拒绝、并发首次写入只允许一个成功、删除 cursor、损坏记录和不安全 run id 拒绝。它只证明单机 reference backend。跨主机 cursor 唯一性、数据库事务 outbox、远端 fencing、KMS 密钥轮换和合规归档仍由部署适配器提供。

### 不可变审计归档

`FileDecisionAuditArchive` 提供合规归档的本地 reference backend。调用方将已经脱敏并签名的
`DecisionAuditArchiveRecord` 按一次导出页面封装成 segment。后端执行以下约束：

1. segment 不能为空，记录的租户必须一致，event id 不得重复，签名 key id、算法和签名值必须存在。
2. 记录数组的 canonical JSON SHA-256 同时作为 `payload_sha256` 和不可变 `archive_id`。manifest 保存租户、consumer、首末 event id、记录数、创建时间和 checksum。
3. segment 写入使用 owner PID/token 锁、stale-lock 原子 reclaim、临时文件 `fsync`、原子 rename 和目录同步。相同内容重试返回同一 manifest，不能覆盖不同内容。
4. 加载、枚举与重复写入共享同一套验证。目录须与租户、消费方相符，文件名必须为 `<archive_id>.segment.json`。校验记录数、首末事件、事件唯一性与摘要时使用原记录顺序。加载还要求调用方持有的清单与文件内清单完全一致。
5. `list_segments` 按创建时间和 archive id 排序。已有根目录下尚无对应订阅时返回空列表。目录不可用或任意 JSON 段损坏时整次查询失败。保留原段并停止推进清理游标。请独占管理归档根目录，避免并发替换目录或文件。
6. `new` 保留旧格式，只检查结构和摘要。需要核验来源时每次打开均注入 `with_verifier`。受信密钥从宿主取得，按事件 ID 与脱敏记录验签，拒绝无效签名或未知密钥。验签器不可用时返回 `Store`。事件签名不覆盖消费方、创建时间及整页次序，可信清单应独立保存。

示例代码：

```rust
// trusted_keys 来自宿主，类型为 BTreeMap<String, HmacSha256DecisionAuditSigner>。
let archive = FileDecisionAuditArchive::new("/var/lib/parrot/audit")?
    .with_verifier(std::sync::Arc::new(trusted_keys));
let manifest = archive.write_segment("tenant-a", "compliance-v1", records)?;
let records = archive.load_segment(&manifest)?;
assert_eq!(records.len() as u64, manifest.record_count);
```

该实现只保存签名后的脱敏摘要，不负责生成 KMS 签名，也不负责对象存储、跨主机复制、删除策略或法律保留。生产部署应实现同一 manifest/checksum 契约，将写入映射到公司 Durable Service 或合规对象存储，并把 KMS key id、轮换、撤销、复制确认和 retention policy 写入独立的部署证据。reference backend 的回归收据为 `orchestration-decision-audit-archive-20261227`。

### 绑定原始游标的版本化归档

`parrot_decision_runtime::audit_archive` 为独立归档订阅提供 `DecisionAuditArchiver`。
应用把同一租户的 `EventStore`、签名器、受信验签器和 `ArchiveStore` 注入构造函数。
`ArchiveScope.source` 由宿主分配，唯一标识应用、运行时与事件流所在环境。消费方必须独占自己的游标，不能复用在线发布器的订阅。源事件必须按追加顺序保留至确认成功。

#### PostgreSQL 部署

1. 启用 `postgres` 特性，由迁移角色在受控 schema 应用 `ARCHIVE_SCHEMA`。工作角色使用固定可信的 `search_path`，仅授予表的 INSERT、SELECT 权限。存储层需自行隔离租户读取权限。
2. 用连接主库的 `PgPool` 创建 `PostgresArchiveStore`，注入 `DecisionAuditArchiver::new`。保留期参数为绝对 Unix 毫秒。重试沿用原截止时间，不在每次调用时重新计算。
3. 数据库以操作号为主键，首次插入分配版本。并发冲突保留首次内容，等待后使用数据库时钟复核保留期。触发器拒绝普通 UPDATE、DELETE 和 TRUNCATE。管理员 DDL、物理备份回退、跨区复制、法律保留和合规对象锁需要独立控制。该表不会自动过期删除。

#### 消费和恢复

1. 从 `DecisionAuditCursorStore::load_snapshot` 读取位置和版本。将原快照、run、作用域和保留要求写入任务记录。操作号使用版本化元组摘要，包含原始游标及版本，不随请求页长或事件流尾部改变。
2. 调用 `archive_page`。单次最多 4096 条源事件，序列化对象上限 16 MiB。过大且确定未写入时降低页长。空页返回 `None`，仅含普通事件的非空页返回无决策清单的范围回执。对象只含顺序摘要、绑定信息和已签名的脱敏记录。
3. 写入结果为 `Unknown` 时保留原任务和操作号，只调用 `reconcile(run, &start)`。查无回执不能据此确认游标。已存在的版本按首次成功写入的长度重读源事件，检查事件顺序、脱敏内容、签名及保留期限。对账不写入、不调用签名器。源数据变化或验证失败时停止确认。
4. 将 `ArchiveReceipt` 保存在独立可信存储，调用 `acknowledge`。运行时重读归档和原事件，重新验签后以原快照 CAS 推进。CAS 冲突或结果未知时重新读取订阅版本与位置，按已保存回执核对，不能无条件覆盖。支持在线重置时应使用带版本的 `DurableDecisionAuditCursorStore`。
5. `load(&receipt)` 根据独立回执校验版本、摘要和记录签名，可在源事件清理后读取历史归档。更严格的新保留策略会阻止旧版本推进游标。归档确认只更新订阅进度，在线删除需要独立审批、备份和复制证明。未完成、结果未知和人工介入的业务记录继续保留。

可编译的消费示例在 `src/audit_archive.rs` 模块文档中。使用隔离测试库配置 `PARROT_ORCHESTRATION_DATABASE_URL` 后复现并发竞争、提交后丢回执及过期回滚。

```sh
cargo test --locked -p parrot-decision-runtime --lib audit_archive
cargo test --locked -p parrot-decision-runtime --doc
cargo test --locked -p parrot-decision-runtime --features postgres --test compiled_policy postgres::archive:: -- --ignored --test-threads=1
```

验收记录见 [T37-10.66](../../docs/progress/evidence/orchestration-decision-versioned-archive-b24e497a.json)。

#### 持久化归档订阅与提交对账

多进程归档应使用 `worker.subscription(store)` 获得 `DurableArchiveSubscription`。存储须同时实现 `CheckpointStore`、`AtomicDurableStore` 和 `EventStore`，支持写锁内的 `commit_with_validity`。专用流按来源、租户、消费方和 run 隔离。每次提交在同一事务中写入最新检查点和一条完整回执，检查点版本、事件序号和 fencing token 一起推进。工作进程不允许截断日志。事件 ID 是回执内容摘要，用于识别意外损坏。受信归档副本和密钥管理仍由宿主提供。

1. 保存 `start = subscription.snapshot(run).await?`。使用 `worker.archive_page(run, &start, limit)` 暂存归档。写入结果未知时只读调用 `worker.reconcile(run, &start)`，继续沿用首次页长和事件范围。
2. 持久保存暂存的完整回执，再调用 `subscription.acknowledge(&receipt)`。确认前重新对账和验签。写入只在保留截止时间前有效。若后端不支持写入时限，必须拒绝确认。
3. 确认结果未知时调用 `subscription.confirmed(run, &start)`，逐字段比对原回执。即使其他进程已确认后续页面，也能按原版本查找历史回执。`None` 只代表查询时尚未看到确认。不要跳过当前页，也不要依据相同偏移推断已成功。并发更新导致快照失效时重新读取。发现检查点与日志持续不一致时停止推进，核对持久副本。
4. 普通导出器的消费位置和专用归档订阅相互独立。旧游标不会自动迁移。切换前冻结旧写入，核对源事件还在，使用新消费方从头回放并验证。已清理源事件的部署须先从可信备份恢复。保留期、法律保留和清理审批另行管理。

使用隔离 PostgreSQL 和本机独立 Durable Service 复现两次重启、应答丢失、并发确认和历史读取。先设置 `PARROT_ORCHESTRATION_DATABASE_URL`。

```sh
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --features postgres-archive --test contract tests::archive:: -- --ignored --nocapture
```

本机验收记录见 [T37-10.67](../../docs/progress/evidence/orchestration-decision-archive-ack-c97562b9.json)。

#### PostgreSQL 同步备库提升

源事件和归档订阅使用同一租户的 `PostgresAtomicDurableStore`，归档内容使用同一复制组的 `PostgresArchiveStore`。控制器用独立进程分别写入和恢复，检查主库启用了 `remote_apply`，并观察目标 COMMIT 正在等待同步复制。只有旧主库已确认停止、备库完成提升并通过状态核对后，才允许恢复写入。

| 中断阶段 | 新主库上的归档 | 已确认回执 | 恢复动作 |
|---|---|---|---|
| 归档提交，事务保留 | 有 | 无 | 读回首次版本，验证原页并确认 |
| 归档提交，事务缺失 | 无 | 无 | 以原订阅快照和操作号补写，再确认 |
| 游标确认，事务保留 | 有 | 有 | 完整比对回执，继续下一页 |
| 游标确认，事务缺失 | 有 | 无 | 保留首次归档版本，只补确认 |

四项都要求首次提交返回 `Unknown`。若旧主库仍可能写入、复制状态不明确或回执不匹配，继续只读对账。没有归档却有确认记录时停止消费并核查数据完整性。测试会再追加一条决策，核对两份原始回执。最终归档数、源事件数、回执事件数、检查点版本和 fencing token 都应为 2。

在仓库根目录用安装 PostgreSQL 服务端工具的普通用户运行。跨机模式要求验收主机有兼容架构、同一主版本的 PostgreSQL 容器镜像及可用的套接字转发。应用进程位于原主机，数据库备库位于 Linux 验收机。跨区域合规存储和独立复制组之间的恢复需要另行验证。

```sh
python3 -B tools/orchestration_archive_failover.py
python3 -B tools/orchestration_archive_failover.py --host "$TEST_HOST" --port "$TEST_PORT"
```

两种部署的验收记录见 [T37-10.68](../../docs/progress/evidence/orchestration-decision-archive-ha-a5b46eb3.json)。

### 审计签名发布

#### Durable Service 接入

`DurableDecisionAuditPublisher` 实现 `SignedDecisionAuditPublisher`。传入实现
`AtomicEventStore` 的服务客户端、预期租户和 `DecisionAuditVerifier`。客户端绑定
application、runtime、tenant，允许为每个审计事件建立独立流。使用
`SigningDecisionAuditPublisher` 将它和当前签名器组合，再传给 exporter。

1. 事件 ID 必须稳定。用租户和事件 ID 的结构化元组派生专用流名，事件类型为
   `ExternalEventAccepted`，防止导出器把回执作为新的决策输入。
2. 写前和读回都核对身份与签名。以预期序号零原子写入，相同记录和签名可重试，
   已存在记录的内容或签名变化均拒绝。写入结果未知时保留请求 ID，按原事件 ID
   调用 `load` 对账。发布失败时保持原消费位置。
3. 验签可以注入受信密钥 ID 到验签器的 `BTreeMap`。轮换期间保留旧验签器，
   新事件用新密钥。旧事件重试应保留原签名，不能用新密钥覆盖旧记录。移除旧密钥后，
   历史记录验签失败会返回错误。密钥管理和归档策略必须遵从部署要求。

在仓库根目录复现同机独立服务验收。

```sh
cargo build --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --bin durable_service
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml signed_audit
```

证据 `orchestration-decision-audit-service-80412bc4` 覆盖同机进程重启、两个客户端、
签名和内容冲突、租户错配、双密钥窗口和撤销。双机验证见下一节。生产 KMS、多副本和合规归档仍待验收。

#### 服务端游标与中断恢复

多进程导出使用 `DurableDecisionAuditCursorStore::new(store, tenant, consumer)`。
`store` 是实现 `CheckpointStore + AtomicDurableStore` 的共享客户端，限定应用、
运行时和租户，允许使用专用 run ID。把同一个订阅的稳定名称传给所有副本。
每个独立下游分别分配名字。宿主必须校验租户授权，订阅名称只用于隔离进度。

1. 在服务端为租户、订阅、来源 run 的结构化元组派生一个版本化键。
   位置来自源事件流，包含扫描过的非决策事件。空轮询不重写进度。
2. 调用 `export_page_with_cursor_store`。发布成功后才提交位置。服务端检查
   checkpoint 版本并递增 fencing token。两个进程同时确认同一页时，只能有一个成功。
   冲突时重新读取进度，不能直接覆盖。发布与确认是两个事务，接收端始终按事件 ID 幂等。
3. 遇到 `DecisionAuditError::Unknown` 时保存 operation ID，恢复连接并重新读取。
   若进度已覆盖该页，继续读下一页。否则核对事件 ID 和原签名，按原位置重试。
   遇到损坏记录、错误租户、版本耗尽或撤销的密钥应停止导出并告警。
4. 重放优先使用新订阅。确需清空旧订阅时先停止所有旧导出器，再以已读 cursor
   为预期值 CAS 写入 `None`。服务保留版本。公开的 `EventCursor` 只有 run 和
   offset，同一个位置被重新使用后无法仅从这两个字段识别旧进程。

`export_page_with_cursor_store` 在读取页面之前调用 `load_snapshot`，发布成功后将原始
`DecisionAuditCursorSnapshot` 交给 `compare_and_set_snapshot`。自行导出时同样要保存原始快照。
`position` 保存来源位置。`version` 是由存储实现产生的不透明值，调用方不得重新生成或替换。
Durable 实现把租户、订阅和来源 run 派生的键与检查点修订号一起绑定。首次读取绑定修订号 0。
确认时先核对版本和位置，再用数据库的条件提交解决读取之后的竞争。清空位置也要递增版本。
例如旧进程读到修订 1 的位置 2，重置写入修订 2，重新发布到位置 2 时修订为 3。
此时旧快照不能推进到位置 3。即使两个位置都是 `None`，修订不同也必须拒绝。

旧接口 `compare_and_set` 只比较位置。内存、文件和未实现版本检查的自定义存储使用默认方法，
只能在暂停导出器后重置订阅。默认方法拒绝带版本的快照，Durable 方法拒绝缺失版本的快照。
修订号防止旧进程确认进度，已经发给归档端的记录需要另外按事件 ID 和原签名去重。

Cargo 会为集成测试自动构建并选择匹配的独立服务程序。

```sh
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test contract audit_cursor_
cargo test --locked -p parrot-decision-runtime cursor_tests
```

收据 `orchestration-decision-audit-cursor-d5d00b12` 覆盖双客户端并发确认、提交后丢回执、
独立进程重启、末页空轮询、增量签名发布、损坏记录和版本边界。

#### 双机交接验收

两台机器使用同一源码版本，连接条件见[双机测试环境](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md#双机恢复-scheme-等待点)。
在 Linux 运行第一条命令，将输出中 contract 测试程序的绝对路径用作第二条命令的 `AUDIT_TEST`。
第二条命令在另一台主机的仓库根目录运行。

```sh
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test contract --no-run
python3 -B tools/orchestration_handoff.py --case audit --host "$HOST" --port "$PORT" --image "$IMAGE" --remote-bin "$AUDIT_TEST" --cycles 8
```

[双机审计交接](../../docs/progress/evidence/orchestration-decision-audit-handoff-c3182420.json)完成 8 轮。首台机器写入一条非审计事件和一条签名审计记录。代理确认服务已提交游标后断开连接，
客户端收到带原始请求号的 Unknown。服务进程重启后另一台机器从位置 2 恢复，空轮询导出数为 0。
重置订阅后重放第一条签名，归档内容保持不变。拒绝旧快照后再用新密钥发布，位置到达 3。
移除旧验签器后旧记录读取失败，新记录验签成功。两台机器轮换客户端角色，服务仍在同一文件存储重启。
测试密钥只用于验证轮换协议。生产 KMS 和合规归档仍待验收。

#### 签名契约

`DecisionAuditSigner` 是签名边界。`HmacSha256DecisionAuditSigner` 提供服务本地的 HMAC-SHA256 实现，生产主机通过密钥管理系统注入 key id 和 secret。签名输入严格固定为 `event_id`、一个零字节分隔符和 `serde_json` 序列化后的 `DecisionAuditRecord`。记录已经只含脱敏字段与 digest，因此签名不会把原始输入、输出或动作参数带出审计边界。

`SigningDecisionAuditPublisher` 将 signer 和 `SignedDecisionAuditPublisher` 组合为现有 `DecisionAuditPublisher`。Exporter 不需要改变分页、cursor CAS 或 event-id 幂等逻辑。接收方使用相同 key id 和 canonical record 调用 `HmacSha256DecisionAuditSigner::verify`，event id、策略摘要、输入摘要、输出摘要或脱敏字段被改动时验证失败。公司级 KMS、非对称签名、密钥轮换和跨进程持久唯一约束应分别实现 `DecisionAuditSigner` 与 `SignedDecisionAuditPublisher`，不能把服务本地 HMAC 当作合规归档证明。

签名定向收据为 `orchestration-decision-audit-signature-20261226`。它覆盖发布前签名、正确记录验证、篡改拒绝和现有 exporter 兼容。该收据不关闭外部审计服务、事务 outbox、跨主机 cursor 或发布长稳门禁。

## 表达式和规则编译约束

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md)。

### 表达式语言

NumericExpr 读取 Integer、有限 Number、点分路径或 Binary 表达式。两个整数的加减乘和整除走 i64 受检运算。带余数的除法和混合类型运算使用 f64，整数转浮点必须能精确还原。无效数字、溢出、除零、缺失事实和类型错误产生 Unknown。比较操作直接使用 numeric_cmp，避免大整数阈值失真。策略反序列化开启 float_roundtrip。 〔[T37-10.49](../../docs/progress/evidence/orchestration-decision-expressions-5e47d675.json)〕

DateExpr 接受 YYYY-MM-DD、带时区的 RFC 3339、Unix 毫秒及输入路径。日期取 UTC 午夜，比较精度为纳秒。拒绝闰秒、未知偏移 -00:00 以及超过九位的小数秒。DateWindow 判断 start <= value < end。静态非法日期与非正宽度窗口在注册前拒绝，动态非法值返回 Unknown。窗口不会读取当前时钟。

RuleRef 在同一版本内按规则 ID 解析。引用只评估目标谓词，不触发目标的输出或动作，不向解释追加一次独立的顶层命中。单独的 evaluate_truth 缺少规则集，遇到引用时返回错误。发布前遍历全部分支，按引用展开成本检查每条规则最多 4096 个节点、深度最多 128。拒绝未知 ID 和环。运行时每次访问算术操作、常量、路径、日期、引用及谓词均消耗一步，子树共享剩余预算。未求值的短路分支不收费。

已实现 `Predicate::evaluate_truth`。缺失路径和无法排序的操作数返回 Unknown。Exists 显式判断存在性。Not 保留 Unknown。All 碰到 False 立即返回 False，Any 碰到 True 立即返回 True，否则有未知项时返回 Unknown。每个实际求值节点消耗预算，预算不足返回错误。只有 True 命中规则。缺失事实不能替代风控结论，部署高风险规则时默认值应选拒绝或人工复核。 〔[T37-10.47](../../docs/progress/evidence/orchestration-predicate-truth-a0656312.json)〕

比较整数与有限浮点值时，先将浮点值向零截断至 i128，与原整数比较，相等时再比较小数部分。此法覆盖 i64、JSON u64、负小数及超出整数范围的有限浮点值。相等谓词保留原生类型语义。缓存域升级至 v3，旧记录重算有差异时返回 ReplayMismatch。算术、日期与规则引用见本节 T37-10.49。编译索引和发布前样例见 §11.2。

Decision 引入受限、无副作用表达式，不允许执行 Rust、Scheme 或网络调用。第一阶段支持：

- 字面量、路径读取、布尔逻辑
- 数字和字符串比较
- `in`、`contains`、`starts_with`
- 数字加减乘除
- 日期比较和窗口判断
- list/map 长度和空值判断

表达式 AST 必须可序列化、可 hash、可静态分析。每个表达式限制最大深度、节点数和执行步骤。

### RuleSet 编译

同步备库提升前后比较部署、策略包、固定运行、事实快照、授权历史和缓存。分别在两类缓存有效时和撤权提交后切换。修订 2 禁止访问，旧写者持修订 1 更新须失败且数据库快照不变。修订 3 重新授权后首次访问重新填充。发布部署修订 2 后缓存再次失效，原运行仍绑定部署修订 1。 〔[T37-10.62](../../docs/progress/evidence/orchestration-decision-cache-handoff-0f696873.json)〕

来源版本须非空白、最多 256 字节且无控制字符。值须满足默认 `ValueLimits` 并且不带 Unknown。内存与文件按逻辑时间半开区间读取，在写锁内核对已存记录。相同响应保留原到期时间，冲突响应保留首个有效值并向迟到调用返回不可重试的 `ExternalOutcomeUnknown`。文件读取失败时避免盲目覆盖。旧版无效内容可由新有效值替换。普通缓存写入失败不改变已确认的源结果，显式冲突除外。 〔[T37-10.61](../../docs/progress/evidence/orchestration-decision-fact-cache-935a8014.json)〕

用调用方当前时间和本机 Unix 毫秒中较大者计算剩余量，转换为单调时钟截止点。首个事务在缓存读取后取数据库时钟，按更早的截止点修正后续调用。提交后再判断能否返回命中或启动供应商。每个事务按剩余整毫秒设置事务内 `statement_timeout`，保留更短的会话限制，超过 PostgreSQL 有符号 32 位毫秒范围时沿用会话设置。异步超时约束整个阶段。回填前复核授权，提交前核对时钟，提交后再次检查剩余时间。派发后超时保留原幂等键，返回不可自动重试的 `OutcomeUnknown`。 〔[T37-10.60](../../docs/progress/evidence/orchestration-decision-fact-deadline-5948f48c.json)〕

策略库在第一条查询前设置 `READ COMMITTED`。部署变更持有作用域排他锁，读取持有共享锁。访问缓存还需按主体及资源加锁，之后再查询最新授权。授权更新使用期望修订 CAS，追加授权并删除旧条目在同一事务提交。每次命中复核当前部署、停用标记、权限修订和数据库时间。HMAC 绑定作用域、授权与部署修订、键、到期时间及正文摘要，不提供保密性。 〔[T37-10.52](../../docs/progress/evidence/orchestration-decision-shared-cache-23a76084.json)〕

决策键绑定策略包摘要、快照与输入相关的缓存键和 TTL。外部事实按主体、提供方、事实名、能力与幂等键隔离，禁用上层缓存。调用期间释放数据库连接，返回后重新授权，撤权再授权也不接受旧响应。并发未命中可能触发多个只读请求，按键串行回填。后到的冲突响应保留原操作号并返回 Unknown，禁止覆盖有效值。具有派发日志且禁止缓存的提供方每次执行原有对账流程。

编译索引适用于顶层谓词及 `All` 的第一项。数值与文本阈值分别排序，首次取值对同一路径执行两次二分查找，严格比较排除整个相等区间。`In` 按类型敏感的标量桶去重。`StartsWith` 复用 UTF-8 前缀树，`Length` 按 Unicode 字符或容器长度缓存。`Exists` 区分缺失与 Null。每次求值独立缓存路径结果。索引命中与未命中都按原 AST 收取预算，`All` 的 Unknown 继续检查后续条件。复杂字面量、`Contains` 和组合表达式保留原遍历路径。 〔[T37-10.51](../../docs/progress/evidence/orchestration-decision-index-facts-2b252ba0.json)〕

`decision_fact_snapshots` 按租户、应用、快照号唯一。首次准入先在同一事务写入快照并重读核对摘要，再写入带版本号的选版记录。该记录绑定原运行选择、输入上下文、快照号和摘要。冲突时核对完整记录，失败则回滚快照。恢复重算绑定、规则、输入与事实摘要，拒绝缺失、损坏、跨租户、未来时间和降级恢复，且不得再次获取外部事实。绑定摘要用于完整性检查，外部事实真实性由受信宿主证明。

`decision_policy_heads` 保存当前修订号，`decision_policy_packages` 保存不可变的版本包，`decision_policy_deployments` 保存签名计划，`decision_policy_selected` 保存每个运行的 `DecisionPolicySelected` 事件。作用域由租户、应用、策略的有序 JSON 数组确定。每次发布提供唯一变更号和新修订号。签名绑定协议标识、作用域和完整计划。规则、策略和样例的原始编码由包摘要绑定，单包及计划各最多 8 MiB，每份计划最多 1024 个版本，必须恰好一个 Active。发布方在同一事务获得作用域排他锁，检查前一修订号，拒绝同版本异内容并严格复验样例。当前修订的相同发布允许重试。回滚通过新签名修订恢复旧版本的 Active 状态。 〔[T37-10.50](../../docs/progress/evidence/orchestration-decision-deploy-2ba6c8db.json)〕

准入和恢复使用同一作用域共享事务锁，并检查当前签名与停用开关。选版按既有 Core 稳定分桶算法执行，冲突时核对获胜者的完整事件。恢复时验证原签名、原规则包摘要、运行身份、版本、桶和规则摘要，不得用当前规则代替。编译缓存只保存最近一份计划并绑定宿主提供的 Schema 快照。紧急停用可跳过损坏包的读取，仅允许原版本清单和原灰度配置，不能追加新包。重新启用前复验完整计划。已移交节点的执行器保持快照，运行中撤权须由宿主取消。生产部署须对发布与读取使用不同数据库授权，禁止修改或删除历史表。外部 KMS 和主备切换待验。

CompiledRuleSet 预计算声明、优先级和具体程度三种顺序。编译时按规则限制 4096 个谓词节点和 128 层深度，拒绝非法字面量与长度区间。顶层 Equals 和 All 第一项的标量等值条件使用路径索引。按点分段访问 Map，空路径指输入本身，单次求值按需缓存路径和候选桶。整数和浮点类型分离，正负浮点零归于同桶。缺失路径保持 Unknown，All 遇到 Unknown 后仍需执行后续条件。索引仍按逻辑访问次数扣减预算，逐条构造解释。其他谓词走原求值器。暂无次线性总耗时保证。 〔[T37-10.48](../../docs/progress/evidence/orchestration-decision-compiled-b7fc0e96.json)〕

严格模式由 DecisionPolicyRegistry::production 创建。register_verified 接受 1 至 4096 个标识唯一的 PolicyExample。对同一输入、策略、Schema 及预算分别执行遍历和索引，要求两者与固定期望结果完全一致，包含命中、优先级、评估顺序及版本。成功后将规则摘要、样例摘要、策略、编译结果与 Schema 快照绑定。在写锁内拒绝重复版本并原子更新 Active。失败不占版本号。Draft 和 Retired 同样要求验证。默认注册表保留兼容入口。

灰度调用方须使用可信的 PolicyRollout。Allowlist 按租户和应用精确配对。admit_verified 重新计算选择，复核开关、摘要、状态和验证记录。DecisionNodeExecutor::from_verified 保留原快照，策略不符时求值和缓存准入拒绝。恢复新进程仍需独立保存策略和选择记录。此注册表仅在内存中，样例摘要不提供签名。

RuleSet 注册流程：

1. 校验 Schema 和表达式。
2. 计算 canonical digest。
3. 编译路径索引和候选规则索引。
4. 运行 golden examples。
5. 生成 immutable policy version。
6. 通过 registry 发布 active、canary 或 retired 状态。

规则执行输出。当前 Core 的稳定结构保持 `DecisionResult { output, explanation }`，策略摘要和审计摘要通过独立 API 生成，避免把 wall-clock 字段隐式塞入纯函数结果：

```text
pub struct DecisionResult {
    pub output: OrchestrationValue,
    pub explanation: DecisionExplanation,
}
```

调用方必须使用 `RuleSet::canonical_digest` 保存 policy digest，使用 `DecisionInput::digest` 和可选 `FactSnapshot::digest` 固定输入，使用 `DecisionAuditRecord` 写入 tenant、trace、policy、input/output digest 和脱敏字段。`DecisionExplanation`、`DecisionOutcome::Unknown` 和 `ActionProposal` 必须同时写入 NodeCompleted payload、DecisionEvaluated event 和审计存储。编排执行不能只保存 output。

`DecisionNodeExecutor` 在纯规则求值前执行两项 admission。已取消的
`CancellationHandle` 返回 `NodeError::Cancelled`，父级 `deadline_unix_ms` 已过期时返回稳定
`run_id:step_id` 的 `NodeOutcome::Unknown`。这两个边界保证 Decision 与 Actor、AgentActivity
和 FSM 节点共享取消、deadline、恢复和 Unknown 语义。回归证据为
`orchestration-decision-cancel-deadline-20261226`。

#### 审计 EventStore 和 exporter

`parrot-decision-runtime` 提供 `DecisionAuditSink`、`EventStoreDecisionAuditSink`、`EventStoreDecisionAuditExporter` 和 `DecisionAuditCursorStore`。sink 复用通用 `EventStore`，写入 `EventKind::DecisionEvaluated`。event id 绑定 run、step、trace、policy 和 logical time，重复写入必须由 EventStore 以 event id 去重。payload 只保存 tenant、trace、policy/version/digest、input/snapshot/output digest、脱敏字段列表和 logical time，不包含原始输入、输出或 action arguments。

exporter 通过 `EventStore::read_from` 和 `EventCursor` 分页读取，只消费 `DecisionEvaluated`，严格重建 `DecisionAuditRecord` 后交给 `DecisionAuditPublisher`。publisher 必须按 event id 幂等。仓内 `IdempotentDecisionAuditPublisher` 提供本地成功去重和冲突拒绝，`FileDecisionAuditPublisher` 提供单机跨进程的持久唯一约束。文件发布器把 event id 无歧义编码为十六进制路径，建立包含 owner PID、token 和创建时间的 per-event `create_new` lock，临时文件 `fsync`、原子 rename 和父目录同步保证崩溃边界。活跃 owner 不会因 stale threshold 被抢占，旧 guard 不能删除 token 已变更的 replacement lock。相同记录与签名可安全重试，冲突记录、签名冲突、损坏记录和不安全 event id 必须拒绝。外部服务仍必须以 PostgreSQL/company Durable Service 的持久唯一约束兜底。实现 `DecisionAuditCursorStore` 后，`export_page_with_cursor_store` 在所有 publisher 成功后用 CAS 推进 cursor，发布失败或并发 CAS 冲突都不会错误确认页面。`FileDecisionAuditCursorStore` 是单机跨进程 cursor reference，按 run id 建立隔离文件，使用同样的 owner PID/token lock、stale-lock 回收、完整 run 绑定校验、fsync+rename 和删除同步。EventStore 事件本身是可重放 outbox，外部 publisher 的 event-id 幂等是必须条件。跨主机 cursor、事务 outbox 封装、外部签名和合规归档由部署适配器实现，不能把 Memory/File EventStore 的本地成功当作生产外部审计完成。

`DurableDecisionAuditCursorStore` 利用同一服务的原子提交保存专用 checkpoint，每个租户、消费方、源 run 对应一条记录。CAS 预期版本与单调递增的 fencing token 共同约束提交，损坏记录必须报错。发布和确认分别提交，未知结果按事件 ID 与消费位置对账。详见 [服务端游标与中断恢复](../../docs/PARROT_DECISION_ENGINE.md#服务端游标与中断恢复)。

`DurableDecisionAuditPublisher` 使用 `AtomicEventStore` 的条件追加，每个租户、事件 ID 对应
一个不可覆盖的签名记录。可信验签器在写入和读回均执行验证，按 key ID 支持双密钥过渡。
记录或签名冲突时拒绝。传输 Unknown 保留请求身份，按原事件 ID 对账。导出末页持久化实际消费
偏移，不将末页标志用于重置进度。详见 `PARROT_DECISION_ENGINE.md` 审计签名发布章节。

审计归档使用 `DecisionAuditArchiveRecord`、`DecisionAuditArchiveManifest` 和
`FileDecisionAuditArchive`。segment 以签名后的脱敏记录数组计算 SHA-256，摘要同时作为
archive id，写入采用带 fencing 的文件锁、fsync、rename 和目录同步。相同 segment 重试必须
幂等，读取必须再次核对租户、记录数、event id 唯一性和 checksum。该 reference backend
验证了本地不可变性和篡改拒绝，但不替代公司对象存储的版本锁、跨区域复制确认、KMS/HSM
签名、法律保留和 retention 删除审批。生产适配器必须保留 manifest 与原始 cursor 绑定，
先确认归档成功，再按 retention policy 清理在线事件。Unknown、未完成运行和人工介入记录
在保留期内不得删除。

#### 文件型 cache 与 snapshot

`FileDecisionCache`、`FileFactCache` 和 `FileFactSnapshotStore` 是不依赖 Actor 的持久化基线。文件 cache 使用 namespace、临时文件 `fsync`、原子 rename、过期淘汰和精确键隔离。`FactCache` 的键固定为 tenant、provider、fact name 和 idempotency key，request id、deadline 和逻辑时间只参与 admission，不造成错误的跨请求复用。文件 snapshot 对 snapshot id 使用跨进程 lock，写入前重算 canonical digest，同 id 不同 digest 返回 CAS 冲突。它们适合单机和 conformance，异步服务应使用专用 blocking pool。PostgreSQL/company Durable Service 必须保持相同 namespace、CAS、digest、fencing 和恢复语义，并补充跨主机故障证据。Durable `FileStore` 的 stale-lock owner 探测在 Unix 使用 `kill(pid, 0)`，EPERM 仍表示 owner 存活，避免 Darwin 上过早接管有效锁。

Decision Core 的 Temporal、快照和缓存改用持久 `.lck` 文件上的进程级排他锁。禁止在进程间
通过删除锁文件抢占。遗留 `.lock` 标记须在停旧写入者后核实归档。详见[同机多进程验证](../../docs/PARROT_DECISION_ENGINE.md#时序状态在多个进程间恢复)。

`TemporalStateStore` 是冷却、窗口和计数状态的持久化边界。`InMemoryTemporalStateStore` 只用于单进程场景。`FileTemporalStateStore` 按 namespace 和 key 隔离记录，使用现有 `FileDecisionLock`、临时文件 `fsync`、原子 rename 和 `sequence` CAS。旧 worker 的 sequence 更新会返回冲突，重启后可以继续使用 `last_event_at` 和 `count`。跨主机部署必须将同一接口映射到带 fencing 的 Durable Service，不能把本地文件 CAS 当作分布式事务。

### 冲突和热更新

默认冲突策略是 ErrorOnTie。策略切换必须绑定 policy version，不能动态修改已经运行的 run。热更新只影响新 run，长流程继续使用 admission 时选定的版本。

灰度发布按 tenant、application、percentage 和 explicit allowlist 选择版本。每次选择写入 `DecisionPolicySelected` 事件，恢复时使用事件中的固定版本。
