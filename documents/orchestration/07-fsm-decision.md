# FSM：独立运行的状态机，也可以成为 Decision 的状态组件

FSM 解决的是状态转移问题。Decision 解决的是规则和策略选择。二者可以合作，但不应该互相吞掉职责。你可以单独运行 FSM，也可以在 Decision 中把 FSM 当前状态和转移概率作为一个输入组件。

## 先做确定性状态机

从 [deterministic_order.rs](../../crates/parrot-fsm/parrot-fsm/examples/deterministic_order.rs) 开始。给订单定义 Created、Paid、Shipped、Cancelled。事件是 pay、ship、cancel。每个事件只在允许的状态下生效。

确定性状态机的关键是：

- 当前状态只有一个。
- 规则匹配顺序固定。
- guard 不调用随机数。
- action 顺序固定。
- 未匹配事件有明确策略，通常是保持状态并记录拒绝。

先把这个版本跑通，再加入概率。否则当结果不对时，你不知道问题来自状态定义、随机源还是 Decision 规则。

## FsmRequest 的身份

编排适配器中的 FsmRequest 有 operation、machine_id、definition_version、instance_id、input、tenant_id、trace_id、span_id、deadline、budget、idempotency_key 和 metadata。

machine_id 标识机器，definition_version 固定规则版本，instance_id 标识一个业务实体。tenant_id 不能从 input 里读取。idempotency_key 要对同一个业务事件稳定。Transition、Evaluate、Distribution、Belief、Simulate、Replay 和 Actor 是不同操作，后端应明确声明支持哪些。

## FSM 的独立用法

独立用法不需要 Decision。订单服务可以直接调用 FSM backend，取得 FsmResponse，保存 operation_id 和状态输出。它适合：

- 协议状态管理。
- 设备生命周期。
- 订单状态。
- 连接会话。
- 需要严格禁止非法转移的领域。

独立 FSM 仍然需要 Durable。状态机响应丢失时，不能根据“事件可能没处理”重新发送事件。用同一个 idempotency_key 查询原操作。状态持久化成功但回复丢失时，恢复器应返回原响应或生成等价的恢复响应。

## FSM 作为 Decision 组件

Decision 可以在求值过程中读取 FSM 当前状态，或请求 FSM 计算一个分布。例如：

- 当前订单状态是 Paid，才允许进入退款规则。
- FSM 计算两条运输路线的延迟分布，Decision 用风险阈值选择人工或自动。
- FSM 返回非法状态，Decision 直接失败，而不是把未知状态当成普通值。

适配器要把 FSM 输出转成 Decision 输入，同时保留 machine_id、definition_version、instance_id、operation_id 和 replay_digest。这样解释可以说“本次决定使用了哪个状态机版本和哪一次状态快照”。

## 确定性和概率分开

确定性转移不构造随机域，不调用 RNG。概率计算可以使用 Distribution、Belief 或 Simulate。它们必须明确随机源、样本数、分布摘要和误差范围。

一个简单例子：

- 东仓占 60%，延迟概率 10%。
- 西仓占 40%，延迟概率 25%。
- 总延迟概率是 0.6×0.1 + 0.4×0.25 = 0.16。

如果已经知道订单来自东仓，就只能使用条件概率 0.1。不能先算总体概率，再把同一个总体概率套到东仓。把这个例子写成测试，检查抽样结果和手算结果。

## 概率请求的预算

概率计算可能消耗样本、CPU 时间和外部事实调用。FsmRequest 中的 BudgetSnapshot 应该给出上限。后端返回 samples 和 seed 时，适配器校验实际样本不超过外层预算。

超过预算不能返回一个“差不多”的概率并标记成功。可以返回明确的预算错误，或者返回带有不完整标记的结果，前提是业务策略接受它。对于放款、扣款和安全授权，通常应转人工。

## FSM Action 的副作用

状态转移的 action 可能发出消息、更新库存或调用 Actor。建议把状态变化和外部副作用拆成两步：

1. FSM 计算并持久化状态转移意图。
2. Durable Outbox 派发 action。
3. 外部回执确认后标记 action 完成。
4. action 未知时保持 Unknown，不重新计算另一条转移。

这样可以避免“状态已经变了，但 action 重复执行”。如果 FSM 后端本身把 action 和状态放在一个外部系统里，也要暴露 operation_id 和查询回执。

## Replay

Replay 不是把当前规则重新跑一遍。它应使用原 machine definition、原事件序列、原状态快照、原逻辑时间和原随机源。输出包含 replay_digest，调用方把它和 Decision 审计绑定。

升级机器定义后，旧实例通常继续使用旧版本。要迁移，明确列出当前状态如何映射到新状态、未处理事件如何处理、动作是否重新发出。未经迁移定义，拒绝把旧实例直接交给新机器。

## Actor 适配

FSM 可以运行在 Actor 内部，也可以作为 Actor 节点被编排 Runtime 调用。Actor 只负责生命周期和消息串行化，FSM 负责状态语义。Actor 重启时从 FSM Durable 状态恢复，不能从邮箱里的最后一条消息猜当前状态。

远程 FSM 请求要携带 tenant、machine、instance、definition_version 和 idempotency_key。收到远程结果后校验这些身份。远程返回 unknown 时，调用方查询原 operation_id，不发送新的 transition。

## Scheme 适配

Scheme 适配器只负责把宿主值和 FSM 请求映射起来。状态机定义和随机源仍由 FSM 组件控制。Scheme 不能通过任意脚本修改已部署机器的版本，也不能绕过预算和 capability。

## 动手练习

1. 拒绝 Created 状态下的 ship 事件。
2. 让 pay 事件提交成功后丢回包，恢复时只产生一次 Paid。
3. 用两个仓库的概率例子比较总体概率和条件概率。
4. 给 Distribution 设置样本上限，验证超限失败。
5. 在 action 发出后断开网络，确认状态和 action 都不会被重复生成。
6. 用旧 definition_version 重放旧事件，比较 replay_digest。

+
## 状态机定义的版本化

机器定义包含状态集合、事件集合、转移、guard、action、默认策略和概率模型版本。definition_version 是业务合同，不只是文件版本。状态删除、事件重命名和 guard 语义改变都应发布新版本。

运行检查点保存 machine_id、definition_version、instance_id、current_state 和未处理事件。恢复时按同一版本加载定义。新版本要接管旧实例，必须有迁移函数和测试。

## Guard、Action 和状态提交

Guard 应尽量纯。它读取当前状态和事件输入，返回是否允许转移。Action 可以产生副作用，因此最好把 action intent 写入 Durable Outbox，再等待业务回执。

推荐的转移顺序是：

1. 校验实例身份和事件版本。
2. 读取当前状态。
3. 计算 guard。
4. 以 CAS 写入新状态和 action intent。
5. 由 drainer 执行 action。
6. 用回执结算 action。

这样状态已经推进而 action 未完成时，恢复器能准确知道在等待 action，而不是重复判断 guard。

## 默认转移和非法事件

没有匹配规则的事件可以保持状态、记录拒绝、进入错误状态或交给人工。必须为每台机器声明默认行为。对付款和权限状态，通常不能静默忽略非法事件。

事件重复时，使用事件 id 或幂等键返回原转移结果。不同 payload 的相同事件 id 返回冲突。事件晚到时按状态和版本检查，不能因为它看起来合理就强行应用。

## 概率 FSM 的解释

概率状态组件要说明状态空间、转移概率、条件依赖、随机源、样本数和近似误差。Decision 使用它的输出时，解释中标记“这是概率估计，不是已发生事实”。

如果业务阈值敏感，使用精确推演或提高样本数。样本不足时返回预算错误或转人工，不要把低精度结果当成确定性结论。

## FSM 与 Actor

Actor 可以把一个 instance_id 串行化，FSM 仍然负责验证状态和事件。Actor mailbox 重放不应重复应用已经提交的事件。Actor 重启时从 FSM checkpoint 恢复当前状态和最近事件游标。

跨主机时，Actor delivery receipt 和 FSM transition receipt 都要保存。一个表示消息投递，一个表示状态转移。缺少其中之一时，恢复器要继续查证。

## FSM 与 Scheme

Scheme 代码可以触发 Evaluate 或 Transition，但不能自行编辑机器定义。宿主检查 machine_id、definition_version、tenant、budget 和 capabilities。Scheme 的异常映射成 FsmAdapterError，外部状态保持原样。

PendingToken 等待 FSM action 时，token 绑定 instance_id 和 operation_id。恢复后先查 action 回执，再决定是否 Resume。


+
## 状态机的调试方法

每次转移日志包含 instance_id、from、event、guard result、to、definition_version 和 operation_id。guard 未命中也记录原因，但不要记录敏感输入原文。

发现状态错误时，先重放事件序列，再检查是否有重复事件、版本不匹配或 action 结果未知。不要直接把 current_state 改成期望值，因为那会丢掉导致错误的历史。

## 复杂概率模型

多个随机变量组成依赖图时，先定义变量和条件依赖，再写分布。不能默认所有变量独立。把变量名、父变量、分布版本和约束写进模型清单。

模型响应返回的 replay_digest 应能覆盖机器定义、状态快照、输入、随机源和模型版本。只保存 seed 不够，因为模型定义可能已经变化。

## Decision adapter 的输出

适配器可以返回 fsm_output、state_snapshot、probability、replay_digest 和 operation_id。Decision 规则只读取明确字段。状态快照和概率估计不能混成一个数字。

当 FSM backend 返回 unknown 时，Decision 不应继续使用旧概率做放行。可以返回需要核查的 DecisionOutcome，或让流程进入人工路径。

## 独立组件的发布

FSM Core、FSM Actor 和 FSM Scheme 可以独立发布。Decision adapter 只依赖稳定的请求和响应合同。这样不使用 Decision 的设备状态应用不会被策略服务的版本拖住。

+
## 事件存储和状态快照

状态机保存当前快照用于快速读取，事件序列用于重放和审计。快照提交与事件追加需要有明确一致性关系。快照 revision 记录最后事件序号，恢复时检查两者一致。

事件序号不能被重新编号。归档后保留起始序号和摘要，重放器知道从哪一段开始读取。缺少中间事件时，拒绝生成看似完整的状态。

## 长时间 transition

一个 transition 可能调用远端 Actor 或等待设备回应。不要在状态机锁内等待网络。先提交 transition intent，释放锁，由外部执行器处理，最后以 receipt 完成状态或 action。

如果 action 未知，状态可以停在 WaitingAction。新事件不能绕过这个等待，除非业务定义了可替代路径。

## 概率结果的产品文案

把 0.72 显示成“估计风险约 72%，基于 10,000 次模拟”，而不是“风险为 72%”。显示模型版本、更新时间和是否存在近似误差。高风险决定需要人工确认。

## 状态机容量

实例数量大时按 machine_id、tenant 和 instance_id 分片。每个分片只允许一个写者，读取可以并发。分片迁移使用 lease 和 generation，旧 owner 不能继续写。


+
## FSM 的状态审查

列出所有状态和允许的事件，画出从初始状态到终态的路径。为每个非法事件写一个测试。为每个 action 写 operation_id 规则和查证接口。把默认事件策略写在机器定义里。

## 概率状态的验收

准备一个可手算的小模型和一个真实模型。先验证小模型的精确结果，再验证真实模型的样本、seed、预算和 replay digest。改变样本数时，结果可以变化，但不能超出外层预算。改变 definition_version 时，digest 必须变化。

## Decision adapter 的错误

后端不支持某个 FsmOperation 时返回明确错误。预算不足返回概率预算错误。回执未知返回 Unknown。机器版本不存在返回版本错误。所有错误都保留 machine_id 和 instance_id，便于排障。

+
## 设备生命周期案例

设备有 Registered、Provisioning、Online、Degraded、Repairing、Retired。Provisioning 期间收到 Online 事件可以转移，Retired 后任何恢复事件都拒绝。维修状态由 Workflow 控制，FSM 只验证允许的状态转移。

Decision 查询 FSM 状态判断是否允许远程升级。状态为 Degraded 时需要人工批准，Online 时可以自动。FSM 返回未知状态时 Decision 不做默认放行。

## action 回执

状态转移写入 action intent 后，Actor 执行升级。Actor 返回 Accepted，FSM 实例进入 WaitingAction。升级完成回执匹配后才进入 Online。回执未知时保留 WaitingAction，不能重新把设备设成 Provisioning。

## 概率和确定性并存

状态转移本身确定，延迟概率是另一个字段。Decision 可以根据概率选择资源，但不会改变 FSM 的确定性状态。这样业务状态可审计，风险估计可重放。
