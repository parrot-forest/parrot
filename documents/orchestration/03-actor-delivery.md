# Actor 节点：Ask、Tell、Stream 都要有明确的完成定义

这篇不从 Actor 的内部实现讲起，而从调用方的三个需求开始。你需要一个结果时用 Ask，需要把工作交给对方时用 Tell，需要持续接收数据时用 Stream。三种调用都可以作为编排节点，但它们的成功条件、取消语义和恢复方式不同。

## 先选调用模式

|需求|调用模式|节点返回什么|断线后先做什么|
|---|---|---|---|
|马上得到一个业务结果|Ask|已验证的回复或明确失败|按 request_id 查原回复|
|只要求对方接收工作|Tell|Accepted、Completed 或 Unknown|查 delivery receipt 和业务操作号|
|边产生边消费|Stream|连续 chunk、终帧或未知终态|查 stream journal 和最后确认序号|

不要因为 Ask 有返回值就认为它一定是同步调用。远端 Ask 也可能在服务端完成后，回复在网络中丢失。不要因为 Tell 没有返回业务结果就认为可以随便重试。Tell 可能已经改变了库存、账单或任务队列。

## 建立 Actor 节点

编排层的 Actor 适配器入口是 [parrot-orchestration-parrot-adapter](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/lib.rs)。节点请求应携带 tenant、application、runtime、run、step、attempt、deadline、capabilities 和稳定 operation_id。适配器不能从消息正文猜租户，也不能允许业务输入覆盖 deadline。

```rust
use parrot_orchestration_parrot_adapter::{
    ActorCallMode, ActorNodeAdapter, ActorNodeRequest,
};

let request = ActorNodeRequest {
    mode: ActorCallMode::Ask,
    operation_id: "order-42:inventory".into(),
    deadline_unix_ms: Some(deadline),
    // 其余字段使用当前 NodeContext 绑定
};
```

实际字段以当前 crate 的公开结构体为准。创建请求时，把可追踪身份集中在一个构造函数里，避免 Ask、Tell 和 Stream 三条路径各自漏传一个字段。

## Ask：结果优先的调用

Ask 的节点输出必须经过 Schema 校验。收到回复后先核对 request_id、operation_id、租户、目标 Actor、版本和内容摘要。核对通过后才能把回复传给后继节点。

一个安全的 Ask 流程是：

1. Runtime 生成稳定 request_id。
2. 适配器检查父 deadline 和 capability。
3. Actor 接受请求并返回 receipt。
4. 适配器等待回复。
5. 适配器校验身份、Schema 和版本。
6. Runtime 以 CAS 提交结果。

如果第四步超时，调用方不要立刻发送新的 Ask。先查原 request_id。如果没有业务回执，流程进入 Unknown。只有得到“未接收”的明确证明，才允许重新创建请求。

## Tell：接纳和完成是两回事

Tell 常用于投递命令。DeliveryReceiptStatus 有 Accepted、Completed 和 Unknown。Accepted 只代表目标 Actor 接受了消息，Completed 才代表适配器拿到了约定的业务完成回执。

把 Tell 节点设计成只返回 Accepted 也可以，但流程后续必须以“已接纳”作为条件，不能把它当成“库存已经扣减”。如果下游有业务账本，应该让它提供一个独立的 operation_id 查询接口，或由接收方发送签名回执。

## Stream：逐块传输和终帧

Stream 需要三个身份：stream_id、chunk sequence 和 operation_id。每个 chunk 只确认一次，终帧单独确认。接收端要能发现缺块、重复块和错误终帧。

生产者使用有界缓冲区。下游变慢时，生产者应该等待或按策略取消，而不是无限堆内存。接收端关闭时，生产任务要被取消并释放自己的资源。下游提前退出、正常终帧和网络断开是三种不同结局。

恢复时读取 StreamJournal。它至少要知道最后一个已持久化序号、最后一个已确认序号和是否收到终帧。没有终帧不能自动标记 Completed。重新连接应从最后确认的序号继续，重复块由接收端幂等处理。

## 取消路径

取消有三个层次。第一层是本地 Runtime 不再等待。第二层是适配器发送远端取消。第三层是远端 Actor 确认取消是否生效。第一层完成时，不代表第三层完成。

父流程取消时，子 Actor 请求收到的 deadline 应该立即失效。已经派发的远端写操作可能继续完成，所以恢复器仍要查 operation_id。取消请求本身也可能丢失。不要因为发送了 cancel 就把外部动作当成已撤回。

## Delivery Receipt 的写法

一张回执至少要说明 receipt_id、request_id、operation_id、目标、状态、时间、版本和可选业务结果摘要。不同阶段的回执不能复用同一个状态名。比如“消息进邮箱”与“业务扣款完成”应是两个不同的记录。

回执存储需要幂等。相同 receipt_id 和相同内容的重复写入应返回同一结果。相同 receipt_id 不同内容应返回冲突。迟到的回执不能覆盖已经核实的终态。

## 失败分类

Actor 适配器应区分：

- 参数或能力错误：请求没有发出，修正配置后可以重试。
- 目标不存在：业务明确失败，不能盲目重试。
- 传输超时：可能已发出，进入 Unknown。
- 远端拒绝：记录拒绝原因，是否重试由策略决定。
- 取消：记录谁发起、何时发起和远端是否确认。
- 回执损坏：不采纳结果，保留操作身份等待查证。

错误分类比错误字符串更重要。上层应该根据分类决定流程走向，而不是匹配一段英文错误信息。

## 本地 Actor 与远程 Actor

本地 Actor 可以共享同一个 Parrot Actor Runtime，但节点仍然需要自己的 admission。远程 Actor 需要额外的连接、认证、版本和回执服务。编排 Core 不应该知道这些细节，适配器把它们转换成 NodeOutcome 和可查询的凭据。

共享 Runtime 时，Actor 注册表和流程注册表应分别拥有版本。重新注册 Actor 不应改变已经运行的流程所使用的 binding。专用 Actor Runtime 适合高流量、独立版本或需要独立停机的应用。

## 动手演练

先把 Actor 节点换成一个返回固定库存的本地 Actor，再切成远程调用。然后分别制造：

1. Ask 回复在传输层丢失。
2. Tell Accepted 后工作者退出。
3. Stream 收到两个块后接收端断开。
4. Cancel 发送成功但远端仍完成写操作。
5. 旧版本 Actor 收到新版本节点请求。

每个场景都要有操作号和最终业务账本。没有账本或回执查询的 Actor，不适合承载不可逆的外部写入。

+
## Actor 节点的输入和输出 Schema

Ask 节点的输入 Schema 约束发送给 Actor 的消息，输出 Schema 约束回复。Tell 节点通常只有输入 Schema，但仍然要约束 Accepted receipt 的结构。Stream 节点约束每个 chunk 和最终汇总。

不要把 Actor 的内部消息类型直接当成编排公共值。适配器负责转换，转换失败应该在派发或接收边界返回结构化错误。这样 Actor 可以升级内部消息，而流程合同保持稳定。

## 父 deadline 的传播

父流程 deadline 是最晚时间。Actor 节点可以设置更短的节点 timeout，但不能把 deadline 改长。远端请求还要减去连接、发送、处理、回执和检查点提交所需的时间，不能把全部剩余时间都交给 Actor。

测试 deadline 时让连接建立、远端处理和本地写回分别消耗时间。父 deadline 到期后，适配器停止等待并保存操作身份。不要让一个没有取消能力的远端请求占满流程线程。

## 交付和业务完成的分层

一个 Actor 服务可以把消息写进 mailbox、把任务写进自己的数据库、完成业务动作并发出回执。四个阶段都可能有不同的失败窗口。DeliveryReceipt 应说明自己覆盖到哪一层。

应用在设计节点时写出完成合同，例如：

- 只保证消息进入邮箱。
- 保证任务记录创建。
- 保证库存扣减。
- 保证用户收到通知。

不同合同使用不同的节点输出和状态，避免一个 Completed 被不同团队理解成四件事。

## 流式输出的持久化选择

短流可以在内存中积累，长流要写入对象存储或分段日志。每个分段带 stream_id、序号、摘要、大小和写入状态。接收端确认后再推进 cursor。

如果业务允许丢弃中间块，只保存最后状态也可以，但要在 API 中明确。不能一边声称支持断点续传，一边只保留最后一个 chunk。

## 运行时注册

ActorRuntimeRegistry 保存运行时 handle 和健康状态。健康状态只用于选择目标，不能代替交付回执。一个实例健康并不代表某条消息已经完成。

注册表升级时使用 binding version。旧运行固定旧 binding，新运行按路由选择新 binding。运行中发现 binding 退休，进入恢复或迁移，不要直接切到任意新 Actor。

## 认证和租户

Actor adapter 从受信装配拿到目标和能力，不从消息正文接受目标地址、租户或权限。远端连接的认证身份和业务 tenant_id 是两个字段，都要核对。

跨租户的同名 Actor 不应被短名称解析到。目标引用至少包含租户或由宿主在固定 namespace 中解析。日志中的 Actor 名称可以脱敏，但 operation_id 必须仍可查找。

+
## Actor 节点的测试替身

测试替身要能控制四个阶段：admit、deliver、execute、receipt。每个阶段都可以返回成功、拒绝、超时或断开。替身还要记录目标、消息摘要、request_id、operation_id 和调用次数。

单元测试只验证 adapter 如何映射状态。集成测试再验证真实 Parrot Actor Runtime 的 mailbox、监督和生命周期。两个层次都通过，才能说明 Actor 节点可用。

## ordered tell 的边界

需要同一目标按顺序处理时，Tell 请求带 session_id 或 ordered sequence。发送方保存最后一个确认序号。序号跳跃、重复和旧序号要有明确错误。

顺序只在同一个会话和目标范围内成立。不能把两个不同 Actor、两个租户或两个业务对象的消息放进同一个序列。会话切换时生成新的 session identity，并保存切换原因。

## Actor 重启

Actor 重启后，邮箱中的消息、已接收的任务和已完成的业务动作分别恢复。适配器不能只看 Actor 进程是否健康来判断消息是否完成。它要查业务回执或 Actor 的持久 Journal。

如果 Actor Journal 与编排检查点都记录了同一操作，恢复时比较 operation_id、payload digest 和状态。两边内容不一致时停在 Unknown，不能由较新的时间戳决定谁正确。

+
## 远程取消的完整流程

父流程创建 cancel command，command 绑定原 request_id 和 operation_id。适配器检查目标版本和当前 lease，再发送 ActorCancelRequest。Actor 返回“已收到取消”只代表控制消息接纳。Actor 还需要返回业务状态，说明是否已经停止或已经完成。

如果取消和完成同时到达，按目标服务的顺序合同处理。一个合法结果是“业务完成优先，取消无效”。另一个合法结果是“取消在执行前生效”。适配器要把这两种结果映射成不同的 receipt，不能由网络到达顺序猜测。

## 业务消息的去重

Actor 接收端以 operation_id 或 message_id 去重。去重表保存输入摘要、结果摘要、状态和保留时间。相同身份相同输入重复到达，返回原结果。相同身份不同输入，返回冲突并停止。

去重保留时间至少覆盖 Runtime 的最大恢复时间和业务回执保留时间。过早删除去重记录，会让迟到重试重新执行外部动作。

## stream sink 的背压

StreamSink 有三种策略：等待下游、丢弃明确允许丢弃的中间值、取消整个流。默认不要丢弃。每次等待都受父 deadline 和取消句柄约束。

慢消费者测试要观察内存上限。生产者等待时仍然要能响应取消。下游关闭时，生产者释放网络连接和临时文件，并把最后确认序号写进 journal。

## 回执和事件

DeliveryReceipt 面向调用方，EventStore 面向运行历史。receipt 可以在事件中留下摘要，但不应把事件序号当成 receipt_id。恢复时先查 receipt，再用事件确认 Runtime 是否已经结算。

迟到 receipt 的处理要检查运行终态。Completed 后到达的相同 receipt 可以幂等确认，不同输出的 receipt 必须冲突。Cancelled 后到达的业务完成 receipt 交给业务策略，不能自动改写流程状态。


+
## 交付合同的评审问题

在 Actor 节点评审会上逐个问：

- 这个节点最终承诺的是收到消息还是完成业务？
- request_id 和 operation_id 哪个用于查请求，哪个用于查业务？
- Actor 重启后能否返回原 receipt？
- 迟到回执如何处理？
- 取消后外部动作可能继续吗？
- stream 缺少终帧时谁能证明完成？
- 目标版本退休后旧运行怎么办？

这些问题没有答案时，节点不应进入不可逆业务流程。先把适配器改成只读查询或人工确认路径。

## 一个简单的回执投影

给业务 UI 只返回 pending、accepted、completed、needs_confirmation 四种状态。内部仍保存完整 DeliveryReceiptStatus、错误码和 operation_id。这样用户看到的是稳定的产品状态，平台仍然可以精确恢复。

+
## 一个库存 Actor 的完整合同

库存 Actor 提供 reserve、release 和 lookup 三种消息。reserve 是 Tell，只有在库存服务返回业务回执后才算 Completed。release 是补偿 Tell。lookup 是 Ask，只读，可以在没有成功回执时查原状态。

编排节点为 reserve 生成 operation_id。Actor 接收后返回 Accepted。流程进入等待，直到收到 Completed 或查询到库存账本已经扣减。流程取消时发送取消请求，但如果库存已经扣减，仍然启动 release 补偿。

## Stream 的业务例子

价格服务按批返回一组报价。每个 chunk 是一个报价页，终帧包含总页数和结果摘要。接收端把每页写入幂等表，重复页不重复计价。终帧丢失时，流程保持 Unknown，直到价格服务提供清单回执。

## 版本兼容

Actor 消息携带 schema_version。新版本可以读取旧消息，但旧版本不能接收需要新字段的消息。兼容转换只发生在 adapter，不污染流程图的业务值。
