# Actor 调用、回执与取消

库存服务有三类请求。询价要在当前步骤得到一个价格，使用 Ask。刷新索引允许后台完成，使用 Tell 并决定是否追踪业务回执。导出所有可售批次要逐块交给下游，使用 Stream。三条路径可以共享一个运行时，期限和确认条件仍要按请求配置。

## 从调用方定义成功条件

|调用|可观察到的中间状态|交给下一步的前提|中断后先查什么|
|---|---|---|---|
|询价|请求已投递，正在等响应|回复属于本次询价，类型和金额符合约束|请求号、实际期限、迟到回复|
|刷新|邮箱接受，处理器尚未完成|只承诺排队时可返回接纳，承诺处理结果时另查业务完成|投递回执、业务操作号和去重记录|
|导出|收到了部分块|所有预期块和终帧通过校验，接收端已按契约确认|最后持久化序号、清单、缺口及终帧|

编排适配器的 `DeliveryReceiptStatus` 有 Accepted、Completed 和 Unknown 三种。拒绝或超时可能通过错误路径返回，不能自造同名枚举成员。调用方不能把一次成功发送升级成外部业务写入完成的证据。若处理器又转交另一个系统，还要明确 Completed 指向哪一层操作。

## 用两次超时检验取消

让父流程仅剩很短的可用时间，节点配置更长的等待。第一次堵住接纳入口，在收到请求之前触发超时，记录业务调用是否为零。第二次让处理器保存一条测试记录后再阻塞回复，父流程发送取消并停止等待。检查远端取消指向原尝试，迟到取消没有命中新尝试，原记录能通过操作号查到。将这两种超时归为一个可重试错误会产生重复写入。

导出时再增加一个慢接收者。用有界通道观察生产者是否随接收速度减慢，关闭接收端后验证流任务退出。故意丢失最后一个确认，重新连接时从已持久化的位置核对数据。单独测试流自然结束、下游提前退出和缺少终帧，三者不能共用一个成功断言。底层远程有序会话的约束另见本篇后段，启用编排节点并不会自动启用有序会话。

## 源码定位与公开成员

按全特性库存列出，成员按名称排序，枚举顺序不代表协议编码。源码行对应 `2a107d01`。表内只列直接公开成员，完整泛型、实现和特性条件以源文件为准。

|定义与位置|字段或枚举分支|固有方法或契约方法|
|---|---|---|
|[`parrot_orchestration_parrot_adapter::ActorCallMode`](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/lib.rs#L492) enum L492|`Ask`、`Stream`、`Tell`|—|
|[`parrot_orchestration_parrot_adapter::ActorNodeRequest`](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/lib.rs#L52) struct L52|`application_id`、`attempt`、`budget`、`capabilities`、`deadline_unix_ms`、`flow_version`、`idempotency_key`、`input`、`metadata`、`node_id`、`operation_id`、`parent_span_id`、`run_id`、`span_id`、`step_id`、`tenant_id`、`trace_id`|—|
|[`parrot_orchestration_parrot_adapter::ActorNodeResponse`](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/lib.rs#L276) struct L276|`output`|—|
|[`parrot_orchestration_parrot_adapter::ActorRuntimeHandle`](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/managed.rs#L48) struct L48|—|`bind`、`close`、`health`、`probe`、`profile`、`runtime_id`、`system`|
|[`parrot_orchestration_parrot_adapter::ActorNodeAdapter`](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/lib.rs#L540) struct L540|—|`call_mode`、`new`、`remote_tell`、`replay_stream`、`with_confirmed_cancellation`、`with_delivery_receipt`、`with_durable_stream`、`with_durable_tell`、`with_incremental_stream`、`with_stream`、`with_stream_sink`、`with_tell`、`with_timeout`|
|[`parrot_orchestration_parrot_adapter::DeliveryReceipt`](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/lib.rs#L382) struct L382|`detail`、`operation_id`、`status`|—|
|[`parrot_orchestration_parrot_adapter::DeliveryReceiptStatus`](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/lib.rs#L375) enum L375|`Accepted`、`Completed`、`Unknown`|—|
|[`parrot_orchestration_parrot_adapter::ActorCancelRequest`](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/lib.rs#L361) struct L361|`operation_id`、`reason`|—|
|[`parrot_orchestration_parrot_adapter::ActorFailureCode`](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/lib.rs#L499) enum L499|`MailboxClosed`、`MailboxFull`、`Request`、`Timeout`、`Unknown`|—|
|[`parrot_orchestration_parrot_adapter::ActorStreamFrame`](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/stream.rs#L91) struct L91|—|—|
|[`parrot_orchestration_parrot_adapter::StreamSink`](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/lib.rs#L333) trait L333|—|`cancel`、`close`、`send`|
|[`parrot_orchestration_parrot_adapter::ActorRuntimeError`](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/managed.rs#L10) enum L10|`Denied`、`Duplicate`、`Invalid`、`Missing`、`Shutdown`、`Unavailable`|—|

## 装配与调用

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_GUIDE.md)。

需要确认外部写入时，发送方使用 `ActorNodeAdapter::remote_tell(remote).with_durable_tell(journal)`。两端配置相同的租户、应用、Runtime、发送方所见完整地址与独立原子存储。目标端先认证，再调用 `journal.claim(&request)`。只有 `Ok(Some(claim))` 可以进行写入。业务用 `request.idempotency_key` 去重，在同一事务中保存 `claim.receipt` 生成的凭证，提交后再调用 `claim.settle`。

恢复时核对权限，从原检查点提取节点与上下文。用 `journal.ledger_key` 在可信账本查原交易，将原始回执交给 `journal.reconcile`。用日志替换恢复节点即可调用 `resume_ready_checkpoint`。没有凭证时仅能对未领取的消息执行 `withdraw_unclaimed`。已领取且没有凭证时保留 Unknown，交给业务方核实。

将客户端连接切到新主库前，先隔离旧写入端，确认备库已重放原提交。核对运行检查点、操作记录、事件及消费位置后再接管。无法证明原提交已保留时继续标记 Unknown。切换成功也应检查原实例的旧版本写入被拒绝。

跨机恢复时，在新客户端上配置与发起端一致的 Durable 作用域、节点定义、Actor 地址及订阅名。恢复进程不需要可用的 Actor 连接。先读原检查点并检查授权，再用可信业务账本结算。旧客户端重新上线后须重读检查点，禁止以缓存版本强制覆盖。

流式写入存在业务提交后进程退出的风险。目标端用 `ActorStreamId::from_command` 取得原调用身份，用 `ActorStreamManifest::new` 创建摘要器。每发送一个数据帧就按顺序调用一次 `record`，最终摘要由 `receipt` 接收。业务方把生成的回执与交易放在同一个事务内。只在业务提交成功后发送终帧。

恢复者先核对身份和权限，使用 `ActorStreamRecovery::invocation` 查询原调用号，从已认证账本取回回执并调用 `reconcile`。成功时调用 `replay_stream` 补发未确认的帧，接收端须去重。失败或取消无需重放，直接由 `resume_ready_checkpoint` 处理。原业务未记录回执、数据帧缺失或内容不符时保留 Unknown，禁止用空摘要代替原凭证。

消费端满、关闭失败或交付途中撤销时，保留原操作号及订阅名。等原消费者停止后再交给另一进程。按 `ActorStreamId` 和 `sequence` 去重，补发曾发送但尚未确认的末帧，成功关闭后才写终态游标。 〔[T37-04.15](../../docs/progress/evidence/orchestration-actor-sink-679362a8.json)〕

直接 tell 超时后按 `operation_id` 对账。需要自动恢复的业务应预先启用 `with_durable_tell`。已领取的请求无法撤回，恢复方凭原上下文从认证账本取回回执，先 `reconcile`，再 `resume_ready_checkpoint`。不要在等待回执期间重新投递。 〔[T37-04.16](../../docs/progress/evidence/orchestration-actor-tell-timeout-85efd7f7.json)〕

需要断点恢复时，服务端启用 `ActorStreamServer::with_journal`，客户端用 `with_durable_stream(journal, "primary", factory)`。两端共享租户隔离的原子存储。恢复前核验当前权限，按原节点和原上下文调用 `replay_stream`。接收端按调用号和帧号去重。服务端不可用时，可用 `ActorStreamRecovery::new` 替代原节点，仅恢复已有结果。禁止用重新发送 Open 代替回执核实。

`ActorNodeAdapter` 默认使用 ask，并把 run、node、step、attempt、稳定 `operation_id`、tenant/application 作用域的 `idempotency_key`、trace 和 deadline 放入请求。节点 timeout 会和父级 deadline 取较小值，不能由节点配置延长。需要 fire-and-forget 时使用 `with_tell`，结果为 `Null`。需要 handler 完成确认时注入 `DeliveryReceiptProvider`。`DeliveryReceiptStatus::Accepted`、`Completed` 和 `Unknown` 有明确语义，Unknown 会产生 `NodeOutcome::Unknown`。ask/stream 的交换超时以及 tell 的 receipt 超时也会进入 Unknown，因为 Actor API 无法证明消息是否已被处理。远端已入队后出现 `remote connection lost`、连接断开或同类链路错误时同样必须保留 Unknown，不能按普通失败重试。只有明确的 mailbox admission/backpressure 才是可重试失败，Actor 停止、业务 handler 错误和回复类型错误是终止失败。取消会发送带有同一 operation id 的协作式 `ActorCancelRequest`，但远端未实现取消时仍必须按 Unknown/取消恢复协议处理。`classify_actor_error` 暴露稳定的 `ActorFailureCode`，业务 handler 文本不会因为包含 `full` 或 `timeout` 被误判。

需要把流输出交给宿主时，在 `with_stream()` 后调用 `with_stream_sink(Arc<dyn StreamSink>)`。sink 每次收到带有 `request_id` 和单调 `sequence` 的 `StreamChunk`，适配器等待 `send` 返回后才继续下一个 chunk，最终 chunk 通过 `is_final` 标记并调用 `close`。sink 返回 `Retryable` 会映射为可重试的 `NodeError::Failed`，返回 `Rejected` 会映射为 `NonRetryable`，取消或 sink 错误都会调用 `cancel`。未配置 sink 时仍返回聚合 `List` 或 `final_output`，便于旧调用方迁移。该能力验证了适配器内的背压、顺序和取消边界，尚未宣称远端 Actor 已具备增量 stream wire federation。

`ActorNodeAdapter` 在调用前检查取消状态。适配器超时、节点超时与父级截止时间取最小值，回执等待、全部 `send` 和 `close` 共用该时限。自定义回执必须带原 `operation_id`，错配或超时返回原操作的 `Unknown`。不要直接重试已经发布了部分数据的操作。超时后清理 sink，显式取消时仅在 Actor 未回复的情况下发送协作式取消，两个通知并发等待，清理最多另用 50 毫秒。宿主的异步回调应主动让出执行权，不能阻塞执行器线程。`ActorNodeStreamResponse` 一次返回全部分块。需要远端按需生成时选择 `with_incremental_stream`，每个调用由工厂建立独立的 sink。先为接收者分配有界队列，再启动执行，异步消费直至终帧。独立进程示例见 [Actor 教程](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md#91-逐块传输)。

需要重启恢复时，服务端使用 `ActorStreamServer::with_journal`，客户端注入同一逻辑存储的 `ActorStreamJournal::subscribe`。首次拉取前保存 `ActorStreamId`。断线后按订阅名调用 `replay`，单页上限 256 帧。没有终帧时禁止猜测成功或自动重开业务操作。详见[恢复教程](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md#92-持久化输出与重放)。

启用 `parrot-orchestration-parrot-adapter` 的 `remote` feature 后可以直接绑定 `RemoteActorRef` 的完成回执：

```rust
let actor_node = ActorNodeAdapter::remote_tell(remote_actor_ref);
```

这个构造器要求远端 handler 完成后返回 `deliver_with_ack` receipt，邮箱只接纳但未完成、超时和断链都保持 Unknown。`ActorNodeRequest` 的远端 bincode 消息使用 adapter 内部的 binary-safe projection，核心 `OrchestrationValue` 的 JSON 和 Scheme Datum 表示保持不变。仓库已有同一 adapter fixture 覆盖两个 `RemoteActorSystem` 节点的 mem、真实 TCP、真实 QUIC 和 CA 验证的 TCP mTLS transport，并验证阻塞 handler 能收到协作式 `ActorCancelRequest`。独立双进程部署、证书轮换、跨进程重连和崩溃恢复仍要使用 federation 门禁验收。

```rust
let actor_node = Arc::new(ActorNodeAdapter::new(actor).with_timeout(Duration::from_secs(5)));
let registry = NodeRegistry::default().with_executor("actor", actor_node);
```

## 流式传输与远端取消设计

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md)。

### Runtime Handle

的本机实现位于 Actor 适配器的 `managed.rs`。下方 trait 是职责示意。实际公开 API 由 `ActorRuntimeRegistry` 管理实例，`ActorRuntimeHandle` 提供健康、绑定及关闭操作，`ManagedActorNode` 经 `NodeExecutor` 复用既有请求、回执、流和取消协议。 〔[T37-09.79](../../docs/progress/evidence/orchestration-scheme-managed-2b6d1ef8.json)〕

同一注册表拒绝重复 ID、重复实例、空归属和零额度。实例的执行配置与编排宿主 ID 各自独立。绑定时专用系统核验租户和应用。执行、恢复、证明查询都检查配置、节点类型、上下文节点 ID 及归属，并共享实例并发额度。宿主指定可信邮箱，脚本只引用目录别名。宿主修改映射必须更新持久目录发布标识。

首个关闭调用禁止新准入并确定宽限期。丢弃等待者不撤销排空任务。超时中断保留原操作号和 Unknown，关闭完成后不能复用旧绑定。关闭共享注册时保留宿主系统，关闭专用注册时等待该系统的停机结果。宿主仍应等待注册表 shutdown 完成后再复用 ID。同进程独立邮箱、监督树和额度共用 Tokio，进程故障和资源耗尽可能影响两者。生产健康出口、远端授权、跨主机接管须另验。

```text
pub trait ActorRuntimeHandle: Send + Sync {
    fn runtime_id(&self) -> &str;
    async fn health(&self) -> Result<RuntimeHealth, ActorRuntimeError>;
    async fn ask(&self, request: ActorNodeRequest) -> Result<ActorNodeResponse, ActorRuntimeError>;
    async fn tell(&self, request: ActorNodeRequest) -> Result<DeliveryReceipt, ActorRuntimeError>;
    async fn stream(&self, request: ActorNodeRequest, sink: StreamSink)
        -> Result<DeliveryReceipt, ActorRuntimeError>;
    async fn cancel(&self, request_id: &str, reason: &str)
        -> Result<(), ActorRuntimeError>;
    async fn close(&self) -> Result<(), ActorRuntimeError>;
}
```

`RuntimeRegistry` 只保存 handle metadata 和 factory，不保存业务 actor 的裸引用作为唯一入口：

```text
pub trait ActorRuntimeRegistry: Send + Sync {
    async fn register(&self, descriptor: RuntimeDescriptor,
        factory: Arc<dyn ActorRuntimeFactory>) -> Result<(), RuntimeError>;
    async fn resolve(&self, runtime_id: &str) -> Result<Arc<dyn ActorRuntimeHandle>, RuntimeError>;
    async fn health(&self, runtime_id: &str) -> Result<RuntimeHealth, RuntimeError>;
    async fn shutdown(&self, runtime_id: &str) -> Result<(), RuntimeError>;
}
```

共享 Runtime 使用同一个 factory 和资源池。Dedicated Runtime 使用独立 mailbox、supervision tree、concurrency policy 和 failure domain。

effective deadline 必须由调用方 deadline、节点 timeout、adapter timeout 和 runtime shutdown
deadline 取最小值。任何 adapter 配置都不能延长父调用 deadline。取消观察必须使用不会丢失
已发生信号的协议，例如 `CancellationToken::cancelled()` 或 `watch::Receiver::wait_for`，
不能先调用 `is_cancelled` 再依赖可能错过版本变化的 `changed()`。

Ask 的 mailbox 超时和适配器计时器均在限时 future 外执行清理。尚未收到 Actor 回复时，按原操作编号发送 `ActorCancelRequest`。接收过回复后只清理仍在等待的流。清理独立限时 50 ms，超时或取消通知入队均不能证明回滚。验证时先阻止回复，待调用返回 Unknown 后释放 Actor 并检查收到的取消编号。见[定向复验](../../docs/progress/evidence/orchestration-actor-ask-cancel-a3588351.json)。

调度层的超时与取消也可能先于 Ask 内部完成。派发前已经取消的运行返回 Cancelled。已派发且无法证明完成时，Runtime 按 `run_id:step_id` 保存 Unknown，禁止按尝试次数重新入队。若外层直接丢弃等待回复的 future，`PendingAsk` 在可用的 Tokio runtime 上转交一个限时 50 ms 的协作取消任务。已收到回复或取消责任已转交时不再重复发送。进程终止、运行时关闭或取消投递失败仍需查账，发送取消不证明业务已回滚。

[Actor 整图中断验证](../../docs/progress/evidence/orchestration-actor-dispatch-2f97bd8c.json)使用真实 ThreadActorSystem 与内存检查点，分别覆盖超时和入队后取消。调用方最多允许 3 次尝试，实际业务请求和取消消息均各一次，两个操作号与检查点一致。

#### 远端绑定和回执

仅对宿主通过 `ActorRuntimeHandle::bind` 创建的绑定生效。远端地址需开启 `remote`，经本实例的网关取得原生 `RemoteActorRef`。在保存引用前比较请求地址、网关返回地址和底层引用地址。拒绝重定向、未知引用类型和未开启特性的远端路径。绑定成功不证明连通。网关及其凭证由宿主持有，授权变更时关闭旧注册，更新目录发布标识并重新绑定。 〔[T37-09.80](../../docs/progress/evidence/orchestration-scheme-remote-acb03fea.json)〕

普通远端 tell 默认经 `RemoteDeliveryReceiptProvider` 请求完成确认。投递入队不能作为完成依据。可信宿主显式注入其他回执实现时负责保持该约束。持久 tell 还要求目标在业务提交后写入 `ActorTellReceipt`。传输层已确认而业务凭证不可核验时仍保留 Unknown。恢复者无须重连，读取原检查点的节点和上下文，使用 `ActorTellJournal::reconcile` 核验原业务凭证，再通过控制面 Resolve。已有回执不会使另一笔订单得到确认。

### StreamSink

`239b2d1c` 验证了聚合回复转发阶段的截止时间、错配回执拒绝和有界取消。取消先于调用时不得进入 mailbox。接收端已回复后，不再向它发送多余的取消消息。宿主清理通知并发执行，独立上限 50 毫秒。下列 bounded channel 和远端逐块协议仍须验收。

```text
pub struct StreamChunk {
    pub request_id: String,
    pub sequence: u64,
    pub content: OrchestrationValue,
    pub is_final: bool,
    pub usage: Option<UsageSnapshot>,
}

#[async_trait]
pub trait StreamSink: Send + Sync {
    async fn send(&self, chunk: StreamChunk) -> Result<(), StreamError>;
    async fn close(&self) -> Result<(), StreamError>;
}
```

StreamSink 必须有 bounded channel。消费者过慢时发送方等待背压，等待超时则产生 `StreamBackpressure`。最终 NodeOutcome 只保存汇总结果和最后 sequence，增量 chunk 写入事件流或外部 stream store。

#### 已实现的逐块协议 v1

在 `fb3ec704` 上，`ActorStreamCommand::Open` 携带一次完整的 Actor 请求和独立调用随机数。后续 `Next` 使用 `ActorStreamId` 和从 1 递增的期望序号。第一帧序号为 0。每个会话仅接受有界拉取请求。客户端要等宿主接受上一块，再消耗下一次拉取机会。协议复用 Parrot 的 ask、单向取消、注册表以及二进制值投影。普通 ask 的 `ActorNodeResponse` 同样使用二进制投影，人类可读的序列化保留既有格式。

- 会话容量和最长生存期由服务端配置。客户端未设置任何时限时默认 30 秒，所有拉取和宿主发送共享一个截止时间。服务端取请求剩余时间和自身上限的较小值。双方应保持时钟同步。
- `ActorStreamItem::Complete` 是明确的业务终态。接收端收到最后一帧并成功关闭 sink 后才返回含 `summary` 和 `last_sequence` 的 Map。空 EOF、错序、断线、失联、宿主输出失败均返回原操作的 Unknown。显式取消返回 Cancelled。首请求明确被拒绝接纳时可以重新申请容量。
- Actor 已返回后，StreamSink 的 `send`、最终帧或 `close` 失败都属于交付确认不完整，适配器必须返回原 operation id 的 `NodeOutcome::Unknown`，不得把 sink 的 Retryable/Rejected 文本转换成普通节点失败并自动重试 Actor。调用方应按 stream journal 或 operation id 对账后再重开消费会话。只有 Actor mailbox 在执行开始前明确拒绝接纳时，才允许保留 retryable Failed。
- 无 completion receipt 的 direct tell 收到底层 `ActorError::Timeout` 或 `TimeoutDetail` 时也必须返回原 operation id 的 Unknown，因为 timeout 可能发生在消息已经入队之后。只有明确的 mailbox admission failure 才能进入 retryable Failed。
- `Cancel` 仅针对具体调用。任务被丢弃时，适配器在可用 Tokio 环境中尽力通知双方，通知上限 50 毫秒。目标独立设置超时，回收无法继续的生产器。服务端使用异步惰性 Stream，业务逻辑应避免阻塞执行线程。
- 宿主负责鉴权、按原业务幂等键保存外部副作用、在需要持久回执时注入持久 sink。服务端表是进程内状态。目标重启后旧 Next 不会打开新生产器。调用方对账后再决定是否开启新会话，避免部分执行后重放。内存通道只确认入队。持久化已提交的帧需启用下节的日志。跨主机恢复、独立使用量统计和 24 小时长稳仍开放。

同机测试记录见 [orchestration-actor-stream-fb3ec704](../../docs/progress/evidence/orchestration-actor-stream-fb3ec704.json)。

#### 持久化输出和订阅确认

可选的 `ActorStreamJournal` 要求后端同时实现 `AtomicDurableStore`、`CheckpointStore` 和 `EventStore`，三者必须指向相同的可读写数据和命名空间，支持专用 run ID。宿主负责授权及租户隔离。128 位调用随机数构成存储键，检查点再次校验租户、应用、操作、尝试号和随机数。调用方必须持久保存完整的 `ActorStreamId`。

1. 以预期版本 0 登记调用，成功后才能启动业务生产器。重复调用相同身份、存储不可用和结果不明均不启动第二个生产器。业务幂等仍由稳定操作键保证，不能仅靠本次调用的随机数。
2. 零起始帧 n 在生产检查点版本 n+1 和事件长度 n 下提交，事务写事件及版本 n+2 的检查点。只有最终帧写 Completed 和完整 summary。存储成功后才返回对应帧。回执丢失后可读取已落盘的输出，不能凭传输状态推断业务失败。
3. 订阅检查点的版本等于已确认帧数，消费者名称限 1 至 40 个 ASCII 字母、数字、短横线或下划线。实时交付先校验生产记录，普通帧等待接收端成功，最后一帧还要等待 close 成功。提交后丢回执时重新读取订阅检查点。并发消费者可能同时投递同一帧，接收端以调用身份和帧序号幂等，CAS 仅防止位置回退。
4. `replay` 从订阅断点分页交付，零条请求不消费，单页最多 256 帧。消费者确认终帧后继续轮询不重复投递。生产者可在前缀已落盘时崩溃，未出现终帧的前缀仍可读取，但业务完成状态保持 Unknown，必须由宿主对账。旧生产器的任意内存状态不会复活。

[验证记录](../../docs/progress/evidence/orchestration-actor-journal-d3f2a04f.json) 包括同机独立进程文件恢复、原子提交丢回执及身份隔离。跨主机服务、生产存储保留与过期策略、生产器业务级恢复仍开放。

#### 由操作号恢复增量流

增加可选 `with_durable_stream`。旧 `with_incremental_stream` 和手工订阅仍由宿主保存随机调用号。新路径先以租户、应用、Runtime、运行和步骤的结构化数组摘要生成操作键，使用预期版本 0 写入专用检查点，只有成功提交的调用方才发送 Open。索引固定调用随机数、尝试号、订阅名、Actor 地址、节点、流程版本、输入、状态、元数据和权限。摘要只用于检查一致性。宿主必须实时授权并隔离存储。 〔[T37-04.17](../../docs/progress/evidence/orchestration-actor-bound-stream-9b906ed6.json)〕

操作索引与生产者预留在写锁内检查 UTC 毫秒窗口 `[0, deadline)`。接收端取请求时限和当前时间加会话上限的较早值，传给生产者。首个应答通道在预留时关闭会结束本地等待，实际提交可能已发生。创建生产者前复核通道、取消和时限。等待中断不撤销持久索引，也不授权重开。帧、消费游标和恢复回执继续按原版本规则提交。 〔[T37-04.24](../../docs/progress/evidence/orchestration-actor-stream-admission-a1898210.json)〕

启动时校验监督扇出、父节点数量、成员和哈希环预算。更新成员和探测刷新复用安装策略。目录容量另按含历史记录的资源集合核算。 〔[T37-04.25](../../docs/progress/evidence/orchestration-shard-policy-a7be4e13.json)〕

排队、持久准入、收取回执、发送各帧和关闭共用一次期限。同步阻塞无法硬抢占，返回后复核时限以拒绝晚到成功。清理和查询既有回执仍可独立完成。 〔[T37-04.26](../../docs/progress/evidence/orchestration-actor-budget-5e5427d2.json)〕

只有匹配尝试的 NotStarted 或 Stopped { effects: false } 可确认取消。Requested 需要继续查账。副作用、丢失或迟到回执、错票、重启和未知状态均保留原操作号。服务端票据仅在本进程和期限内可查，不能替代业务幂等账本。 〔[T37-04.28](../../docs/progress/evidence/orchestration-actor-attempt-2acb27b6.json)〕

重复准入只读原结果。缺少证据、摘要不符、存储不可用或提交回执丢失均不创建第二个生产者。初次提交至发送 Open 之间发生故障也可能留下无帧记录，需业务方核实。索引、帧及确认记录必须共同保留到所有重试和对账结束。生产者仅写入部分帧时保留 Unknown，不能据此重新执行业务。

恢复者用可信部署目录中的地址和原消费者名构造 `ActorStreamRecovery`。通过 `replay_stream` 给幂等接收端补读一页。消费者收到最终帧并确认关闭后才能提交终态。只读 `resolution_proof` 对照索引、消费游标、生产检查点及末帧事件，核对最后序号、摘要和后续页为空。只有完全一致的记录才能用于 `resume_ready_checkpoint`。恢复进程不需要 ActorRef。若还有新的 Actor 节点待执行，须为那些节点保留在线执行器。

ask、tell、聚合流和增量流统一提供中断操作号。调度器外层超时或取消后，已可能接收的调用保持 Unknown。协作取消限时 50 毫秒，已回复的 Actor 无需再次取消。显式取消、超时及 future drop 分别保留原因。收到协作取消不证明外部业务已撤销。

### 持久 tell 的业务回执

在适配器显式选择 `with_durable_tell`。发送者和目标共用专用存储，支持原子提交、检查点和事件分页读取。租户、应用、Runtime、运行、步骤的结构化摘要生成稳定业务键，原操作号继续用于 Runtime 与协作取消。请求摘要绑定目标地址和实际投递内容，恢复时复核原节点、流程版本、尝试号、输入、状态、元数据和权限。禁止从不受信任的消息决定存储、租户或目标地址。 〔[T37-04.18](../../docs/progress/evidence/orchestration-actor-tell-ddaf51af.json)〕

| 原状态 | 条件与写入 | 对业务方的约束 |
| --- | --- | --- |
| 无记录 | 预期版本和事件序号均为 0，提交 Offered | 只有收到成功确认的发送者可调用一次传输。丢确认不自动补发 |
| Offered | 目标校验权限和截止时间，`claim` 独占提交 Claimed 和随机领取标识 | 只有收到有效领取对象才可执行业务。领取前已过期不执行。提交后发现已过期则尝试登记取消 |
| Offered | 取消方通过 `withdraw_unclaimed` 以相同预期版本提交 Withdrawn | 领取和撤回互斥。撤回成功可以确定取消 |
| Claimed | 目标用 `receipt` 构造业务凭证，业务提交后再 `settle`。恢复者可用 `reconcile` 补登同一凭证 | 禁止再次领取。仅接受相同终态重入。成功输出 Null，确认取消或失败返回对应停止原因 |
| 终态 | 复核检查点、事件序列、领取身份及凭证内容 | 缺失、冲突、损坏或未证实的结果不得转为成功 |

持久 tell 取父截止时间、节点与适配器超时、30 秒上限的最小值。提交后仅使用剩余时间派发和读取回执。中断时撤回与协作取消各有至多 50 毫秒清理预算。超时未确认、已领取但业务未明、领取提交丢确认均保留 Unknown。只有已确认未领取才可主动撤回。领取后进程消失且业务账本无凭证时须人工核实，不能按租约超时重新执行。

Offered 与 Claimed 均以 `commit_with_validity` 提交，存储取得写锁后在发布前检查 UTC 毫秒区间 `[0, deadline_unix_ms)`。等于截止时刻即拒绝。未实现限时写入的后端默认返回 Fenced。未获确认不得派发或执行业务。Withdrawn 和 Settled 仍需版本与身份校验，允许到期后写入，以便撤回尚未领取的请求和补登已完成业务的凭证。 〔[T37-04.23](../../docs/progress/evidence/orchestration-actor-tell-deadline-ef0c93cb.json)〕

摘要用于发现错配和损坏。调用方必须认证业务账本，还需在领取和恢复时核验实时授权。业务提交和凭证必须在同一个业务事务内。编排检查点与外部业务不构成分布式事务。原操作、回执及事件须保留到对账和重试窗口结束。本机测试使用单个排他创建并同步写入的文件模拟业务插入，未覆盖生产多副本、真实付款与密钥服务。

### 没有终帧时的业务对账

适用前提为已绑定的持久流、已提交的生产者预留和可信的业务账本。授权方提供原地址和订阅名。生产者按调用身份初始化 `ActorStreamManifest`，按序记录每一个数据帧，外部事务同时保存业务结果和 `ActorStreamReceipt`。回执覆盖调用随机数、作用域、尝试号、帧数和顺序、业务凭证编号与结果。摘要仅检查一致性，宿主负责核验来源和实时权限。 〔[T37-04.19](../../docs/progress/evidence/orchestration-actor-stream-receipt-d98d4f5c.json)〕

1. 恢复端核对原运行、节点、输入、状态和权限并取得调用号。生产者预留版本为 1。若有 N 个数据帧，检查点应为 N+1。按每页最多 64 条核对事件、页边界和内容摘要，包含消费者已确认的帧。前缀缺失、越界、摘要不符或多出事件时不得覆盖原记录。
2. 预期检查点版本 N+1 和事件序号 N，以一次原子提交写入版本 N+2、终态凭证和终态事件。导入的检查点使用 flow_version 2 防止缺少凭证时退回旧格式。原有流仍读版本 1。升级需先部署读取端。提交丢确认或并发写入后，只有读回完全相同的检查点及历史才可接受。
3. 成功结果的末帧序号为 N，仍需接收端 send 和 close 成功并写入游标，才可恢复原运行。已确认失败或取消只登记停止事件，禁止生成成功摘要。无凭证和前缀不符保留 Unknown。未写入的数据帧无法靠终态凭证恢复。
4. 恢复时重复验证导入记录需要扫描完整前缀，成本随帧数增加。宿主须保留原始事件、调用索引、回执和游标。生产多副本及账本接入须另行验收。

### 双机交接与线程栈

`run_with_cancel_and_budget_context_and_checkpoint` 和 `resume_ready_checkpoint` 使用 `Box::pin` 保存调度 Future，每次进入调度增加一次堆分配。调用者继续直接轮询，取消及 drop 语义不变。Linux 测试进程中发起与恢复 Future 分别由 33,568 和 37,960 字节降至 4,064 和 12,168 字节。该测量表示 Future 静态大小，不表示峰值栈使用。外部消费者对嵌套交接入口设置 16 KiB 回归检查。 〔[T37-04.20](../../docs/progress/evidence/orchestration-actor-receipt-handoff-1dbf9125.json)〕

目标和文件服务分进程运行。发起端持久化 Unknown 后，测试重启服务，再由另一台机器读取同一租户的原始检查点。错误租户被拒绝，同一测试账本凭证重复导入无额外业务副作用。流成功需要补发序号 1，停止结果不得生成输出。第二次重启后发起端用旧版本比较并交换，必须被拒绝，重读终态保持一致。此测试中没有生产账本、数据库副本切换或认证轮换。

### 同步备库提升与操作记录

隔离测试用 `StoreBackedDurableService<PostgresAtomicDurableStore>` 服务同一应用、运行时和租户的多条记录。目标退出后在两个窗口之一执行提升。第一种在恢复者查证前切换，第二种在结算完成、原客户端尝试旧版本写入前切换。 〔[T37-04.21](../../docs/progress/evidence/orchestration-actor-pg-promotion-11d910c2.json)〕

进入消费端前、异步验证和发送中、关闭中及成功返回后检查取消。取消先到时丢弃待完成的交付 future，拒绝确认。提交已进入存储后以同一订阅重读结果，禁止重开 Actor。外部效果与游标间没有分布式事务。观测层中的 Actor 执行及带超时的持久流准入使用堆分配，避免默认栈上嵌套过深。双机测试须保留默认线程栈。 〔[T37-04.15](../../docs/progress/evidence/orchestration-actor-sink-679362a8.json)〕

真实 TCP 用例的节点期限为 2 秒，适配器期限为 1 秒。目标独占领取并同步写入业务回执后挂起。目标收到同一操作号的 `actor exchange timed out` 取消后退出，退出码为 74。控制器比较取消标识与 Unknown 的操作号，核实业务账本未变、两次结算只产生一个终态及旧检查点拒写。 〔[T37-04.16](../../docs/progress/evidence/orchestration-actor-tell-timeout-85efd7f7.json)〕

1. 要求主库使用 remote_apply，备库已达到 streaming 和 sync。比较两端按主键排序的检查点、事件和 Outbox 全部内容。用于比较的原文只保留在测试进程，证据写入摘要。
2. 立即停止主库，提升备库，核对已退出恢复模式且原数据没有变化。新服务连接提升后的数据库。同一凭证重复导入，错误租户不得获准。原发起端以旧版本写入必须失败。
3. 测试流程的 Unknown 检查点版本为 3，成功结算到 5，停止到 4。tell 领取和结算分别产生第二、第三个业务事件。流的操作索引版本保持 1，生产端版本由 2 到 3，只有成功并关闭消费端才允许确认游标由 1 到 2。上述数值仅适用于单节点、单数据帧样例。
4. 数据库两实例使用同一台主机的独立数据目录。旧主库已停止，不能据此证明网络分区下旧主库被隔离。生产拓扑须另验跨主机故障和写入隔离。

### Actor 错误映射

```text
MailboxFull       -> retryable admission error
MailboxClosed     -> non-retryable unless supervision says recoverable
ActorStopped      -> non-retryable
HandlerRejected   -> application failure
Timeout           -> Unknown for external write, retryable for pure read
Cancelled         -> Cancelled
ResponseMismatch  -> protocol failure
```

错误映射必须使用结构化 error code，不能通过错误字符串包含 `full`、`timeout` 等关键词判断。

## 底层 tell 完成边界

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/TELL_COMPLETION.md)。

`RemoteActorRef::deliver_with_ack(message, timeout).await` 等待远端 handler 成功
结束，返回 `ActorResult<()>`。普通 `deliver/tell` 仍只等待准入。该能力已经接入
Rust 的 TCP、QUIC、MemoryTransport、直接 mem 连接、hub 回程和录制回放。

### Wire 契约与能力协商

- HELLO capabilities bit8 (`caps::TELL_COMPLETION`) 声明此接收方支持本契约。
  Rust RemoteActorSystem 自动声明；手工 transport 不自动假定应用层支持。
- 请求仍为 TELL，设置 `flags::TELL_ACK`，correlation_id 非零，Wire seq=0。
  payload 是原业务编码，不带 ASK 的 reply_to 前缀。
- 成功回 `REPLY`，保留请求 cid，path 为空，type_key 固定
  `parrot:completion#v1`，payload 为空。错误回原 `REPLY_ERR` 错误码与说明。
  心跳帧不承载业务确认，业务回复值也无需注册 codec。
- 该 flag 用在 ASK/REPLY/控制帧、携带普通 TELL seq、缺少请求 cid 时属于非法
  组合，在业务投递前拒绝。BATCH 外层 cid 可为0，每个成员必须有独立非零 cid；
  完整预检后逐条分派，完成回执可乱序，批次不提供原子性。

发送API检查实际出站连接的对端能力；hub 在转发前检查下一跳。旧节点未声明时
返回错误且不发送业务请求，避免旧节点执行普通TELL却不提供完成回执。能力来自
该连接的握手，不是按node_id永久缓存，旧引用换连接后也使用新连接信息。能力
声明自身不提供认证；继续遵守[远程安全配置](../../docs/REMOTE_SECURITY.md)的信任边界。

### 执行与资源

Ingress在本地调用ActorRef的send接口等待handler结果，仅成功后发完成回执。
codec错误、目标不存在、业务错误与panic均返回错误。接收端现在独立退休
lookup/handler future、返回的actor引用、已解码输入、业务回复与错误值，再发布成功
回执。构造、poll、错误格式化、编码和各独立析构的panic不会彼此展开；清理失败
把原本成功的请求转成ProtocolViolation，已有业务错误保留其稳定错误码。lookup的
清理失败不再继续调用actor。普通TELL把对应失败计为死信并继续后续投递；授权STOP
保持无回执语义，用户调用/清理失败不逃逸分发入口。事务接收器future与endpoint同样
分别退休，endpoint清理失败不能生成成功持久回执。应用转发保持原始业务bytes，
hub不需要业务codec，也不能把本地同名actor当成目的地。

这些边界仅能隔离宿主重新取得控制后的独立操作。用户代码内部自行双重panic、
panic=abort、显式终止进程或永久阻塞仍不可恢复。原panic payload单独退休一次，
其析构再抛出的任意二级payload不递归析构；这不是任意native代码的隔离沙箱。
失败仍可能已发生业务副作用，不能据错误回执断言未执行。

完成请求与ASK共用`inbound_ask_capacity`/`inbound_ask_bytes`预算、任务所有权、
panic边界及shutdown join；配置名为兼容既有配置保留。回调登记绑定实际连接，
错误连接上的同cid回复不能消费回调。hub使用同一有界cid映射与过期/断连回收。
回程队列无法承载过载错误时关闭该连接，不创建无限等待的拒绝任务。

调用方须提供正的可表示timeout。截止时间覆盖出站队列等待和回执等待；同步codec
执行无法安全抢占，编码后仍检查截止时间。丢弃future、超时、连接关闭均回收本地
callback；迟到回执不会转成后续调用的成功。远端任务受其连接和系统生命周期约束，
客户端单次超时并不发送远端取消命令，handler可能仍完成。

### 与 durable 投递的关系

这是**每请求的业务完成回执**，不是累计持久ACK。不自动写WAL、不重试、不去重，
也不分配持久发送流/会话序号。handler成功只证明该handler报告成功，不自动证明
数据库或设备已持久化。发送方在收到回执前断开时无法区分未执行与已执行；盲目
重试可能重复副作用。原消息的cid不能作为跨连接/重启的幂等键。

普通TELL的重排流与完成TELL的请求流独立，不保证两者混用的FIFO，也不保证并发
完成请求的完成顺序。可信hub可转发回执，但没有端到端签名或越过hub的身份认证。
[DurableOutbox](../../docs/DURABLE_OUTBOX.md) 已接入本回执，提供持久序号、WAL驱动及自动
重连重放。可选[事务接收器](../../docs/TRANSACTIONAL_INBOX.md)另提供持久身份信封和快照内
状态/去重原子提交，使用独立的持久回执；普通完成回执不承担该保证。不能将本能力
单独称为exactly-once或完整CloudProxy。

录制回放识别该flag，等待本地handler完成并输出同一固定回执；普通TELL继续只等
准入。实际TCP→ThreadActor→录制文件→新actor回放测试验证业务状态与回执cid一致。

## 本地流的所有权

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/LOCAL_STREAM_LIFETIME.md)。

LocalStreamRegistry 在实际成功准入时为源占用一个名额，上限为 DEFAULT_MAX_LOCAL_STREAMS（1024）。名额覆盖队列、交给消费者的 Started/Item/Finished/Error 事件，以及源的最终清理；只有源退休才释放。is_empty 只表示当前没有可调度的队列项，不表示外部持有的事件已退休。event.complete(registry, true) 必须归还原注册表；归还不同注册表会 panic，并清理源，不会把旧 generation 的名额或 id 注入新 generation。

携带记录器的注册会创建一个独立 ManagedTask 子记录，固定标签为 context.stream.local。父身份是注册上下文；源 poll/Drop 仍使用原注册身份，实际回调使用各自的子身份，生命周期不会重新挂接原有因果关系。没有记录器不产生记录，满额拒绝不产生记录；关闭的 recorder 只拒收诊断，不拒绝源的业务准入。

记录覆盖成功准入到源实际析构完成，包括等待消费者处理事件的时间；它不是 CPU 时间。消费者调用 complete 退休 Finished 事件时记为 Ok；未消费/挂起的事件或源被放弃时记为 Cancelled。poll panic、源析构 panic、complete 内未消费 item 的析构 panic 记为 Panicked。实际引擎把 callback 错误记入源生命周期，普通错误为 Error，回调构造、poll 或清理 panic 为 Panicked；错误回调成功不覆盖原失败。私有事件清理回执在取消路径上同样生效，不能从整代 actor 的历史错误推断当前源终态。

实际 callback 的独立记录和返回错误保持原语义。自定义消费者可用 record_callback_result 关联真实 callback 失败，成功不会覆盖已有失败。take_item 转移出去的对象以后发生的错误不追溯修改已经结束的源记录。直接丢弃原始公开事件时，外部 item 的析构不属于源执行本身；源自己的析构错误仍独立记录并隔离。与其他源无关的调用方展开不会把健康源错误标为 Panicked。

源析构期间记录仍 in-flight，完成记录先于配额释放。每个源保留独立终态；第一个源析构失败不会污染后续源。所有权仍停留在原 owner thread，Rc 类型的源和 item 不会迁移到 Send executor。

Local actor 因源 poll panic 退休时，即使 local_stream_error 回调成功，actor.stop() 仍返回原始失败；源及 actor 各清理一次，完成回执发布前移除注册。之后的系统 shutdown 汇总请求时仍持有的注册，不回放已经退休 actor 的全部历史错误。原 actor 引用在系统关闭后重复 stop 仍保留其失败回执。该合同的测试逻辑修正、丢失回执反例及重复执行见[actor配置批次](../../docs/review/independent-2026-10-08/actor-input-20261112/README.md)。

验证覆盖：在途配额绕过、跨注册表归还、成功/取消、源 poll/Drop panic、同代错误隔离、记录器关闭、原注册身份、实际 Local actor callback 清理错误，以及同一非 Send 源到真实 OTLP/HTTP collector 的成功与取消导出。具体执行结果以 local-stream-lifetime-484 的阶段回执为准，不能把开发回归代替正式全工作区、长期稳定性或性能认证。

## 远程有序投递和迁移

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/ORDERED_TELL_SESSIONS.md)。

本页描述当前开发实现，不是完整K12验收或稳定API承诺。自有代码AGPL-3.0-only。
当前验证及限制见[会话专项](../../docs/review/independent-2026-10-08/ordered-sessions-20261126/README.md)。

### 发送语义

普通`RemoteActorRef::deliver`和`deliver_with_options`在逐跳支持时建立会话。
`deliver_ordered(message, options)`要求确认会话，否则在发布业务数据前失败。
从 `0c9a58c` 起，协商 `ORDERED_ACTOR = 1 << 29` 和有序准入的连接支持按最终 actor 路径隔离。发送端以最终完整路径分配序号和票据，接收端按认证源节点和最终路径分配 worker。同一目的 actor 的别名和直连引用可共用票据。同一节点内不同路径分别占用有界会话名额，可以独立处理和关闭。应用将同一个 actor 对象注册到多个本地路径时，每条路径各有独立会话。

从 `9ef90ee` 起，Thread 和 Actix 消息处理中的严格发送要求每一跳协商 `ORDERED_SENDER = 1 << 30`，同时满足目的 actor 会话的能力要求。控制和数据体版本均为 4。source 由节点名、`@` 和本地 actor 路径的 SHA-256 小写十六进制表示组成。incarnation 使用该 context 的随机代次。接收端校验来源节点或获授权的中继，actor 名称由来源节点声明。同节点的不同发送路径能独立使用和关闭同一目的 actor 的会话，所有发送方共享该节点的有界名额。

调用 `deliver_ordered` 或 `close_ordered_session` 时固定当前发送者。独立 spawn 的任务没有隐式 actor 身份。管理型 actor 可在 `before_stop` 中显式关闭会话，并等待接收端退休回执。

从 `0f1c4e0` 起，运行时在 Thread 或 Actix 发送 actor 停止或适配器析构时封闭本代身份。保留旧身份的未轮询发送会返回 Stopped。在源 RemoteActorSystem 继续运行的条件下，它会自动对旧代尚占用的出站名额发起 Close。没有发送 actor 名额时清理任务休眠。有名额时按表检查，每批最多并发办理 8 项，批次之间等待 250 毫秒。单次关闭最多等待 5 秒，连接失效、权限不足和回执超时会保留原票据供后续重试。

同一源节点、发送路径与目的 actor 路径的新代须等旧票据的退休回执，空闲名额不能绕过前代。接收端投递的析构可能发生在发送 actor 本地 stop 返回之后，应用需要在 stop 前确认业务完成时仍应使用业务回执。启用 `remote.reorder.persist_sender_sessions` 并配置稳定的 `receiver_state` 目录后，发送进程重启可以重新取得原会话的退休回执。发送 actor 经 mTLS 别名和直连换路时也使用该记录。[发送者重启与换路验证](../../docs/review/independent-2026-10-08/actor-alias-recovery-20261127/README.md)

在 Linux 共享 Btrfs 磁盘、单活动票据的 mTLS 实测中，开启发送端持久化后，会话新建、接收实例换代和显式关闭的调用中位数分别为 137、275 和 143 毫秒。复用当前票据发送的中位数为 0.30 毫秒，全部样本均未产生进程可见的存储写入。频繁更换票据的应用需要在请求预算中计入目标磁盘的同步写入延迟。[完整测量](../../docs/review/independent-2026-10-08/sender-journal-cost-20261127/README.md)

在 actor 上下文外调用时，发送者仍使用 RemoteActorSystem 的节点身份。旧协议按目的节点共用会话。普通发送在首次遇到旧能力时可使用兼容路径，应用不能依赖它提供发送 actor 隔离。先前的目的 actor 协议见[目的 actor 隔离回归](../../docs/review/independent-2026-10-08/actor-sessions-20261127/README.md)。

从 `09fad07` 起，旧首跳上多个发送 actor 可以共用的有序票据在升级后继续承载普通发送。严格发送遇到相交的共享票据会返回 Overloaded。按目的节点分配的票据影响该节点，按目的 actor 路径分配的票据影响该路径。要切换到专属会话，先确认需要保留的业务已经处理完，在发送 actor 上下文之外调用并等待 `close_ordered_session`，然后重试严格发送。关闭会取消尚未完成的投递。取消等待后可以重新关闭。节点在全能力连接上以自身身份发起的普通会话可以和专属会话并存。[共享会话升级回归](../../docs/review/independent-2026-10-08/shared-upgrade-20261127/README.md)

会话包含随机系统incarnation、目的流身份、接收实例身份、随机ticket、接收代次和不回绕的
u64序号。接收端先Open挑战，再Commit确认；Commit封闭旧代，取消旧投递并等待
实际future析构和排队资源退休后才确认新代。旧Open不自动激活旧代，旧ticket的
Commit/Close/数据不能替代新代。重复序号保留首份已接受载荷。

`close_ordered_session(timeout)`等待该目的接收worker退休并回收出站目的槽位。
Close超时或调用者取消不撤销接收端清理；重试等待同一真实清理屏障。只有专用
Close回执证明该ticket不再活动，通用Stopped、连接断开或ASK准入拒绝不能证明。
准入回执确认数据已进入接收 worker 的队列。关闭会取消该 worker 中尚未完成的投递；应用已经执行的副作用由应用管理。
Close回执必须匹配原接收实例和ticket；新实例的“没有该ticket”不能证明旧实例退休。
从 `e9941bd` 起，换路后即使选中的连接支持节点恢复，发送端也会检查它能否携带原发送 actor 身份及签名路由。能力不足且原连接存活时，可沿原连接取得关闭回执。只剩能力不足的连接时，关闭返回 NotRemotable，保留票据直至兼容路由恢复。[换路回归](../../docs/review/independent-2026-10-08/first-hop-20261127/README.md)

从 `dee0ea4` 起，签发路由的别名节点重启后，旧签名被拒绝时，发送端可在原截止时间内重新查询一次当前获授权的签名路由。最终路径须与旧票据相同。接收实例相同则用旧票据关闭；实例改变则须通过 Recover 验证原实例、原票据和原持久代次。重映射到其他 actor、撤销权限或缺少恢复证明时保留旧票据。[别名节点重启回归](../../docs/review/independent-2026-10-08/alias-restart-20261127/README.md)

发送端保存原会话的实际路由。发现新接收实例后，先向原路由Close并等待原实例
真实析构，再Commit新实例并发布数据；等待期间取消或失败保留原grant，重试
仍须取得原实例证明。显式Close优先使用尚存活的原路由。序号耗尽也先完成退休，
再更换stream及从1重新编号，不通过丢弃grant绕过原屏障。

未配置接收状态目录时，正常停机仍应在断开前由来源显式Close；否则保留未决
前代并拒绝无证明接管。外部调用者已等待shutdown，不代表发送端拥有这份证明。
可选本机接收实例恢复和跨主机计划迁移见下文。旧主机完全不可访问时的自动接管仍在 T12-02 跟踪。

普通发送只在该目的尚未发布有序数据时允许兼容降级；发布后路由不支持则失败。
尚未建立严格别名绑定时，普通发送仍可按兼容规则转发。兼容发送不具备最终 actor 的会话保证。
支持最终端点查询和准入回执的严格别名发送见下节。

在旧节点会话模式中，同一目的节点下的不同路径共用流与序号，切换路径会重新
Open 确认该路径。退休请求使用票据上次确认的路径。接收端在有序数据入队前再次
检查该路径是否已指向远端，避免交给本地同名 actor。支持准入回执的直连严格
发送也等待接收队列确认。若路径在 Open 后改成远程别名，接收端用绑定本次
请求的 NotRemotable 回执拒绝；发送方保留票据并归还序号，下次重新检查路径。
这次判断固定本次入队时观察到的路由，已准入的本地工作仍可继续执行。

从 `f710e39` 起，带接收端准入回执的发送在接收端取得帧数与字节额度后，
调用 `LocalLookup::lookup` 取得 actor 引用，再次检查路径是否仍属于本地。
只有引用与数据都进入会话队列才返回成功。worker 使用这个引用执行投递，
因此同名注册项在排队期间被替换时，旧消息仍交给先前取得的引用。
自定义引用自己的转发行为由其实现决定。无接收端准入回执的帧仍在 worker 投递时查找。

找不到 actor 时返回 `ActorNotFound`。从 `ff010db` 起，首次检查路径的回调异常与
后续 actor 查找失败使用相同的请求身份绑定规则。发送端核对连接、CID、接收实例、
ticket 和序号后归还未入队的序号。回执丢失或身份不匹配时，发送端保留已发布序号。
Close 取消正在进行的 actor 查找，并等待其 future 实际析构。详细结果见
[接收引用与序号回归](../../docs/review/independent-2026-10-08/pinned-actor-20261127/README.md)。

### 查询别名的最终端点

`RemoteActorRef::resolve_ordered_endpoint(timeout)` 返回 `OrderedEndpoint`。
其中 `path` 是目标 actor 的完整路径，`receiver` 是最终接收节点当前的 16 字节实例身份。
最终节点查到 actor 并复查本地映射后才回复。实例身份由同节点上的 actor 共享。
调用方可通过比较两次查询观察重映射或接收节点重启。查询结束后，映射仍可能改变。

查询使用有序控制帧操作码 5，零 ticket，每次以随机 stream 作为挑战。
从发送节点到最终节点的每条连接都须协商 `ORDERED_ENDPOINT = 1 << 27`、
`ORDERED_ADMISSION`、`ORDERED_TELL` 与 `TELL_COMPLETION`。
每个代转来源的节点须获下一跳的有序 relay 授权。转发受已有路由 ACL、跳数及回执表额度约束。
最终回复使用 `parrot:ordered-endpoint#v1`，载荷依次为 16 字节挑战、
16 字节接收实例和至多 4096 字节的 UTF-8 完整路径。调用方检查连接、CID、回执类型、
挑战及路径格式。缺少能力、路径无效、目标缺失或超时会返回错误。

显式查询不会开票或向 actor 发送业务消息。
[最终端点查询验证](../../docs/review/independent-2026-10-08/ordered-endpoint-20261127/README.md)

### 严格发送使用最终节点会话

从 `5e14fe0` 起，别名节点在 Open 阶段明确要求查询最终端点，或在数据入队前用绑定本次请求的回执拒绝旧路径时，`deliver_ordered` 会解析别名。发送端按最终节点选择会话，使用完整 actor 路径，核对接收实例，并等待最终队列准入。别名和同一最终节点的直连引用共用票据与序号。已有绑定上的后续发送重新查询该别名。查询到业务准入之间，路径映射仍可改变。

发送端保存别名上次使用的会话与票据。观察到最终路径或接收实例变化后，先等待前一张仍匹配的票据退休，再发送到新目标。等待被取消时可重试。显式关闭过期的别名绑定会核对会话和票据身份。旧节点会话中，共用票据的其他 actor 路径也受退休影响。路径级会话只退休绑定的最终路径。

从 `3a2cb9b` 起，每跳均协商 `ORDERED_ROUTE = 1 << 28` 时，严格发送以操作码 6 查询业务路由。最终接收端以 `parrot:ordered-route-receipt#v1` 返回挑战、接收实例和路径链。发送端核对原引用、挑战和路径格式。每个别名节点为自己观察到的映射签发 HMAC-SHA256，绑定源节点、源实例和相邻的两条完整路径。路径链最多 16 条边、32 KiB，物理转发另受消息的跳数上限约束。显式查询 API 继续使用操作码 5。

源节点有可用的最终节点直连时使用最终路径，否则沿通往原别名的连接传递签名路径。Open、Commit 和有序数据经过别名节点时重新检查当前映射。Close 和 Recover 可以沿原签名路径退休旧票据，各跳仍检查来源与当前 ACL，最终节点核对票据。首跳或下游明确缺少新能力时可使用原端点查询，此时仍须有能到达最终路径的业务路由。别名节点的签名密钥随节点实例重建，进程重启后旧签名无法经该实例验证。[原版失败](../../docs/review/independent-2026-10-08/bound-alias-20261127/README.md) · [嵌套实收及重连](../../docs/review/independent-2026-10-08/signed-alias-20261127/README.md)

### 网络与认证

Wire 1.0外帧未改，当前能力`ORDERED_TELL = 1 << 24`，使用三个保留版本键：

- `parrot:ordered-control#v2`：无flags、非零CID、外seq为0的ASK。
- `parrot:ordered-control-receipt#v2`：专用回执，固定46字节。
- `parrot:ordered-tell#v2`：零CID/外seq的TELL；仅允许tracing、urgent及trace context。

控制体：`version:u8, operation:u8, incarnation:16, stream:16, ticket:16,
source_len:u16LE, source`。operation为Open=0、Commit=1、Close=2；Open ticket为零。
回执：`version:u8, active:u8, ticket:16, generation:u64LE, lease_ms:u32LE, receiver:16`。
数据体：`version:u8, incarnation:16, stream:16, ticket:16, sequence:u64LE,
source_len:u16LE, key_len:u16LE, source, business_key, business_payload`。
节点模式的版本号为 2。路径模式的控制体沿用版本 2，OpenActor、CommitActor 和 CloseActor 的操作码依次为 7、8、9。路径模式的数据体版本为 3，其余字段布局一致。两种模式均使用原接收实例、票据和序号校验。原开发v1的bit23保留，不广告或复用；仅支持旧bit的连接不能
协商v2，严格发送拒绝，普通发送只在尚未发布有序数据时按兼容规则处理。
旧捕获不自动重写为v2；历史候选使用其原版本工具解释。
trace前缀仍位于整个数据体之前，业务解包时保留同一因果父。

默认mem、mTLS及显式InsecureDevelopment广告能力；普通Local TCP保持兼容旧帧。
直连source必须等于实际连接peer；经relay保留第三方来源必须由接收节点配置
`remote.reorder.ordered_relays`授权该认证relay。HELLO角色不授予此权限。
InsecureDevelopment明确放宽relay授权，只适合开发，不是生产安全证明。

### 可选本机接收实例恢复

当前开发能力，须从开始接受会话前启用。独立进程死亡、阻塞析构、mTLS及wire
合同与同源双平台扩大回归已完成C20限定审核，见
[本批记录](../../docs/review/independent-2026-10-08/ordered-receiver-recovery-20261126/README.md)。
不据此声明跨主机恢复或完整K12验收。

```toml
[remote.reorder.receiver_state]
directory = "/var/lib/parrot/ordered-receiver"
realm = "production-cluster"
```

目录须已存在、绝对路径、由当前用户拥有且不可被其它用户写入，使用稳定的
本机文件系统。realm与节点共同绑定；配置层整个receiver_state原子合并。
直接嵌入使用`RemoteConfig::with_ordered_receiver_state(OrderedReceiverState)`；
`from_resolved`读取相同配置。`RemoteActorSystem::new`执行同步启动IO和fsync，
应在启动所有者线程调用；不承诺对阻塞文件系统的硬实时启动期限。

`.parrot-ordered.lock`的设备/inode、realm、节点、16字节UUID命名空间及u64代次
存入有固定长度预算、版本头和SHA-256校验的`ordered.state`。先持有排他锁，
验证全部状态，再以新文件、fsync、rename和目录fsync发布递增代次；成功前不
接受会话。实例身份为命名空间与代次的SHA-256前128位，不缩短原实例身份。
代次不回绕；损坏、外来绑定、替换锁或复制状态到另一锁inode均拒绝，保留原件。
初始发布仅留下不完整next文件时保留失败，不自动清空为新实例。

每个已准入worker持有同一锁所有者。Ingress封口并释放直接引用后，旧投递future
真实析构尚未完成则仍不能取得新所有权；不依赖旧Ingress或RemoteActorSystem
外部Arc的最终释放。PID校验拒绝fork继承对象提供证明，子进程Drop不能解锁父。
正常释放等待实际旧worker退出；整个旧进程死亡时由OS释放锁，新进程取得同一
目录所有权后才能证明较早代次不再拥有worker。进程死亡不等于执行了Rust析构
或业务回调，不能保证外部副作用已回滚、已准入actor工作完成或Exactly-once。

恢复操作使用附加能力`ORDERED_RECOVERY = 1 << 25`，它表示能够解析/转发Recover，
不表示已配置退休权威。双方支持时，有状态接收端回执在原46字节后追加
`epoch:u64LE`成为54字节；不支持的连接保持46字节。中继向不支持的回程发送前
验证回执并去掉可选epoch，避免新旧混合链路破坏普通v2会话。
Recover的operation为3，在原控制体source后追加`receiver:16, epoch:u64LE`；
ticket非零。接收端仅为本目录同一命名空间的较早代次返回inactive回执，回执
绑定原receiver/ticket和旧epoch。来源伪造、当前/未来代次、外来实例和零代次均
不能取得证明；发送与接收两端独立拒绝未协商Recover。发送端取得匹配证明后，
才清掉旧grant或确认新ticket；失败/取消仍保留未决前代。

这份权威只覆盖同一稳定本机锁的所有者，不能用于跨主机、共享网络文件系统，
不能复制活动目录/卷后启动第二个所有者，也不能替换锁文件或回滚活动状态。
校验和不是签名，不能抵御有权修改私有目录的恶意写者；网络上仍依赖既有节点
认证和relay授权。临时启用目录不能追认过去无状态实例的退休。

### 中继后的接收端准入

从 `0894eda` 起，发送方经 hub 建立严格会话时使用 OpenAdmission（操作码 4，
零 ticket）。每条物理连接须协商 `ORDERED_ADMISSION = 1 << 26`、
`ORDERED_TELL` 和 `TELL_COMPLETION`。中继在 Open 时检查下一跳，数据换路时
再次检查。旧下游返回 NotRemotable。普通发送在尚未发布有序数据时可沿用既有
兼容路径。普通直连发送及缺少准入回执能力的直连仍使用 v2 出站队列准入语义。
支持准入回执的直连从 `9823aab` 起对 `deliver_ordered` 使用接收端确认，增加一次往返。

中继数据使用 `parrot:ordered-admit#v1`，非零 CID、零外层 seq、TELL_ACK，
业务优先级与跟踪标志按原帧保留。载荷在 v2 数据体前增加 16 字节预期接收实例。
最终节点检查源授权、目的节点、接收实例、ticket、流和租约，将数据放入该会话的
有界队列后返回 `parrot:ordered-admission-receipt#v1`。其 41 字节载荷依次为
准入结果（0 或 1）、原请求中的接收实例、ticket 和小端 u64 序号。发送方还核对
物理连接和 CID。成功表示队列已接收，actor 处理结果仍由业务完成接口提供。

稳定 hub 后的节点在半租约内重启时，新节点可明确回复旧票据数据未入队。
发送方持有原发送锁，重新 Open，取得旧实例退休证明后 Commit 并重试一次。
无证明时保留未决前代并返回错误。等待回执时取消、断链、超时或内容错配都可能
发生在准入之后，因此保留已发布序号并结束该调用。每个中继有序数据增加一次
端到端往返。在 Linux 单发送流 mTLS 回环上，严格直连和经 hub 的发送 p99 轮次中位数分别为 22.99 和 37.49 微秒。条件、实收吞吐和全部轮次见[性能测量](../../docs/review/independent-2026-10-08/ordered-admission-timing-20261127/README.md)。actor 级迁移、跨主机退休权威和完整
relay/drain 继续由 T12 跟踪。

当目标节点的有序队列已耗尽帧数或编码字节额度时，目标在入队前对本次中继请求
返回标准 `REPLY_ERR(Overloaded)`。错误详情为 `ordered admission capacity exhausted (v1/<digest>)`。
其中 `<digest>` 是 41 字节否定回执载荷的 SHA-256 小写十六进制，按顺序绑定
结果字节 0、接收实例、ticket 和小端 u64 序号。旧发送方能读取过载错误。
从 `107ad5a` 起，发送方核对连接、CID 及这份详情后，在发送锁内归还未入队的序号，
保留当前票据并向调用者报告过载。下一次发送可以直接使用释放的额度。普通中继
过载或绑定不符的错误仍消耗该次已发布序号。错误回程沿用连接的有界写队列政策；
若连终态回复都无法排入，关闭对应的连接并报告结果未知。

### 资源与期限

接收端会话worker共享节点重排预算：默认256 worker、4096帧、64MiB编码字节，
额度贯穿队列、gap缓冲和真实投递。暂存来源挑战及出站目的表也受来源容量限制。
显式Close释放出站槽位及未Commit挑战；不能把编码字节预算解释为节点RSS上限。
其它协议和共享Bytes底层分配的累计内存边界仍由K13完成。

lease为30秒、挑战5秒、控制请求最多5秒；发送端在半lease后续约，数据可续接
lease。gap期限固定，不由后来乱序帧无限延长；按配置窗口/容量冲刷会放弃缺失
序号，迟到旧序号丢弃。系统没有 WAL 或缺失补发。有序准入回执不承诺业务完成或 Exactly-once。
需要业务完成可使用已有独立completion接口，它不自动继承普通TELL会话的序号。

### 跨主机计划迁移

从 `b036f27` 起，使用 `cargo build --locked --release -p parrot-remote --bin parrot-receiver-handoff` 构建离线工具。两端须使用相同的 realm 和节点名，各有独立、稳定、由服务账户拥有的本机目录。目标目录必须尚未用作接收实例。先完成应用状态迁移所需的业务准备并关闭原节点的未决出站会话。

1. 在目标主机设置 `umask 077`，运行 `parrot-receiver-handoff prepare "$DEST_DIR" "$REALM" "$NODE" > invitation.json`。准备完成后，目标目录须等待激活才能启动。将邀请通过可信管理通道传给原主机。
2. 关闭原接收节点。在原主机设置 `umask 077`，执行 `parrot-receiver-handoff seal "$SOURCE_DIR" "$REALM" "$NODE" < invitation.json > seal.json`。成功时标准错误输出封存文件的 SHA-256。**封存成功会永久停用原目录**。相同邀请可重试，产生同一份凭据。保留目标目录和私密封存文件直到交接完成。
3. 在目标主机从可信的原主机取得摘要和封存文件，执行 `parrot-receiver-handoff activate "$DEST_DIR" "$REALM" "$NODE" "$TRUSTED_SHA256" < seal.json`，然后用目标目录启动同名节点。重复激活同一凭据不会倒退代次。切换路由后，旧发送者可向替代接收实例验证旧票据退休。

上述锁由实际运行时、未退出的接收 worker 和启用持久化的发送端共同遵守。断开业务链路不能释放它。操作需要可信管理员与完整的原状态目录；禁止复制或回滚活动目录以制造并发所有者。交接仅传递有序接收实例的代次和退休证明能力，业务数据需由应用另行迁移。[双主机验收](../../docs/review/independent-2026-10-08/receiver-host-handoff-20261127/README.md)

需要在交接前指定原实例时，原应用可从 `node.ordered_receiver_id()` 取得当前持久接收实例的 16 字节身份。通过可信管理通道将它编码为 32 位十六进制文本并交给备用机。备用机执行 `parrot-receiver-handoff prepare "$DEST_DIR" "$REALM" "$NODE" "$SOURCE_RECEIVER_HEX"`。相应 Rust 接口为 `handoff::prepare_from`。同一目录重试时须提供相同身份。邀请及封存凭据绑定原实例的持久命名空间与本次启动代次，旧实例重启或同名实例换盘后需要为新身份另行准备目标。目标会拒绝使用旧版邀请、其他来源或其他目标的凭据。

不传来源参数的 `prepare` 保留 v1 格式；带来源的邀请使用 v2，要求参与交接的工具支持该版本。带来源的登记可以使用下节的 `witness`、`register_receiver_standby` 和 `activate`。来源身份供核对实例使用；发生整机故障后，释放凭据仍需要独立的退出或停机依据。
