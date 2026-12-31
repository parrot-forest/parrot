# 测试与运维手册

当用户报告“订单一直没有完成”，先找同一租户、应用和运行时下的运行号。保存当前版本、状态、活动步骤、最近事件位置和调用链标识。暂缓人工重放和强行清理锁。观察状态随时间是否变化，再选择下列分支。

## 十分钟内建立故障时间线

|现象|先读的证据|下一步|停止条件|
|---|---|---|---|
|已接纳但尚未执行|启动票据、工作者能力、队列最老年龄|检查部署版本和可用许可|发现已领取先查原工作者|
|等待外部事件|关联标识、收件箱、过期领取、原步骤|用同一事件号核对内容和确认|内容冲突时隔离记录|
|调用返回未知|派发身份、远端回执、费用记录|只读查原操作，补齐结果和计量|无证据时保持未决|
|运行已完成但用户未收到消息|发件箱和消费位置|核对发布与用户侧消费|下游已生效时只补确认|
|服务延迟上升|接纳速率、排队、慢接收端、工作池|按实例与版本比较，限制新接纳|积压停止增长后再扩量|

统一时间基准。远端墙钟可能偏移，同一实例上的耗时优先读单调计时数据。追踪链断开时，按运行号、步骤、操作和事件序号关联。缺失追踪信息不代表未执行。导出端积压时先保留本地关键凭据，防止调试日志进一步挤占磁盘。

## 从定向复现到交付

在隔离环境固定候选提交和特性。先跑单包单元测试，再复现涉及真实后端的集成场景。故障注入前确认目标步骤已经到达，恢复后分别读运行记录、外部业务记录和费用。将同一份输入样本交给目标平台，比较序列化结果和错误类别。对于无法启动的目标系统，记录受阻条件和未覆盖项。

压测先限制并发，逐档增加到出现稳定排队，观察拒绝率和尾延迟。退压后任务数量、未完成令牌和缓冲区应下降。长稳期间单独记录每次故障的开始、结束、接管和恢复时间，禁止将自动重启前后的数据当成同一进程连续运行。发布前选一条旧流程执行回撤演练，确认旧程序能读回已有状态。更多验收口径见[专项方法](10-qualification.md)。

## 源码定位与公开成员

按全特性库存列出，成员按名称排序，枚举顺序不代表协议编码。源码行对应 `2a107d01`。表内只列直接公开成员，完整泛型、实现和特性条件以源文件为准。

|定义与位置|字段或枚举分支|固有方法或契约方法|
|---|---|---|
|[`parrot_orchestration_runtime::EventCursor`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L1491) struct L1491|`offset`、`run_id`|—|
|[`parrot_orchestration_runtime::EventPage`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L1497) struct L1497|`events`、`next`|—|
|[`parrot_orchestration_durable::postgres::WorkDisposition`](../../crates/parrot-orchestration/parrot-orchestration-durable/src/postgres/worker.rs#L254) enum L254|`Expired`、`Finished`、`Ready`、`Running`、`Superseded`、`Unknown`|—|
|[`parrot_orchestration_durable::postgres::RecoveryStatus`](../../crates/parrot-orchestration/parrot-orchestration-durable/src/postgres/supervisor.rs#L39) enum L39|`Completed`、`Runtime`、`Stopped`、`Storage`、`Superseded`|—|
|[`parrot_orchestration_runtime::RunInspection`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L3791) struct L3791|`active_nodes`、`checkpoint`、`last_error`、`lease`、`queue_position`、`recent_events`|—|
|[`parrot_orchestration_runtime::DispatchState`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/node_queue.rs#L22) enum L22|`Dispatched`、`Finished`、`Queued`|—|
|[`parrot_orchestration_runtime::CommandResult`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L3751) struct L3751|`checkpoint_version`、`command_id`、`event_sequence`、`run_id`、`status`|—|
|[`parrot_orchestration_runtime::WorkerError`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L3913) enum L3913|`OutcomeUnknown`、`Rejected`、`StaleWorker`、`Store`|—|
|[`parrot_orchestration_runtime::RunStatus`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L3640) enum L3640|`Accepted`、`Cancelled`、`Completed`、`Failed`、`Paused`、`Running`、`Unknown`、`Waiting`|—|

## 跨服务追踪

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/TRACE.md)。

Native宿主生命周期补充：实际worker的load／construct／drain／retire现有独立
`NativeLifecycle`记录，OTLP为`native_lifecycle`；初始化身份来自真实引擎init，
首次stop身份含显式None保留至退休，取消等待不会提前完成构造或dlclose记录。
缓存drain回执不伪造调用；可选[guest生命周期ABI](../../docs/NATIVE_GUEST_LIFECYCLE.md)
将实际阶段身份及有界录制传入构造／drain／销毁。完整F1/F2保持开放。
见[Native worker生命周期](../../docs/NATIVE_WORKER_LIFECYCLE.md)。

Node 查询补充：status、legacy metrics、measured metrics 在请求任务内建立独立
Application 子记录，固定标签分别为node/status、node/metrics、node/measured_metrics；
实际liveness回调构造、poll及future清理继承查询身份，取消后清理失败记Panicked。
measured metrics直接采集快照，避免嵌套legacy记录；无后台任务及变更配额占用。
已处理回调失败保留unavailable结果并记录Error。网络仍只在显式授权StartRoots策略
下为无父请求建立独立接收端根；双方协商管理追踪能力且授权通过的Rust Admin V2
请求已可保留跨RPC父身份。其他语言管理父身份与采样互通仍开放。
详见[查询契约](../../docs/NODE_MANAGEMENT_TRACE.md#查询边界)。

Node 管理补充：deploy/stop/drain 现显式传播调用身份到实际拥有操作的后台任务，并以 ManagedTask 记录至 future 清理完成；轮询和析构 panic 分别隔离。实例回调与旧工厂还分别保护 future、返回值与错误清理，工厂返回后析构失败的真实 actor 仍纳入回滚，单成员失败不跳过兄弟实例。status与两类metrics在请求任务内各有独立Application子记录。Rust网络Admin V2在双方协商独立管理追踪能力、请求ID及授权通过后导入客户端父身份；没有父身份时只有显式StartRoots建立独立接收端根。旧节点保持原命令，其他语言管理父身份、完整生命周期与F1/F2仍开放，详见 [Node 管理追踪](../../docs/NODE_MANAGEMENT_TRACE.md)。

Wasm显式生命周期补充：`ThreadPropsSpawner`的创建上下文现跨owned任务及初始化blocking worker传入真实`on-start`；`WasmActor`在显式上下文中为启动/首次drain创建独立`WasmLifecycle`记录（OTLP为`wasm_lifecycle`），guest可创建真实子span。重复START确认和缓存drain不产生额外生命周期调用；无上下文停止及隐式故障恢复不继承旧消息。完整引擎生命周期和F1/F2仍待补齐，详见 [Wasm追踪](../../docs/WASM_TRACE_CONTEXT.md)。

`parrot_api::trace::TraceContext` 为 Rust 类型化和普通动态消息提供显式因果身份：128位 trace ID、64位 span ID 和可选 parent span ID。根与子 span 使用新的随机身份，独立于连接 cid 和 actor path。`TraceContext::root()` 创建根；`root.in_scope(|| reference.ask(message))` 在调用入口创建已捕获上下文的 future，随后可在其它上下文或线程中 await。`root.scope(future)` 在每次 poll 与 future 清理时设置上下文；普通 `tokio::spawn` 不自动继承，明确需要延续同一操作时可在创建任务前调用 `trace::capture(future)`。

Thread typed、Actix typed、Actix 本地非 Send typed 以及 `typed_channel::consume_one` 都从邮箱信封读取父上下文，为每次实际处理创建独立子 span。类型化 ASK（包括无界和显式超时）、TELL，以及类型化引用转为 ActorRef 后的 send/deliver，在返回 future 时捕获父上下文，不能被后来 poll 该 future 的调用者替换。公共 `ActorRefExt::ask/tell/ask_retrying` 与默认 options 适配器同样在调用时捕获；每个实际重试处理创建不同的子 span，保留相同调用父上下文。未追踪消息显式清空执行器的环境上下文；正常处理、错误、panic 与取消的用户 future 清理使用对应消息上下文，作用域退出后恢复调用者。系统终止通知当前不带业务父上下文。

`RemoteActorRef` 的 `send/send_with_timeout/send_with_options`、`deliver/deliver_with_options` 和 `deliver_with_ack` 在返回 future 时捕获调用者的上下文（含显式 None）。客户端请求编码、回复解码、完成/错误/panic/超时及未轮询或挂起取消时的输入释放都使用该身份，并恢复等待者上下文。`deliver_with_ack` 以返回 future 的普通函数实现，以便在函数调用时捕获；调用方式仍是 `.await`。期限仍在首次轮询时建立，编码、排队与回执的原预算规则不变。Rust Wire 现在通过双方协商的独立 TRACE_CONTEXT 扩展传递父身份；实际远端 actor 创建子 span，协议与兼容边界见 [WIRE_TRACE_CONTEXT.md](../../docs/WIRE_TRACE_CONTEXT.md)。

普通动态 Thread 的三个调度模式、按值/legacy/inline ASK、TELL及优先级入口，以及 Actix 同步和异步动态处理器，都在消息边界保留调用时的父上下文。原生 Thread 辅助方法也在返回 future 时捕获。Actix 同步回调使用同步作用域；异步处理器的构造、poll和取消清理使用同一子身份。业务准入/转换仍接收原始用户payload，元数据保留在转换后的外层，不改变业务类型。

Thread业务合批仅合并父上下文相同的连续合格消息；不同父身份及Some/None边界会切开批次，仍使用业务批处理器（包括单项批次），保留消息顺序、预算和回复身份。一批对应一次实际handler调用，因此共享一个子span；它不是每条消息各一span。用户批处理资格回调在该批次上下文中执行。未追踪消息显式清空处理器poller的环境上下文。框架内部idle/child/death通知不继承业务父身份，整个actor生命周期也没有自动追踪；stream来源与回调身份见下文。

Thread/Actix 的 `ActorContext::ask/send/watch/unwatch`、`schedule_once/schedule_periodic` 和 `ActorContextScheduler::schedule` 在公开调用返回 future 时捕获上下文（包括显式 None），不会改用首次 poll 者的身份。定时任务保留注册调用的父身份，每次实际投递的处理器创建新的子 span；周期投递是同一父身份下的兄弟节点，不生成虚构的任务处理记录。调度 ID、取消、代际退出及任务配额沿用原语义。

代际拥有的用户任务在每次 poll、完成、取消及未轮询释放时使用注册身份，随后恢复执行器原上下文；空闲维护时钟显式使用 None。`OwnedPayload` 独立保存接管输入时的身份，后台/阻塞线程清理、执行器关闭前尚未轮询的清理和无执行器同步清理都使用该身份；清理回执、并发上限与 panic 隔离不变。这不改变普通 `tokio::spawn` 的不继承行为，也不生成任务/清理记录。

动态 Thread/Actix stream 以及本地非 Send stream 保存注册时的父身份。源 poll 和源/自定义 handler 最终释放使用注册身份；Started、Item、Finished、Error 的实际回调分别获得新的子身份，并在回调 future 构造、poll、取消及清理期间保持一致。业务回调错误触发的第二次错误钩子使用独立的兄弟身份，不复用失败回调的身份。显式 None 不继承执行器环境，作用域退出恢复原身份。本地源交错轮询各自保留注册身份；公开 `LocalStreamEvent::trace_context()` 返回源的父身份，手写消费者须自行建立回调子作用域。

动态流的处理回执随源工作任务取消而关闭，挂起回调随之释放；本地非 Send 回调也经过 actor 停止/监督等待，停止不再被可挂起回调阻塞到超时。取消不伪造 Finished。同步用户代码仍须协作让出执行权。显式启用记录器时，实际 stream 回调现在分别记录 `StreamStarted`、`StreamItem`、`StreamFinished`、`StreamError`。每次调用使用已建立的独立子身份，错误钩子仍是兄弟记录；未开始调用的事件不伪造记录。

流回调记录包含 future 的构造、轮询、完成/取消及其析构；默认 item 回调被丢弃的业务回复也在记录完成前独立释放。构造/轮询 panic、future 或该回复析构失败均记为 Panicked；清理成功的取消记为 Cancelled。原始错误仍按现有监督与清理回执规则传递，记录不改变这些结果。成功的 error hook 记为 Ok，并不会把它处理的原回调错误改成成功；原回调的 Error/Panicked 记录单独保留。源 poll、source/custom handler 对象最终释放、注册/排队/监督和整个任务生命周期不包含在这个回调记录边界中，不伪造源任务 span。

可执行流示例：`cargo run --locked -p parrot-actor --example actor_stream`。它显式把同一记录根交给 Thread/Actix 两个真实流，在实际完成并停止后打印因果森林；等待两条受管 stream 生命周期实际退休后关闭系统；检查 1 条应用操作、2 条 started、6 条 item、2 条 finished、2 条 ManagedTask，共 13 条成功记录和零淘汰。业务结果回调并不等于 worker 已清理，不能据此提前取消生命周期。这仍是有界本地快照，不是持续导出服务。

公共 `MessageEnvelope` 新增 `trace_context`；直接结构字面量须显式提供字段，`new/from_boxed`和Actix包装辅助方法自动捕获。`AskEnvelope`构造器也捕获父身份；自定义消费者若拆分信封，须自行保留元数据和建立处理作用域，拆分方法不自动改变执行器。直接读取Thread邮箱的自定义消费者可调用公开的 `TraceEnvelope::unpack` 取回TELL载荷和父上下文，再以其子身份作用域执行handler；plain消息返回None，ASK仍从AskEnvelope取元数据。动态TELL仅在有父上下文时增加本地包装分配；业务准入转换会保留父身份并重建该包装。上下文Arc引用、子身份和作用域仍有成本，不代表性能门禁通过。

现在还可显式创建有界的本地处理记录器：`TraceRecorder::new(capacity)`接受1至65536项容量，`recorder.root()`把它附到新根，后代继承同一记录器。普通`TraceContext::root()`继续只携带身份。记录器不使用进程全局开关，也不把任意spawn任务自动纳入。受管Thread/Actix/本地非Send类型化处理、普通动态处理及Thread业务合批在实际调用边界记录；独立`consume_one`也接入。原始自定义消费者可以在自己的子身份内保留`SpanGuard::current(kind, target)`，完成时调用`finish/finish_result`；自行捕获panic时须显式以Panicked完成，guard不能推断已经被调用者吞掉的panic。

每条`SpanRecord`包含trace/span/parent身份、调用种类、目标、开始的单调时间偏移、持续时间及Ok/Error/Panicked/Cancelled状态。目标最多256字节并保持UTF-8边界，截断有独立计数。记录针对一次调用；一批是一条记录，不是每条业务消息一条，也不包括队列等待、监督决策或回复送达时间。记录的是处理结果，不能据此声称客户端已收到回复。类型化future清理panic会记为Panicked，原业务错误仍按既有规则返回；未调用的生命周期钩子或队列里的未处理消息不伪造handler记录。根只是关联身份，如需根操作记录须由调用者显式保留SpanGuard。

动态 Thread handler、业务 batch 和 Actix 异步 handler 的记录也在其 future 清理后完成。
Thread 默认串行 batch 的委托消息清理也进入同一 batch 终态，不额外制造逐消息记录。
普通错误与析构 panic
同时出现时，reply 保留原业务错误，记录为 Panicked；取消时清理成功记 Cancelled，
清理 panic 记 Panicked。记录 owner 与清理回执共同存活到取消清理结束，避免已捕获
的析构 panic 被误记为正常取消。

引擎现在还在实际 `init`、`before_stop` 和本地类型化流安装边界记录
`ActorInit`、`ActorBeforeStop`、`ActorInitLocalStreams`。每次钩子有独立子身份，
future 析构完成后才发布终态；失败初始化跳过的停止钩子不产生记录。
覆盖 Thread 三种动态调度、Thread/Actix 类型化与重复工厂、Actix 动态与本地非 Send
实例及工厂。构造器仍保留原创建上下文，整个 actor 寿命没有自动 span；
具体父身份、停止等待者、错误、宿主边界及验证见[生命周期钩子追踪](../../docs/ACTOR_LIFECYCLE_TRACE.md)。

完成记录按完成顺序进入定长环形缓冲，序号在开始时分配，因此嵌套调用的完成顺序不一定等于序号顺序。`snapshot()`复制当前记录，`drain()`原子取走；两者都返回累计started/in_flight/completed、各终态数量、overwritten、drained、rejected_after_close、targets_truncated及计数饱和标志。`retained`为本次操作后的保留数量；计数未饱和时，completed等于overwritten加drained加retained。淘汰不会被隐藏成完整追踪。持续轮询者须排空并自行管理输出，记录器自身不创建导出线程、文件或网络任务。

`close()`只封闭新记录准入，不取消业务；已接纳的处理继续持有记录所有权直至真实结束。closed且in_flight为0才是terminal；它只说明本记录器已接纳的记录收尾，拒收/淘汰计数仍必须检查。保留trace上下文会保留有界记录器，不会保留祖先对象链或actor。每条在途处理自身另持有一个记录所有者，缓冲容量不替代引擎并发上限。记录所有者按需装箱，未接记录器的guard只保留一个可空指针，避免把整条记录的112字节布局带进每个未追踪future；该布局观察不是吞吐测量。快照由调用者持有，重复保存快照的内存不属于记录器容量保证。

记录使用进程内单调时钟；origin是创建时的墙钟锚点，不能把不同进程的偏移直接相减。原始目标文本未进行终端转义，后续渲染者必须安全转义。未附记录器仍有上下文作用域检查；已附时有身份引用、时间、锁和有界文本分配成本，本能力没有通过吞吐门禁。

`SpanForest::new(&snapshot)`按同一trace ID内的明确parent span ID建立单次快照的因果森林，借用原始记录并保留累计回执。记录按trace、单调开始时间、开始序号及span ID稳定排列，呈现时父节点在子节点之前，不能用完成顺序猜调用顺序。目标路径不参与父节点匹配。每条调用记录均保留；同一span被显式应用guard重复使用时，其子记录会标为Ambiguous，不猜测属于哪一次调用。

无parent的记录标为Root；有parent但快照未观察到时标为Unobserved。这可能是未记录的应用根、尚未完成的父调用，或已排空/淘汰的记录，不能仅凭缺失判断丢失原因。畸形数据中的父环全部标为Cycle并切断遍历边，环外后代仍保留。森林的根集合包括这些边界，不能据此声称找到完整请求的根。诊断单列重复身份、未观察到父节点、歧义父节点和环路数量。

`render_text(max_bytes)`生成带回执的安全文本，硬上限8MiB；预算不足以容纳诊断头会报错，超过预算的记录不输出半行，emitted/omitted明确报告本次呈现的截断。目标控制字符使用Rust Debug转义，缩进封顶且始终给出实际depth。索引和遍历均为迭代算法，最多接受65536条、每目标最多256字节的快照；即使公共结构由调用者构造也重新检查边界。输出字节上限不是进程总内存配额，输入、索引、遍历栈、临时行和返回字符串仍占用内存。

可执行示例：`cargo run --locked -p parrot-api --example trace_forest`。它记录显式应用操作并打印带成功/错误状态的树；真实混合引擎消息链由`test_trace_forest`独立验证。当前接口只查询本次snapshot/drain返回的数据，不自动合并历史快照或启用远端采集。

`parrot_app::debug::export_otlp_json(&snapshot, service_name, byte_limit)` 把明确给定的快照序列化为 OTLP `ExportTraceServiceRequest` JSON 请求体。trace/span/parent ID 使用原始身份的十六进制，纳秒时间戳使用十进制字符串，枚举为整数，字段遵循 lowerCamelCase。时间由记录器墙钟锚点加单调偏移与持续时间得到；前于 Unix epoch、超出 u64 纳秒范围、记录结束晚于快照均报错，不进行浮点转换、截断或时间钳制。所有本地调用使用 INTERNAL kind，具体 Parrot kind/status/sequence/target 保留为属性；Ok 对应 OTLP OK，Error/Panicked/Cancelled 对应 ERROR，并保留原状态文字。没有生成远程 CLIENT/SERVER 语义。

服务名为1至256个 UTF-8 字节；输出预算为1字节至64MiB，预算不足返回错误而不返回半个JSON。输入仍受记录器65536项/256字节目标上限约束。导出检查累计回执、终态、状态数量和序号；拒绝零身份、重复span身份与父环。未观察到的父身份仍保留，不生成虚构父记录，诊断计数单独输出。计数饱和时不假装精确相等，但仍检查记录数量下界及序号范围；只有饱和的u64最大序号允许重复。OTLP AnyValue 的整数类型是有符号数，因此所有无符号计数/序号属性统一使用十进制 stringValue，避免大于i64或JavaScript精确范围时丢失信息。

resource属性保留记录器ID、累计准入/完成/状态/淘汰/排空/截断/拒收计数、closed/terminal及饱和标志。借用导出不会排空或修改快照；同一快照重复导出会重复包含同一记录，调用者负责交付和重试策略。`snapshot()`用于观察，持续消费可用`drain()`，并在消费者确认前保留已排空的快照。JSON字节预算不是进程总内存配额，索引、属性、输入和返回缓冲仍有成本。本地 origin 只是墙钟锚点，不能据此推断跨主机时钟同步。

可执行示例：`CARGO_BUILD_JOBS=2 cargo run --locked -p parrot-app --example trace_export > trace.json`。它实际向Thread actor发送1、2、3并检查总和6，等待stop和系统shutdown后导出4条成功记录。stdout只输出完整JSON；它可以作为接受OTLP/HTTP JSON的服务的请求体，发送时需设置`Content-Type: application/json`。该API本身不连接collector、不创建导出线程，不承诺远端接收或持久化成功。

现在还可使用显式拥有的 `TraceExporter` 持续向 OTLP/HTTP collector 导出，提供有界重试、HTTPS验证及可等待关闭回执，并用 `attach_remote` 将接收端真实 handler/inbox 记录接入其私有记录器；见[持续导出说明](../../docs/TRACE_EXPORT_WORKER.md)。Unix runner 的有界历史查询与 trace CLI 已接通，见 [APP_TRACE_QUERY.md](../../docs/APP_TRACE_QUERY.md)。这仍不是完整F1：采样互通、持久历史查询及后述未接通的链路仍开放。普通动态 Thread/Actix 邮箱现已接通；Rust Wire 原生 actor 传播现已接入；持久 inbox 事务线程已接通（见 [INBOX_TRACE_CONTEXT.md](../../docs/INBOX_TRACE_CONTEXT.md)）；持久 outbox 已接通首次接纳、重试和 WAL 重开的父身份传播（见 [OUTBOX_TRACE_CONTEXT.md](../../docs/OUTBOX_TRACE_CONTEXT.md)）；受管 ContextTasks 的定时任务与 OwnedStreams 生命周期现已接通（见 [CONTEXT_TASK_RECORDING.md](../../docs/CONTEXT_TASK_RECORDING.md)）；本地非 Send typed stream worker 生命周期已接通（见 [LOCAL_STREAM_LIFETIME.md](../../docs/LOCAL_STREAM_LIFETIME.md)）；Python／Ray 已接通显式父身份传递（见 [PYTHON_CAUSAL_CONTEXT.md](../../docs/PYTHON_CAUSAL_CONTEXT.md)），宿主还可显式开启真实 handler span 与快照导出（见 [PYTHON_HANDLER_RECORDING.md](../../docs/PYTHON_HANDLER_RECORDING.md)）。JVM/Erlang 网关已接通逐条 ASK/TELL 的协商和父身份传播；显式配置宿主 OpenTelemetry tracer 后，在实际受管同步回调创建真实子 span，分别见 [JVM_CAUSAL_CONTEXT.md](../../docs/JVM_CAUSAL_CONTEXT.md) 与 [ERLANG_CAUSAL_CONTEXT.md](../../docs/ERLANG_CAUSAL_CONTEXT.md)。它们尚不支持追踪 BATCH/durable 信封，不自动覆盖所有自发回调、任意异步工作或回复存活期。Native与Wasm消息边界已通过可选、独立版本的扩展把实际宿主handler身份逐次传入guest，分别见 [NATIVE_TRACE_CONTEXT.md](../../docs/NATIVE_TRACE_CONTEXT.md) 与 [WASM_TRACE_CONTEXT.md](../../docs/WASM_TRACE_CONTEXT.md)。Native与Wasm均可通过独立可选的记录能力创建有界真实guest子span并接入同一HTTP导出器；旧身份扩展不隐式启用记录。完整native/Wasm生命周期与采样互通仍开放。宿主负责 SDK、采样、导出与关闭，身份传播不等于 collector 已持久化。Wire 的旧 TRACING/cid 文本格式与下面的路径投影继续保持原语义，不自动映射为这些因果身份。

`TypedEnvelope` 新增 `trace_context` 字段；直接构造该公共结构的消费者需要补充该字段，或使用 `TypedEnvelope::new(msg, reply)` 捕获当前父上下文。原始消费者若自行解包信封，需要在处理期间显式建立子上下文；仅经过通道不会自动改变执行器状态。可选上下文采用共享不可变身份，信封增加一个可空指针；未启用上下文时不生成ID、不分配身份。启用追踪时，每次处理生成新的共享身份；不保留父对象链。作用域管理和引用计数仍有成本，本改动不代表A5或M4性能验收。

以下仍为原有 Wire 帧诊断数据面。

`PARROT_TRACE=frame` 使 Rust 传输层在 stderr 输出 `[parrot-trace] TX frame ...` 和 `[parrot-trace] RX frame ...`。`Frame::trace_line()` 返回不带传输前缀的同一帧摘要。它是文本键值格式，不是 JSONL；`path` 和 `key` 使用 Rust Debug 字符串转义（包括 `\0` 和 `\u{...}`），不能用空白分词或 JSON 字符串解析器代替。

`parrot_app::debug::parse_trace` 接受上述两种实际形式。只有 TRACING 位置位、`trace_id` 与 `cid` 一致且必需字段完整时才返回事件。重复字段、截断引号、非法转义、数值溢出和矛盾关联被拒绝；普通非 trace 日志返回 `None`。合法字段顺序可以变化，未知但格式正确且不重复的字段可以保留兼容性。解析器保留去掉首尾空白后的整行 `raw`，还原 `path/type_key` 原值。它不代替 Wire admission；例如 hop 已耗尽的诊断帧仍可用于排错。

`aggregate_traces` 按 `trace_id` 与路径分组，根取最小 hop 对应的路径，同 hop 时以路径字典序稳定打破平局。其它路径作为并列分组，每条 TX/RX 观察都保留，不能将两次观察数误称为两条业务消息。每个路径内保留输入顺序。`render_tree` 转义路径里的换行、ESC 和其它 Debug 特殊字符，防止日志内容改变终端显示；事件中的原值不被修改。

当前格式没有 parent span ID、连接/进程身份、时间戳和采样边界。相邻 hop 或相同 cid 不能证明跨连接、跨进程的因果关系；调用者应提供 cid 不复用的单一关联范围，不能直接合并独立会话。同一路径也可能发生多次访问，不能从路径分组推导调用次数或延迟。输入和聚合目前由调用者持有，尚不是有界持续采集服务。

DEV_09 的完整应用自动采集与跨语言传播目标仍未完成。显式 OTLP/HTTP 导出及 run 的启动和入站自动根接线已接通（见 [APP_TRACE_INGRESS.md](../../docs/APP_TRACE_INGRESS.md)）；其他无父自发入口仍开放。Unix `parrot-app` CLI 已接通 `run/replay/trace`，`trace <app> --socket <path> --follow` 展示运行中应用的有界完成历史；见 [APP_TRACE_QUERY.md](../../docs/APP_TRACE_QUERY.md)。这不代表持久历史数据库或完整 F1 验收。Rust Wire 扩展按明确因果父身份传播，后续语言与后台任务仍须保留该契约，不能仅靠 hop/path 猜父节点。

Batch453 回归同时覆盖真实 Frame 输出、实际双向连接 stderr、字段注入/重复/畸形输入、乱序与同 hop 根选择、观察保留和终端转义。详见 [验证记录](../../docs/review/independent-2026-10-08/trace-contracts-453/VERIFICATION.md)。

远程出站清理补充：捕获的调用者身份覆盖编码/回复解码、出站输入及被抑制回复的独立清理。输入在调用时包装，未poll取消也可安全清理；codec的原panic保持传播，独立输入Drop的panic被隔离。正常返回若输入清理失败，返回ActorError::Panic而不是成功；既有错误优先。Wire消息可能已到达或执行，不能据此重试或推断未交付。远端传播由独立的握手协商和 Wire 前缀实现，出站清理本身不创建远端记录。

### 应用接线的调用上下文

`AssemblingContext::wired_ref` 返回的连接在五种消息入口调用时捕获追踪上下文：普通、带超时、带选项 ASK，以及普通、带选项 TELL。future 后续在其他任务或 scope 中轮询、关闭后被拒绝、或尚未轮询就销毁，都使用原来的上下文；原来没有上下文时保持明确的 `None`。连接自身不生成虚构的 handler span，真实目标 handler 才形成调用者的子 span。

捕获上下文不会提前投递，也不会绕过应用代际的关闭检查；关闭前创建但关闭后才轮询的发送仍返回 `Stopped`。这项接线契约不创建自动根，不补齐跨语言/ABI 的传播，也不是 Mirror 的 Wire 或编排策略接入。

回滚后保留的 `RetainedActor` 及宿主清理引用也保持原目标的调用契约：带选项 ASK/TELL 和普通入口一样，直接在调用时取得目标 future，不等到外层 future 被轮询时才取得。经这些引用发消息不会改变原 actor 的身份、清理所有权或重试回执；未轮询的消息仍由目标 future 在自己的构造上下文中清理。

### 持久投递阶段诊断

parrot::durable::timing 是独立的可选 tracing 目标，连接 outbox 尝试、实际传输、授权 ingress、inbox 事务和 ACK 同步；它不编码新的 Wire 追踪字段，也不接通 F1 的持续导出/CLI。字段、边界、并发关联和采集成本见 [持久投递阶段诊断](../../docs/DURABLE_TIMING.md)。

## 导出队列与关停

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/TRACE_EXPORT_WORKER.md)。

Native宿主实际load／construct／drain／retire可由同一导出器输出为
`native_lifecycle`；父身份分别来自真实init、显式drain handler或首次stop钩子，
取消等待不会提前结束同步native调用，重复drain不重复记录。
可选[guest生命周期ABI](../../docs/NATIVE_GUEST_LIFECYCLE.md)使构造／drain／销毁中的
`native_guest`子记录经同一导出器输出，精确父身份及未结束记录终态有实际HTTP契约。
宿主边界见[Native worker生命周期](../../docs/NATIVE_WORKER_LIFECYCLE.md)。

应用runner可通过文件 `[tracing]` 和manifest `[config_overlay.tracing]` 统一配置
真实采集、导出和查询；见[应用tracing统一配置](../../docs/APP_TRACING_CONFIG.md)。加载配置
数据本身不创建exporter，直接使用本节库API的调用者仍显式拥有其生命周期。

Wasm的显式启动和首次drain现可导出`wasm_lifecycle`及其真实guest子记录。manifest宿主初始化前的创建上下文经过owned任务和blocking worker传递；启动失败仍导出错误记录且不发布actor。重复drain回执不增加生命周期记录，没有上下文的停止不借用旧消息身份。该范围不包含隐式Store恢复、Node管理任务或所有引擎生命周期，详见 [Wasm追踪](../../docs/WASM_TRACE_CONTEXT.md)。

`parrot_app::debug::TraceExporter` 拥有一个私有、有界记录器和一个可等待的导出任务。调用方用 `root()` 把记录器接到实际业务操作；跨进程 Rust actor 请求可经独立的 [Wire 因果扩展](../../docs/WIRE_TRACE_CONTEXT.md) 传播身份，并通过 `attach_remote` 接入接收端记录器，见下节。单次快照的纯序列化 API 仍为 `export_otlp_json`。Unix runner 的显式本地查询及独立历史窗口见 [APP_TRACE_QUERY.md](../../docs/APP_TRACE_QUERY.md)，它们不改变导出确认语义。

```rust,no_run
use parrot_app::debug::{TraceExportConfig, TraceExportEnd, TraceExporter};
use std::time::Duration;
# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let mut exporter = TraceExporter::start(TraceExportConfig::new(
    "https://collector.example/v1/traces", "orders",
))?;
let root = exporter.root();
// 在 root.scope(async { ... }) 内创建并等待 actor.send(...)；
// 或 root.in_scope(|| actor.send(...)) 后再 await，保证调用时捕获身份。
// 业务操作结束、actor 实际停止后，再关闭 exporter。
let report = exporter.shutdown(Duration::from_secs(5)).await?;
if report.end != TraceExportEnd::Complete {
    // 保存 report.pending（原始快照和可能已发送的相同 JSON 字节）。
    // report.remaining 是非消费快照；在途 span 以后完成可再读 exporter.snapshot()。
}
# Ok(()) }
```

完整可执行示例：`CARGO_BUILD_JOBS=2 cargo run --locked -p parrot-app --example trace_export_http > received.jsonl`。它启动本机 HTTP collector，实际执行 Thread actor 的三次累加并验证结果6，发送4条实际记录，检查成功回执，stdout 每行输出一个 collector 实际收到的 JSON 请求体。本机示例显式允许 HTTP；默认配置要求 HTTPS。

每个导出器只有一个待确认批次，包含原始快照和固定 JSON 字节。超时、断连、HTTP 429/502/503/504 使用有界指数退避；重试不重新排空记录器，不改变字节或身份。其它非200状态为永久失败，跳转禁止。`Retry-After` 支持秒和HTTP日期；超过 `retry_max` 时停止并返回 `RetryDelay`，不提前重试。`max_attempts` 包含第一次请求。超时可能发生在远端已经接收之后，重试可能造成重复，不能声称 exactly-once。

只有有效 OTLP JSON 成功响应才确认批次。响应必须是对象和 `application/json`；已声明长度和实际读取字节都受限，未声明长度也不能无限读取。`partialSuccess.rejectedSpans > 0` 会保留原批次并停止，不重试整个部分成功批次，也不把它计为全部成功；服务端未提供每条记录的接收结果，调用方不能据此定位被拒记录。零拒绝且带错误说明按成功警告计数。畸形响应、不可能的拒绝数量、数组代替对象均失败；JSON null 字段按 protobuf 默认值处理。未知字段允许协议扩展。

默认容量4096、间隔1秒、请求期限5秒、最多8次尝试，退避100毫秒至30秒，输出预算8MiB、响应预算64KiB。配置上界：65536记录、64MiB输出、1MiB响应、1024次尝试；所有时间设置为非零且不超过1小时。待确认期间新记录仍进入固定容量环形缓冲，淘汰有显式累计计数。JSON体积上限不是总内存上限：原始快照、因果索引、序列化临时对象、响应、记录器和调用者保存的快照各自占用内存。

序列化在拥有的 blocking 任务上运行；导出任务始终等待其结束并持有原快照，不把CPU工作放在actor的异步调度线程上。关闭期限限制网络和等待阶段；已经开始的有界序列化不能强行取消，关闭会等待它归还所有权，因此不是硬实时关闭承诺。关闭期间以最多10毫秒的内部间隔检查已接纳span的完成，正常采集间隔不会拖延最后一次刷新。

`shutdown(&mut self, grace)` 首先封闭新记录准入，再刷新并等待任务退出。取消等待者不会丢弃任务；再次调用只能保持或缩短原期限，已结束时返回同一 `Arc` 回执。零宽限且无工作可立即成功；尚有记录或在途工作时保留它们并返回 `ShutdownDeadline`，不发起新请求。`remaining` 是回执形成时的快照；业务span可能以后完成，须查看 `terminal/in_flight` 并再次 `snapshot()`，不能把 `closed` 当作全部结束。`Complete` 表示已接纳的未淘汰记录完成导出，还须检查累计 `overwritten/rejected_after_close` 和计数饱和标志，才能判断观测完整性。

`Drop` 封闭准入并请求取消，但不能同步证明任务退出或取得恢复批次。需要回执的调用方必须显式 `shutdown` 并保持 Tokio runtime 存活至返回；不能先关闭 runtime 再假定 exporter 已刷新。当前恢复是内存所有权，不是磁盘持久队列，进程崩溃会丢失这些记录。任务panic/被取消会返回缓存的 join 错误，不能当作成功回执。

HTTPS 使用证书链、签名和主机名验证。可通过 `additional_root_certificates` 增加DER根证书，最多32张、每张128KiB、合计1MiB；不关闭原有验证。URL 禁止用户名/密码、fragment和端口0。自定义header最多32项/合计8192字节，禁止覆盖HTTP分帧、压缩、内容类型和升级等协议字段；允许Authorization。请求禁用环境代理、跳转和自动解压缩；错误与状态不包含URL、认证头或任意服务端文本。记录目标本身仍是业务可控文本，应按业务要求管理敏感信息。

Rust Wire 和 inbox 事务可通过显式绑定接入此导出器的私有记录器，见下节。受管任务生命周期及run的显式启动／入站自动根已接通；启动钩子继承装配根。Unix trace CLI 与有界运行中查询见 [APP_TRACE_QUERY.md](../../docs/APP_TRACE_QUERY.md)。Python/Ray、JVM、Erlang 的已实现消息边界分别见 [PYTHON_CAUSAL_CONTEXT.md](../../docs/PYTHON_CAUSAL_CONTEXT.md)、[JVM_CAUSAL_CONTEXT.md](../../docs/JVM_CAUSAL_CONTEXT.md) 和 [ERLANG_CAUSAL_CONTEXT.md](../../docs/ERLANG_CAUSAL_CONTEXT.md)；Native和Wasm均可通过独立可选记录能力创建有界真实guest子span，接入同一记录器与HTTP导出，分别见 [NATIVE_TRACE_CONTEXT.md](../../docs/NATIVE_TRACE_CONTEXT.md) 与 [WASM_TRACE_CONTEXT.md](../../docs/WASM_TRACE_CONTEXT.md)；旧消息身份扩展继续只传元数据。各引擎完整初始化与生命周期、其他自发入口、采样互通、持久历史数据库和持久导出缓冲仍未完成。网络200表示collector按协议接受，不能证明其后端已持久化；历史ACK问题、性能门禁与发布认证仍单独验收。

### 接收端持续导出

Rust 应用可在配置的 `[tracing]` 段设置 `sample_per_million`，也可通过清单的
`[config_overlay.tracing]` 覆盖。范围为 0 至 1000000，默认 1000000 全量记录。
例如 500000 保留约一半具有均匀随机 ID 的 trace。零采样保留业务执行和因果身份传播。
采样仅作用于 span；Wire 帧录制继续按原录制配置执行。

各 Rust 进程将 trace ID 最后七个字节作为大端无符号整数。当其大于或等于
`2^56 - floor(2^56 × sample_per_million / 1000000)` 时记录该 trace 的 span。
同一采样率对同一 trace 的所有父子 span 作出一致决定。各进程独立配置采样率。
关闭回执和实时查询的 `sampled_out` 统计因策略排除的 span 尝试数；
`overwritten` 统计已经记录后被新记录覆盖的数量。仅前者增加允许取得完整关闭回执。
配置和计数结构新增了公开字段；手工列举全部字段的 Rust 结构体字面量需要补字段。

`let attachment = exporter.attach_remote(&remote)?;` 将接收系统随后导入的、带协商后 Wire 父身份的请求连接到该 exporter 私有记录器。保留 attachment 至不再接收需要记录的新请求；真实原生 actor handler 和持久 inbox 事务的子记录由同一个 HTTP 导出任务消费，不需要获取或排空记录器。没有父身份的请求不会因此生成根，绑定也不改变认证、准入、持久去重或业务回执。

每次绑定有独立的所有权标识，包括重复绑定到同一 exporter。新绑定或显式 `remote.set_trace_recorder(...)` 替换旧绑定；释放旧 attachment 不会清掉新绑定。释放当前 attachment 停止后续请求的采集，保留 Wire 身份传播，不关闭记录器、不恢复历史绑定，也不等待或取消已导入的请求。这些请求继续使用各自已经捕获的记录器，因此处理中换绑不会挪走已有记录。

底层 `remote.attach_trace_recorder(recorder)` 同样返回 `TraceRecorderAttachment`，可用于手动管理的快照记录器。guard 持有槽位弱引用，不延长整个 remote system 的寿命。不要立即丢弃返回值；该类型标注 must_use。`TraceRecorder::is_closed()` 只查询准入是否关闭，不代表已有记录已完成或已送达。

exporter 已关闭准入、已结束，或其任务随 runtime 销毁而取消时，新的 `attach_remote` 返回 `TraceExportAttachError`。成功绑定后 exporter 仍可能发生网络失败或被关闭，绑定不是未来送达保证；须检查状态、剩余记录和最终回执。绑定期间 exporter 的私有记录器仍只有其导出任务一个消费者。

通常应先停止接收与业务生产，等待已导入的 handler/事务结束，释放 attachment，再调用 exporter.shutdown 并保持 runtime 存活。若提前关闭 exporter，新的记录会被拒绝，已接纳工作按其原有关闭回执处理，不能把旧 guard 的存在当作 exporter 仍活着。HTTP 失败保留未确认批次，业务执行成功不代表 collector 已接受。

验证入口：`CARGO_BUILD_JOBS=2 cargo test --locked -p parrot-app --features host --test remote_trace_export`。用例通过真实 TCP actor/inbox 和 HTTP collector 验证身份、效果、解绑、同记录器重新绑定、旧绑定退休、处理中替换、显式 set 替换、任务取消与失败批次保留。默认是显式接线；run的启动和入站自动根可用--trace-otlp启用，Unix trace CLI 可查询独立的有界历史窗口；其他无父自发入口的自动根仍需分别实现和验证。

标准 durable outbox 的已接纳父身份可跨 WAL 重开传入接收端 inbox，并经此绑定导出真实事务子 span；完整行为测试见 `remote_trace_export::reopened_outbox_reaches_transaction_and_http_export_with_original_causal_identity`。无追踪提交不生成根；重复提交不生成历史事务记录。该链不意味着 sender ACK 已被 collector 持久化。

应用run可通过--trace-otlp显式启用启动／入站自动根与持续导出；默认attach_remote仍不创建根。启动根、替换策略、宿主关闭及严格完整性回执见 [APP_TRACE_INGRESS.md](../../docs/APP_TRACE_INGRESS.md)。

## 查询现场

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/APP_TRACE_QUERY.md)。

Unix 宿主可同时持续导出 OTLP 并提供有界的本地历史窗口：

```sh
mkdir -m 700 /tmp/orders-trace
parrot-app run --manifest orders.app.toml \
  --trace-otlp https://collector.example/v1/traces \
  --trace-socket /tmp/orders-trace/query.sock

parrot-app trace orders --socket /tmp/orders-trace/query.sock
parrot-app trace orders --socket /tmp/orders-trace/query.sock --cid 42
parrot-app trace orders --socket /tmp/orders-trace/query.sock --follow --interval-ms 250
```

应用名必须与运行中 manifest.name 一致。业务二进制通过同一个
`parrot_app::cli::execute` 接入命令。`--trace-socket` 仅用于 run，要求有效配置中
启用tracing并提供OTLP端点。端点和socket也可来自文件或manifest，优先级和
显式关闭见[统一配置](../../docs/APP_TRACING_CONFIG.md)；它不自动连接任意远端actor节点。
不配置查询时不会分配额外历史窗口。Windows 暂不提供这个本地套接字入口。

套接字只能创建在当前用户拥有、无组或其他用户访问权限的实际目录中；现有文件、
套接字和符号链接均不会被替换。套接字权限为 0600，宿主仅移除自身创建且 inode
仍匹配的套接字。此接口面向同一用户的本地工具；不提供跨用户认证或远程查询。
非法查询参数在连接前拒绝，套接字目录和已存在路径在创建 actor 前检查。

输出按明确 trace/span/parent 身份显示因果森林、实际状态、开始偏移、持续时间和
转义后的目标。未观察到的父节点会标记为 unobserved；没有用路径或 cid 猜测父节点。
follow 默认每 250ms 查询，仅在窗口内容或计数变化时输出新的完整快照。
`--cid` 接受非零的十进制 u64，可与 follow 合用。它按本机入站 Wire 请求号筛选
当前历史窗口中的实际执行记录。多个连接可以复用同一个号，此时逐条显示相应的
trace、span 与父身份。下一跳使用自己的请求号。普通零号 TELL 仍可通过无筛选
查询查看。`records` 反映选中条数，累计计数和历史淘汰仍覆盖整个记录器。
输出首行给出单调时钟的墙钟原点 `origin_unix_ns`，加上每条记录的 `start_ns`
即该记录的 OTLP 开始时间，再加 `duration_ns` 即结束时间。
`--interval-ms` 只用于 follow，范围 100..=60000。Ctrl-C/SIGTERM 立即取消待完成的
查询 I/O，不会关闭被观察的应用；follow 正常退出，一次性查询返回中断错误，
不会把尚未读取的快照报告为成功。查询连接、写入及读取共用五秒期限；连接断开或非法响应
使查询失败，不据此声称完整读取了最后的工作。

历史和导出队列分别最多保留 `--trace-capacity` 条完成记录。导出排空、成功确认及
重试不会删除历史；查询不排空记录器、不确认批次、不产生业务 span，也不改变
最终 `PARROT_APP_TRACE` 交付回执。历史包括仍未确认的完成记录，不能将显示出来
理解成 collector 已经接受或持久化。库用户可调用
`TraceExporter::start_with_history(config)` 获得相同的只读 `TraceHistory` 句柄。

`history_evicted` 是滚动历史窗口的淘汰数；森林中的 overwritten 是导出记录器的
覆盖数，两者分别报告。输出最多 1MiB，超出时 omitted 明确记录未显示数量。
累计计数饱和也显式报告。读取方较慢、记录生成较快或祖先先被淘汰时，窗口可能
不完整；它不是磁盘历史数据库或无损订阅。时间偏移只在同一个记录器内可比较。
服务逐次处理查询，限制请求和响应大小及每次 I/O 时限，不为客户端创建无界任务。
协议消息必须是单个带版本的 JSON 对象；数组、未知或重复字段、尾随第二个 JSON 值、
错误应用身份和超长帧均拒绝。字段名解码后的身份参与重复检查，转义不能绕过约束。
有界序列化在独立 blocking 任务运行，宿主关闭会等待其归还所有权，再退出服务。

此入口补齐运行中查询和 follow，不等于完整 F1。Native/Wasm 消息的宿主 handler
身份已可传入实际 guest，分别见 [NATIVE_TRACE_CONTEXT.md](../../docs/NATIVE_TRACE_CONTEXT.md)
和 [WASM_TRACE_CONTEXT.md](../../docs/WASM_TRACE_CONTEXT.md)；显式能力下的 guest 子 span
录制与导出已接通。完整 native/Wasm 生命周期、采样互通及其余无父自发入口仍开放。现有跨语言采集范围与
关闭语义见 [APP_TRACE_INGRESS.md](../../docs/APP_TRACE_INGRESS.md)。

## 指标解释

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/MEASURED_METRICS.md)。

`RemoteActorSystem::measured_metrics(node)` 提供采样值、逐字段可用性、计数器 owner 的 epoch，以及 `processes` 的计量单位。它通过真实管理协议读取目标节点的传输驱动和组件执行器。Rust、Python/Ray、JVM 与 Erlang 均实现此生产协议；parrot-obs 的 CLI 与 Web 均消费新协议。旧 `metrics_report` 仍保留原协议，其零值仍存在历史歧义，不能据此推断指标已经采集。

```rust
use parrot_remote::metrics::field;
let sample = remote.measured_metrics("server").await?;
match sample.value(field::ASKS_RX) {
    Some(0) => println!("已采集，累计收到 0 个 ASK 帧"),
    Some(n) => println!("累计收到 {n} 个 ASK 帧"),
    None => println!("未采集"),
}
```

完整可执行例子：`cargo run --locked -p parrot-remote --example measured_metrics`。

`has(mask)` 检查所需字段是否都可用；`value(field)` 只读取单个数值字段。未置位的槽位无论为零还是非零，都必须被消费者视为 unavailable。`runtime` 与 `component_states` 分别检查对应位。`process_kind` 说明 `processes` 的单位，目前 NodeComponentExecutor 使用 `parrot_actor_entries`（线程引擎 registry 条目），Python/Ray 使用 `python_threads`（本网关进程的 Python 活跃线程），JVM 使用 `jvm_threads`（ThreadMXBean 的当前存活 Java 线程），不再与 Ray 集群 actor 数相加。这些单位不能与 OS 进程、Erlang 进程或彼此直接比较。

远程系统拥有共享计数器，TCP、QUIC、MemoryTransport 与 `connect_mem_pair` 的所有连接都写入同一 owner。重连不会清零；新建 RemoteActorSystem 会产生新的随机 epoch。只有前后 epoch 非空且相同、字段都可用、计数未倒退时才能计算速率；时间分母应使用采集端的单调时钟，而不是远端墙钟差分。独立原子计数器不构成事务一致快照。

- `connections` 是已经完成 Wire 握手、连接 driver 尚未退休的数量。`handshakes_ok` 记录成功 Wire 握手，`handshakes_failed` 记录已进入 Wire 阶段但未完成便出错、超时或取消的尝试。TCP 拨号失败、TLS 握手失败不属于此计数口径。
- `asks_rx`、`tells_rx`、`heartbeats_rx` 是完整结构解码后的帧数；包含后续被业务分发拒绝的帧。BATCH 按外层 Wire 帧计数，不是展开后的业务消息数。
- `bytes_rx` 是完整解码帧的编码长度，含 4 字节长度前缀、28 字节固定帧体开销、UTF-8 路径／类型键与载荷。半帧和结构解码失败的字节不计入；它不是 socket、TLS 或 IP 流量总量。
- `bytes_tx` 只在完整帧成功 flush 后累加同一编码长度；失败的部分写入不计入。`replies_tx` 包含成功 flush 的 REPLY 与 REPLY_ERR，`reply_errs` 是其中 REPLY_ERR 的数量。成功写出不是对端业务完成回执。
- 所有帧类型，包括握手、管理命令及其回复，都纳入完整帧字节数。当前采样回复尚未发送，因此不会包含它自身的 TX 字节。
- `uptime_start_ms` 是计数器 owner 建立的墙钟时刻，不是 OS 开机时间；连续性必须使用 epoch。计数器达到 u64 上限后饱和，不回绕。
- Linux 的 `memory_rss` 读取 `/proc/self/status` 的 VmRSS，最多读取 64 KiB；读取或解析失败时不置位。其它平台当前不声称提供 RSS。
- 组件执行器仅补充自己采集的组件登记表、实例状态和 actor 条目；它不能覆盖传输计数器、epoch 或传输 owner 的 uptime。未安装执行器时，网络指标仍可采集，组件字段保持 unavailable。没有覆写旧 metrics 的执行器现在返回明确失败，不再返回成功的全零快照。

Rust 节点的新采样沿用管理授权边界：默认网络连接不能读取管理指标；进程内连接、显式开发模式或已授权的 mTLS 对端才可请求。演示网关的明文开发拓扑不具备同一认证边界。采样信息不是身份认证证据，也不替代网络／内存预算。

### Wire 增量

现有 admin-v2 命令、回复和 MetricsSnapshot 的字段顺序与字节不变。新增握手能力位 `MEASURED_METRICS = 1 << 10`。请求必须检查本次实际连接的对端能力，在登记等待回执之前拒绝旧对端；不等待超时、不发送未知命令，也不将旧快照猜测成已测量值。

新增命令：`tag 0x03 + bincode enum index 5 + req_id:u64`。

新增回复：`tag 0x04 + bincode enum index 6 + req_id:u64 + MetricsSnapshot + available:u64 + epoch:String + process_kind:String`。整数、字符串采用原 bincode standard 编码。独立冻结向量在 `docs/vectors/measured_metrics.json`；旧 `docs/vectors/admin_v2.json` 保持原样。

available 的 bit 0..16 依次为 ts_ms、runtime、connections、handshakes_ok、handshakes_failed、asks_rx、tells_rx、replies_tx、reply_errs、bytes_rx、bytes_tx、heartbeats_rx、components、component_states、processes、memory_rss、uptime_start_ms。其它位当前拒绝；epoch 和 process_kind 各最多 128 字节。声明 processes 可用时必须给出非空 process_kind。

parrot-obs 的 `/metrics` 已提供按 availability 省略未知字段的 Prometheus 文本导出，
见 [OBSERVABILITY.md](../../docs/OBSERVABILITY.md)。已有 Rust Wire 与语言消息边界的因果传播、
显式 span 录制及 OTLP 导出见 [TRACE.md](../../docs/TRACE.md)；这些能力不由指标协议证明。
完整分布式采集、采样互通及统一观测验收仍开放。

### Python / Ray 网关

Python 网关在实际服务连接的握手中声明新能力，支持相同的增量命令／回复及独立 Rust 冻结向量。监听、主动注册及 route hint 子连接共用一个 Wire driver；进程内计数器 owner 的 UUID 在重连后保持不变，新 owner 生成新 UUID。`processes` 只统计本网关 Python 活跃线程，采样不再调用 Ray 集群状态 RPC。组件字段来自共享网关登记表，表示登记生命周期状态，不等价于独立 actor 健康探测。

Wire 握手完成前不增加 connections；服务端必须成功写出完整 ACK，客户端必须收到并验证 ACK，之后才增加成功数和 gauge。未完成便 EOF、失败、超时或被 owner 关闭，记为一次失败。主动注册的就绪 marker 在有效 ACK 后发出。ACK 的 chosen_codec 使用 tag 9，tag 8 保留为 DIRECT_ADDR；旧 Python 测试中错误的 tag 8 断言已纠正。错误帧类型、重复／截断 TLV、错误必需字段和无公共 codec 不会被接受为成功握手。

握手有统一 10 秒期限；网关接收上限按自身声明的 1 MiB 执行，回复不能超过对端声明的帧体上限。原 route hint 的无主 writer 改为每条注册连接最多 8 个 owned 子连接；只在真实 ACK 验证通过后计入连接，父连接退休时关闭 socket 并等待全部子任务结束。TCP 套接字连接设有 10 秒超时，主机名解析另受系统解析器约束；close 会真实等待子任务，不声称包含 DNS 在内的硬实时退休期限。子连接提供同一个双向协议服务，但这不表示自动业务路由、持久跨片或成员变化已经完成。

该网关继续沿用现有开发拓扑：监听 loopback，注册连接按显式地址拨号。本次新增 capability 和采样不是 TLS 或管理身份认证机制。管理任务有界准入／完整退出回收与部署回滚仍需继续完成。

### JVM 网关

JVM 管理端提供同一 cmd5／reply6 增量协议；只有装有 AdminPort 的实际连接声明能力，普通握手构造函数默认不虚报管理功能。Rust真实应用在业务前后通过 RemoteActorSystem 读取新采样；Python真实socket验证完整Wire字节差值、错误ASK计数、重连epoch和连接gauge。旧冻结向量不变，新向量与Rust逐字节一致。

计数器属于当前 JVM 进程，UUID epoch 与 startedAtMs 在进程内连接／重连之间不变；新的 JVM 进程生成新epoch。同一进程内的多个transport共享这些网络累计值。processes只报告 ThreadMXBean 的Java活跃线程数，单位jvm_threads；它不是Akka actor条目、虚拟线程总数或OS进程数。组件字段来自接收请求的AdminPort登记表，不是独立actor健康检查。

Linux RSS读取/proc/self/status，最多64KiB且所有路径关闭输入流；缺失、超限、非法单位／溢出／读取错误均保持unavailable，真实0仍置位。不再使用未关闭的Source，也不把JVM堆占用冒充RSS。计数的精确Wire口径、实际ACK完成时刻、失败／退出退休与u64饱和遵守上面的公共契约。监听／注册所有权及实际退休回执见SEMANTIC_CHANGES.md。

JVM网关仍沿用现有开发环境的明文TCP部署，新增采样没有赋予认证或公网部署安全性。
逐条ASK/TELL的协商式父身份及宿主显式OpenTelemetry handler记录已接通，见
[JVM_CAUSAL_CONTEXT.md](../../docs/JVM_CAUSAL_CONTEXT.md)；SDK、exporter与关闭由宿主拥有。
完整管理资源总额、管理父身份、异步采集及其余运行时能力仍在修复范围内。

### Erlang 网关

实际监听与注册连接声明同一能力并处理 cmd5／reply6，通用握手 helper 不声明管理能力。计数器及 identity 同属 ETS owner；重复启动 listener、连接重连或从不同 Erlang 进程读取均保持随机 128-bit epoch 和 owner 启动时间，新 owner 生成新 epoch。`process_kind=erlang_processes`，只表示当前 BEAM 内存活 Erlang 进程数，不能与线程、actor 登记数或 OS 进程数直接比较。

Linux RSS 有界读取 `/proc/self/status` 的 VmRSS，最多接受 64 KiB，所有路径关闭文件。缺失、过长、重复 VmRSS、非法单位／整数、u64 溢出均保持 unavailable；真实 0 仍置位。旧快照也不再把 `erlang:memory(total)` 的 VM 堆统计冒充 RSS。组件数量是登记表行数，状态数是各行实例数；登记状态不是健康检查。

Rust 实际 Erlang 应用采样业务前后指标；Python 通过真实 socket 校验 availability／epoch／单位、精确 Wire 字节、失败 ASK 与重连 gauge。握手与 monitor 连接退休语义见 SEMANTIC_CHANGES.md。各计数更新不是事务，成功发送与其计数之间可能出现短暂调度窗口。网关提交的 ASK/TELL/direct 子任务现由连接 OTP 监督树持有并有界准入，正常父连接退休会等待整个子树结束；具体上限与过载行为见 SEMANTIC_CHANGES.md。TELL 完成回执已接通实际网关，成功完成与失败回执均计入 replies_tx；错误回执还计入 reply_errs。管理回滚、业务模块自行派生的任务仍需继续处理；新增指标没有改变开发网关的明文管理授权边界。

### CLI 与 Web 消费

parrot-obs 的 status、metrics、ping、watch、trace 与 Web 采样均调用 measured_metrics。旧对端未声明能力时返回明确错误，不用旧全零快照猜测 availability。status／metrics 逐字段展示 n/a 或已测值；真实零 RSS 显示 0 B。processes 同时展示 process_kind，组件登记数量与实例状态数量分开。终端输出中的远端文本转义控制字符。

watch／trace 只在字段两次均可用、非空 epoch 相同、计数不倒退、实际接收间隔为正时计算速率。启动墙钟或 runtime 文本不再作为计数器身份。Web API 的全部 u64 数值保留十进制字符串，未知字段为 null，同时携带 available、epoch 与 process_kind；即便原始槽位非零也不能显示未置位字段。前端继续校验 mask，不把没有此元数据的旧响应当作新快照。

Web 的 sampled_at_ns 是采集进程单调时钟下每个节点真正收到回复的时刻，sample_clock 标识该时钟域。浏览器网络等待、串行节点采集或请求间隔不能替代此时间分母；采集进程变化、未知／变更 epoch、字段失效和计数倒退均重置速率及有界历史。时间戳与计数差先以 BigInt 计算，再转换为显示速率，避免 u64 大整数被 JSON 舍入。trace 仍是计数器差分命令，不是分布式追踪。

## 本地调试

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/WORKSPACE-DEBUG.md)。

[逐程序回执与摘要](../../docs/progress/evidence/workspace-eddb2c3b.json) · [宿主 Wire 特性矩阵](../../docs/HOST-WIRE-CHECK.md) · [默认并发](../../docs/ACTOR-CONCURRENCY.md)

**裁定为失败。** 冻结 eddb2c3b，Cargo 退出 101，共 8 个目标失败。仅本次 Debug 整仓使用这份冻结输入。下列修复树、单独重放和注册表配置的结果各自保留，不合并计为同版通过。

### 输入和计数

在指定验证机的 Linux x86_64 容器中使用 rustc 1.98.1、32 CPU、文件描述符软上限 1024、默认测试并发和已有构建缓存。构建前、构建后和实跑结束时，按同一份清单核对 9,746 个输入文件。621 个当前测试程序与构建清单逐项对应，前后 SHA-256 相同。原件保留在验证目录的 releases/ws-eddb2c3b-02 下，摘要见回执。

| 范围 | 通过 | 失败 | 默认忽略 | 无最终结果 |
|---|---:|---:|---:|---:|
| 620 个有完整汇总的测试程序 | 11669 | 16 | 140 | 0 |
| 动态监督程序中断前逐项结果 | 99 | 14 | 0 | 3 |
| 13 组文档测试 | 105 | 0 | 0 | 0 |

按 Cargo 的程序边界统计外层结果。未把嵌套进程的输出再次计入。独立枚举得到 11,941 个常规用例，含 140 个默认忽略项。22 个程序及 5 组文档测试为空，均不算覆盖。首次枚举 derive 程序缺少动态标准库，用 rustc --print target-libdir 和构建的 deps 目录补齐动态库路径后重跑。Raft 自定义程序逐项确认 8 个子进程正常退出，并通过 6 种过滤检查。

### 八个失败程序

| 程序 | 首轮观测 | 复核范围 |
|---|---|---|
| test_child_spawn_contract | 文件描述符耗尽，5 项失败 | 6f88c9be 子 Actor 52 项通过 |
| test_dynamic_escalation_resume | 14 项失败、3 项未返回 | 运行 128 秒后核对 PID 163995、父进程和程序路径，只对该程序发送 SIGTERM。6f88c9be 复测 116 项通过 |
| test_mailbox_raw_sender_notifications | 容量通知 panic 时丢失出队返回值 | 6f88c9be 使用工作区 Tokio 补丁，含新增替换竞争共 6 项通过。标准 Tokio 仍失败 |
| public_wire_registry | 清单缺少 6 个特性键 | 4af49ccb 默认、两种单独特性、两种并用共四组通过 |
| cloud_proxy | 文件描述符耗尽，6 项失败 | 见下节 |
| test_durable_tell | 等待确认 100 超时 | 原二进制核对摘要后单例通过，15.89 秒 |
| durable_outbox | 序号已到 64，等待确认 64 超时 | 原二进制单例含顺序断言通过，4.85 秒 |
| directory_cluster_process | 存活所有者任期丢失 | 原二进制单例通过，28.02 秒 |

### 云代理与剩余风险

独立检出保留原请求、确认和关闭期限，夹具在计时前申请并发许可。6f88c9be 整组前两轮分别 39 通过、2 失败和 38 通过、3 失败，各忽略 5 项。离线重装、收件箱发布前复核、普通本地及远程请求同步分别单独通过，耗时 97.60、8.38、113.59 秒。整仓写入期间另测 32 次 4 KiB 落盘，9 次超过 100 毫秒，最高 180.67 毫秒。仅记录并发负载，尚不能据此认定超时原因。

待整仓结束后，4af49ccb 以 wasm 与 dylib 同开重跑完整 cloud_proxy，41 通过、0 失败、5 默认忽略，耗时 153.41 秒。该次没有用过滤器。下一轮必须在冻结修复版上查验两种构建的整仓结果，逐一核对忽略理由、独立环境与平台缺格。

标准 Tokio 1.54.2 的普通通知 13 项通过，原始发送端 4 项通过、2 项失败。原始容量观察者 panic 和 DropOldest 原槽复用仍需处理。T26-03、T33-04 均未通过。

## 授权与停机演练

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md)。

运行下方的 observation 测试。回环宿主先返回就绪，缺少凭证、错误凭证和查询参数伪装的请求均得到 403。排空后 `/readyz` 返回 503，`/livez` 仍为 200。已授权采集端能读到 15 个指标，模拟的 Unknown 只增加 Unknown 计数。查看业务结果时用持久回执，重启后的指标从零开始。 〔[T37-03.54](../../docs/progress/evidence/orchestration-metrics-da61543d.json)〕

执行 `cargo test --locked -p parrot-orchestration-durable --test runtime_atomic metrics_timer`。篡改领取后确认应失败。保留原领取有效性，用原记录确认一次，重放不能多记投递。

执行下列命令。测试内部启动回环 HTTP 采集端、文件存储和真实 Actor。 〔[T37-03.53](../../docs/progress/evidence/orchestration-otlp-fc944443.json)〕

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 CARGO_PROFILE_TEST_DEBUG=0 cargo test --locked --manifest-path integration/parrot-actor-orchestration/Cargo.toml --test observation -- --nocapture
```

检查首个 503 后请求体不变，节点属于运行、Actor 属于节点、处理器属于 Actor，检查点属于同一运行。32 个并发请求应得到 32 条独立追踪链。中断后 guard 记录 Cancelled，下一请求不继承旧上下文。

从仓库根目录执行配置复验。测试创建隔离临时目录、真实 Thread Actor 和内存图。 〔[T37-03.52](../../docs/progress/evidence/orchestration-profiles-52a109c3.json)〕

```sh
CARGO_INCREMENTAL=0 cargo test --locked -p parrot-orchestration-durable -p parrot-orchestration-parrot-adapter --test runtime_atomic --test thread deployment_profile -- --nocapture
```

内存事件总线容量为 1 时慢订阅者收到 Lagged。文件模式模拟写入失败，确认没有检查点，重新提交成功后重开并获取相同结果。错租户访问已完成记录必须失败。独立 Actor 处理回声后关闭，旧句柄的 /livez 和 /readyz 都返回 503。

### 文件 Outbox 双进程竞争

运行 `cargo test --locked -p parrot-orchestration-durable --test namespace`。确认 `a/b` 和 `a` 两个租户各自领取同一操作，重开后分别保留领取结果。模拟遗留歧义目录应拒绝读、写和领取。 〔[T37-05.60](../../docs/progress/evidence/orchestration-namespace-4e457b08.json)〕

在临时目录启动两个使用同一命名空间的 Durable 服务进程。两端并发退回同一条消息，同时对原运行追加事件。确认后重启，重复入队不能再次投递。 〔[T37-05.59](../../docs/progress/evidence/orchestration-outbox-files-745fbe09.json)〕

```sh
cargo test --locked -p parrot-orchestration-durable --lib outbox_
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test contract two_services_preserve
```

第一条命令覆盖临时文件、损坏文件、租户冲突、批次回滚和历史重复 ID。第二条命令检查 36 次退回、12 条有序事件、初始检查点版本及最终确认。

### 远端订单回执丢失

在仓库根目录运行以下命令。用例自动创建临时 CA、随机端口、独立目标进程和文件存储，不需要公司凭据。 〔[T37-09.80](../../docs/progress/evidence/orchestration-scheme-remote-acb03fea.json)〕

```sh
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --lib remote_actor_lost_business_reply -- --nocapture
cargo test --locked -p parrot-orchestration-parrot-adapter --features remote --test remote
```

1. 同一 CA 签发的另一张客户端证书能握手，但不能访问结算邮箱。脚本提交内部执行器名或完整地址时部署失败。
2. 授权的 `lookup` 图返回 `verified`，`pay` 图的正常订单在持久业务确认后完成。
3. 第三笔业务落盘后，子进程以 74 退出。检查 Scheme 返回的 Unknown 带有原操作号。父进程测试应成功退出。
4. 停止连接和原宿主，用只读恢复执行器重建目录。无凭证的 Resolve 和其他订单的凭证均被拒绝。核验原凭证后同一 Resolve 连续两次返回 completed，全程不重新派发。

第二条命令覆盖路径重定向拒绝、远端处理完成前的取消和增量流背压。跨主机存储分区与生产密钥轮换另行验收。

### 订阅和确认运行事件

在仓库根目录运行以下命令，外部工程会配置宿主、部署订单图并执行 Scheme 脚本。 〔[T37-09.83](../../docs/progress/evidence/orchestration-scheme-subscription-887060d3.json)〕

```sh
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml control::subscription:: -- --nocapture
```

读取脚本只需 `events.poll/v1`。下面的参数依次为图名、版本、逻辑运行号和最长等待毫秒数。

```scheme
(import (rnrs) (parrot component) (parrot actor))
(component-call "events.poll/v1" (list "checkout" 1 "42" 0))
```

空页返回 `#f`。有数据时，取返回列表的第二项逐条处理，每项是事件号和种类。保存处理结果，按事件号去重。将第一项的凭证作为下一个脚本的请求值。

```scheme
(import (rnrs) (parrot actor) (parrot component))
(component-call "events.ack/v1" (list "checkout" 1 "42" (request)))
```

在确认前重启宿主，核对凭证和事件列表不变。确认返回 `#t` 后重启，下一次读取应从未消费的事件开始。重复最近的确认不会跳过新批次。

### 撤销挂起过程的访问权限

## 恢复订单和补偿

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md)。

复验 CI 报告器和 OTLP 数据时，在主仓执行以下命令。

```sh
python3 -B -m unittest discover -s scripts/tests -p test_ci_cargo_test.py -v
python3 -B scripts/ci_cargo_test.py --locked -p parrot-app --test trace_export
```

报告器的自测会在临时工程中制造编译错误、断言失败和异常退出，并核对失败测试名称与返回码。OTLP 测试应包含 `official_proto_fixture_preserves_ids_times_types_and_escaped_text`。Linux 节点集成需复跑主仓 `.github/workflows/ci.yml` 的 `wasm-linux` 作业。macOS 的[本机复验](../../docs/progress/evidence/orchestration-ci-reporting-76439d08.json)仅用于对照目标和测试数。

### 从一条业务链路开始

在主仓根目录使用 Python 3.12 和仓库指定的 Rust 工具链。先列出[外部消费场景](../../docs/PARROT_ORCHESTRATION_GUIDE.md#外部消费者场景索引)，再选组运行。

```sh
python3.12 -B scripts/orchestration_scenarios.py
python3.12 -B scripts/orchestration_scenarios.py actor-stream
python3.12 -B scripts/orchestration_scenarios.py scheme-resolution
```

`actor-stream` 在真实的生产者和消费者之间验证四条路径。重复打开同一流时，生产者只执行一次。
收到业务失败或取消回执后，恢复过程必须保留对应的终态。检查点与日志能恢复已有流。
最后一个场景丢掉关闭确认，第一次执行保留 Unknown，独立进程只重放未确认的尾部。

`scheme-resolution` 验证两个读取者只提交一个结果、拒绝不匹配的凭证、丢确认后读取已有结果，
以及查账超时后保留原领取。观察原操作号与实际调用次数，不能根据传输超时推断业务失败。

脚本列出 `success`、`boundary`、`recovery`、`interruption` 对应的测试全名，最后两项只在适用时列出。
`interruption` 也包括进程在确认前退出的场景。各用例的终态以对应 Rust 断言为准。
组内部分 Cargo 目标可能没有匹配的用例，脚本会核对整组的实际通过清单，缺项、重名或未运行均报错。

### 重开订单、补偿和结算

```sh
python3.12 -B scripts/orchestration_scenarios.py runtime-join
python3.12 -B scripts/orchestration_scenarios.py workflow-compensation
```

1. 打开 `runtime_join.rs` 中的 `Order::start`。首次返回审批等待，检查点还保留付款结果未知和已完成的库存预留。分别用 `charge` 和 `review` 恢复，库存排在首位，后两项按恢复批次排列。尝试用旧快照恢复另一分支时，检查已提交的检查点没有变化。
2. 查看 `workflow_compensation.rs` 中的 `Order::pending`。订单退款丢失确认后，商户记录中只能有一条 `refund`。写入对应回执后，才可执行下一项 `release`。人工介入时，重开后的报告应与首次一致。只有原因的旧记录仍使用 `persisted`，无法从原因反推节点名。
3. 将 `PARROT_ORCHESTRATION_DATABASE_URL` 指向可创建测试表的隔离 PostgreSQL 库，再执行下列命令。程序会创建预算和尝试记录，并为每个测试分配独立作用域。未配置数据库时命令会失败。

```sh
python3.12 -B scripts/orchestration_scenarios.py provider-settlement
```

该组使用 `postgres-contracts` 和独立连接池。模拟推理超时后重新打开路由，按原请求查账。缺少账单时保持 `Pending`，拒绝重复推理。核对有效账单后进入 `Verified`，用量只计一次。该组由数据库 CI 执行，与离线归档检查分别取证。企业服务仍需单独联调。

验证并发补偿写入时，运行以下测试。

```sh
cargo test --locked -p parrot-orchestration-durable --test compensation_recovery
```

在 `competing_file_writers_cannot_reopen_a_failed_run` 中，两个独立存储对象同时保存不同的失败原因。仅一次保存成功。用第三个对象重开，读到的应是成功写入的记录。若失败节点和已确认的补偿顺序不符，恢复必须报错，不能再次派发。已有领取但查不到业务回执时继续保留未知结果。

验证子流程回执时运行以下两组测试。

```sh
cargo test --locked -p parrot-orchestration-durable --lib subflow_contract
cargo test --locked -p parrot-workflow-runtime subflow_rejects_partial_metering
```

第一组检查无结果的完成记录、计量缺项、父运行作用域不符和文件内子运行标识不符。无效更新后原记录仍在。第二组模拟外部存储只交付步数和输出，缺失实际用量。普通执行与检查点决议都应拒绝该记录，且不能再次启动子流程。旧版本的已完成记录只有用量而无步数时仍可读。

检查补偿存储的租户绑定时，先在文件测试中把状态存储绑定到另一租户，保留原补偿栈。执行结果必须为错误，业务调用计数为零，状态记录为空，原退款仍在栈中。第二个命令验证租户级绑定下两个具体运行都能合法使用。

```sh
cargo test --locked -p parrot-orchestration-durable --test compensation_recovery mismatched_projection_is_rejected_before_dispatch
cargo test --locked -p parrot-orchestration-durable --test compensation_recovery tenant_scoped_store_accepts_multiple_runs_and_rejects_wrong_tenant
```

验证审批和事件收件箱的边界时，在主仓执行以下命令。

先运行[声明式审批示例](../../integration/parrot-durable-service-orchestration/tests/workflow_commands.rs)。

```sh
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test workflow_commands declared_approval
```

第一条业务路径只声明一个 `HumanTaskSpec`，两笔订单并发执行，两个等待键必须不同。交换等待键后提交应失败，恢复各自的键后两笔都完成。第二条路径用有界循环连接到自动生成的审批节点。提交 `again` 后检查点应有新的等待键。旧键不能批准当前步骤，也不能直接提交未经审批的恢复值。对新键提交 `done` 后恢复完成。见 [T37-06.57](../../docs/progress/evidence/orchestration-declared-approval-0d5a9b15.json)。

再检查存储层边界。

用[循环定时器场景](../../docs/progress/evidence/orchestration-timer-step-eca1c21f.json)验证两轮先后进入相同节点。第一条命令运行文件存储用例。运行第二条命令前设置指向隔离测试库的 `PARROT_ORCHESTRATION_DATABASE_URL`，缺少数据库配置时测试会提前返回。

```sh
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test workflow_commands declared_timer
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres timer_cancellation_fences_scheduler_and_late_delivery
```

文件用例先保留第一轮领取，使用 `again` 进入第二轮。确认两轮的定时器号不同，旧操作无法恢复第二轮。第一轮确认后，重复退回该领取应失败。用第二轮操作号完成并确认后，应无剩余定时器。数据库用例分别验证固定键和步骤键的取消，迟到的确认和退回都应被拒绝。

继续验证审批和事件收件箱。

检查定时器领取的时钟边界时，执行以下两条命令。

```sh
cargo test --locked -p parrot-orchestration-durable --lib timer_
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test contract company_service_reconnects_after_restart_and_fences_idempotency_and_timers
```

本地用例保留原领取，用远期截止时间尝试重领和旧式读取，均应返回空。模拟定时器列表已修改、旧领取文件未清理时，旧回执不得删除新定时器或修改到期时间。服务用例在领取后再次重启，第二个客户端不能抢先取走记录，原领取只允许确认一次。见 [T37-05.80](../../docs/progress/evidence/orchestration-timer-cutoff-a249823d.json)。

审批和收件箱的检查命令如下。

```sh
cargo test --locked -p parrot-orchestration-durable --lib wait_contract
```

两个独立文件存储对象按同一版本审批，只有一个结果被写入，重开后版本为 1。将文件替换时刻设为审批到期时刻，写入须失败，旧记录仍可读取。错误应用、运行时、租户或运行号的步骤不能取走事件。原步骤仍能领取，退回后再次领取会得到新的领取号。

还检查原始审批绑定。观察 `approval_requires_registered_validator_after_restart`，测试注册表拒绝不符合规则的文本，重新打开文件且缺少注册表时也拒绝提交。恢复相同注册表后，原版本的有效审批成功。该测试使用 Rust 的校验器替身。 〔[T37-06.56](../../docs/progress/evidence/orchestration-approval-binding-483bb000.json)〕

```sh
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test workflow_commands
```

检查 `old_task_files_remain_direct_only_after_reopen`。旧文件允许直接办理审批，控制面提交和恢复都应失败，检查点仍为 Waiting。再检查两个控制面并发批准和拒绝的场景，只有一个决定生效，重启后按对应的结果恢复。

设置指向隔离测试库的 `PARROT_ORCHESTRATION_DATABASE_URL` 后运行下列用例。未设置变量时测试会提前返回，不能计入数据库验收。

```sh
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres approval_race_and_replay_require_the_original_scope_and_schema
```

原步骤可重放已确认的审批。只改变步骤号，保持任务、节点和流程版本相同，再次执行应被拒绝。

用[真实 Scheme VM](../../docs/progress/evidence/orchestration-vm-approval-8e33e947.json)验收时，先在主仓运行第一条命令。第二条命令要求配置指向隔离测试库的 `PARROT_ORCHESTRATION_DATABASE_URL`，账号须能执行数据库迁移。

```sh
python3 -B scripts/orchestration_scenarios.py scheme-approval
python3 -B scripts/orchestration_scenarios.py scheme-approval-postgres
```

第一条命令应通过内存和独立进程文件恢复两项，第二条应通过 PostgreSQL 连接池重建一项。查看 `Deployment::from_vm`，订单的 `prices` 是整数列表。把字符串 `"7"` 作为价格的两次决定必须失败，审批版本仍为 0。批准整数 `7` 后尝试用整数 `8` 恢复，检查点必须保持不变。使用原回执才可完成运行。

### 用候选归档验证安装

在干净的提交上运行以下命令。输出目录必须尚不存在，离线模式需要本机已缓存锁文件中的依赖。

```sh
python3.12 -B -m unittest scripts.tests.test_release_archives
python3.12 -B scripts/check_release_archives.py --offline --output-dir target/orchestration-candidate
```

打开 `target/orchestration-candidate/orchestration.json`，核对 `commit`、六组 `records` 以及
`orchestration-locks` 下的锁文件和测试清单。每个工程从该提交单独导出，依赖转向离线注册表中的候选归档。
若出现 `missing or ambiguous release scenarios`，先检查模块全名和测试断言，再同步修改
`scripts/orchestration_scenarios.py` 的映射。改名时保留对原有业务场景的验证。
仅更新清单或仅修改报告不能通过。独立控制器用例仍需单独执行，离线验收不执行公开发布。

例如，复查[授权查询期间发生取消、完成或撤权的四项回归](../../docs/progress/evidence/orchestration-packaged-checks-3e44c134.json)时，先确认报告属于当前提交，再逐项检查完整名称与通过次数。

```sh
python3.12 -B - <<'PY'
from collections import Counter
from pathlib import Path
import json, subprocess

root = Path("target/orchestration-candidate")
report = json.loads((root / "orchestration.json").read_bytes())
head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
if report["commit"] != head:
    raise SystemExit("candidate and checkout differ")
passed = Counter(report["records"]["scheme-rust"]["tests"])
prefix = "durable::federation::live::restart::faults::"
for case in ("cancel_during_live_check_prevents_lookup",
             "cancel_during_live_check_prevents_submission",
             "completion_during_live_check_prevents_repeat_calls",
             "revocation_during_live_check_hides_concurrent_winner"):
    if passed[prefix + case] != 1:
        raise SystemExit(f"{case} passed {passed[prefix + case]} times")
    print(case, "OK")
PY
```

应看到四行 `OK`。该步骤只复核已有报告，重新运行测试仍需执行上面的归档命令。

### 用候选包恢复审批和核对 Provider 账单

把 `PARROT_ORCHESTRATION_DATABASE_URL` 指向独立、可丢弃的 PostgreSQL 17 测试库。测试会建表并写入数据。使用新的输出目录，在主仓根目录执行以下命令。

```sh
python3.12 -B scripts/check_release_archives.py --offline --postgres-contracts --output-dir target/pg-candidate
python3.12 -B - <<'PY'
from pathlib import Path
import sys
sys.path.insert(0, "scripts")
from publish_crates import verified_archives
with verified_archives(Path("target/pg-candidate"), require_postgres=True) as result:
    print(result[-1]["commit"], "PostgreSQL OK")
PY
```

`--offline` 限制 Cargo 下载依赖，测试仍连接指定数据库。第一步应出现 `Verified packaged scheme-approval-postgres: 1 passed` 和 `Verified packaged provider-settlement: 4 passed`。若只出现六个默认工程，请检查命令行参数。第二步必须在相同提交上执行，无须连接数据库或注册表。

在 [4f5be660 的验收记录](../../docs/progress/evidence/orchestration-packaged-postgres-4f5be660.json)中，Scheme 先关闭连接池，再通过新连接池和新 VM 恢复审批。Provider 使用测试替身，SQL 存储使用真实数据库。四项检查分别覆盖结算后离线重放、拒绝其他租户的账单、超时后重开查账、缺少账单时保留挂起并禁止重复派发。生产账单还需与实际供应商核对。发布作业会追加 `--release-install` 验证优化构建。
