# Agent、媒体与 MCP

公司模型网关和供应商原生客户端都可以实现 [Provider](../../crates/parrot-agent/parrot-agent-provider-api/src/lib.rs#L312)。应用负责组织消息、决定允许的工具和预算，具体适配器负责协议翻译。接入新供应商时先做一份请求样本，经两个适配器分别送到录制端，比较每条消息对应的内容、顺序和计量。不要只用能返回一句文字的请求做验收。

## 从一次对话到模型响应

用 [Session](../../crates/parrot-agent/parrot-agent-runtime/src/session.rs) 建立会话，调用 `begin_turn` 获取本轮，按用户输入顺序加入文字和图片。会话初始版本为零，开始和完成各递增一次。相同轮次标识即使还没有结束也会返回 `CompletedTurn`，应用要读回原轮次判断实际进度。完成不存在的轮次会得到 `MissingTurn`。多端同时写会话时还要在持久化层比较预期版本，内存里的版本号本身没有提供多进程互斥。

对每个模型先检查 `supports_parts`，再分别验证工具调用、流式返回及结构化结果。图片、音频、视频、文件有各自的输入开关。需要视频理解而网关只支持图片时，拒绝请求或让业务显式提供抽帧方案，记录丢掉的时间信息。可识别音频输入不能推出能生成语音。授权检查应覆盖真正拉取媒体的服务主体、允许来源、对象有效期和大小。不要把可访问的临时地址原样写入长期审计记录。

## 观察首块和终态

消费增量使用 `stream_into` 与有界接收端，并发驱动两端。默认 `stream` 会收集事件后返回向量，用它测量首块延迟会得到错误结果。增量内容属于 `Delta`，用量属于 `Usage`，终态响应在 `Completed` 中。保留请求号并区分累计值与新增值，不能把同一次调用的累计用量、终态用量和预留输入相加。工具请求要检查结束原因和实际参数，只有完整参数通过授权才进入 MCP。

## 哪些失败可以重发

当前 `ProviderError::retryable` 只对 `NotDispatched` 返回真。即使底层返回了这个错误，若此前已经观察到输出，`for_attempt` 仍会绑定原供应商和请求标识，转换为未知结果。预算耗尽有独立处理。写测试时分别模拟首块之前拒绝、首块后断线、工具执行成功后回复丢失。最后一种必须按工具操作号对账。重跑整轮对话可能同时重复模型费用和工具副作用。

## 源码定位与公开成员

按全特性库存列出，成员按名称排序，枚举顺序不代表协议编码。源码行对应 `2a107d01`。表内只列直接公开成员，完整泛型、实现和特性条件以源文件为准。

|定义与位置|字段或枚举分支|固有方法或契约方法|
|---|---|---|
|[`parrot_agent_provider_api::Provider`](../../crates/parrot-agent/parrot-agent-provider-api/src/lib.rs#L312) trait L312|—|`capabilities`、`complete`、`default_timeout`、`id`、`input_byte_reservation`、`stream`、`stream_into`|
|[`parrot_agent_provider_api::ModelRequest`](../../crates/parrot-agent/parrot-agent-provider-api/src/lib.rs#L205) struct L205|`max_tokens`、`messages`、`metadata`、`model`、`output_schema`、`request_id`、`temperature`、`tools`|—|
|[`parrot_agent_provider_api::ModelResponse`](../../crates/parrot-agent/parrot-agent-provider-api/src/lib.rs#L226) struct L226|`finish_reason`、`message`、`provider_id`、`request_id`、`structured`、`usage`|—|
|[`parrot_agent_provider_api::ProviderCapabilities`](../../crates/parrot-agent/parrot-agent-provider-api/src/lib.rs#L177) struct L177|`audio_input`、`file_input`、`image_input`、`streaming`、`structured_output`、`text_input`、`text_output`、`tool_calling`、`video_input`|`supports_parts`|
|[`parrot_agent_provider_api::ProviderError`](../../crates/parrot-agent/parrot-agent-provider-api/src/lib.rs#L255) enum L255|`BudgetExceeded`、`Cancelled`、`Internal`、`InvalidRequest`、`NotDispatched`、`OutcomeUnknown`、`Protocol`、`RateLimited`、`Timeout`、`Unavailable`、`UnsupportedCapability`|`for_attempt`、`retryable`|
|[`parrot_agent_provider_api::ProviderEvent`](../../crates/parrot-agent/parrot-agent-provider-api/src/lib.rs#L245) enum L245|`Completed`、`Delta`、`Usage`|—|
|[`parrot_agent_provider_api::Usage`](../../crates/parrot-agent/parrot-agent-provider-api/src/lib.rs#L217) struct L217|`estimated_cost_micros`、`input_bytes`、`input_tokens`、`output_bytes`、`output_tokens`|—|
|[`parrot_agent_runtime::Session`](../../crates/parrot-agent/parrot-agent-runtime/src/session.rs#L18) struct L18|`id`、`metadata`、`turns`、`version`|`begin_turn`、`compact`、`complete_turn`、`new`|
|[`parrot_agent_runtime::Turn`](../../crates/parrot-agent/parrot-agent-runtime/src/session.rs#L9) struct L9|`completed`、`id`、`input`、`messages`、`output`|—|
|[`parrot_agent_core::ContentPart`](../../crates/parrot-agent/parrot-agent-core/src/message.rs#L292) enum L292|`Audio`、`Data`、`File`、`Image`、`Text`、`Video`|`validate`|
|[`parrot_orchestration_agent_adapter::AgentActivity`](../../crates/parrot-orchestration/parrot-orchestration-agent-adapter/src/lib.rs#L131) struct L131|—|`cancel`、`cancel_step`、`inspect`、`inspect_step`、`new`、`pause`、`pause_step`、`reconcile_child`、`resume`、`resume_step`、`runner`、`with_child_run_store`、`with_journal`、`with_media_store`、`with_media_uri_policy`|
|[`parrot_orchestration_agent_adapter::McpFactProvider`](../../crates/parrot-orchestration/parrot-orchestration-agent-adapter/src/mcp_fact.rs#L28) struct L28|—|`new`、`provider_name`、`session`、`with_durable_recovery`|

## 选择 Agent 入口

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/PARROT_AGENT_GUIDE.md)。

本指南描述 Parrot 内部 Agent 的 Rust API 和本地 CLI。Scheme VM 与宿主互操作由独立项目负责，本模块只接收已经构造好的 AgentValue、GraphDefinition 和 AgentSchema。

从零到全场景的可运行教程见 [Parrot Agent 全场景教程](../../docs/PARROT_AGENT_TUTORIAL.md)。教程中的
`scenario_matrix` 覆盖真实 Parrot Actor mailbox、并行 Join/取消、多媒体、Provider 回退、图执行、
持久恢复、Session、MCP Tool/Resource/Prompt/Completion 和 Wire，
本页保留 API 速查和生产边界。

### Crate

- parrot-agent-core 提供值模型、Scheme-first Schema、文本/图片/音频/视频/文件消息、图定义、事件和预算。
- parrot-agent-provider-api 是供应商 SPI。Rust 原生、公司网关和远程 Actor 都实现同一个 Provider trait。
- parrot-agent-runtime 提供 GraphRunner、RunActor、Parrot Thread/Actix mailbox、Actor Tool、Provider Node、取消、暂停、恢复和 EventBus。
- parrot-agent-durable 提供 MemoryStore、FileStore、CAS 检查点、增量恢复和持久幂等账本。
- parrot-agent-mcp 提供 MCP initialize、工具、资源、提示、补全、任务和重连能力。
- parrot-agent-wire 提供带版本、请求 ID、运行 ID、ACL、大小限制和多媒体 payload 校验的 WireEnvelope。

### 最小图

    use parrot_agent_core::{AgentSchema, AgentValue, CanonicalSchema, GraphDefinition};
    use parrot_agent_runtime::GraphRunner;

    let schema = AgentSchema::from_scheme_datum(
        "input",
        1,
        b"(integer)".to_vec(),
        CanonicalSchema::Integer,
    )?;
    let graph: GraphDefinition = build_graph(schema)?;
    let runner = GraphRunner::new(graph)?
        .with_executor("node", std::sync::Arc::new(MyExecutor));
    let result = runner.run("run-1", AgentValue::Integer(7)).await?;

节点输入、状态、输出和总期限在提交前及执行中校验。非幂等工具必须提供幂等键，审批和预算在副作用前预留。

### Provider

ProviderRegistry 和 ProviderRouter 负责能力筛选、允许列表、单次超时和用量预算。HttpProvider::native 连接兼容 OpenAI Chat Completions 的 HTTPS 端点。公司服务使用 HttpProvider::gateway 和自定义 GatewayCodec，租户字段由客户端配置绑定。远程 Parrot Actor 的 RemoteProvider 目前只支持普通调用。

仅 `NotDispatched` 且没有任何输出时允许自动切换候选或重试。限流返回调用者，超时和回执丢失进入 Unknown。遇到 Journal 的 `ProviderPending` 状态按[对账教程](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md#模型已受理但响应丢失)处理。旧版不能读取该枚举，升级时注意读写顺序。

流式调用使用 Provider::stream_into，下游关闭 channel 会取消上游读取。完成事件的 request ID 和 provider ID 必须与请求匹配。

### MCP

先调用 McpSession::initialize，再调用 discover_tools 或工具、资源、提示、补全和任务方法。写工具在断线后返回 OutcomeUnknown，客户端必须先对账，不能自动重发。能力重协商使用 McpSession::reconnect。

### 持久运行

使用 FileStore 和 GraphRunner::with_journal。检查点采用版本 CAS，事件按游标增量恢复。未完成的非幂等副作用保持未知状态，调用 ToolRunner::reconcile 后才能继续。RunActor 通过 Parrot mailbox 接收 RunCommand，Approve 会写入持久审批事件。

### CLI

    parrot-agent version
    parrot-agent start STORE RUN_ID GRAPH.json INPUT.json
    parrot-agent inspect STORE RUN_ID
    parrot-agent cancel STORE RUN_ID
    parrot-agent resume STORE RUN_ID OPERATOR
    parrot-agent replay STORE RUN_ID

CLI 只执行标记为 builtin=identity 的内置节点。生产应用应在宿主进程中注册业务 Actor、Tool 和 Provider，再使用同一份持久 Journal。

### 验证

原始 16 项交付复验、Debug/Release Agent 矩阵、MCP、HTTP 流式、CLI 跨进程、Rust/Python/JVM 多媒体向量、压力和长稳测试都由 docs/progress/evidence/agent36-* 固定。Wasm 和完整工作区测试的限制保持单独记录，未通过的门禁不会被标记为已验证。

## 模型与工具入门

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/PARROT_AGENT_TUTORIAL.md)。

本教程是 `parrot-agent` 的可执行入门和场景手册。它对应当前 Rust 实现，Scheme VM
与宿主互操作由独立项目提供。教程中的所有业务逻辑都通过注册的 Rust Node、Parrot
Actor 或 Tool 接入，模型输出不会被当作动态代码执行。

### 适用版本和验证方式

在仓库根目录运行以下命令。示例不需要真实 LLM 凭据，使用 `MockProvider` 复现协议和
失败语义。

```sh
cargo run -p parrot-agent --example scenario_matrix
cargo run -p parrot-agent --example showcase
cargo test -p parrot-agent --test delivery_review
```

`scenario_matrix` 是交叉场景冒烟程序，包含真实 Parrot Thread Actor mailbox、并行 Join、
取消边界、多媒体、Provider 回退和流式事件、持久恢复、Session、MCP Tool/Resource/Prompt/
Completion 以及 Wire。`showcase` 是包含 Tool 审批和 FileStore 的 H0-H5 端到端程序。更细的
契约和故障测试位于各 crate 的 `tests/` 目录，教程最后给出索引。

### 能力和场景矩阵

| 场景 | 输入/输出 | 执行边界 | 持久化 | 交互/协议 | 可运行入口 |
| --- | --- | --- | --- | --- | --- |
| 最小顺序图 | text、structured value | Rust Node、Provider Node、Tool Node | 无 | AgentEvent | `showcase` |
| Parrot Actor 节点 | 任意 `AgentValue` | `ActorNodeAdapter` ask | 可选 Journal | Trace、mailbox 背压 | `scenario_matrix`、`runtime/tests/runner.rs` |
| Actor Tool | ToolCall | `ActorToolAdapter` | 可选 IdempotencyStore | ask/tell 边界 | `runtime/tests/runner.rs`、`tools.rs` |
| 多媒体 Provider | text、image、audio、video、file | Provider capability filter | MediaStore | streaming delta | `scenario_matrix`、`providers/tests/router.rs` |
| 图调度 | 条件、并行、循环 | GraphRunner | 可选 Checkpoint | cancel、timeout、retry | `runtime/tests/runner.rs` |
| 工具治理 | 参数、权限、审批、预算 | ToolRunner | 幂等账本 | unknown outcome | `runtime/tests/tools.rs` |
| MCP | tools、resources、prompts、completion、tasks | MCP Session/Actor transport | Run Journal | reconnect、progress | `scenario_matrix`、`mcp/tests/*.rs` |
| 恢复 | RunState、事件 | RunActor + Journal | Memory/File | CAS、replay | `durable/tests/*.rs` |
| 交互会话 | Session、Turn | Runtime session | 应用自行保存 | pause、resume、compaction | `runtime/tests/session.rs` |
| 跨语言 Wire | ChatMessage、AgentValue、Event | WireEnvelope | 无 | version、ACL、size | `wire/tests/*.rs` |
| 运维 CLI | graph/input JSON | builtin identity 节点 | FileStore | inspect/cancel/resume/replay | `cli/tests/process.rs` |

每一行都同时说明了业务值、执行边界、生命周期和协议边界。没有实现的 P2 能力，例如
SQLite/PostgreSQL Store、MCP Server、RAG、Subgraph 和 Python/JVM/TypeScript SDK，仍然
保持为后续扩展，不能从本教程推断为已交付。

### 从零构建最小 Agent

### 创建 Scheme-first Schema

Scheme datum 是 Schema 的权威来源。JSON Schema 只用于兼容投影和边界交换。

```rust
use parrot_agent_core::{AgentSchema, AgentValue, CanonicalSchema};

let input = AgentSchema::from_scheme_datum(
    "question",
    1,
    b"(string)".to_vec(),
    CanonicalSchema::String,
)?;
input.validate(&AgentValue::Text("hello".into()))?;
let json_projection = input.to_json_projection()?;
```

构造时会拒绝 Scheme 声明与 CanonicalSchema 不一致、未解析 `$ref`、不支持的 JSON 约束
和零版本 Schema。值模型使用显式 tagged JSON，`Symbol`、`Bytes`、`Media`、`Reference`
以及带保留键的 Map 都能无损往返。

### 构建顺序图

图至少声明输入、状态、输出 Schema、节点和边。Node executor 是业务注入点，调度器只
决定执行顺序和生命周期。

```rust
let graph = GraphDefinition {
    id: "answer".into(),
    version: 1,
    input_schema: input.clone(),
    state_schema: input.clone(),
    output_schema: input.clone(),
    nodes: vec![node_definition("answer", &input)],
    edges: vec![],
    budgets: Default::default(),
    metadata: Default::default(),
};
let runner = GraphRunner::new(graph)?.with_executor("answer", Arc::new(MyNode));
let result = runner.run("run-1", AgentValue::Text("hello".into())).await?;
```

`GraphRunner` 在准入、每个节点提交前和最终提交前校验 Schema、输入大小、步骤预算和
运行期限。执行中使用 `CancellationFlag` 取消，节点可配置独立 timeout。

### Provider、公司平台和远程 Provider

应用只依赖 `parrot-agent-provider-api::Provider`。Rust 原生 Provider、公司公共平台
Gateway 和远程 Parrot Actor 都实现同一个 SPI。核心图不需要知道具体供应商。

```rust
let registry = ProviderRegistry::default();
let native = HttpProvider::native("native", "https://llm.example/v1/chat/completions", token)?;
let company = HttpProvider::native("company", "https://agent-gateway.example/v1", token)?
    .gateway("tenant-a", Arc::new(JsonGateway), company_capabilities)?;
registry.register(Arc::new(native))?;
registry.register(Arc::new(company))?;

let router = ProviderRouter::new(
    registry,
    RoutePolicy {
        preferred: vec!["native".into(), "company".into()],
        max_attempts: 2,
        request_timeout: Some(Duration::from_secs(15)),
        ..Default::default()
    },
);
let response = router.complete(text_request("req-1", "hello")).await?;
```

路由先过滤能力和允许列表，每次派发都预留调用预算。仅明确未发送且无输出时自动换路。
流式调用使用 `stream_into`，下游关闭 channel 会停止上游读取。Delta 校验请求号，Completed 同时校验请求号和供应商。
超时后请按[已受理但响应丢失](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md#模型已受理但响应丢失)处理。

### Provider 场景选择

- 只需要文本和确定性测试时使用 `MockProvider`。
- 公司级模型、认证、租户路由和计费使用 `HttpProvider::gateway` 与自定义 `GatewayCodec`。
- 兼容 OpenAI Chat Completions 的服务使用 `HttpProvider::native`。
- 已经存在 Parrot Worker Actor 时使用 `RemoteProvider`，让 mailbox 负责背压和生命周期。

任何 Provider 都可能返回 unavailable、rate limited、timeout、cancelled、protocol error
或 budget exceeded。只有明确可重试的错误进入 Provider 层 retry，业务失败不会改写 Actor
监督语义。

### 多媒体消息和引用生命周期

文本、图片、语音、视频和文件统一使用 `ContentPart`。大对象进入 `MediaStore`，状态和
事件只携带 `MediaRef`。

```rust
let media_store = MemoryMediaStore::default().scoped(
    "tenant-a",
    64 * 1024 * 1024,
    Duration::from_secs(3600),
);
let image = media_store.put("image/png", bytes).await?;
let message = ChatMessage {
    role: MessageRole::User,
    parts: vec![
        ContentPart::Text { text: "inspect".into() },
        ContentPart::Image { media: image.clone(), alt: None },
        ContentPart::Audio { media: audio, transcript: None },
        ContentPart::Video { media: video, transcript: None },
        ContentPart::File { media: file, filename: None },
    ],
    name: None,
    tool_call_id: None,
    metadata: Default::default(),
};
message.validate(MediaLimits::default())?;
```

边界行为如下。

- inline bytes、像素数、时长和总租户配额都有上限。
- URI 必须来自 allow-list。
- 引用绑定租户命名空间、checksum 和 TTL。
- 过期、删除、跨租户访问和伪造 metadata 都返回不可用或校验错误。
- Provider capability 不支持某种媒体时，调用在派发前拒绝。

### Parrot Actor Node 和 Actor Tool

### Actor 作为 Node

业务 Actor 通过 `ActorNodeAdapter` 接入，不复制 mailbox。Actor 收到的请求包含 run ID、
node ID、step ID、TraceContext 和 `AgentValue`。

```rust
let actor_ref = system.spawn_root_typed_thread(SearchActor, config).await?;
let node = ActorNodeAdapter::new(actor_ref.clone_boxed())
    .with_timeout(Duration::from_secs(5));
let runner = GraphRunner::new(graph)?.with_executor("search", Arc::new(node));
```

`ActorRef::send` 是等待业务回复的 ask 语义，`deliver` 是等待邮箱接纳的 tell 语义。节点
timeout 只结束调用方等待，不能把已经接纳的消息解释为回滚。Actor panic、stopped、邮箱
关闭和运行时错误进入 Parrot supervision，业务拒绝仍是 Agent 领域结果。

### Actor 作为 Tool

工具需要显式输入/输出 Schema、能力、效果类别、审批策略和 timeout。非幂等写操作必须
提供幂等键。

```rust
let registry = ToolRegistry::default();
registry.register(definition, Arc::new(ActorToolAdapter::new(actor_ref)))?;
let tools = ToolRunner::new(registry)
    .with_scope("tenant-a")
    .with_approval(|scope, call| scope == "tenant-a" && call.tool.name == "search");
```

调用顺序是权限、输入 Schema、调用预算、审批、幂等 claim、派发、输出 Schema、账本
complete。回复丢失或 timeout 后状态是 `OutcomeUnknown`，必须先对账，再决定是否继续。

### Graph 调度、条件、并行、循环和取消

### 条件和循环

条件边根据结果路径选择，循环必须受到 `GraphBudget.max_steps` 或 wall-time 限制。失败
边只能在节点明确失败时触发。

```rust
EdgeDefinition {
    from: "classify".into(),
    to: "manual-review".into(),
    condition: EdgeCondition::OnValue {
        path: "decision".into(),
        equals: AgentValue::Text("manual".into()),
    },
}
```

### Fan-out / Join

使用 `run_parallel` 执行可并行的 ready nodes。没有 Reducer 时，结果按 node ID 排序合并
成 List。有共同 `state_writes` 的并行节点必须配置确定性 Reducer，否则静态执行错误。

```rust
let result = runner
    .run_parallel("parallel-run", input, &CancellationFlag::new())
    .await?;
```

### 取消、暂停和恢复

```rust
let cancel = CancellationFlag::new();
let task = runner.run_with_cancel("run-2", input, &cancel);
cancel.cancel();
let error = task.await.unwrap_err();
assert!(matches!(error, RuntimeError::Cancelled(_)));
```

需要人工介入时使用 `RunActor::pause` 或 `RunCommand::Pause`。审批事件写入 Journal 后，
由 `Approve` 恢复。暂停、取消和超时都是可观察的终态，不会静默重放副作用。

### MCP Client 场景

MCP Session 必须先初始化，然后才能发现和调用对象。

```rust
let transport = MemoryTransport::new(Arc::new(MyMcpServer));
let mut session = McpSession::new(RetryingTransport::new(
    transport,
    2,
    Duration::from_millis(50),
));
session.initialize("2025-06-18", McpCapabilities::default()).await?;
let tools = session.list_tools(None).await?;
let result = session.call_tool("search", input).await?;
```

覆盖的 MCP 对象和故障场景如下。

- `tools/list`、`tools/call`
- `resources/list`、`resources/read`
- `prompts/list`、`prompts/get`
- `completion/complete`
- task get/cancel、progress、elicitation 和 sampling
- stdio JSON Lines、streamable HTTP、SSE 和 Parrot Actor transport
- 断线重新协商和 capability refresh
- MCP 写操作丢回复后返回 `OutcomeUnknown`，不自动重复写入

当前交付是 MCP Client。MCP Server adapter 和 sampling policy 是明确的后续能力。

### Durable Run、检查点和恢复

### 事件和检查点

```rust
let store = FileStore::open("./var/agent")?;
let runner = GraphRunner::new(graph)?.with_journal(Arc::new(store.clone()));
let result = runner.run("run-3", input).await?;
let restored = recover(&store, "run-3").await?;
```

`MemoryStore` 适合单进程测试，`FileStore` 通过临时文件、fsync、rename 和 writer lock
提供单机崩溃安全边界。Checkpoint save 使用版本 CAS，事件按 run ID 和 event ID 去重，
恢复从 last event cursor 继续。

### 外部副作用

Checkpoint 只能恢复 Agent 状态。支付、邮件、数据库写入和设备控制需要 Tool 自己提供
幂等、查询或补偿协议。进程在派发后丢失回复时，账本必须保留 pending/unknown，不能把
重试当成 exactly-once。

### Session、Turn 和上下文压缩

```rust
let mut session = Session::new("chat-1");
let turn = session.begin_turn("turn-1")?;
turn.messages.push(ChatMessage::text(MessageRole::User, "hello"));
session.complete_turn("turn-1", AgentValue::Text("hi".into()))?;
let compacted = session.compact(&KeepLastMessages(12));
```

Session version 每次新增 turn、完成 turn 或 compaction 都递增。压缩结果作为带版本的
审计 metadata 记录，原始 turn 不被静默删除。Pi 类 follow-up 交互应把每个用户输入建成
独立 Turn，Agent Event 订阅者按 run/turn/node 过滤。

### Wire、跨语言和 CLI

### Wire Envelope

所有跨进程消息都带版本、request ID、可选 run ID、kind、payload 和 metadata。

```rust
let envelope = WireEnvelope {
    version: WIRE_VERSION,
    request_id: "req-1".into(),
    run_id: Some("run-1".into()),
    kind: "value".into(),
    payload: AgentValue::Text("hello".into()),
    metadata: Default::default(),
};
let bytes = envelope.encode()?;
let decoded = WireEnvelope::<AgentValue>::decode(&bytes)?;
```

解码器拒绝未知字段、错误版本、空 request ID、超过大小上限的 payload、未允许的 kind、
非法 metadata 和不匹配的 event/run ID。Python、JVM 和 TypeScript 向量的协议边界见
`parrot-agent-wire/tests/interop.rs`，Scheme VM 互操作不在本模块内。

### CLI 运维流程

```sh
parrot-agent version
parrot-agent start ./var/agent run-1 graph.json input.json
parrot-agent inspect ./var/agent run-1
parrot-agent cancel ./var/agent run-1
parrot-agent resume ./var/agent run-1 operator-a
parrot-agent replay ./var/agent run-1
```

CLI 只执行 `builtin=identity` 的内置节点。真实业务必须由宿主进程注册 Actor、Tool 和
Provider，再复用同一份 Journal。跨进程 CLI 测试会启动独立进程并验证审批步骤不会重复。

### 故障和边界场景清单

应用上线前至少逐项运行下表。每个结果都应该是稳定错误或可观察终态。

| 故障 | 期望结果 | 参考测试 |
| --- | --- | --- |
| Schema 不匹配 | 构造或节点提交拒绝 | `parrot-agent/tests/delivery_review.rs` |
| 输入超过深度/节点/字节限制 | 未派发 | `core/tests/contracts.rs` |
| Provider 无媒体能力 | `NoProvider` 或节点拒绝 | `providers/tests/router.rs` |
| Provider timeout/rate limit | 超时待核实，限流直接返回，只有未派发允许重试 | `parrot-agent-providers/tests/router.rs` |
| Tool 审批缺失 | 副作用计数为零 | `runtime/tests/tools.rs` |
| Tool 预算为零 | 副作用计数为零 | `parrot-agent/tests/delivery_review.rs` |
| 非幂等键冲突 | `IdempotencyConflict` | `runtime/tests/tools.rs` |
| 写操作回复丢失 | `OutcomeUnknown` | `mcp/tests/reconnect.rs` |
| 节点超时 | Node timeout 事件/错误 | `runtime/tests/runner.rs` |
| 在途取消 | `Cancelled`，不继续末节点 | `runtime/tests/runner.rs` |
| 并行写冲突 | 要求 Reducer 或拒绝 | `runtime/tests/runner.rs` |
| Checkpoint CAS 冲突 | `VersionConflict` | `durable/tests/memory.rs` |
| 进程恢复 | 从 cursor 继续，不重放已完成写入 | `durable/tests/recovery.rs` |
| Wire 版本/ACL/大小错误 | 解码拒绝 | `wire/tests/codec.rs`、`interop.rs` |
| 慢 Event 消费者 | 有界处理，不阻塞运行 | `runtime/tests/tools.rs` |

### 完整验收命令

先运行 Agent 包和示例，再运行完整工作区。完整工作区命令在低磁盘环境可能因链接无关
大型目标失败，必须保留失败原件并使用固定 Linux 验证机复跑，不能把单包通过写成整仓通过。

```sh
cargo fmt --all -- --check
cargo test -p parrot-agent-core -p parrot-agent-provider-api \
  -p parrot-agent-providers -p parrot-agent-runtime \
  -p parrot-agent-durable -p parrot-agent-mcp \
  -p parrot-agent-wire -p parrot-agent -p parrot-agent-cli
cargo run -p parrot-agent --example scenario_matrix
cargo run -p parrot-agent --example showcase
cargo test --workspace --locked --offline --no-fail-fast
```

跟踪、平台和完整工作区收据统一登记在 `docs/progress/evidence/`。教程能证明“如何使用”
和“每个场景的预期语义”，不能替代质量门禁中的原始日志、跨平台收据或外部 Scheme 项目
的互操作验收。

## 供应商和子运行设计

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md)。

### Provider 流式 SPI

持久流准入在 PostgreSQL 事务锁内检查同一部署及提供方的容量与请求唯一性，提交后才可调用模型。原请求摘要和已认证主体固定。重新附着时更换读者 nonce，旧读者不能读取、确认或取消。每帧与序号在同一事务写入。未确认窗口最多八帧，完整输出最多 8 MiB。校验事件身份、用量单调性及终帧后的上游退出。消费时校验原请求、当前权限和帧摘要。确认仅允许当前序号与摘要，游标推进和删除帧原子完成，最近一次确认可幂等重放。已完成帧全部确认后清除请求正文，保留去重记录。异常中断保留未确认数据供对账。归档接入见下文。 〔[T37-08.26](../../docs/progress/evidence/orchestration-provider-stream-c7aa3d23.json)〕

仅由授权维护进程按租户执行。生产到期时间和最后一次接管、读取帧或确认时间取较晚值，再等待显式宽限期。每批 1 到 256 条，逐条独立提交。锁内核对请求、帧、游标和终态，释放锁后向不可覆盖存储按内容摘要写入并逐字节读回。再次锁定并比对原始正文、帧、身份、读者、活动时间和进度，一致才原子移走正文及帧。过期 running 转为 unknown。变更或锁冲突计入 changed。上传成功后若竞争失败可能留下未引用对象，须按相同保密和保留要求治理。错误中止本批，先前提交仍有效。回填须核对摘要、租户、主体、请求号、原始请求摘要、消费位置和终态，单事务恢复并替换读者标识。归档期间重读与新建均返回 Unknown，禁止重新推理。 〔[T37-08.27](../../docs/progress/evidence/orchestration-provider-archive-984dbbb4.json)〕

Actor 流 v1 用租户、提供方、请求号和随机 nonce 关联会话。宿主按已认证租户校验每条命令，Open 额外审核解码后的模型请求。客户端只发一次 Open。服务端拒绝重复活动请求，容量已满且确定未派发时返回 Busy。客户端在保留下游通道容量后拉取，从序号 0 开始。Pending 不前移序号，间隔 5 毫秒再查。若拉取传输失败，仅重读同序号一次。服务端保存上一条回复，跳号、会话丢失或终态异常均返回 Unknown，绝不因拉取先前帧而创建模型调用。 〔[T37-08.25](../../docs/progress/evidence/orchestration-actor-provider-a1ec5517.json)〕

每个请求及每个响应流的应用层编码上限分别为 8 MiB，传输层另有大小限制。增量和终态与 HTTP 网关共用内容及累计用量校验，生产者正常结束后才交付唯一终帧。Router 按累计差额结算。服务端的有效时长取请求和本地上限的较小值。调用被丢弃或完成后发送尽力而为的关闭消息，丢失后依靠服务端超时回收。关闭不证明外部模型已撤销。存活会话的单帧重读不能替代持久化业务回执。

HTTP 参考网关的单次请求为 JSON，字段为 tenant、request、stream，流请求的 stream 固定为 true。使用 HTTPS，仅允许本机回环测试使用 HTTP。响应媒体类型为 application/x-ndjson，整次响应上限 8 MiB。每行以 LF 或 CRLF 结束，GatewayFrame 包含 tenant、provider_id、request_id、sequence 和 event。序号从 0 单调逐一递增。Delta 与 Completed 内层身份必须与外层一致。Usage 与 Completed 中五项累计用量均禁止回退。 〔[T37-08.23](../../docs/progress/evidence/orchestration-gateway-stream-bb194b1c.json)〕

流式编解码器由 GatewayCodec::stream_codec 可选提供。默认关闭。每次读取受有界通道背压，消费端关闭即停止本地读取。完成帧唯一且最后，必须等 HTTP 正常结束才对外确认。重复终态、帧缺口、损坏、截断、用量回退及身份不一致均由 Router 保留原请求身份并返回 OutcomeUnknown，禁止自动切换。企业账务查询、撤权和远端取消需另接服务。

Provider 的原生接口改为基于 receiver 或 sink 的增量流：

```text
#[async_trait]
pub trait Provider: Send + Sync {
    fn id(&self) -> &str;
    fn capabilities(&self) -> &ProviderCapabilities;
    async fn complete(&self, request: ModelRequest,
        context: ProviderCallContext) -> Result<ModelResponse, ProviderError>;
    async fn stream(&self, request: ModelRequest,
        context: ProviderCallContext, sink: ProviderSink)
        -> Result<ModelResponse, ProviderError>;
}

pub struct ProviderCallContext {
    pub cancellation: CancellationToken,
    pub deadline_unix_ms: Option<u64>,
    pub tenant_id: String,
    pub trace: TraceContext,
    pub budget: UsageBudget,
}
```

默认实现不能先 complete 再构造 stream。供应商不支持流式时，Router 必须显式返回 `UnsupportedCapability`，不能伪装成 streaming provider。

### Provider Router

#### 已实现的派发与恢复协议

对应 `07ce02fe`。Router 按优先顺序去重候选，按消息、工具、结构化输出、流式能力和允许列表过滤。每次尝试前预留一次调用，单次超时采用路由上限和供应商上限中的较小值。HTTP 禁止自动重试和重定向。连接建立失败允许报告 `NotDispatched`。仅在适配器保证没有派发且没有任何帧时允许换路。限流直接返回，超时、未知传输错误、响应损坏和身份不匹配均按原供应商和请求号返回 `OutcomeUnknown`。 〔[T37-08.18](../../docs/progress/evidence/orchestration-provider-safety-07ce02fe.json)〕

流式默认实现拒绝不支持的能力。已入队的帧也计为输出，生产端报错前发送的 Completed 不得提前交给消费者。Router 按累计用量的增量计费。下游在调用开始前关闭时不派发，等待中关闭只能终止本地读取。

顺序 Journal 在调用前 按版本原子保存 `ProviderPending` 或带输入下限的 `ProviderReserved`，恢复不重新选路。经授权的宿主核验原始账单和回执后调用 `GraphRunner::resolve_provider_receipt`。按运行、检查点版本、图、当前步骤、最后一次 NodeStarted、供应商和请求号校验，使用正常输出转换、Schema 校验和选边后 CAS 提交。原子提交成功后再恢复调度。对账入口不发外部请求。不能仅凭调用方传入的字符串证明回执真实性。升级前应先部署支持新状态的读取端，旧读者无法解析新枚举。

AgentActivity 在已派发且结果未知时保持子运行 Running，取消或丢弃 future 也保留对账入口。下文普通取消和丢弃规则适用于没有待核实 Provider 请求的情形。此专项未提供跨实例共享费用账本、生产端验签和真实账务查询。远端 Actor 流见 T37-08.25。

Router 选择候选 Provider 后执行相同的 capability、allowlist、tenant、预算和 deadline 校验。complete 和 stream 使用同一套 fallback 状态机：

```text
candidate -> admitted -> started -> delta* -> completed
                         |-> retryable failure
                         |-> unknown after dispatch
```

写操作、工具调用和 sampling dispatch 后连接断开必须返回 Unknown。Router 统计按 tenant、application、run、provider 和 model 分维度保存。

`ProviderRouter::for_run` 从根视图创建绑定，禁止二次绑定。五个字段各为非空白字符串，上限 512 字节。拒绝请求或消息中冲突的租户、应用及运行声明。以实际尝试的供应商和请求模型建键。首次接纳后才建行，行数受共享的 `max_calls` 约束。普通调用与流式调用共享增量扣减规则，取消保留已接受的预留和回报。`usage_for` 仅返回已接纳的统计。未绑定时保留原有汇总接口。此处是内存模式。统计缺失不能证明未执行。 〔[T37-08.32](../../docs/progress/evidence/orchestration-router-usage-2c860f16.json)〕

#### PostgreSQL 跨进程分账

在部署 scope 内固定总预算和单次预留上限，单次调用数必须为 1。受信宿主从 `ProviderRouter::postgres` 创建根，再用 `for_run` 绑定租户、应用及运行。预算按部署累计，预留不代表供应商接受硬性价格上限。宿主须在供应商侧另设限额。 〔[T37-08.33](../../docs/progress/evidence/orchestration-provider-billing-47cc1499.json)〕

1. 所有新派发在事务中锁定预算行。租户、应用、运行、请求号构成操作键，另存绑定后的请求摘要和是否流式。相同键禁止重新派发，内容或模式变更拒绝。只有原调用循环收到确定未派发的错误，写入 NotDispatched 后才允许使用上一尝试的完整身份换路。每次尝试分别计调用及已预留输入。
2. 在总额度内预留五维上限，插入 Pending 并检查任务用量表。任务拒绝则回滚。只有数据库提交确认后调用供应商。请求级超时与供应商默认超时取较小值，单次尝试的预留、调用、结算及终帧共享这个期限。提交回包丢失时本地计量可能保守保留，必须查询数据库。
3. 每次 Usage 和 Completed 按旧记录 CAS 写入累计值。任何维度不得回退，输入按预留和报告的较大值计。越界拒绝交付并保留 Pending。正常结束才把预留换成实际累计值并写入 Reported。流式终帧仅在提交后交付。终帧丢失后查 Journal 或流存储恢复输出。不得再次调用模型补账。
4. `ProviderBillingAuthority` 在事务外核验真实费用和原派发者隔离情况。拒绝错误绑定、空凭证、用量回退和超出上限的账单。凭证在部署、租户、供应商内唯一。按原始整行 CAS 写入 Verified，并在同一事务调整总额。并发失败者重读。已核验记录重复查询只读。无凭证继续保留原状态。
5. 上线前排空旧内存写者并清点历史用量。新表不会自动导入旧预算。不能通过更换 scope 绕过已有预留。回滚时先停领并核对未决记录，保留账本和只读查询途径。金额以累计微单位表示，需按同一计价单位划分 scope。真实计费、外部撤权与跨机主备提升独立验收。

### 多媒体

原生 HTTP 为显式开关。受信配置绑定模型、租户、允许格式和租户专属存储。请求和消息元数据中出现的 `tenant` 与 `parrot.tenant_id` 均需匹配。禁止在 Data 或元数据中嵌入 Media。只允许用户消息的显式媒体分段。每段提供正数长度和 SHA-256，合计原始字节受 `max_inline_bytes` 限制。URI 每次必须通过 `authorize_uri` 解析为内容或受控引用，再核对摘要与元数据。外部引用必须通过 `open` 取得同一引用及匹配内容。PNG、JPEG 检查类型和尺寸，16 位单声道或双声道 PCM WAV 检查采样与时长，非分片 MP4 检查视频轨尺寸和轨道时长。这些检查不能保证每一帧可解码。 〔[T37-08.28](../../docs/progress/evidence/orchestration-native-media-d9faa3f7.json)〕

Router 和 ProviderNodeAdapter 在每次尝试前一次性预留调用数和输入媒体字节。成功时按累计回执扣除已预留部分，流式从已收取字节起算。拒绝超额预算时不调用 Provider。已预留的尝试遇到存储拒绝或断线时保守保留额度。该计数指原始媒体大小，不代表 base64、文本、网络总字节或真实费用。直接调用 HttpProvider 时仅执行自身限制。

Provider adapter 不直接下载任意 URI。它必须通过 MediaStore 获得已经完成 tenant ACL、allowlist、TTL、大小和 checksum 校验的 MediaReader。对支持内嵌内容的端点只传已验证的内容，禁止透传原始 URI、存储键或鉴权信息。其余端点只传受控临时引用。

### AgentActivity

`ChildRunStore::read_bound` 只读返回原始请求绑定的子记录和同一快照的 revision。内存、文件和 PostgreSQL 都支持。无绑定历史记录或尚无回执时不能自动认领。检查顺序如下。 〔[T37-08.24](../../docs/progress/evidence/orchestration-agent-receipt-07950da7.json)〕

1. 核对节点、原操作号、应用、Runtime、租户及媒体访问权。以原流程版本、Agent 图、输入和元数据计算绑定，核对父子身份。无权读取、版本冲突或摘要不符时拒绝。
2. 验证已完成 Journal 的起止事件、运行号、输出 Schema 与子记录的一致性。有计量时，总量须在 Journal 限额内，调用、字节与费用的限额不能高于父流程委托值。步数须非零且未超过委托步数。
3. 查询不得改写关系。显式确认先比对请求输出，恢复仅按可信结果将 Running 经 CAS 写成 Completed。若 CAS 未获确认，重读同一绑定并要求记录完全一致，否则不得确认。
4. 父运行只按匹配的计量证明结算。完成但缺少计量时保留整笔预留。失败、取消与成功冲突时拒绝。没有已完成的 Journal 且关系仍为 Running 时继续待对账。真实服务的计费查询与跨机补偿另验。

#### 顺序 Journal 用量与恢复

中启用 `RunUsage` 的顺序运行在首笔提交中绑定 `Journal.usage`。包含调用次数、输入和输出 Token、字节及费用的上限和累计值。新上下文只能收紧上限，低于历史已用量时拒绝。内存、文件和 PostgreSQL 提交均先比对版本，禁止移除计量记录、降低已用量或扩大上限。重新读取同一计量结果不会重复叠加。无活动计量器时从已保存的上限重建。 〔[T37-08.21](../../docs/progress/evidence/orchestration-agent-meter-replay-97c332df.json)〕

ProviderPending 的实际账单仍由宿主鉴权核验。按原请求和版本确认后，调用一次及响应使用量随节点状态原子写入。超额或溢出需先对账，原待核实记录保留。AgentActivity 对补写子账本和已完成子账本分别复读完整 Journal，校验输入、图、元数据、结果及父级可用额度。只有已确认的费用可参与父级结算。独立派生任务、跨主机故障和真实公司账单仍独立验收。

#### PostgreSQL 子运行与 Journal

的 `PostgresAgentStore` 使用两张表，复合主键包含应用、运行时、租户和运行号。子记录首次接纳只允许 Running，版本从 0 开始。AgentActivity 以版本化的输入、图和元数据摘要绑定首次请求。相同键不同绑定拒绝，冲突时只有插入成功者获得执行权。多写者后端禁止无期望版本的 update。内存、文件、数据库均拒绝相同终态替换结果，修订号用尽时拒绝写入。显式隔离接口只允许 Completed 转 Failed。 〔[T37-08.19](../../docs/progress/evidence/orchestration-agent-postgres-67a8cbbf.json)〕

Journal 按检查点版本 CAS，提交时确认旧事件为当前事件前缀。两表写入都先锁定子运行再访问 Journal。已完成 Journal 拒绝迟到的取消及不同输出，`ProviderPending` 和 `ProviderReserved` 要先处理供应商回执。提交响应丢失返回 `CommitUnknown`。两次提交之间发生退出时，子运行仍为 Running。重入核对图、运行号、初始输入、元数据、最后的完成事件、检查点状态与输出 Schema，再以子记录修订号补写结果。没有完整凭据时保持 Unknown。此恢复不自动重放业务副作用。

该协议在单 PostgreSQL 实例上用独立连接池和进程验证。应用需自行保证凭据和租户访问权限。费用账本、受托身份、跨主机运行租约和企业服务端确认仍需单独验收。

父运行按维度预留。AgentActivity 对每次尝试创建独立的 `RunUsage`，用授权上限减去起始消耗量。
ProviderNodeAdapter 在能力校验后、发送前扣一次。ProviderRouter 逐次为候选供应商和重试扣账，
流式响应只按新增量记账。MCP 会话初始化、请求、通知和断线重试分别计次。
超过上限时保留首个错误，阻止同一范围继续派发。成功回传实际记录的用量，失败与未知保留全部预留。

Provider 费用和字节按响应上报计算，无法撤回已经发生的费用。MCP 已支持逻辑调用、报文字节和可选的共享会话费用估算，见 §13.2。
未纳入范围的自定义任务、远端 Worker、旧子运行回执和后台重试需要显式传播或独立持久化用量。
生产门禁要求覆盖这几条路径，另需验证外部服务的费用上界。

AgentActivity 负责：

- OrchestrationValue 和 AgentValue 的 lossless 转换
- trace、tenant、metadata 和剩余预算传播
- orchestration cancellation 到 Agent CancellationFlag
- Agent pause、resume、approval 和 stream event 转换
- child run checkpoint 和 parent run 关系

ChildRunStore 的公共关系记录结构保持不变。Memory 后端维护独立 revision，File 后端把记录和 revision 写入同一个 `ChildRunEnvelope`，通过一次 temp-file fsync/rename 提交，避免两个 sidecar 文件之间的崩溃窗口。旧版本裸 `ChildRunRecord` 文件仍可读取并从 revision zero 迁移。`admit` 返回当前记录后，Activity 必须读取 revision。完成、失败、取消和 future drop 清理由 `update_if_revision(record, expected_revision)` 提交。Agent 输出必须先完成 `AgentValue -> OrchestrationValue` 的边界转换，转换错误必须以同一 revision 持久化 `Failed`，禁止先记录 `Completed` 再返回转换错误。恢复已有 `Completed` child 时也必须执行输出准入，非法持久结果只能通过 `quarantine_completed_if_revision(record, expected_revision)` 这个受限的 Completed-to-Failed 原子操作隔离，不能以普通终态更新绕过单调性。后端在同一锁/CAS 边界检查 revision、parent/node/step identity 和终态单调性，旧 worker 返回 `VersionConflict`，已完成、失败或取消的 child run 不得回退到 Running。Memory/File 实现已覆盖重启、旧格式、stale worker、终态回退、非法新输出和非法已完成输出测试。外部 ChildRunStore 必须提供等价的原子 revision CAS，不能用 read-then-write 代替。

AgentActivity 在入口、媒体授权/策略转换完成后和真正启动 Agent 前都检查同一个绝对父 deadline。授权耗时跨过 deadline 时，child run 不得 admission。若关系记录已经创建但在 Agent start 前过期，必须通过 revision CAS 标记 Cancelled 并返回 `NodeOutcome::Unknown`，不能让已过期 child 进入执行。证据为 `orchestration-agent-deadline-recheck-20261225`。

取消也有三个 admission 检查点。入口已取消时必须立即返回 `NodeError::Cancelled`，不执行媒体授权、不注册本地控制记录、不创建 child relationship。媒体授权和策略转换完成后再次检查取消，避免阻塞策略返回后继续 admission。child relationship 已创建但 Agent 尚未启动时若观察到取消，必须先向 Agent CancellationFlag 传播，再用 admission revision CAS 写入 `Cancelled`，成功后返回 `NodeError::Cancelled`，CAS/存储失败则按终态未知规则返回稳定 operation id 的 `NodeOutcome::Unknown`。这样取消不会把未接纳的副作用变成未知，也不会让已接纳但未启动的 child 在恢复时被重复启动。回归收据为 `orchestration-agent-pre-cancel-admission-20261227`。

AgentActivity future 被宿主主动丢弃时，`ActivityGuard` 必须同时取消 Agent CancellationFlag、释放本地 active slot，并把 inspection 标为 `Cancelled`。关系账本的取消写回继续使用 admission revision CAS。inspection、child ledger 和后续 reconciliation 不得把同一次 future drop 分别报告为 Failed 与 Cancelled。回归收据为 `orchestration-agent-future-drop-status-20261227`。

终态写回是 AgentActivity 结果确认的一部分，不能作为 best-effort 清理。Agent 执行完成、失败、取消或父 deadline 触发后，适配器必须以 admission 时读取的 child revision 做一次 `update_if_revision`。CAS、存储或 fencing 写回失败时，不能返回对应的终态，也不能把错误映射成普通可重试失败。适配器要释放本地 active slot、记录 `Unknown` inspection，并返回原 `run_id:step_id` operation id 的 `NodeOutcome::Unknown`。ChildRunStore 中保留的 Running 记录由后续 `reconcile_child`/Runtime Resolve 对账，后续尝试只能查询该 operation，不能重新启动 Agent。这个规则同样覆盖取消竞态和 future drop 的持久化失败场景。定向故障注入收据为 `orchestration-agent-activity-terminal-cas-unknown-20261227`。

如果值无法 lossless 转换，返回 `ConversionError`，不能自动转换为普通文本。

### 远端 Agent Worker 的结算

在节点元数据中固定 `parrot.agent.worker`。计算摘要时包含部署的应用、运行时、租户、流程版本、非零发布摘要、未绑定节点和 Agent 图。父端和 Worker 均从可信配置生成，拒绝预填该字段的节点。摘要用于路由和一致性检查，授权仍由队列策略及宿主控制。Worker 的 descriptor 限制资源类、节点类型和运行时，bind 核对租户、版本、节点、作用域和能力。领取、执行前检查、续租和结果提交复用队列的 fencing 校验。 〔[T37-08.31](../../docs/progress/evidence/orchestration-agent-worker-97b9a996.json)〕

父端先持久化在途节点，再通过 PostgresQueueDispatcher 派发。每次尝试独立保存用量。AgentActivity 将部署标识写入受信元数据，绑定子运行与 Journal。父进程校验操作号、输入、图、预算、子运行关系和输出，完成回包不得携带状态补丁。仅 Metered 允许确认远端成功并退回余量。缺少 Journal、确认丢失或不匹配时保留原操作号和预留。仅有旧式无用量完成记录也不得确认。恢复从共享存储读取证明，子运行仍在运行且 Journal 已完成时通过 revision CAS 补写。重复恢复不得再次调用 Agent。不同发布摘要须保留各自恢复实例。

## 工具连接与传输约束

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md)。

### JSON-RPC envelope

MCP transport 层必须显式建模 JSON-RPC：

```text
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    pub id: RequestId,
    pub method: String,
    pub params: serde_json::Value,
}

pub struct JsonRpcResponse {
    pub jsonrpc: String,
    pub id: RequestId,
    pub result: Option<serde_json::Value>,
    pub error: Option<JsonRpcError>,
}

pub struct JsonRpcNotification {
    pub jsonrpc: String,
    pub method: String,
    pub params: serde_json::Value,
}
```

业务层 `McpRequest` 可以继续使用强类型 enum，但 transport 必须保留 request id、method、notification 和 server initiated request。

现有标准传输共用 `streamable/rpc.rs` 和 `streamable/codec.rs`。每个客户端为请求分配单调字符串编号，计数耗尽后拒绝派发。消息版本固定为 2.0，响应须携带本客户端发出的编号且 result 和 error 恰好有一个。重复字段、类型冲突、非对象结果或非预期任务编号均拒绝。初始化验证协议版本、服务端信息和能力，客户端成功发送 initialized 通知后才接收业务调用。采样和交互确认只允许在显式提供 `McpPeerHandler` 且客户端协商相应能力后响应。宿主还须逐次校验主体、配额与用户同意。默认只响应 ping，其他未授权请求返回 -32601。每个会话最多记录 16384 个服务端请求编号，重复或超额即拒绝。

JSON 工具入参必须是显式可投影的 Map。带权限的引用、原生字节和媒体不能伪装成普通 JSON 对象。图片和音频使用协议定义的 base64 与 MIME 类型，解码后校验媒体上限。普通 JSON 中的保留字不授予任何访问权限。工具发现需要对象 Schema，远端声明不能跳过本地审批。协议支持 prompts、resources、tools、completion 和已协商的 tasks/get、tasks/cancel。现有补全接口以 `name=value` 表示参数，`resource:` 前缀选择资源引用，否则使用提示词名称。

### Stdio multiplexing

记录按运行计量的边界。Session 预留逻辑调用次数，传输层预留编码后的出站字节，入站按 HTTP 已读块或 stdio 整行计量。SSE 包含帧格式，stdio 包含换行。请求超额禁止发送，写入后超额或无法解码保持 Unknown。共享 stdio 以请求 ID 配对回复，进度与取消通知按对应 token 归属。未关联的服务端调用留在会话级，不能记到首个请求。兼容行协议串行配对，取消丢失配对后必须重新建连。网络头、TLS、第三方独立任务及远端账单不在本地证明内。 〔[T37-08.22](../../docs/progress/evidence/orchestration-agent-wire-meter-5786b35e.json)〕

为标准 JSON-RPC 传输新增可选的 `McpSessionMeter`。宿主在连接建立前绑定独立的预算与费率，保持每个认证域独立。相同连接的各次运行继续使用 `RunUsage::scope`。未绑定运行的请求、通知及服务端主动请求按会话计量。绑定运行的初始化、请求和通知由 McpSession 预留调用次数，传输层记录字节。直接使用底层传输的运行需要自行预留逻辑调用。每个新会话请求或未关联通知记一次调用，回复只计字节。未启用此功能的宿主保持原有字节计量。 〔[T37-08.29](../../docs/progress/evidence/orchestration-mcp-session-meter-38d70367.json)〕

1. stdio 在读取线程按已发出的请求号匹配回复，包含换行符。已移除请求的迟到回复计入连接字节。只有不带服务端请求号的取消或已签发令牌的进度通知才关联原运行。服务端主动调用即使编号与运行请求一致也记入会话。回调在对应计量范围内执行，返回报文发送前检查额度。
2. HTTP 响应流有独立请求。未启用共享计量时逐块检查字节。启用时按完整 SSE 事件分类，包含事件边界。未能形成完整事件的已读字节归原运行，受 8 MiB 和请求时限约束。续读 GET 额外预留一次调用。预算不足时禁止发送，工具写入丢回执保持 Unknown。终止连接的 DELETE 属于清理操作。
3. 使用宿主给出的每次调用和每字节微单位费率计算预估。乘加溢出或超限保留首次错误，拒绝部分记账。费用与资源增量在同一锁内提交，失败后不得用新连接重置预算。已接纳的预留不自动回退。克隆对象在进程内共享。需要独立进程恢复时按下述协议使用适配器。

#### 共享 MCP 连接的持久预留与对账

在 `parrot-orchestration-agent-adapter::mcp_ledger` 实现。宿主选择支持原子提交及事件分页的可信后端。禁止旧写者绕过此接口。存储键对序列化的应用、Runtime、租户和稳定逻辑会话号取摘要。绑定摘要另含主体、服务路由、费率版本、额度和单价。认证令牌独立传入，禁止把密钥或临时凭据写到路由或回执号。stdio 的程序及启动参数由宿主按可信路由选择。 〔[T37-08.30](../../docs/progress/evidence/orchestration-mcp-ledger-f6556410.json)〕

1. 首次连接指定修订 0。读取检查点并验证对应事件是当前末尾。无检查点时也检查事件流为空。并发提交可能导致本次读取失败，调用者应重新读取后判定。每次写入按检查点版本和事件序号 CAS，原子保存检查点和审计记录。提交回复丢失时仅接受精确匹配的重读结果。
2. 连接领取原子写入 Reserved。操作号采用随机 UUID，代次为首次领取的修订号。预留全部剩余额度，运行自身的预算独立。拒绝再次领取 Reserved、Exhausted 或不同配置的记录。Settled 只允许按最新修订领取，历史消费不清零。
3. 连接内允许并发运行。调用、重连及通知进入前核对世代和修订，结束后序列化保存累计量变化。未结算状态的累计数字仅表示用量下限。显式关闭等待在途请求，停止传输并冻结所有本地计量器副本。正常关闭记 Settled，预算已失败记 Exhausted。丢弃 future、连接中断、关闭结果不明、进程退出和派发后未能提交记录时，保留预留。不能由此推断业务成功或失败。
4. 宿主提供 `McpSettlementAuthority`。必须先隔离旧实例，核对真实下游回执，再返回对应绑定、代次、操作号、凭证号、累计用量和是否耗尽。不得调用原工具补账。核对所有维度单调且未超限。无可靠凭证继续保留 Unknown。终态重复对账只读，旧世代拒绝写入。摘要只能检查一致性，外部服务仍负责身份认证和旧实例隔离。
5. 测试覆盖单机文件及内存后端。若检查点和审计流一起退回旧备份，单库检查无法辨认该回滚。生产恢复必须先与独立存储核验最后代次和回执，确认外部旧写者不可再派发。跨主机故障、实际服务价格和密钥轮换单独验收。

Stdio transport 使用一个 writer task、一个 reader task 和 pending map：

```text
request id -> oneshot sender
reader line -> decode response -> pending[id].send
notification -> notification channel
server request -> server-request handler
```

关闭时所有 pending request 返回 `Disconnected` 或 `OutcomeUnknown`。写入任务必须有 bounded queue。

`JsonRpcStdioTransport` 为每个子进程创建一个有界写队列和一个回调队列，各 16 项，最多挂起 64 个调用。每条消息最多 8 MiB，按换行分隔。reader 只按 id 唤醒对应调用。调用方放弃 future 时清除登记，尚未写出的请求由 writer 跳过。已发请求的迟到回复不得被新调用消费。任一工作任务退出时监督任务清空等待表、停止其余任务并回收子进程。超时默认 30 秒，可用 `with_timeout` 调整。调用者负责在子进程失效后重新创建并协商会话。

### Streamable HTTP 和 SSE

HTTP transport 必须支持：

- session id
- initialize handshake

- 初始化后携带协议版本，发现会话身份冲突立即拒绝
- 禁止自动跟随重定向或隐式重试，请求级别默认超时 30 秒
- 使用 HTTPS，明文仅允许 127.0.0.1 及 IPv6 回环
- 关闭有标识的会话时发送 DELETE，兼容服务端返回 405
- 对 JSON 与 SSE 响应累计执行 8 MiB 限制
- POST 接受 JSON 或 SSE，通知及服务端请求的回包要求 HTTP 202
- request id 复用保护
- 逐条 SSE event 解析
- notification
- server initiated request
- reconnect cursor 或 last-event-id
- task progress
- cancel request

写操作在 response 丢失时返回 `OutcomeUnknown`，读取操作可以按 retry policy 重试。

`StreamableHttpTransport` 逐字节拼接 CR、LF 和 CRLF 分隔的事件，能处理跨块 UTF-8、注释和多行 data。收到完整终态即返回。中断时仅使用最后完整事件的有效游标发送一次带 Last-Event-ID 的 GET。无游标或续读失败时停止，禁止重放原始工具 POST。服务端回调随 POST 响应流到达，当前没有常驻空闲 GET 订阅。进度令牌通过 `request_started` 暴露，取消通知只能表示已发出取消请求，不能证明业务操作已撤销。

`HttpTransport`、`StdioTransport` 保留原 Parrot 枚举格式。接入标准服务必须显式选择上面两种新传输。外部工程 `integration/parrot-mcp-orchestration` 分别以两种 HTTP 格式验证实际客户端重启。与 Decision 的契约见[工具回执与故障恢复](../../docs/PARROT_DECISION_ENGINE.md#工具回执与故障恢复)。本机证据见[缓存授权](../../docs/progress/evidence/orchestration-fact-cache-a35b6544.json)、[事实对账](../../docs/progress/evidence/orchestration-mcp-recovery-a02cb9ed.json)、[HTTP](../../docs/progress/evidence/orchestration-mcp-http-1bf7476c.json)和 [stdio](../../docs/progress/evidence/orchestration-mcp-stdio-df8bddb5.json)。生产端点的认证轮换、多机 fencing、持久状态查询、持续负载与故障长稳仍独立验收。

## 从本地模型到远端工作者

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md)。

### 验证模型收到的媒体字节

在仓库根目录执行以下离线回环测试。 〔[T37-08.28](../../docs/progress/evidence/orchestration-native-media-d9faa3f7.json)〕

```sh
cargo test --locked -p parrot-agent-providers --features native-media --test native_media --test http --test gateway
cargo test --locked -p parrot-agent-runtime --test runner provider_input_is_reserved
```

先看 `mixed_media_reaches_both_modes_and_is_charged_once`。它将蓝色 PNG、存储中的 JPEG、静音 WAV 和单帧 MP4 依次附在文字后，逐段对比 HTTP 请求和原始素材并核对剩余额度。再看 `uri_is_resolved_again_and_revocation_denies_dispatch`，撤销授权后同一 URI 不再产生请求。最后核对内存及 Journal 在字节不足时的调用数为零。真实服务还要逐模型核对支持格式、语义识别结果、撤权和实际账单。

### 恢复远端流

运行下面的 PostgreSQL 命令，过滤器换成 `postgres::archive::` 即可单独复验四项归档场景。检查回填前请求正文和在线帧已移出，损坏时拒绝回填，读者接管或重读后跳过过时归档。恢复后使用新读者从未确认位置继续。内存替身只用于故障注入，生产必须提供持久且加密的归档。 〔[T37-08.27](../../docs/progress/evidence/orchestration-provider-archive-984dbbb4.json)〕

准备隔离测试库并设置 `PARROT_ORCHESTRATION_DATABASE_URL`。执行 `cargo test --locked -p parrot-agent-providers --features remote,postgres --test remote_stream postgres:: -- --ignored --nocapture`。确认当前十项运行，其中六项为原有持久流回归。`process_exit_replays_unconfirmed_terminal_without_rebilling` 让生产进程只确认第 0 帧即退出，新读者从第 1 帧恢复，终帧未确认前仍可重读。`producer_lost_after_first_delta_returns_unknown_without_restart` 验证模型中断后读完已保存前缀，缺失部分保留 Unknown。TCP 场景丢弃首帧及终帧确认响应，重试不重复消费。 〔[T37-08.26](../../docs/progress/evidence/orchestration-provider-stream-c7aa3d23.json)〕

执行 `cargo test --locked -p parrot-agent-providers --features remote --test remote_stream -- --nocapture`。在 `tests/remote_stream.rs` 查看 `Worker` 和 `tcp_remote_ref_streams_before_terminal`。等待第一条 Delta 后才放行生产者。验证累计 3 个输出 token 和 7 个费用单位只结算一次。再让传输层丢弃终帧回复，一次丢失应重读成功，两次丢失应按原身份返回 Unknown。测试使用回环开发配置，部署时必须配置认证。 〔[T37-08.25](../../docs/progress/evidence/orchestration-actor-provider-a1ec5517.json)〕

从仓库根执行 `cargo test --locked -p parrot-agent-providers --test gateway`。查看 first_delta_precedes_completion_and_usage_is_incremental，服务端收到首块消费信号才发送累计 2 和最终 3，Router 只计 3。再看 ambiguous_stream_never_exposes_success_or_switches_provider，异常时只预留一次调用。 〔[T37-08.23](../../docs/progress/evidence/orchestration-gateway-stream-bb194b1c.json)〕

```rust
use parrot_agent_providers::{HttpProvider, JsonLinesGateway};
use parrot_agent_provider_api::ProviderCapabilities;
use std::sync::Arc;

let provider = HttpProvider::native("company", endpoint, token)?.gateway(
    "tenant-a",
    Arc::new(JsonLinesGateway),
    ProviderCapabilities {
        text_input: true, text_output: true, streaming: true,
        ..Default::default()
    },
)?;
```

endpoint、token 和租户来自宿主配置。接真实服务前按生产加固设计 §12.1 对照报文格式、帧身份、用量及响应结束语义。

### 复验远端 Agent Worker

用独立 PostgreSQL 测试库配置 `PARROT_ORCHESTRATION_DATABASE_URL`，运行 `cargo test --locked -p parrot-agent-providers --features postgres --test postgres_usage -- --ignored --nocapture`。测试会在该库建表，请使用隔离空库。 〔[T37-08.33](../../docs/progress/evidence/orchestration-provider-billing-47cc1499.json)〕

- 成功和换路。第一个适配器声明没有派发，第二个返回 7 个输出 token。两笔调用分别归属各自供应商。
- 失败。更换同一请求号的输入被拒绝。超时等待预算锁不会调用模型。回退或超额用量不能产生终帧。
- 中断恢复。子进程收到 3 个输出 token 后以 78 退出。新进程检查原请求仍为 Pending，预留未释放。无凭证查询返回 Unknown。测试凭证确认 6 个 token 后读取累计值。
- 并发。暂停原始流，两个恢复者同时提交不同凭证，只有一笔结算生效。再次放行旧流，不能交付终帧或改变已核验的账单。

运行 `cargo test --locked -p parrot-agent-providers --test usage`。在同一个根 Router 上为不同租户的同名运行创建视图。64 个并发请求共享 48 次尝试上限，按实际成功请求核对各分项，根视图只接纳 48 次。下面的代码使用已经注册的供应商和通过认证的业务身份。 〔[T37-08.32](../../docs/progress/evidence/orchestration-router-usage-2c860f16.json)〕

```rust
let view = router.for_run(tenant, application, run)?;
let model = request.model.clone();
let reply = view.complete(request).await?;
let usage = view.usage_for(&reply.provider_id, &model);
assert!(usage.is_some());
```

冲突的身份会在派发前拒绝。首个供应商明确未派发时仍保留尝试预留，换路后分别查询两项。流被丢弃时保留已收到的计量。相同根视图重新绑定相同身份可读原记录。进程退出会丢失本地统计，遇到 Unknown 应按原操作号向外部系统查账。

使用 PostgreSQL 17 的独立测试库。宿主须已设置 `PARROT_ORCHESTRATION_DATABASE_URL` 并有建表权限。运行仓库内真实队列、不同进程的父流程和测试 Worker。 〔[T37-08.31](../../docs/progress/evidence/orchestration-agent-worker-97b9a996.json)〕

```sh
cargo test --locked -p parrot-orchestration-agent-adapter --features postgres --test application_stack postgres::worker:: -- --ignored --nocapture
```

1. 检查正常调用返回 paid 和两步，父端记录 2 次外部调用、32 字节、123 微单位费用，测试表只增加一条记录。
2. 让 Worker 在 Journal 完成后以 77 退出。父端应先得到 Unknown。新运行时调用 `resume_ready_checkpoint`，核验旧检查点无法重复结算。
3. 同时发出两笔不同用量的请求及一笔缺 Journal 的请求。前两笔分别核算，最后一笔即使队列声称成功也保留预留。错误作用域、缺少权限、预取消或过期请求不得入队。
4. 该练习只在一台机器上运行。跨主机验收还需在提交后隔离旧主机、切换数据库、轮换凭据，按原操作号独立核查实际费用。

### 复验 Agent 崩溃后的用量

将 `PARROT_ORCHESTRATION_DATABASE_URL` 指向可建表的独立 PostgreSQL 测试库。

```sh
cargo test --locked -p parrot-agent-runtime --test runner -- journal_meter provider_lost_reply provider_budget
cargo test --locked -p parrot-orchestration-agent-adapter --features postgres --test application_stack postgres::restart_between_journal -- --ignored --nocapture
```

子进程完成模拟收费和 Journal 提交后以 77 退出。父进程分别在补写子账本和重新读取后断言一步、两次计量调用、32 字节和 123 微单位费用。模拟收费表中只应有一行。另见[T37-08.21](../../docs/progress/evidence/orchestration-agent-meter-replay-97c332df.json)。

### 复验子流程自动补偿

配置独立测试库 `PARROT_ORCHESTRATION_DATABASE_URL`，分别运行内嵌和持久恢复用例。

```sh
cargo test --locked -p parrot-workflow-runtime --lib auto_compensation
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres workflow::auto_compensation
```

内嵌用例依次完成 a 和 b，成功时没有退款。失败时先 undo-b 再 undo-a，停止和人工策略在首个补偿失败后不再继续。数据库用例模拟退款回执丢失，拒绝伪造成功，宿主调用 runner.run 对账后重建父监督器，最终退款派发和查询各一次。 〔[T37-06.38](../../docs/progress/evidence/orchestration-auto-compensation-f86a45c7.json)〕

### 复验独立子流程重试

配置隔离 PostgreSQL 的 `PARROT_ORCHESTRATION_DATABASE_URL` 后运行两组用例。

```sh
cargo test --locked -p parrot-workflow-runtime --lib retry_child
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres workflow::retry_child
```

内嵌用例检查首次、第二次和第四次成功后同一后继只执行一次。数据库六项覆盖成功跳过、失败恢复、耗尽、未知结果、退避中断接管和取消。接管测试真实等待两秒租约过期，检查仅有一条计划事件。 〔[T37-06.37](../../docs/progress/evidence/orchestration-child-retry-2a6cf23c.json)〕

### 复验失败路由

配置独立测试库 `PARROT_ORCHESTRATION_DATABASE_URL` 后分别运行。

```sh
cargo test --locked -p parrot-workflow-runtime --lib failure_route
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres workflow::failure_route
```

内嵌成功共两步，失败转处理节点共三步。数据库用例重建父监督器，读取失败回执，返回 handled。再次扫描不重复处理。 〔[T37-06.36](../../docs/progress/evidence/orchestration-failure-route-8ee338e1.json)〕

### 复验父流程发起取消

配置独立测试库 `PARROT_ORCHESTRATION_DATABASE_URL` 后执行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres workflow::mixed_`。[T37-06.35](../../docs/progress/evidence/orchestration-mixed-cancel-3472e99e.json) 的三项测试交换待审批和支付在图中的顺序，并覆盖支付先对账和审批先撤销。检查中间状态没有 RunCancelled，最后保留支付事实和唯一取消事件。

先配置独立测试库的 `PARROT_ORCHESTRATION_DATABASE_URL`，缺少配置时数据库测试会提前返回。

```sh
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres workflow::cascade_ -- --nocapture
```

包含五项场景。启动前取消只计父节点一步且审批记录不存在，等待审批时取消阻止后续审批，审批竞争只认可已提交的结果。丢失父回执时补写真实完成。模拟支付派发后保持 Unknown，收到原操作号的成功回执后再完成，调用计数为一。 〔[T37-06.34](../../docs/progress/evidence/orchestration-child-cancel-40db5675.json)〕

### 复验独立子流程调度

在隔离 PostgreSQL 配置好 `PARROT_ORCHESTRATION_DATABASE_URL`，运行以下命令。

```sh
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres workflow::independent_ -- --nocapture
```

四项测试中，失败和取消用例验证父流程重建后只产生一次对应终态事件，不产生成功输出，并验证手动伪造成功被拒绝。取消用例还覆盖旧版可恢复标记。另运行 `cargo test --locked -p parrot-orchestration-runtime --lib child_stop_rechecks`，确认回执变化时检查点不变，支付未决时延后失败。见 [T37-06.33](../../docs/progress/evidence/orchestration-child-terminal-e9d07661.json)。

成功路径的第一项让两个独立连接池竞争子运行，确认其他运行号不可领取。审批后子检查点先完成，新监督器通过分页扫描补写父回执。最终用量为两步、七字节、一次调用、十三个费用微单位。第二项使用父子常驻监督器自动发现、恢复并受控关闭。两者都在同机执行，见 [T37-06.32](../../docs/progress/evidence/orchestration-independent-child-1df50e01.json)。

### 复验数据库审批与子流程恢复

先在隔离环境设置 `PARROT_ORCHESTRATION_DATABASE_URL`，未设置连接时集成测试可能直接返回。执行以下命令。

```sh
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres workflow:: -- --nocapture
```

应看到二十七项测试和两次子进程启动。重点检查 supervised_workflow_receipt_after_process_exit。父运行分别停在 Waiting 和 Unknown，提前提交伪造值会失败。另一进程提交回执和补偿领取后以 72 退出。新连接池读取补偿领取，只进入 Reconcile。监督器扫描后父流程输出 confirmed，第二次扫描为空。此场景预先登记运行中的子流程，独立子流程调度另行验收。见 [T37-06.31](../../docs/progress/evidence/orchestration-workflow-postgres-9f6c2968.json)。

### 复验共享 MCP 账本恢复

使用外部工程、独立进程、Python 3 和回环 HTTP。在仓库根目录执行以下命令。 〔[T37-08.30](../../docs/progress/evidence/orchestration-mcp-ledger-f6556410.json)〕

```sh
cargo test --locked --manifest-path integration/parrot-mcp-orchestration/Cargo.toml ledger:: -- --nocapture
```

1. 检查六项测试。HTTP 用例的子进程完成初始化和一次工具调用后以 74 退出，父进程应成功。持久记录为 Reserved，调用数为 2，预估费用等于 14 加上两倍的编码字节数。
2. 直接重开连接应失败。缺失、错误绑定、旧代次、错误操作号、用量回退、超额及空白回执均不能释放额度。可信测试回执将状态改为 Settled，重复对账不产生新调用。
3. 重建连接的初始化消耗最后一次额度，再调用工具时服务端收不到请求。显式关闭后状态为 Exhausted。另一个 stdio 用例验证服务端主动 ping 的收发字节和调用次数。
4. 用例同时检查同一版本竞争、审计被修改、旧检查点回滚、提交回复丢失、请求发出后取消以及旧连接迟到关闭。生产环境必须替换测试回执服务并独立验证隔离。

### 复验共享 MCP 会话计量

的 stdio 用例需要 Python 3，HTTP 用例使用本机随机端口。在仓库根执行以下命令。 〔[T37-08.29](../../docs/progress/evidence/orchestration-mcp-session-meter-38d70367.json)〕

```sh
cargo test --locked -p parrot-agent-mcp --test stdio_rpc --test json_rpc shared_meter -- --nocapture
```

检查八项测试。stdio 子进程复用客户端编号发起 ping，同时逆序返回两个工具结果。会话用量只包含一次 ping 和双向行字节。取消原请求后，其迟到回复不能增加下一次运行的用量。HTTP 用例将回调和进度混合传输，断开后按游标读取。预算只有一次时，原工具调用保持 Unknown，服务端没有收到 GET 或重复 POST。

在应用中通过 `McpSessionMeter::new(budget, rates)` 创建共享预算，传入的 `McpSessionRates` 由宿主设定。将计量器的克隆传给 `spawn_metered` 或 `with_session_meter`。在每次调用外包裹该运行自己的 `RunUsage::scope`。检查会话和运行各自的 `totals()` 与 `failure()`。重连复用原计量器，不要据此推断远端实际费用。

### 复验后台预算和 MCP 字节

在主仓运行以下命令。外部 stdio 用例使用 Python 3。

```sh
CARGO_INCREMENTAL=0 cargo test --locked -p parrot-agent-runtime -p parrot-agent-mcp --test runner --test json_rpc --test stdio_rpc --test transports --no-fail-fast metering_
CARGO_INCREMENTAL=0 cargo test --locked -p parrot-agent-mcp --test transports
```

第一个命令应运行六项。核对后台 Provider 在一次上限内仅调用一次，真实邮箱审批恢复后用量与 Journal 一致，HTTP 零字节时未建连，少一字节的写回执产生 Unknown，stdio 乱序回复互不串账。第二个命令包括兼容 HTTP 与 SSE 的报文长度检查。两组有重叠。原始结果见 [T37-08.22](../../docs/progress/evidence/orchestration-agent-wire-meter-5786b35e.json)。

### 复验子运行步数

```sh
cargo test --locked -p parrot-workflow-runtime --lib subflow_charges_actual_usage
cargo test --locked -p parrot-orchestration-runtime --lib child_step_reservations
cargo test --locked -p parrot-orchestration-agent-adapter --test application_stack agent_usage_is_scoped
```

订单中父流程调用子流程、子流程付款和父流程后续动作共三步。给两步时最后一个动作不得执行，给三步时最终账本应记录三步。并行测试验证同批两个子运行无法重复借用余额。Agent 测试核对父活动和单步 Agent 共计两步。

### 模拟子流程回执丢失

将 `PARROT_ORCHESTRATION_DATABASE_URL` 设为隔离测试库。测试会建表并启动独立子进程。数据库专项由 CI 显式选择。

```sh
cargo test --locked -p parrot-orchestration-agent-adapter --features postgres --test application_stack postgres:: -- --ignored --nocapture
cargo test --locked -p parrot-agent-durable --test child_run
```

16 个接纳请求只允许一个创建者。两个独立连接池并发写入相同版本只允许一次成功。在模拟计费场景中，子进程已写入完成事件，随后以 77 退出。父进程应看到子记录 Running 与 Journal Completed。迟到的取消、替换结果、错误租户和替换输入均被拒绝。使用原上下文读取两次后，修订号仍为 1，模拟计费表只有一条记录。参见[验收日志](../../docs/progress/evidence/orchestration-agent-postgres-67a8cbbf.json)。

### 模型已受理但响应丢失

```sh
cargo test --locked -p parrot-agent-providers --test http lost_http_reply_after_post
cargo test --locked -p parrot-agent-runtime --test runner provider_lost_reply
cargo test --locked -p parrot-orchestration-agent-adapter --test application_stack pending_provider
```

第一组用本机 HTTP 服务读完整个请求后断线，检查普通和增量请求均未转发到备用服务。第二组在文件 Journal 重开后更换供应商配置，仍应看到原请求 `paid:step:1` 和原供应商 `original`。更换请求号或供应商的回执被拒绝。重复提交同一版本只允许一次成功，再恢复并完成第二节点。第三组在调用挂起时分别取消和丢弃父任务，子记录保留 Running，再次进入回传 Unknown。外部费用和身份由宿主独立核实。

Agent 继续拥有 Provider、MCP、Session、流式输出、多媒体限制和 Agent 专属预算。编排层只负责生命周期和值转换。

```rust
let activity = Arc::new(
    AgentActivity::new(Arc::new(agent_runner))
        .with_journal(Arc::new(agent_store.clone()))
        .with_child_run_store(Arc::new(agent_store)),
);
let registry = NodeRegistry::default().with_executor("agent.activity", activity);
```

这样 Workflow 可以调用 Agent，Decision 可以校验 Agent 建议，两个应用仍然保持独立的策略和节点类型。生产运行时可以同时注入 `RunJournal` 和 `ChildRunStore`，child run id 会按 parent run、node 和 step 幂等恢复。关系账本的 revision CAS 会拒绝 stale worker，future drop 会留下取消状态而不是创建重复 Agent，也不会覆盖已经提交的终态。媒体授权耗时跨过父 deadline 时，Activity 会在 admission 前返回 Unknown，避免过期 child 启动。

## 工具、会话和宿主设计备忘

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_AGENT_ARCHITECTURE.md)。

### ToolDefinition

~~~rust
pub struct ToolDefinition {
    pub name: String,
    pub version: String,
    pub description: String,
    pub input_schema: AgentSchema,
    pub output_schema: Option<AgentSchema>,
    pub capabilities: ToolCapabilities,
    pub timeout: Option<Duration>,
    pub retry_policy: RetryPolicy,
    pub approval_policy: ApprovalPolicy,
    pub effect_class: EffectClass,
}
~~~

### Tool 类型

- Rust Function Tool
- Actor Tool
- Remote Actor Tool
- HTTP Tool
- gRPC Tool
- Database Tool
- Retrieval Tool
- File Tool
- WASM Tool
- Company Service Tool

Actor Tool 是默认推荐类型。HTTP、gRPC 和数据库能力通过 Worker Actor 包装后接入 Agent Runtime。

### Tool 生命周期

~~~text
ToolCallRequested -> ToolCallValidated -> ToolCallApproved
  -> ToolCallStarted -> ToolCallProgress -> ToolCallCompleted

ToolCallStarted -> ToolCallFailed
ToolCallStarted -> ToolCallCancelled
ToolCallRequested -> ToolCallRejected
~~~

### Tool 安全能力

- Tool allowlist
- 参数 Schema 校验
- 输出 Schema 校验
- timeout
- retry
- 并发限制
- 速率限制
- 租户配额
- 读写权限
- 审批策略
- 审计日志
- 幂等键
- 副作用等级
- 结果保留策略

### MCP 能力

MCP 作为 Tool、Resource、Prompt 和模型采样能力的标准接入协议。Parrot Agent 首先实现 MCP Client，并在后续提供 MCP Server，让外部 MCP Client 访问 Parrot Agent 的工具和资源。

MCP Server 会被包装成一个受监督的 MCP Session Actor。RunActor 不直接持有网络连接，而是通过 MCP Session Actor 完成初始化、能力协商、调用和关闭。

~~~rust
pub trait McpTransport: Send + Sync {
    fn initialize(&self, request: McpInitializeRequest) -> McpFuture<McpInitializeResult>;
    fn list_tools(&self, cursor: Option<String>) -> McpFuture<McpToolPage>;
    fn call_tool(&self, request: McpToolCall) -> McpFuture<McpToolResult>;
    fn list_resources(&self, cursor: Option<String>) -> McpFuture<McpResourcePage>;
    fn read_resource(&self, request: McpReadResource) -> McpFuture<McpResourceResult>;
    fn list_prompts(&self, cursor: Option<String>) -> McpFuture<McpPromptPage>;
    fn get_prompt(&self, request: McpGetPrompt) -> McpFuture<McpPromptResult>;
    fn cancel(&self, request_id: McpRequestId) -> McpFuture<()>;
}
~~~

支持的 MCP 功能包括：

- initialize 和 capability negotiation
- tools/list
- tools/call
- resources/list
- resources/read
- resources/subscribe
- prompts/list
- prompts/get
- completion/complete
- tasks/get、tasks/result、tasks/cancel
- progress notification
- cancellation
- server notification
- protocol error mapping
- server reconnect and reinitialize
- pagination cursor
- roots 的受控映射
- sampling 的策略化代理
- elicitation 的人工审批映射

### MCP 对象映射

| MCP 对象 | Parrot Agent 对象 | 运行语义 |
|---|---|---|
| MCP Tool | ToolDefinition | 经过 Schema、权限、预算和幂等校验 |
| MCP Resource | ResourceProvider | 通过受控引用进入 Context |
| MCP Prompt | PromptTemplate | 经过版本、参数和租户策略校验 |
| MCP Sampling | ProviderInvoker | 只能使用策略允许的 Provider |
| MCP Progress | AgentEvent | 映射为 ToolProgress 或 NodeProgress |
| MCP Cancellation | CancellationToken | 传播到 Session Actor 和 Worker |
| MCP Roots | RootCapability | 只暴露显式授权的逻辑根 |
| MCP Elicitation | InterruptRequest | 进入审批或输入等待状态 |
| MCP Task | PendingCall | 写入 Checkpoint，支持查询、取结果和取消 |

### MCP Transport

MCP Transport 通过独立 adapter 实现：

- stdio transport
- Streamable HTTP transport
- 兼容现有 SSE 的 transport adapter
- Parrot Actor transport
- 公司平台 Gateway transport

每个 MCP Session Actor 维护自己的 server identity、协议版本、能力快照、请求表和关闭状态。连接重建后必须重新 initialize，并重新获取工具、资源和 Prompt 描述。

### MCP 安全边界

- MCP Server 必须通过 allowlist 或显式注册进入 Agent Runtime。
- 动态发现的 Tool 不自动拥有执行权限。
- MCP Tool 的输入输出必须转换为 AgentSchema 和 AgentValue。
- MCP Resource 的 URI 必须经过 Resource Policy 校验。
- MCP Sampling 必须经过 Provider Policy，不能绕过 ProviderRegistry。
- MCP Task 必须绑定 RunId、StepId 和 Checkpoint version，不能脱离 Agent Run 独立漂移。
- MCP Roots 不等同于文件系统权限。
- 每个 MCP 请求都要有 run_id、step_id、deadline、trace parent 和租户身份。
- MCP payload、分页、进度事件和嵌套内容都有独立限制。
- MCP Session 关闭时必须释放未完成请求和订阅资源。

### Agent Loop

### 标准循环

~~~text
Receive Input
  -> Build Context
  -> Invoke Node or Provider
  -> Parse Output
  -> Validate Output
  -> Apply State Reducer
  -> Dispatch Tool Calls
  -> Join Tool Results
  -> Select Next Edge
  -> Check Budget
  -> Commit Checkpoint
  -> Continue or Finish
~~~

### Tool Call Loop

模型返回 Tool Call 时，必须经历以下步骤：

1. 验证工具名称
2. 验证参数 Schema
3. 检查租户和主体权限
4. 检查预算和并发额度
5. 生成 ToolCallId
6. 生成幂等键
7. 写入 ToolCallRequested
8. 执行 Tool
9. 写入结果或失败事件
10. 将 ToolMessage 加入上下文
11. 继续模型或 Graph 执行

### 循环保护

- 最大 Step 数
- 最大模型调用次数
- 最大 Tool 调用次数
- 最大循环次数
- 最大运行时长
- 最大 Token
- 最大输出字节
- 最大上下文消息数
- 无进展检测
- 重复 Tool Call 检测

### LangChain 兼容层

### Runnable

提供 AgentRunnable 抽象。

~~~rust
#[async_trait]
pub trait AgentRunnable: Send + Sync {
    async fn invoke(
        &self,
        input: AgentValue,
        context: NodeContext,
    ) -> Result<AgentValue, NodeError>;

    fn input_schema(&self) -> AgentSchema;
    fn output_schema(&self) -> AgentSchema;
}
~~~

兼容映射如下：

| LangChain 概念 | Parrot Agent 实现 |
|---|---|
| RunnableLambda | Rust Node |
| RunnableSequence | 顺序 Graph |
| RunnableParallel | Fan-out Graph |
| RunnableBranch | 条件边 |
| RunnableMap | Map Node |
| RunnablePassthrough | State 投影 |
| RunnableModel | Provider Node |
| RunnableTool | Tool Node |
| RunnableRetry | RetryPolicy |
| RunnableWithFallbacks | Fallback Node |
| Batch | Actor batch dispatch |
| Stream | Agent Event Stream |

### Prompt

支持：

- String Prompt Template
- Chat Prompt Template
- Message Placeholder
- Few-shot Prompt
- Prompt partial variables
- Prompt composition
- Prompt version
- Prompt hash
- Prompt metadata
- Token budget estimation

### Retriever

支持：

- Retriever trait
- Vector Store
- Embeddings
- Reranker
- Metadata filter
- Hybrid search
- Citation
- Context packing
- Retrieval trace

Retriever 推荐实现为 Tool 或 Worker Actor，避免把外部查询直接嵌入 RunActor。

### LangGraph 兼容层

### 支持能力

| LangGraph 能力 | 计划 |
|---|---|
| StateGraph | P0 |
| Typed State | P0 |
| Nodes | P0 |
| Edges | P0 |
| Conditional Edges | P0 |
| Reducers | P0 |
| Cycles | P0 |
| Recursion Limit | P0 |
| Checkpointer | P0 |
| Thread / Run | P0 |
| Fan-out / Fan-in | P0 |
| Retry | P0 |
| Interrupt | P1 |
| Resume | P1 |
| Subgraph | P1 |
| Store | P1 |
| Durable execution | P1 |
| Time travel | P2 |
| Graph visualization | P1 |

### Subgraph

Subgraph 使用独立 Graph version 和局部 State。父 Graph 通过明确的输入输出 Schema 调用子 Graph。子 Graph 的 Checkpoint 默认归属于父 Run，便于统一取消、审计和预算控制。

### Pi 类 Agent 能力

本文按 Pi 类 Agent Runtime 的通用能力设计，不绑定某个具体实现。

### Session

~~~rust
pub struct AgentSession {
    pub session_id: SessionId,
    pub run_id: RunId,
    pub graph_id: GraphId,
    pub graph_version: GraphVersion,
    pub messages: Vec<ChatMessage>,
    pub summary: Option<String>,
    pub metadata: Metadata,
}
~~~

### Turn

Turn 表示一轮用户交互。Step 表示一个 Graph 节点执行。两者使用不同身份。

~~~rust
pub struct AgentTurn {
    pub turn_id: TurnId,
    pub input: AgentValue,
    pub started_at: SystemTime,
    pub steps: Vec<StepId>,
    pub status: TurnStatus,
}
~~~

### 交互能力

- Assistant text streaming
- Tool Call streaming
- Tool result events
- Follow-up input
- Cancellation
- Steering input
- Session compaction
- Session persistence
- Usage reporting
- Run inspection
- Event replay

Steering 必须通过 RunActor 消息进入。它不能直接修改正在执行的 Worker 状态。

### Context 管理

### Context 层次

~~~text
System Prompt
  -> Session Summary
  -> Conversation Messages
  -> Retrieved Context
  -> Tool Results
  -> Current User Input
~~~

### Context Budget

ContextManager 必须计算：

- 输入 Token
- 预留输出 Token
- Tool Schema Token
- Retrieved Context Token
- System Prompt Token
- Provider 最大上下文

### Compaction

支持：

- 消息裁剪
- 摘要生成
- Tool result 摘要
- 大结果引用化
- 重要消息保留
- Compaction event
- Compaction 后恢复

Compaction 由 Agent 层执行。它不能悄悄修改原始事件日志，应该通过新事件记录压缩结果和摘要版本。

### Checkpoint 与持久化

### Checkpoint 内容

~~~rust
pub struct Checkpoint {
    pub run_id: RunId,
    pub graph_id: GraphId,
    pub graph_version: GraphVersion,
    pub state: RunState,
    pub current_nodes: Vec<NodeId>,
    pub completed_steps: Vec<StepId>,
    pub pending_calls: Vec<PendingCall>,
    pub budget: BudgetSnapshot,
    pub event_version: u64,
    pub schema_versions: SchemaVersions,
}
~~~

### Event Store

~~~rust
pub enum AgentEvent {
    RunStarted(RunStarted),
    TurnStarted(TurnStarted),
    NodeStarted(NodeStarted),
    NodeCompleted(NodeCompleted),
    NodeFailed(NodeFailed),
    ProviderRequested(ProviderRequested),
    ProviderCompleted(ProviderCompleted),
    ToolCallRequested(ToolCallRequested),
    ToolCallStarted(ToolCallStarted),
    ToolCallCompleted(ToolCallCompleted),
    ApprovalRequested(ApprovalRequested),
    RunPaused(RunPaused),
    RunResumed(RunResumed),
    ContextCompacted(ContextCompacted),
    BudgetExceeded(BudgetExceeded),
    RunCancelled(RunCancelled),
    RunFinished(RunFinished),
    RunFailed(RunFailed),
}
~~~

### CheckpointStore

~~~rust
#[async_trait]
pub trait CheckpointStore: Send + Sync {
    async fn load(
        &self,
        run_id: RunId,
    ) -> Result<Option<Checkpoint>, StoreError>;

    async fn append(
        &self,
        run_id: RunId,
        event: AgentEvent,
    ) -> Result<u64, StoreError>;

    async fn compare_and_append(
        &self,
        run_id: RunId,
        expected_version: u64,
        event: AgentEvent,
    ) -> Result<u64, StoreError>;
}
~~~

### 存储实现

- Memory
- File
- SQLite
- PostgreSQL
- Durable Inbox adapter
- CloudProxy adapter
- Company storage adapter

### 恢复流程

~~~text
Load latest checkpoint
  -> Validate graph version
  -> Validate schema versions
  -> Replay subsequent events
  -> Identify pending calls
  -> Query idempotency ledger
  -> Reconcile completed and unknown calls
  -> Resume RunActor
~~~

外部副作用必须具备幂等键、查询接口或补偿动作。Actor 重启本身不提供外部副作用回滚。

### Idempotency 与交付语义

### 支持的语义

Agent Runtime 需要显式声明每个调用的交付语义。

| 语义 | 说明 |
|---|---|
| At-most-once | 可能丢失，不自动重试 |
| At-least-once | 可能重复，需要下游去重 |
| Idempotent effectively-once | 通过幂等键和账本实现业务效果去重 |
| Unknown outcome | 超时后无法判断是否产生外部效果 |

### IdempotencyLedger

~~~rust
pub trait IdempotencyLedger: Send + Sync {
    async fn lookup(&self, key: &str)
        -> Result<Option<LedgerEntry>, LedgerError>;

    async fn reserve(
        &self,
        key: &str,
        request_hash: [u8; 32],
    ) -> Result<Reservation, LedgerError>;

    async fn complete(
        &self,
        key: &str,
        result: AgentValue,
    ) -> Result<(), LedgerError>;
}
~~~

### Interrupt、Approval 与 Resume

### Interrupt 类型

- Human approval
- Missing input
- Missing credential
- High-risk Tool
- External event
- Budget approval
- Provider unavailable
- Manual retry

### ApprovalRequest

~~~rust
pub struct ApprovalRequest {
    pub approval_id: String,
    pub run_id: RunId,
    pub step_id: StepId,
    pub action: String,
    pub summary: String,
    pub risk: RiskLevel,
    pub expires_at: Option<SystemTime>,
}
~~~

### Resume 条件

Resume 必须提交：

- RunId
- Checkpoint version
- 操作主体
- Approval decision 或输入值
- trace parent
- 权限上下文

使用 Compare-And-Append 防止旧客户端覆盖新状态。

### Budget 与资源控制

### Budget 类型

- 最大运行时间
- 最大节点数
- 最大循环次数
- 最大 Provider 调用数
- 最大 Tool 调用数
- 最大输入 Token
- 最大输出 Token
- 最大总 Token
- 最大输出字节
- 最大并发 Step
- 最大 Checkpoint 字节
- 最大事件数

### BudgetManager

BudgetManager 由 RunActor 持有。每次 Provider、Tool、Node 和 Checkpoint 操作前检查预算。预算提交需要具备预占和释放语义，防止并行分支超额。

### 取消和超时

### 分层超时

- Run timeout
- Turn timeout
- Node timeout
- Provider timeout
- Tool timeout
- Checkpoint timeout
- Approval timeout

### 取消流程

~~~text
Cancel requested
  -> RunActor marks cancelling
  -> Stop accepting new work
  -> Cancel provider and tool workers
  -> Drain admitted replies
  -> Commit cancellation event
  -> Retire owned resources
  -> Publish Cancelled
~~~

取消不撤销已经接纳的 Actor 消息，也不回滚外部副作用。

### Agent Event Stream

### 事件类型

- Run lifecycle
- Turn lifecycle
- Node lifecycle
- Text delta
- Audio delta
- Image result
- Video result
- File result
- Reasoning metadata
- Tool Call
- Tool result
- Tool progress
- MCP notification
- State patch
- Checkpoint
- Approval
- Budget
- Error
- Recovery

### 事件要求

- 同一 Run 内有序
- 事件带 event version
- 事件带 trace identity
- 事件有最大 payload
- 订阅者有背压
- 慢订阅者可以被关闭
- 终态事件必须可观察
- 事件可以从 Event Store 回放
- 事件不能包含未脱敏的密钥

### 可观测性

### Trace Span

建议的 SpanKind 扩展包括：

- AgentRun
- AgentTurn
- AgentNode
- AgentProvider
- AgentTool
- AgentCheckpoint
- AgentRetrieval
- AgentCompaction
- AgentRecovery

每次 Span 都继承 Parrot TraceContext，跨 Actor 和 Wire 时传递 TraceParent。

### Metrics

- Run count
- Run success rate
- Run latency
- Node latency
- Provider latency
- Tool latency
- Queue wait
- Retry count
- Fallback count
- Token usage
- Estimated cost
- Checkpoint latency
- Recovery count
- Interrupt count
- Cancellation count
- Mailbox backpressure
- Event subscriber drops

### 安全与治理

### 访问控制

- Graph allowlist
- Provider allowlist
- Tool allowlist
- Actor path ACL
- Tenant isolation
- Principal propagation
- Remote Wire ACL
- Model policy
- Cost policy
- Data residency policy

### 输入和输出防护

- Prompt size limit
- Message count limit
- Tool argument size limit
- Tool result size limit
- JSON depth limit
- Array length limit
- Output schema validation
- Sensitive data redaction
- Provider raw response policy

### 动态行为边界

Agent Runtime 不执行未登记的动态代码。需要扩展行为时使用注册的 Rust Node、受控 Actor Tool、受控远程服务或明确隔离的执行组件。

### 跨进程和跨语言协议

### 远程消息 type key

~~~text
bin:parrot.agent.run-command#v1
bin:parrot.agent.run-reply#v1
bin:parrot.agent.envelope#v1
bin:parrot.agent.provider-request#v1
bin:parrot.agent.provider-reply#v1
bin:parrot.agent.tool-request#v1
bin:parrot.agent.tool-reply#v1
bin:parrot.agent.event#v1
bin:parrot.agent.checkpoint#v1
~~~

### 传输内容

- AgentValue
- Graph descriptor
- Provider request
- Provider response
- Tool request
- Tool response
- Run command
- Run status
- Event subscription
- Checkpoint metadata

### Wire 边界

- 不直接传输 Rust Any
- 不传输 Actor 内部状态
- 所有 payload 使用明确 Schema
- 所有协议带版本
- 所有解码有字节、深度和元素数量限制
- 远程路径和权限独立校验
- Provider 原始响应按策略截断或脱敏
