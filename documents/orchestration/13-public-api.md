# 编排 API 使用指南

查接口时先选库，再查调用方法。下表给出开发时应处理的失败和兼容影响。随后列出当前库存的成员和签名摘录。需要查其他方法、重导出或特性时，从[公开接口索引](../api/README.md)输入完整路径。类型名重复时，以拥有该类型的库为准。

## 按业务选择入口

|调用位置|先读的接口|返回值怎样处理|升级风险|
|---|---|---|---|
|图构建|FlowDefinition、NodeSpec、SchemaDescriptor|创建时拒绝错误拓扑与不兼容输入，保留具体原因|锁版，新增字段会影响结构体构造|
|节点实现|NodeExecutor、NodeOutcome|区分业务结果和执行器错误，等待与未知分开处理|锁版，默认方法行为也要复验|
|运行控制|RunRequest、RunStatus、RunResult|状态允许后才消费输出，未决操作保留身份|锁版，新增分支会影响穷举|
|存储接入|CheckpointStore、LeaseStore、TimerStore|冲突先重读，失去写权停止提交，到期领取有独立确认|契约锁版，后端实现单独验收|
|Actor|ActorNodeAdapter、ActorCallMode|核对交付阶段，区分接纳和业务终态|适配器慎用，协议两端同测|
|模型|Provider、ProviderEvent、ProviderError|处理增量、用量和终态，未知请求按原身份核账|抽象锁版，供应商单测|
|流程|WorkflowDefinition、WorkflowRuntime|节点展开后核对等待、版本和补偿存储|定义锁版，运行装配隔离|
|规则|RuleSet、DecisionResult|命中和缺失事实分别呈现，保留解释|规则锁版，外部事实按部署验收|
|状态机|FsmRequest、FsmBackend|核实后端支持的操作与实例版本|隔离概率及持久回执格式|
|脚本|wire::SchemeWireEnvelope、ResidentSchemeNode|解码错误先拒绝，宿主恢复重新验证权限|线协议锁版，原生宿主按平台验收|

## 同名类型和默认行为

编排的执行器收取 `NodeSpec`，交回 `Result<NodeOutcome, NodeError>`。Agent 的执行器面向 `NodeDefinition` 和自己的执行上下文。写桥接时显式给类型起别名，不要靠通配导入猜测。编排运行的等待状态不一定能映射为 Agent 的暂停状态。保存原始结果，前端需要合并为简短文案时再做投影。

存储 trait 有方法并不意味着所有实现都提供同等一致性。接入第三方存储时，对未实现的带令牌写入做负向测试。模型适配器也有类似情况，默认的流式发送入口可能返回不支持。检查能力位之后还要用真实请求验证行为。脚本接口要检查命名空间，旧版扁平信封的解码参数与 v2 不同。

## 源码定位与公开成员

按全特性库存列出，成员按名称排序，枚举顺序不代表协议编码。源码行对应 `2a107d01`。表内只列直接公开成员，完整泛型、实现和特性条件以源文件为准。

|定义与位置|字段或枚举分支|固有方法或契约方法|
|---|---|---|
|[`parrot_orchestration_core::FlowDefinition`](../../crates/parrot-orchestration/parrot-orchestration-core/src/graph.rs#L224) struct L224|`id`、`input_schema`、`nodes`、`output_schema`、`policies`、`state_schema`、`transitions`、`version`|`entry_nodes`、`node`、`validate`、`with_error_policy`|
|[`parrot_orchestration_core::NodeSpec`](../../crates/parrot-orchestration/parrot-orchestration-core/src/graph.rs#L94) struct L94|`config`、`execution`、`id`、`input_schema`、`kind`、`max_attempts`、`metadata`、`output_schema`、`required_capabilities`、`timeout_ms`、`version`|`failure_policy`、`join_policy`、`loop_policy`、`resource_request`、`retry_policy`、`with_join_policy`、`with_loop_policy`、`with_resource`、`with_retry_policy`|
|[`parrot_orchestration_core::SchemaDescriptor`](../../crates/parrot-orchestration/parrot-orchestration-core/src/schema.rs#L25) struct L25|`id`、`kind`、`source`、`version`|`any`、`json_projection`、`native`、`scheme`、`validate`、`validate_definition`|
|[`parrot_orchestration_runtime::NodeExecutor`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L243) trait L243|—|`accepted_input`、`bind_schemas`、`child_attempt`、`child_steps`、`confirm_resolution`、`confirm_stop`、`execute`、`execute_with_cancel`、`failed_child_usage`、`input_receipt_id`、`interrupted_operation_id`、`on_abort`、`on_commit`、`recover_attempt`、`reservation`、`resolution_proof`、`usage`|
|[`parrot_orchestration_runtime::RunRequest`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L3653) struct L3653|`application_id`、`budget`、`capabilities`、`deadline_unix_ms`、`flow_id`、`flow_version`、`idempotency_key`、`input`、`metadata`、`priority`、`request_id`、`run_id`、`runtime_id`、`tenant_id`、`trace`|—|
|[`parrot_orchestration_runtime::RunStatus`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L3640) enum L3640|`Accepted`、`Cancelled`、`Completed`、`Failed`、`Paused`、`Running`、`Unknown`、`Waiting`|—|
|[`parrot_orchestration_runtime::RunResult`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L3622) struct L3622|`events`、`output`、`run_id`、`state`、`steps`|—|
|[`parrot_orchestration_runtime::RuntimeError`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L76) enum L76|`Backpressure`、`Cancelled`、`CapabilityDenied`、`CheckpointFlowMismatch`、`Flow`、`InvalidInput`、`InvalidOutput`、`MissingExecutor`、`NoEntry`、`NodeFailed`、`NodeTimeout`、`Paused`、`ResourceExhausted`、`StepBudgetExceeded`、`Suspended`、`Unknown`、`Waiting`、`WallTimeExceeded`|—|
|[`parrot_orchestration_runtime::CheckpointStore`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L782) trait L782|—|`atomic_store`、`bind_run_tenant`、`compare_and_set`、`compare_and_set_fenced`、`dispatch_queue`、`inspect_dispatch`、`load`、`run_tenant`、`save`、`verified_history_len`、`wait_cancelled`|
|[`parrot_orchestration_runtime::TimerStore`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L2445) trait L2445|—|`ack`、`claim_due`、`due`（弃用）、`nack`、`schedule`|
|[`parrot_orchestration_runtime::EventStore`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L1439) trait L1439|—|`append`、`append_batch`、`append_batch_if`、`read`、`read_from`|
|[`parrot_orchestration_runtime::LeaseStore`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L2320) trait L2320|—|`acquire`、`acquire_run_lease`、`release`、`release_fenced`、`renew`|
|[`parrot_orchestration_runtime::OutboxStore`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L2005) trait L2005|—|`ack`、`ack_for_tenant`、`enqueue`、`nack`、`nack_for_tenant`、`pending`|
|[`parrot_orchestration_runtime::DurableError`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L1322) enum L1322|`Conflict`、`Fenced`、`Store`、`Unknown`|—|
|[`parrot_orchestration_parrot_adapter::ActorNodeAdapter`](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/lib.rs#L540) struct L540|—|`call_mode`、`new`、`remote_tell`、`replay_stream`、`with_confirmed_cancellation`、`with_delivery_receipt`、`with_durable_stream`、`with_durable_tell`、`with_incremental_stream`、`with_stream`、`with_stream_sink`、`with_tell`、`with_timeout`|
|[`parrot_orchestration_parrot_adapter::ActorCallMode`](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/lib.rs#L492) enum L492|`Ask`、`Stream`、`Tell`|—|
|[`parrot_orchestration_parrot_adapter::ActorRuntimeError`](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/managed.rs#L10) enum L10|`Denied`、`Duplicate`、`Invalid`、`Missing`、`Shutdown`、`Unavailable`|—|
|[`parrot_agent_provider_api::Provider`](../../crates/parrot-agent/parrot-agent-provider-api/src/lib.rs#L312) trait L312|—|`capabilities`、`complete`、`default_timeout`、`id`、`input_byte_reservation`、`stream`、`stream_into`|
|[`parrot_agent_provider_api::ProviderEvent`](../../crates/parrot-agent/parrot-agent-provider-api/src/lib.rs#L245) enum L245|`Completed`、`Delta`、`Usage`|—|
|[`parrot_agent_provider_api::ProviderError`](../../crates/parrot-agent/parrot-agent-provider-api/src/lib.rs#L255) enum L255|`BudgetExceeded`、`Cancelled`、`Internal`、`InvalidRequest`、`NotDispatched`、`OutcomeUnknown`、`Protocol`、`RateLimited`、`Timeout`、`Unavailable`、`UnsupportedCapability`|`for_attempt`、`retryable`|
|[`parrot_workflow_core::WorkflowDefinition`](../../crates/parrot-workflow/parrot-workflow-core/src/lib.rs#L1134) struct L1134|`activities`、`compensation`、`flow`、`human_tasks`、`id`、`subflows`、`timers`、`version`、`wait_events`|`lower`、`node`、`validate`、`with_subflow_failure_policy`|
|[`parrot_workflow_runtime::WorkflowRuntime`](../../crates/parrot-workflow/parrot-workflow-runtime/src/lib.rs#L1471) struct L1471|—|`definition`、`inline_runtime`、`new`、`resolve_durable`、`run`、`run_durable`、`run_with_cancel_and_budget_context_and_checkpoint`、`run_with_cancel_and_context`、`with_schema_registry`|
|[`parrot_workflow_core::WorkflowError`](../../crates/parrot-workflow/parrot-workflow-core/src/lib.rs#L1148) enum L1148|`CompensationConflict`、`DuplicateResource`、`EmptyId`、`EmptyResource`、`Graph`、`InvalidCompensationSource`、`InvalidResourceField`、`InvalidRetryPolicy`、`InvalidSubflow`、`InvalidTimerDuration`、`VersionMismatch`、`ZeroVersion`|—|
|[`parrot_decision_core::RuleSet`](../../crates/parrot-decision/parrot-decision-core/src/lib.rs#L115) struct L115|`default_output`、`id`、`input_schema`、`output_schema`、`rules`、`version`|`canonical_digest`、`canonical_digest_with_registry`、`diff`、`diff_with_registry`、`evaluate`、`evaluate_registered`、`evaluate_with`、`evaluate_with_budget`、`record`、`record_with_registry`、`replay`、`replay_with_registry`、`shadow_evaluate`、`shadow_with_registry`、`validate`、`validate_with_registry`|
|[`parrot_decision_core::DecisionResult`](../../crates/parrot-decision/parrot-decision-core/src/lib.rs#L138) struct L138|`explanation`、`output`|—|
|[`parrot_decision_core::DecisionError`](../../crates/parrot-decision/parrot-decision-core/src/lib.rs#L2403) enum L2403|`Conflict`、`DuplicateRule`、`DuplicateTableColumn`、`DuplicateTableRow`、`EmptyId`、`EmptyRuleId`、`EmptyTableColumn`、`EmptyTableRowId`、`EmptyVersion`、`InvalidCache`、`InvalidInput`、`InvalidOutput`、`InvalidScore`、`OutcomeUnknown`、`PolicyConflict`、`PolicyNotFound`、`PredicateBudgetExceeded`、`Probability`、`ReplayMismatch`、`Snapshot`、`SnapshotCas`、`TableRowWidth`、`Temporal`|—|
|[`parrot_orchestration_fsm_adapter::FsmRequest`](../../crates/parrot-orchestration/parrot-orchestration-fsm-adapter/src/lib.rs#L557) struct L557|`budget`、`deadline_unix_ms`、`definition_version`、`idempotency_key`、`input`、`instance_id`、`machine_id`、`metadata`、`operation`、`span_id`、`tenant_id`、`trace_id`|—|
|[`parrot_orchestration_fsm_adapter::FsmBackend`](../../crates/parrot-orchestration/parrot-orchestration-fsm-adapter/src/lib.rs#L1239) trait L1239|—|`execute`、`load_temporal`、`reconcile`|
|[`parrot_orchestration_fsm_adapter::FsmAdapterError`](../../crates/parrot-orchestration/parrot-orchestration-fsm-adapter/src/lib.rs#L1223) enum L1223|`Backend`、`Cancelled`、`Configuration`、`Conversion`|—|
|[`parrot_orchestration_scheme_api::wire::SchemeWireEnvelope`](../../crates/parrot-orchestration/parrot-orchestration-scheme-api/src/wire.rs#L46) struct L46|`header`、`payload`、`payload_digest`、`protocol_version`|`decode`、`encode`、`new`|
|[`parrot_orchestration_scheme_api::wire::WireError`](../../crates/parrot-orchestration/parrot-orchestration-scheme-api/src/wire.rs#L54) enum L54|`Budget`、`Digest`、`Encoding`、`FlowVersion`、`Header`、`Identity`、`PayloadSize`、`ProtocolVersion`|—|
|[`parrot_orchestration_scheme_adapter::ResidentSchemeNode`](../../crates/parrot-orchestration/parrot-orchestration-scheme-adapter/src/lib.rs#L251) struct L251|—|`actor`、`from_shared_actor`、`new`、`with_projection`、`with_receipts`、`with_shared_receipts`|

## 按模块查调用签名

摘录供查参数和返回类型。trait 中含默认实现的函数也列在内。复制前请打开上表源码核对属性宏与约束。

### parrot_orchestration_core::FlowDefinition

```rust
pub fn entry_nodes(&self) -> Vec<&NodeSpec>
pub fn node(&self, id: &str) -> Option<&NodeSpec>
pub fn validate(&self) -> Result<(), FlowError>
pub fn with_error_policy( mut self, source: &str, policy: EdgeErrorPolicy, ) -> Result<Self, FlowError>
```

### parrot_orchestration_core::NodeSpec

```rust
pub fn failure_policy(&self) -> Result<Option<EdgeErrorPolicy>, FlowError>
pub fn join_policy(&self) -> Result<Option<JoinPolicy>, FlowError>
pub fn loop_policy(&self) -> Result<Option<LoopPolicy>, FlowError>
pub fn resource_request(&self) -> Result<Option<ResourceRequest>, FlowError>
pub fn retry_policy(&self) -> Result<NodeRetryPolicy, FlowError>
pub fn with_join_policy(mut self, policy: JoinPolicy) -> Result<Self, FlowError>
pub fn with_loop_policy(mut self, policy: LoopPolicy) -> Result<Self, FlowError>
pub fn with_resource( mut self, class: impl Into<String>, units: u32, ) -> Result<Self, FlowError>
pub fn with_retry_policy(mut self, policy: NodeRetryPolicy) -> Result<Self, FlowError>
```

### parrot_orchestration_core::SchemaDescriptor

```rust
pub fn any(id: impl Into<String>) -> Result<Self, SchemaError>
pub fn json_projection( id: impl Into<String>, version: u64, schema: serde_json::Value, kind: SchemaKind, ) -> Result<Self, SchemaError>
pub fn native( id: impl Into<String>, version: u64, kind: SchemaKind, ) -> Result<Self, SchemaError>
pub fn scheme( id: impl Into<String>, version: u64, datum: Vec<u8>, kind: SchemaKind, ) -> Result<Self, SchemaError>
pub fn validate(&self, value: &OrchestrationValue) -> Result<(), SchemaError>
pub fn validate_definition(&self) -> Result<(), SchemaError>
```

### parrot_orchestration_runtime::NodeExecutor

```rust
async fn accepted_input(&self, ctx: &NodeContext) -> Result<AcceptedInput, NodeError>
fn bind_schemas( &self, _schemas: Arc<SchemaRegistry>, ) -> Result<Option<Arc<dyn NodeExecutor>>, RuntimeError>
fn child_attempt(&self) -> Option<Arc<dyn NodeExecutor>>
fn child_steps(&self) -> Option<u32>
async fn confirm_resolution( &self, _node: &NodeSpec, _ctx: &NodeContext, _operation_id: &str, _output: &OrchestrationValue, ) -> Result<(), RuntimeError>
async fn confirm_stop( &self, _node: &NodeSpec, _ctx: &NodeContext, _operation_id: &str, _proof: &ResolutionProof, ) -> Result<(), RuntimeError>
async fn execute( &self, node: &NodeSpec, context: NodeContext, ) -> Result<NodeOutcome, NodeError>
async fn execute_with_cancel( &self, node: &NodeSpec, context: NodeContext, _cancellation: &CancellationHandle, ) -> Result<NodeOutcome, NodeError>
fn failed_child_usage(&self) -> Option<(ResourceCost, u32)>
async fn input_receipt_id(&self, _ctx: &NodeContext) -> Result<Option<String>, NodeError>
fn interrupted_operation_id(&self, _node: &NodeSpec, _context: &NodeContext) -> Option<String>
async fn on_abort( &self, _node: &NodeSpec, _context: &NodeContext, _output: &OrchestrationValue, ) -> Result<(), NodeError>
async fn on_commit( &self, _node: &NodeSpec, _context: &NodeContext, _output: &OrchestrationValue, ) -> Result<(), NodeError>
async fn recover_attempt( &self, _node: &NodeSpec, _ctx: &NodeContext, ) -> Result<Option<NodeOutcome>, RuntimeError>
fn reservation(&self, _node: &NodeSpec, _context: &NodeContext) -> ResourceCost
async fn resolution_proof( &self, _node: &NodeSpec, _ctx: &NodeContext, _operation: &str, ) -> Result<ResolutionProof, RuntimeError>
fn usage( &self, _node: &NodeSpec, _context: &NodeContext, _output: &OrchestrationValue, reserved: ResourceCost, ) -> ResourceCost
```

### parrot_orchestration_runtime::CheckpointStore

```rust
fn atomic_store(&self) -> Option<&dyn RuntimeAtomicStore>
async fn bind_run_tenant(&self, _run_id: &str, _tenant_id: &str) -> Result<(), DurableError>
async fn compare_and_set( &self, _run_id: &str, _expected_version: u64, _checkpoint: RunCheckpoint, ) -> Result<(), DurableError>
async fn compare_and_set_fenced( &self, _run_id: &str, _expected_version: u64, _fencing_token: u64, _checkpoint: RunCheckpoint, ) -> Result<(), DurableError>
fn dispatch_queue(&self) -> Option<&dyn DispatchQueue>
async fn inspect_dispatch( &self, _scope: &DurableNamespace, _revision: u64, _fence: u64, ) -> Result<DispatchInspection, DurableError>
async fn load(&self, run_id: &str) -> Result<Option<RunCheckpoint>, DurableError>
async fn run_tenant(&self, _run_id: &str) -> Result<Option<String>, DurableError>
async fn save(&self, checkpoint: RunCheckpoint) -> Result<(), DurableError>
fn verified_history_len(&self, _cp: &RunCheckpoint) -> Result<Option<usize>, DurableError>
async fn wait_cancelled(&self, _active: &ActiveNode) -> Result<bool, DurableError>
```

### parrot_orchestration_runtime::TimerStore

```rust
async fn ack(&self, _claim: &TimerClaim) -> Result<(), DurableError>
async fn claim_due( &self, _cutoff: u64, _owner: String, _ttl_ms: u64, ) -> Result<Vec<TimerClaim>, DurableError>
async fn nack(&self, _claim: &TimerClaim, _retry_at_unix_ms: u64) -> Result<(), DurableError>
async fn schedule(&self, timer: TimerRecord) -> Result<(), DurableError>
```

### parrot_orchestration_runtime::EventStore

```rust
async fn append(&self, event: OrchestrationEvent) -> Result<(), DurableError>
async fn append_batch(&self, events: Vec<OrchestrationEvent>) -> Result<(), DurableError>
async fn append_batch_if( &self, _run_id: &str, _expected_sequence: u64, _events: Vec<OrchestrationEvent>, ) -> Result<(), DurableError>
async fn read(&self, run_id: &str) -> Result<Vec<OrchestrationEvent>, DurableError>
async fn read_from( &self, run_id: &str, cursor: Option<&EventCursor>, limit: usize, ) -> Result<EventPage, DurableError>
```

### parrot_orchestration_runtime::LeaseStore

```rust
async fn acquire( &self, key: String, owner: String, now_unix_ms: u64, ttl_ms: u64, ) -> Result<Lease, DurableError>
async fn acquire_run_lease( &self, run_id: &str, owner: &str, ttl_ms: u64, ) -> Result<Lease, DurableError>
async fn release(&self, _key: &str, _owner: &str) -> Result<(), DurableError>
async fn release_fenced(&self, lease: &Lease) -> Result<(), DurableError>
async fn renew( &self, key: &str, owner: &str, fencing_token: u64, now_unix_ms: u64, ttl_ms: u64, ) -> Result<Lease, DurableError>
```

### parrot_orchestration_runtime::OutboxStore

```rust
async fn ack(&self, outbox_id: &str) -> Result<(), DurableError>
async fn ack_for_tenant(&self, _tenant: &str, _outbox_id: &str) -> Result<(), DurableError>
async fn enqueue(&self, record: OutboxRecord) -> Result<(), DurableError>
async fn nack(&self, _outbox_id: &str) -> Result<(), DurableError>
async fn nack_for_tenant(&self, _tenant: &str, _outbox_id: &str) -> Result<(), DurableError>
async fn pending( &self, tenant_id: &str, limit: usize, ) -> Result<Vec<OutboxRecord>, DurableError>
```

### parrot_orchestration_parrot_adapter::ActorNodeAdapter

```rust
pub fn call_mode(&self) -> ActorCallMode
pub fn new(actor: BoxedActorRef) -> Self
pub fn remote_tell(remote: parrot_remote::RemoteActorRef) -> Self
pub async fn replay_stream( &self, node: &NodeSpec, ctx: &NodeContext, limit: usize, ) -> Result<ActorStreamProgress, ActorStreamRecoveryError>
pub fn with_confirmed_cancellation(mut self, policy: ActorAttemptPolicy) -> Self
pub fn with_delivery_receipt(mut self, provider: Arc<dyn DeliveryReceiptProvider>) -> Self
pub fn with_durable_stream( self, journal: ActorStreamJournal, consumer: &str, factory: impl Fn(&ActorStreamId) -> Arc<dyn StreamSink> + Send + Sync + 'static, ) -> Result<Self, DurableError>
pub fn with_durable_tell(self, journal: ActorTellJournal) -> Result<Self, DurableError>
pub fn with_incremental_stream( mut self, factory: impl Fn(&ActorStreamId) -> Arc<dyn StreamSink> + Send + Sync + 'static, ) -> Self
pub fn with_stream(mut self) -> Self
pub fn with_stream_sink(mut self, sink: Arc<dyn StreamSink>) -> Self
pub fn with_tell(mut self) -> Self
pub fn with_timeout(mut self, timeout: Duration) -> Self
```

### parrot_agent_provider_api::Provider

```rust
fn capabilities(&self) -> &ProviderCapabilities
async fn complete(&self, request: ModelRequest) -> Result<ModelResponse, ProviderError>
fn default_timeout(&self) -> Option<Duration>
fn id(&self) -> &str
fn input_byte_reservation(&self, _request: &ModelRequest) -> Result<u64, ProviderError>
async fn stream(&self, request: ModelRequest) -> Result<Vec<ProviderEvent>, ProviderError>
async fn stream_into( &self, _request: ModelRequest, _tx: tokio::sync::mpsc::Sender<ProviderEvent>, ) -> Result<(), ProviderError>
```

### parrot_agent_provider_api::ProviderError

```rust
pub fn for_attempt(self, provider: &str, request: &str, observed_output: bool) -> Self
pub fn retryable(&self) -> bool
```

### parrot_workflow_core::WorkflowDefinition

```rust
pub fn lower(&self) -> Result<FlowDefinition, WorkflowError>
pub fn node(&self, id: &str) -> Option<&NodeSpec>
pub fn validate(&self) -> Result<(), WorkflowError>
pub fn with_subflow_failure_policy( mut self, id: &str, policy: SubflowFailurePolicy, ) -> Result<Self, WorkflowError>
```

### parrot_workflow_runtime::WorkflowRuntime

```rust
pub fn definition(&self) -> &WorkflowDefinition
pub fn inline_runtime(&self) -> &InlineRuntime
pub fn new( mut definition: WorkflowDefinition, registry: NodeRegistry, ) -> Result<Self, RuntimeError>
pub async fn resolve_durable<S, I>( &self, idempotency_key: impl Into<String>, run_id: impl Into<String>, operation_id: impl Into<String>, output: OrchestrationValue, checkpoints: Arc<S>, idempotency: Arc<I>, ) -> Result<RunResult, RuntimeError> where S: CheckpointStore + 'static, I: IdempotencyStore + 'static,
pub async fn run( &self, run_id: impl Into<String>, input: OrchestrationValue, ) -> Result<parrot_orchestration_runtime::RunResult, RuntimeError>
pub async fn run_durable<S, I>( &self, idempotency_key: impl Into<String>, run_id: impl Into<String>, input: OrchestrationValue, checkpoints: Arc<S>, idempotency: Arc<I>, ) -> Result<RunResult, RuntimeError> where S: CheckpointStore + 'static, I: IdempotencyStore + 'static,
pub async fn run_with_cancel_and_budget_context_and_checkpoint( &self, run_id: impl Into<String>, input: OrchestrationValue, cancellation: &CancellationHandle, budget: BudgetSnapshot, context: RunContextOverrides, store: Arc<dyn CheckpointStore>, ) -> Result<parrot_orchestration_runtime::RunResult, RuntimeError>
pub async fn run_with_cancel_and_context( &self, run_id: impl Into<String>, input: OrchestrationValue, cancellation: &CancellationHandle, budget: BudgetSnapshot, context: RunContextOverrides, ) -> Result<parrot_orchestration_runtime::RunResult, RuntimeError>
pub fn with_schema_registry( mut self, schemas: Arc<parrot_orchestration_core::SchemaRegistry>, ) -> Result<Self, RuntimeError>
```

### parrot_decision_core::RuleSet

```rust
pub fn canonical_digest(&self) -> Result<String, DecisionError>
pub fn canonical_digest_with_registry( &self, schemas: &SchemaRegistry, ) -> Result<String, DecisionError>
pub fn diff(&self, other: &Self) -> Result<DecisionDiff, DecisionError>
pub fn diff_with_registry( &self, other: &Self, schemas: &SchemaRegistry, ) -> Result<DecisionDiff, DecisionError>
pub fn evaluate(&self, input: &OrchestrationValue) -> Result<DecisionResult, DecisionError>
pub fn evaluate_registered( &self, input: &OrchestrationValue, strategy: ConflictStrategy, max_predicate_nodes: usize, max_predicate_depth: usize, schemas: &SchemaRegistry, ) -> Result<DecisionResult, DecisionError>
pub fn evaluate_with( &self, input: &OrchestrationValue, strategy: ConflictStrategy, ) -> Result<DecisionResult, DecisionError>
pub fn evaluate_with_budget( &self, input: &OrchestrationValue, strategy: ConflictStrategy, max_predicate_nodes: usize, max_predicate_depth: usize, ) -> Result<DecisionResult, DecisionError>
pub fn record( &self, input: &OrchestrationValue, strategy: ConflictStrategy, ) -> Result<DecisionRecord, DecisionError>
pub fn record_with_registry( &self, input: &OrchestrationValue, strategy: ConflictStrategy, schemas: &SchemaRegistry, ) -> Result<DecisionRecord, DecisionError>
pub fn replay( &self, record: &DecisionRecord, strategy: ConflictStrategy, ) -> Result<DecisionResult, DecisionError>
pub fn replay_with_registry( &self, record: &DecisionRecord, strategy: ConflictStrategy, schemas: &SchemaRegistry, ) -> Result<DecisionResult, DecisionError>
pub fn shadow_evaluate( &self, candidate: &Self, input: &OrchestrationValue, strategy: ConflictStrategy, ) -> Result<ShadowEvaluation, DecisionError>
pub fn shadow_with_registry( &self, candidate: &Self, input: &OrchestrationValue, strategy: ConflictStrategy, schemas: &SchemaRegistry, ) -> Result<ShadowEvaluation, DecisionError>
pub fn validate(&self) -> Result<(), DecisionError>
pub fn validate_with_registry(&self, schemas: &SchemaRegistry) -> Result<(), DecisionError>
```

### parrot_orchestration_fsm_adapter::FsmBackend

```rust
async fn execute(&self, request: FsmRequest) -> Result<FsmResponse, FsmAdapterError>
async fn load_temporal(&self, request: FsmRequest) -> Result<FsmResponse, FsmAdapterError>
async fn reconcile( &self, _request: &FsmRequest, ) -> Result<Option<FsmResponse>, FsmAdapterError>
```

### parrot_orchestration_scheme_api::wire::SchemeWireEnvelope

```rust
pub fn decode(frame: &[u8], expected_flow: u64) -> Result<Self, WireError>
pub fn encode(&self) -> Result<Vec<u8>, WireError>
pub fn new(header: SchemeHeader, payload: Vec<u8>) -> Result<Self, WireError>
```

### parrot_orchestration_scheme_adapter::ResidentSchemeNode

```rust
pub fn actor(&self) -> &Arc<tokio::sync::Mutex<SchemeActor>>
pub fn from_shared_actor(actor: Arc<tokio::sync::Mutex<SchemeActor>>) -> Self
pub fn new(actor: SchemeActor) -> Self
pub fn with_projection(mut self, input: SchemeProjection, output: SchemeProjection) -> Self
receipt_binding!(ResidentSchemeNode)
receipt_binding!(ResidentSchemeNode)
```

## 值、Schema 和决策输入

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_GUIDE.md)。

使用严格部署时，由受信宿主构造 `DeploymentCatalog::default()`，按类型和版本调用 `register_executor`。NodeContract 需指定实现标识、输入输出与配置 Schema、执行方式、能力及副作用类型。图节点使用 `with_retry_policy` 明确相同的 effect。对 Workflow 按 `definition.lower()?` 的结果调用 `register_flow`，再将 `catalog.into_registry()` 传给 WorkflowRuntime::new。未登记版本不会退回旧执行器。轻量内存例程仍可用 NodeRegistry::default()。 〔[T37-03.44](../../docs/progress/evidence/orchestration-deployment-0df87959.json)〕

写节点使用带检查点的运行入口并实现 `interrupted_operation_id`，同批操作号必须不同。旧运行保留旧部署直到结算完成，禁止删除摘要强行恢复。

Rust 使用 `edge.with_priority(5)`，Scheme 使用 `("payment" "ship" "priority" 5 "event-accepted" "paid")`。同源的显式值不可重复。所有命中边都保留，单选决策请交由 Decision。启用后按优先级从小到大派发，同级按目标节点 ID，汇合输入同级按来源节点 ID。并行时可以先完成低优先级工作。 〔[T37-03.43](../../docs/progress/evidence/orchestration-edge-priority-6c018f51.json)〕

对运行状态分支可用 `TransitionCondition::StateExists { path: "/order/id".into() }`。只在当前步骤已收款时继续可用 `TransitionCondition::EventAccepted { event_type: "paid".into() }`。将它连接到 WaitEvent 出边，收件箱需核对租户、事件名、关联键和认领有效期。恢复时先通过 AcceptExternalEvent 接纳，再用对应步骤的操作号和匹配载荷 Resolve。事件名称匹配大小写，输出值本身不能证明接纳。 〔[T37-03.42](../../docs/progress/evidence/orchestration-branch-conditions-489a28d0.json)〕

并行运行返回 Unknown 时，先按操作号向业务系统查证。即使付款成功，另一个节点也可能
已经违反输出约束。提交对账结果后若收到 InvalidOutput，请读取失败节点并检查 Schema。
避免重发整笔付款。参见[并行故障用例](../../docs/progress/evidence/orchestration-runtime-terminal-eae8bb97.json)。

节点统一接收 `OrchestrationValue`。`MediaValue` 支持内联字节、外部 URI 和 tenant-scoped 持久引用，文本、音频、图片、视频不需要为每种类型建立新的节点协议。三种来源必须显式 tagged，不能互相猜测。

```rust
let image = OrchestrationValue::Media(MediaValue {
    media_type: "image/png".into(),
    uri: None,
    bytes: Some(png_bytes),
    reference: None,
    metadata: BTreeMap::new(),
});
let result = runtime.run("image-run", image).await?;
```

输入和输出 Schema 可以来自 Scheme datum，也可以使用兼容交换的 JSON Schema 子集。Scheme datum 是第一性来源。JSON 投影支持 `type`、`properties`、`required`、`items`、`additionalProperties`、`enum`、`minimum`、`maximum` 和 `minLength`。

使用 `SchemeSchema::compile` 读取单个数据表达式，或将 VM 返回的 Datum 传给 `SchemeSchema::from_datum`。
支持 any、bool、integer、float、number、text、bytes、list、one-of、record、media 和 null。media 和 null 可嵌入记录、列表或联合类型。
record 要求字段齐全，拒绝多余或重复字段。将编译结果注册、冻结后传给运行时。
裸 `SchemaDescriptor::scheme` 只保存源，直接 validate 会返回 Unbound。恢复时重新装载受信注册表。
参见[订单约束示例](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md#用-scheme-定义订单约束)。

### Decision

对可缺失的风险字段，使用 `predicate.evaluate_truth(&input, 4096, 128)?` 区分三种结果。显式判断缺失使用 Not(Exists)。Not(Equals) 在缺失时仍是 Unknown，只有 True 才命中。默认输出应按业务设为复核或拒绝。升级前隔离仍使用旧缓存的实例，重放不一致时保留旧记录供审计。 〔[T37-10.47](../../docs/progress/evidence/orchestration-predicate-truth-a0656312.json)〕

Decision 应用提供版本化 `RuleSet`、路径谓词、默认结果和解释。相同输入与策略版本会得到相同的规则命中顺序。冲突可以选择最高优先级、首个命中、收集所有结果或同优先级报错。受限谓词还支持数值比较、`in`、`contains`、`starts_with` 和长度判断，`RuleSet::canonical_digest` 可用于策略审计和 replay admission。`DecisionPolicyRegistry` 负责 Draft、Canary、Active 和 Retired 的显式版本登记，不会隐式替换正在运行的策略。

```rust
let result = rules.evaluate_with(&input, ConflictStrategy::ErrorOnTie)?;
assert_eq!(result.explanation.policy_version, "2026-12");
```

Decision 节点通过 `DecisionNodeExecutor` 注册到通用 `NodeRegistry`，不会把 Provider、网络或隐式副作用带进规则执行。需要读取外部事实时，通过 `ProviderFactGateway` 包装 `McpFactProvider`，让 MCP 调用停留在 Agent adapter 边界。

节点执行会先检查运行时取消句柄和父级 deadline。取消在求值前到达时直接返回
`NodeError::Cancelled`。父 deadline 已过期时返回稳定 operation id 的 `Unknown` 检查点，
恢复逻辑可以对账而不会重新执行一个已经失去时效的决策。

Decision 组件按职责拆分。输入适配器固定租户、Trace、媒体引用和事件上下文，并生成稳定输入摘要。Fact/Feature Snapshot 固定特征来源和版本，使用 snapshot id、digest 和同 id CAS 防止恢复时事实漂移。RuleSet 与 DecisionTable 只描述策略，Expression Evaluator 受节点数、深度、时间和取消预算限制。Conflict Resolver 负责 FirstMatch、优先级、Collect、Deny/Permit override 和 ErrorOnTie。结果包含 decision、actions、obligations、risk、confidence、explanation 和 Unknown。动作是可审计提案，GovernancePolicy 可按动作类型和风险返回 Allow、RequireApproval 或 Deny。纯内存结果缓存的键必须包含租户、策略版本、输入摘要和 snapshot 摘要，过期结果不能复用。

开发或单机 durable profile 可以把 `InMemoryDecisionCache` / `InMemoryFactSnapshotStore` 替换为 `FileDecisionCache` / `FileFactSnapshotStore`。外部事实额外通过 `FactCache` 注入，默认是 `InMemoryFactCache`，需要重启恢复时使用 `FileFactCache::new_in_namespace` 并通过 `ProviderFactGateway::with_cache` 配置。文件实现以 namespace 隔离目录，使用 fsync+rename 和每键 lock，进程重启后仍能恢复缓存和事实快照。事实缓存键包含 tenant、provider、fact name、required capability 和 idempotency key，deadline、request id 和逻辑时间不会造成跨请求错误复用。大规模异步服务应把同步文件 API 放入专用 blocking pool。数据库或公司 Durable Service 接入时必须保留同一 CAS、digest、过期和版本失效语义。

灰度版本使用 `PolicyRollout`，多 arm 实验使用 `DecisionExperiment`。两者都只做稳定、可重放
的版本选择。新旧策略并行比较使用 `RuleSet::shadow_evaluate`，该接口是只读的，不会执行
`ActionProposal`。实验曝光统计、自动 promotion 和服务健康检查由部署层持久化，不能隐式改变
已经开始的 run 的 policy version。

### MCP 外部事实

`McpFactProvider` 复用 Agent 的 `McpSession` 和 transport，不创建第二套 MCP client。先初始化并协商工具能力，再把 `FactRequest.fact_name` 作为工具名调用。请求身份、deadline、required capability 和幂等键作为结构化参数传递。`ToolResult.structured` 直接转换为 `OrchestrationValue`，无 structured 结果时才从 `ContentPart` 做显式回退。MCP 断连、写调用丢回复、超时、取消和协议错误都保留 Unknown reason，不能用默认值继续做策略判断。

对接标准服务选 `StreamableHttpTransport::new(endpoint, token)` 或 `JsonRpcStdioTransport::spawn(program, args)`。旧 `HttpTransport` 与 `StdioTransport` 只用于 Parrot 枚举格式。远端采样和交互确认须安装 `McpPeerHandler`，宿主负责授权。工具回执丢失时先检查状态，不能直接重新调用。

普通缓存用于可重读事实。服务端能按操作号去重并提供独立只读工具时，选择 `McpFactProvider::with_durable_recovery`。它绕开网关缓存，先查持久事件，再决定派发、查询还是重放。详见[故障恢复表](../../docs/PARROT_DECISION_ENGINE.md#工具回执与故障恢复)。独立工程覆盖本机 HTTP 断线与跨进程恢复，生产认证和多主机仍须另验。

评分和概率属于不同输出字段。`ScorePolicy` 会拒绝非有限分数、越界概率和非有限阈值，并在 `ErrorOnTie` 下显式报告并列冲突。一次性概率策略通过 `DecisionProbabilityBackend` 复用 FSM 的 seed、样本预算、校准和 replay，adapter 会校验 backend 返回的 seed、样本数和 replay digest。多步状态、belief、窗口、冷却和状态迁移使用 FSM。需要把 TemporalState 直接存入 FSM 实例时使用 `FsmTemporalStateBridge` 和异步 `AsyncTemporalStateStore`。长等待、人工审批和补偿使用 Workflow。外部事实通过受控 Provider/MCP gateway 获取，每次调用都带 capability、deadline、幂等键、预算和 Unknown 语义。

概率调用的样本上限取请求上限和当前编排预算剩余值中的较小者。父 deadline 已过期时在
FSM backend admission 前返回非重试 Unknown，backend 不会执行。长时间 FSM 操作使用
`DurableFsmBackend::with_lease_ttl_ms`，由同一 fencing token 做半 TTL 续租和提交前 renew，
续租失败保持 Unknown 并进入 reconciliation。

生产 Decision 还必须启用 feature snapshot、策略 promotion/rollback、canary/experiment 分桶、shadow evaluation、纯函数缓存、敏感字段脱敏、审计事件和指标。审计 exporter 使用 `DecisionAuditCursorStore` 做 cursor CAS，发布失败不推进，publisher 以 event id 幂等。单机部署可以使用 `FileDecisionAuditPublisher` 和 `FileDecisionAuditCursorStore`，它们支持 fsync、原子 rename、带 owner PID/token 的 stale-lock fencing、重启恢复和冲突拒绝。多主机部署必须替换为具备持久唯一约束和 fencing 的公司 Durable Service 或数据库适配器。没有实现和成功证据的组件保持“已实现待验证”，不能用一条规则单测代表整个 Decision 生产完成。

审计归档可以使用 `FileDecisionAuditArchive` 作为单机 reference backend。它接收签名后的脱敏
`DecisionAuditArchiveRecord`，生成带 checksum 的不可变 segment，并支持重启后的校验和同内容
幂等重试。生产环境需要把相同 manifest/checksum 契约接到公司对象存储或 Durable Service，
再补齐 KMS/HSM、跨主机复制、法律保留和 retention 删除证据。归档成功前不得推进外部
清理游标，归档写入结果未知时按 event id 只读对账。

同机多进程可使用 `DurableDecisionAuditPublisher` 和 `DurableDecisionAuditCursorStore`。副本共享订阅 ID，不同下游独立设置。参见[订阅、对账与重放步骤](../../docs/PARROT_DECISION_ENGINE.md#服务端游标与中断恢复)。

## 宿主和编排接口

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_GUIDE.md)。

原生进程使用 `parrot-orchestration-scheme-ffi/include/parrot_orch.h` 和对应动态库。运行前校验 ABI 版本 2。先建立可信宿主，再逐次创建运行。只在 Tokio 之外调用阻塞的 `run_start`，只读查询可从另一线程完成。宿主的租户、能力和源码不接受运行数据覆盖。回调内复制需要留用的字节，错误缓冲区用原始指针和长度释放一次。关闭句柄会请求取消，回收回调上下文前还要等待调用线程退出。示例见[原生消费教程](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md#从-c-调用-scheme-节点)。

默认宿主 `PortableV1` 只接受受限的值集合。要传递精确有理数，创建宿主时指定
`HostOptions::default().with_protocol_profile(ProtocolProfile::PortableSExpr1)`，
并让宿主存活至调用结束。节点两端选择 `SchemeProjection::PortableDatum`，将 Schema 设置为允许 Bytes。
普通 Bytes 不会自动解析。请用 `encode_portable_datum` 和 `decode_portable_datum` 显式转换。

`parrot-orchestration-scheme-api` 不依赖 Scheme VM。它固定 Run、NodeContext、调用 ID、
flow version、tenant、deadline、capability、budget、错误、事件和异步 Procedure 语义。
它不定义第二套 Datum，也不负责 VM 生命周期。

生产 Rust 端使用目标中的 `parrot-orchestration-scheme-adapter`，由它复用仓库现有
`interop/scheme` 的 `parrot_scheme::Datum`、`HostReference`、`CapabilityRegistry`、
`PendingToken`、`SharedTemplate` 和 resident `SchemeActor`。当前 `InlineSchemeHost` 只是
兼容迁移层。仅旧代码启用 `compatibility`。它把 Run 绑定到
`application_id`、Flow version、输入、capability 和 budget，支持重复 Run 的稳定结果重放，
并保留 `RunStarted`、编排事件、`RunCompleted` 或 `RunFailed`。并发使用同一个 Run ID 会被拒绝，
取消会先查找 Procedure 调用，再传播到整个 Run。请求 budget 只能收窄 Flow policy，不能扩权。

```rust
let host = InlineSchemeHost::new(runtime, allowed_capabilities);
host.create_run("orders", "run-1", input_datum.clone()).await?;
let reply = host.run(SchemeRunRequest {
    application_id: "orders".into(),
    tenant_id: "tenant".into(),
    run_id: "run-1".into(),
    input: input_datum,
    trace: Default::default(),
    deadline_unix_ms: None,
    flow_version: 1,
    capabilities,
    budget: BudgetSnapshot::new(100, 30_000),
}).await?;
let events = host.observe_run("run-1").await?;
```

新接口通过 `SchemeControl` 在 canonical Registry 注册独立服务。Rust 宿主选择部署的图和 Runtime，
Scheme 可以创建运行、查询状态和事件、暂停、恢复、取消和对账。
使用 `SchemeGraphHost::new` 为租户选择运行环境、授权模板和版本数量上限。
用 `bind_deploy` 授予部署服务，用 `bind_operation` 分别授予查询、启动等操作。
部署只允许引用模板中的节点。请仅提供允许自由组合的节点，强制审批等顺序约束需要额外策略校验。
要跨进程保留目录，在注册服务前执行
`graph.with_durable_catalog(release, events, checkpoints, idempotency).await?`。
三个存储分别要求原子条件追加、租户绑定与检查点 CAS、幂等租约。文件模式可传入同一
`Arc<FileDurableServiceStore>` 的三个克隆。使用受信部署系统提供的不可变 release，
覆盖执行器和冻结 Schema 注册表。重新打开时须使用相同策略与后端命名空间。
策略变化会拒绝旧目录，请先迁移或隔离新版本。初次租约要长于首次续租间隔，默认间隔 30 秒。
部署返回 OutcomeUnknown 后使用同一版本和原定义对账，切勿改用新版本避开已有操作。

若启动回执丢失，保留租户、主体、逻辑运行号、幂等键及原业务请求。先查检查点，在原租约
失效后重试。成功检查点可恢复为 completed。旧版本缺少 `start_digest` 时拒绝自动重放，
请先核实历史请求及结果。升级 Rust 消费者时，手工构造 `RunAdmission` 的代码需要设置新增字段，
旧记录用 None。穷举匹配 EventKind 的代码还要处理 GraphDeployed、CommandClaimed 和 CommandSettled。

持久 Scheme 目录自动启用命令日志。普通 Rust 宿主可调用
`plane.with_command_journal(events, "orders-policy-v1")?`，搭配共享检查点与幂等存储。
同一命令号重放最初的 accepted，使用 inspect 读取当前状态。仅在确认原运行完成、需要核验
业务回执时使用新命令号并保持原运行号和幂等键。收到 OutcomeUnknown 时先对账，避免盲目重发。
策略或权限变化后更新版本，旧策略回执将拒绝重放。
见[订单脚本与控制操作](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md#从-scheme-启动订单流程并对账)。
`parrot-scheme-rust` 负责 VM，`interop/scheme` 负责 canonical host/runtime，
编排仓库不复制 VM、HostReference、PendingToken 或 resident runtime。Procedure 的异步调用
必须使用 bounded continuation queue，不能为每个调用创建新的 Tokio runtime 或 OS thread。

需要 stateful Scheme VM 时，直接把 canonical `SchemeActor` 包装成 `ResidentSchemeNode`。
节点通过 `Command::Deliver` 传递 `Datum`。等待锁时取消或超时不会触碰正在工作的 VM。
投递中断后，宿主会撤销该 VM 的能力并丢弃 VM。固定节点需替换实例，使用
`RestartableSchemeNode` 时先检查 `is_running().await`，确认业务结果再显式
`restart().await`。新 VM 不会自动重放消息。外部回调只可通过
`complete_pending`/`fail_pending` 完成仍有效的 canonical `PendingToken`。

新调用的 Unknown 对账键是 `run_id:step_id`，重启和重试都不改变它。旧版 resident
检查点可能已保存带代次的键。对这些记录按原键查询和解决，保留原始审计值。
不要按冒号截断键，step id 本身也可以包含冒号。升级时先清点并对账未决操作，
禁止将旧操作换键重发。

异步操作若需要跨进程恢复，先创建 `SchemeContinuationRecord` 并写入
`SchemeContinuationStore`。不要尝试序列化 `PendingToken`，它只在创建它的 VM、fiber 和
generation 内有效。外部回调使用版本 CAS 将 record 解析为 `Completed`、`Failed`、
`Cancelled` 或 `Unknown`。v2 的业务 Unknown 留给宿主对账，其他终态按投影发布。进程重启
后读取 record，校验 procedure/flow、payload digest、租户、deadline、预算和 capability，
再调用 `replay_stored_continuation`，旧版 v1 可用 `replay_continuation`。文件 store 使用带 owner pid/token
的 stale-lock 回收，仍存活的 owner 不会被时间阈值误抢占，析构也不会删除新 owner 的 lock。
它只提供单机恢复，生产多主机应注入公司 Durable Service。

服务模式下，给 `DurableServiceClient` 绑定 application/runtime/tenant，run 置空以允许独立流。
将客户端包装为 Arc，传给 `DurableSchemeContinuationStore::new`，第二个参数使用含实际业务
run 的完整命名空间。保留 create 使用的原始记录，使用 `resolve_pending_with_store` 回调。
遇到 `SchemeContinuationError::Unknown` 按 continuation id 重新 load，核对业务身份和终态。
操作仍挂起时禁止盲重发。参考工程只在回环地址使用明文 TCP，生产需认证传输。

推荐新建操作使用 v2。先调用 `SchemeContinuationAdmission::new` 固定父预算、有效权限和
流程、过程版本与源码。用 `SchemeContinuationAdmission::digest` 计算规范输入摘要，
再调用 `SchemeContinuationRecord::pending_bound`。生产宿主应把授权配置和有效截止时间存入
独立受信检查点。VM token、HostReference 和能力句柄只能留在各自宿主中。

离线审核时先对照收据 `inputs` 内的 SHA-256 核实启动收据、容器终态、原始日志和审计脚本。再按[教程](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md#复算-linux-长稳结果)运行。退出码 2 表示尚在运行，1 表示证据无效，0 表示该次运行通过。 〔[T37-09.33](../../docs/progress/evidence/orchestration-linux-soak-final-4d70c0c2-20261229.json)〕

从报告 stages 读取对应的复算命令。每个提交使用自己的启动记录、退出状态和原始日志。只有退出码 0、运行完整且样本逐项一致时才采信最终结果。 〔[T37-09.160](../../docs/progress/evidence/orchestration-linux-soak-pair-20261230.json)〕

运行 python3 -B docs/conformance/test_orchestration_soak.py 检查故障测试清单。使用启动报告中的容器身份和时间复核后续日志。 〔[T37-09.161](../../docs/progress/evidence/orchestration-linux-soak-start-d6b60963.json)〕

通过报告中的 revision 对照候选。Windows 原生结果以对应作业中实际运行步骤为准，跳过的矩阵步骤不计入验收。 〔[T37-09.162](../../docs/progress/evidence/orchestration-windows-cross-d6b60963.json)〕

从没有相邻 parrot-scheme-rust 的干净 Git 副本运行 `python3.12 -B scripts/check_orchestration_scheme_consumer.py --profile debug --features default --output "$(mktemp -d)/consumer"`。产物 consumer.json 绑定源码提交、锁文件、可执行文件和测试清单，consumer.tests 与 consumer.log 供复核。 〔[T37-09.163](../../docs/progress/evidence/orchestration-scheme-isolation-76b3c933.json)〕

用 SchemeActorConfig.default_timeout 设置单次执行期限。父期限到达后按原操作号查账，不得复用部分执行的 VM。 〔[T37-09.164](../../docs/progress/evidence/orchestration-resident-time-e7fe8f86.json)〕

对外部副作用统一使用 `dispatch_once`，仅对受信服务开启 `scheme.continuation` 的 `read`、`resolve`、`dispatch` 权限，登记另需 `create`。业务回调向下游传递同一 `operation_id` 并遵守剩余时间。若领取或结果不明，先读取等待记录，随后查验业务凭证。禁止更换操作号自动重发。普通 `commit_continuation` 仍仅适用于已有结果的提交。 〔[T37-09.87](../../docs/progress/evidence/orchestration-scheme-dispatch-c7c244ee.json)〕

历史用例验证了双机接管和独立业务账本。 〔[T37-09.88](../../docs/progress/evidence/orchestration-scheme-dispatch-handoff-7972de14.json)〕

调整 Rust 测试目标后用 `python3 apps/websearch/source_bundle.py --check` 和 `test_source_download.py` 验收。导出清单应覆盖显式测试入口。 〔[T37-09.99](../../docs/progress/evidence/orchestration-workspace-source-8e524b68.json)〕

用 `make build-crawler-business` 重建后核对 `git diff --exit-code HEAD -- apps/crawler-lab/wasm/crawler-hub.wasm`。 〔[T37-09.100](../../docs/progress/evidence/orchestration-gateway-wasm-4657e65e.json)〕

macOS 文件名返回 EILSEQ 时使用包含空格和中文的目录。进程参数必须完整保留原始 0xff 字节。其他错误照常上报。 〔[T37-09.111](../../docs/progress/evidence/orchestration-matrix-path-b43b3d32.json)〕

执行 `make build-jvm` 准备网关后打包 crawler-lab 组件，检查 `crawler.search.SearchComponent` 实现网关的 `ComponentSpi` 并包含许可证。 〔[T37-09.110](../../docs/progress/evidence/orchestration-jvm-jar-5ec23837.json)〕

复验子实例失败可运行 `cargo test --locked -p parrot-actor --lib thread::child_instance::error_contracts::`，再增加 `--features parrot_envelope_legacy` 对照。 〔[T37-09.109](../../docs/progress/evidence/orchestration-child-error-e64ce3de.json)〕

离线打包检查要从临时 Cargo 索引排除所有候选包，保留锁定的外部依赖。已发布版本的升级和回滚使用另一个缓存。 〔[T37-09.108](../../docs/progress/evidence/orchestration-offline-macros-61129358.json)〕

遇到回执丢失，先区分请求是否到达和是否已执行。测试记录目标退出码、耗时与两个调用计数，业务终态以查账结果为准。 〔[T37-09.107](../../docs/progress/evidence/orchestration-process-receipt-e772694d.json)〕

收到 `Fenced` 时重新读取领取状态。定时器 ack、nack 和幂等结果写入均可能因文件同步期间到期而被拒绝。续租也必须在原到期前完成替换前检查。 〔[T37-09.106](../../docs/progress/evidence/orchestration-file-write-fencing-38e542b5.json)〕

使用默认消息封装及 parrot_envelope_legacy 复验首次初始化失败。失败时检查实际响应、构造次数、初始化次数及回收次数。 〔[T37-09.105](../../docs/progress/evidence/orchestration-actor-init-960aec71.json)〕

通过 `python3 -B tools/orchestration_scheme_mtls.py --local-only --read-expiry` 验证创建、完成和取消。测试数据库只监听临时 Unix 套接字。 〔[T37-09.104](../../docs/progress/evidence/orchestration-scheme-expiry-client-886da0e3.json)〕

新登记已完成 CAS 后如果无法确认，保存 Unknown 中的请求号。使用可信作用域和原续跑标识复核，禁止按拒绝处理或创建替代操作。 〔[T37-09.103](../../docs/progress/evidence/orchestration-scheme-pg-expiry-6f4b549d.json)〕

给 read 单独设定有效期时，提交前后均需保留它。写后失去权限的请求保留请求号并返回 Unknown。恢复授权后先核对原记录，避免重复派发。 〔[T37-09.102](../../docs/progress/evidence/orchestration-scheme-read-expiry-ead4f788.json)〕

与本轮 CI 对齐时运行 `PARROT_MIRI_TOOLCHAIN=nightly-2026-12-15 ./scripts/miri.sh`。独立脚本未指定变量时仍使用本地 nightly。 〔[T37-09.101](../../docs/progress/evidence/orchestration-miri-toolchain-bd754033.json)〕

运行 `sh integration/parrot-scheme-rust-orchestration/native/check.sh`，核对普通线程和 512 KiB 调用线程。 〔[T37-09.97](../../docs/progress/evidence/orchestration-native-stack-21301f16.json)〕

运行 `python3.12 -B scripts/check_api_packages.py --runtime standard --profile debug --output <仓库外新文件>` 检查旧消费者升级与回滚。 〔[T37-09.98](../../docs/progress/evidence/orchestration-cold-packages-21301f16.json)〕

Windows 文件替换持续失败会返回最后的系统错误。先核查目录权限和文件占用，保留原检查点。 〔[T37-05.73](../../docs/progress/evidence/orchestration-durable-replace-e47a63f0.json)〕

运行 `cargo test --locked --manifest-path integration/parrot-actor-orchestration/Cargo.toml`，从失败输出区分回执丢失、超时和重试结果。 〔[T37-04.22](../../docs/progress/evidence/orchestration-actor-stream-e36e662f.json)〕

为持久 Tell 选用实现 `commit_with_validity` 的原子存储。仅实现 `commit` 的自定义存储会拒绝限时写入。未知结果须查询原业务账本，不能重新派发。 〔[T37-04.23](../../docs/progress/evidence/orchestration-actor-tell-deadline-ef0c93cb.json)〕

持久流的两端都需要支持 `commit_with_validity` 的原子存储。接收端以毫秒计算会话上限，小于一毫秒时不开放会话。调用中断且预留状态不明时按原操作号查询。 〔[T37-04.24](../../docs/progress/evidence/orchestration-actor-stream-admission-a1898210.json)〕

ShardHostPolicy 支持显式安装策略。旧入口使用已有默认值。哈希环点数仅在全族协调排空后统一变更。 〔[T37-04.25](../../docs/progress/evidence/orchestration-shard-policy-a7be4e13.json)〕

独立调用应传入 `BudgetSnapshot::new(steps, max_ms)` 并保留已用时间。显式零预算不派发。仅为兼容旧独立调用保留全零默认快照，通用 Runtime 仍拒绝零预算。超时后使用原操作号对账。 〔[T37-04.26](../../docs/progress/evidence/orchestration-actor-budget-5e5427d2.json)〕

用 `ActorAttemptPolicy::new(cleanup)?.with_max_inflight(limit)?` 配置，调用 `with_confirmed_cancellation(policy)`。默认最多 256 项，共享同一策略克隆。调用必须有期限。只适用独立 Ask 或 Tell。旧通知仍兼容，显式旧回执提供者、持久 Tell 和流组合会拒绝。 〔[T37-04.28](../../docs/progress/evidence/orchestration-actor-attempt-2acb27b6.json)〕

分片策略首选 [Scheme 配置](../../docs/PARROT_DISTRIBUTED_IMPLEMENTATION_PLAN.md#31-当前可用的配置)。显式启用 `parrot-node/scheme`，在安装前用 `ShardHostPolicy::from_scheme`、`from_sexp` 或 `from_scheme_datum`，默认 Actor 构建保持独立。 〔[T37-04.27](../../docs/progress/evidence/orchestration-shard-scheme-c4a7df5b.json)〕

处理跨进程并发时，沿用原操作号查账。若已取消或完成，读取版本 2 的终态，避免再次调用业务。若权限已撤销，停止恢复。生产业务服务仍需在写入时校验权限和操作号。 〔[T37-09.96](../../docs/progress/evidence/orchestration-scheme-grant-6202635d.json)〕

在受控切换中，即使记录能恢复，也要拒绝已退役的身份。撤权或更换策略版本后，先核对当前许可再决定后续操作。 〔[T37-09.95](../../docs/progress/evidence/orchestration-scheme-recheck-584f5e2d.json)〕

授权期间出现取消或完成时，已获派发权的 `dispatch_once` 不再提交业务，返回带原操作号的 `OutcomeUnknown`。用原路由 `reconcile_dispatch` 读取已持久化的终态。授权不足时拒绝返回结果。禁止以重建 VM 的方式再次提交。 〔[T37-09.94](../../docs/progress/evidence/orchestration-scheme-callback-452db98f.json)〕

为 CapabilityAuthority 提供非阻塞的 current 实现。单次查询达到五秒后返回的策略会被拒绝。同步阻塞仍会占用执行线程，宿主应设置底层 I/O 超时。 〔[T37-09.159](../../docs/progress/evidence/orchestration-scheme-grant-timeout-92a6122a.json)〕

遇到 PostgreSQL 提交结果未知时，使用原操作号核查独立业务账本和 Journal。查不到业务回执时维持 Pending 并保留独占领取，禁止重新派发。若业务回执与原作用域、等待记录和授权均匹配，且 Journal 仍为版本 1，则按原版本写入终态。若终态已经落盘，直接读取版本 2。切换前必须隔离旧主，避免两个可写实例同时接受请求。 〔[T37-09.93](../../docs/progress/evidence/orchestration-scheme-commit-88348316.json)〕

处理 Scheme 操作时，先确认旧主已停止且备库可写，再重连 Journal 和业务服务。按原操作号查询回执。领取确认丢失且无业务回执时保留 Pending，交给后续对账。业务已提交时只补缺失的终态。终态确认丢失时直接读回原结果。不要重发业务请求。 〔[T37-09.92](../../docs/progress/evidence/orchestration-scheme-replica-564e19e4.json)〕

服务存活时也可能只有一个派发方无法访问账本。保留原操作号及领取记录，使用独立通路查询。若查无回执，继续保留 Pending。若账本已有提交，按原记录恢复。旧工作者重连后应读到相同版本，遇到过期写入冲突时重新读取，禁止按新操作号重试。 〔[T37-09.91](../../docs/progress/evidence/orchestration-scheme-partition-4e1e737e.json)〕

先区分 Journal 不可达与账本不可达。前者需要恢复服务后重新校验路由和授权，后者需要保持已领取状态并按原操作号只读查询。业务记录为零且已经领取时，不自动释放领取权。记录存在时校验作用域和完整等待记录，再提交已有回执。 〔[T37-09.90](../../docs/progress/evidence/orchestration-scheme-service-crash-9e4fbce4.json)〕

生产宿主应通过 `reconcile_dispatch` 只读查账。原策略须预先授予 `scheme.continuation` 对目标过程的 `read`、`resolve`、`reconcile` 权限。派发另需 `dispatch`。旧路由不自动扩权，也不能通过改写策略快照重新授权。对历史待核业务使用受审计的独立核对流程，禁止重新派发。已有 Unknown 终态保留，不就地改写。 〔[T37-09.89](../../docs/progress/evidence/orchestration-scheme-reconcile-f30656a5.json)〕

Windows 本机需 x64 MSVC Rust、Visual Studio C++ 工具、Windows SDK、Clang、Python 及 Git Bash。在仓库根目录的 Git Bash 中执行 `CC=clang sh integration/parrot-scheme-rust-orchestration/native/check.sh`。脚本使用 Cargo 报告的输出目录，并复制对应 DLL 到临时程序目录。编译失败先检查导入库，执行失败再核对 DLL 搜索路径、回调状态和线程退出码。 〔[T37-09.86](../../docs/progress/evidence/orchestration-windows-consumers-2bc5a5a2.json)〕

启用 `durable-service` 后先停止旧写者。下列两行分别适用于首次登记和进程重启。仅受信宿主能读取登记存储。 〔[T37-09.85](../../docs/progress/evidence/orchestration-scheme-route-b9d4ccad.json)〕

```rust,ignore
let service = SchemeContinuationService::provision(
    journal.clone(), pending, authority.clone(), revision, capabilities,
).await?;
// On restart use the continuation ID from the trusted parent checkpoint.
let restored = SchemeContinuationService::restore(journal, &id, authority).await?;
```

登记返回 Unknown 时先恢复原路由。确认缺失后才可用原记录重新登记。授权失效时停止恢复。不要把原始事件服务暴露给同一客户端。

在受信 RPC 入口启用按过程授权。`capabilities` 须与挂起记录中的权限摘要匹配。数值 `revision` 由宿主在挂起时从受信授权源获取并随业务检查点另存，恢复时不得用最新修订号替代。需要 `scheme.continuation` 的 `read` 和对应写操作权限，资源为 `expected.procedure`。 〔[T37-09.84](../../docs/progress/evidence/orchestration-scheme-live-1794ee7a.json)〕

```rust,ignore
let service = SchemeContinuationService::new(journal, expected)?
    .with_live_authority(authority, revision, capabilities)?;
```

授权源可复用 Runtime 已部署的 `CapabilityAuthority`。授权被拒绝时保留挂起状态。提交确认属于 Unknown 时先由有权限的宿主查验原记录。服务端仍须验证请求身份。

启用 adapter 的 `durable-service` 特性，使用 `SchemeContinuationService::new(journal, expected)`
构建受限服务端。远端 worker 在发起前调用 `authorize_dispatch`，用返回值限制宿主等待时间，
完成后调用 `commit_continuation`。新 VM 使用受信 Pending 和本地新 token 进行恢复。
`Fenced` 表示请求被服务拒绝，`OutcomeUnknown` 表示业务结果需单独对账。两者均禁止盲重试。
操作示例见[教程第 11 节](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md#11-scheme-宿主和-rust-procedure)。
两机交接使用[独立工程的测试步骤](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md#双机恢复-scheme-等待点)。必须从受信配置重建预期请求，再加载远端终态。一次 token 发布成功不能证明另一台恢复主机已失去执行权。

Scheme 节点的错误分类有固定合同。canonical `OutcomeUnknown`、deadline 和
`ErrorKind::HostTimeout` 产生 `NodeOutcome::Unknown`，且 operation id 为稳定的
`run_id:step_id`。取消句柄以及 VM 的 `Cancelled`/`Interrupted` 产生
`NodeError::Cancelled`，不会被 Runtime 当作可重试执行错误。revoked、capability、转换、
编译和其它 host/VM 错误产生 `NodeError::NonRetryable`。Resident actor 的失败回复沿用
同一规则，Busy/Waiting 仍然是 Unknown。适配器通过 canonical error 类型判断，应用不能
依赖错误消息文本。

## 外部对账与费用确认

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_GUIDE.md)。

`IdempotencyStore::put` 等锁后若原领取已过期，PostgreSQL 返回 `Fenced`。查询原键并核对业务回执，未确认外部结果时保持 Unknown。进程接管应使用 `claim_lease`，不能用按键 API 区分两个旧客户端。 〔[T37-05.79](../../docs/progress/evidence/orchestration-postgres-idempotency-626525e0.json)〕

跨进程或可接管的任务用 `claim_lease(key)` 获取令牌，完成时调用 `put_lease(&lease, result)`。`Fenced` 表示当前调用缺少有效所有权，应停止写入并查原操作。`Conflict` 表示同键已有不同结果。升级前先停掉旧写入进程，未标记的历史文件按令牌租约处理，遗留任务等待过期后重新领取并核对原操作。 〔[T37-05.78](../../docs/progress/evidence/orchestration-idempotency-fencing-78ab8804.json)〕

遇到 `business source inputs changed` 时先核对错误列出的源文件。构建清单也覆盖 `parrot-app` 的测试文件。在相同检出版本和 profile 下执行 `make prepare-workspace-tests`，再运行 `cargo test --locked -p crawler-lab --test component_business`。保留失败记录，完整工作区验收需要重新运行全部目标。 〔[T37-09.132](../../docs/progress/evidence/orchestration-workspace-otlp-4f34908a.json)〕

执行 `cargo run --locked -p parrot-orchestration-runtime --example orchestration_showcase`。运行全仓测试前应重新执行 `make build-crawler-business`。宿主测试源码也在构建回执中。比对仓库 Wasm 时使用默认编译参数，避免继承本机 `-C strip=symbols`。 〔[T37-09.140](../../docs/progress/evidence/orchestration-workspace-hosts-971d63d2.json)〕

部署时先冻结依赖，再冻结引用方。对注册表调用 `deployment_snapshot(scope, revision)`，将 `as_bytes()` 作为制品发布，将 `digest()` 与范围和修订号通过可信配置独立下发。接收端调用 `SchemeSchema::restore_registry`，成功后再用 `with_schema_registry(Arc::new(registry))` 绑定运行时。打开持久目录前用 `with_idempotency_lease_ttl_ms` 将续租期限与存储端对齐。 〔[T37-09.142](../../docs/progress/evidence/orchestration-schema-deploy-a006a3dc.json)〕

`with_schema_registry` 与 `with_concurrency` 可以交换调用顺序。声明资源的节点必须在派生流程和执行前绑定控制器。修改已恢复的注册表后，先发布并重新载入新快照，再绑定运行时。不要用新修订号直接重开旧目录。 〔[T37-09.143](../../docs/progress/evidence/orchestration-schema-pin-4e339496.json)〕

使用独立 PostgreSQL 17 数据库，通过 `PARROT_ORCHESTRATION_DATABASE_URL` 配置连接。在 ac492eef 按报告中的 `pg01` 到 `pg23` 顺序运行，核对各阶段退出码和实际运行数。不同 feature 会重复运行部分契约。专用控制器、主备提升及真实账单仍需独立验证。 〔[T37-09.145](../../docs/progress/evidence/orchestration-postgres-linux-ac492eef.json)〕

复验授权等待期间的并发取消、完成与撤权可运行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml during_live_check -- --test-threads=4`。结果应为 4 项通过。将 PostgreSQL 17 工具加入 PATH 后，以普通用户运行 `python3 -B tools/orchestration_scheme_mtls.py --local-only --read-expiry`，检查创建、决议和取消的六个过期时序。 〔[T37-09.147](../../docs/progress/evidence/orchestration-postgres-recovery-2f430c01.json)〕

启用 Durable 的 `postgres-core` 并应用 `POSTGRES_SCHEMA`。给管理端授予签发权限表写权限，发布服务只读权限表并读写快照表，消费者仅读两表。不要向普通 Worker 授予写权限。在独立配置渠道部署 `SchemaTrust` 的公钥、epoch、minimum_revision。用 `PostgresSchemaDeployments::new(&db, scope)` 取得作用域，`restore(trust, SchemeSchema::compile_descriptor)` 返回发布声明和注册表。缓存注册表时在新工作准入前调用 `require_current`。该检查不撤销已经派发的外部操作。 〔[T37-09.148](../../docs/progress/evidence/orchestration-signed-schema-8d7ce5b9.json)〕

本机运行 `python3 -B tools/orchestration_schema_failover.py --local-only`。跨主机模式使用 `--host "$TEST_HOST" --port "$TEST_PORT"`，要求对端有非 root SSH 账户和兼容的 PostgreSQL 17 容器镜像。本地发布和恢复进程分离，数据库可部署于不同主机。 〔[T37-09.149](../../docs/progress/evidence/orchestration-schema-promotion-4863fe15.json)〕

在目标 Linux 上对同一提交执行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --features postgres-contracts --lib --no-run`。将生成的可执行文件绝对路径设为 WORKER_BIN，使用构建端记录的 SHA-256 作为 WORKER_SHA256。WORKER_IMAGE 必须包含 Python 3 和兼容的运行库。执行 `python3 -B tools/orchestration_schema_failover.py --host "$TEST_HOST" --port "$TEST_PORT" --image "$WORKER_IMAGE" --remote-bin "$WORKER_BIN" --worker-sha256 "$WORKER_SHA256"`。省略后三项仅迁移数据库。 〔[T37-09.151](../../docs/progress/evidence/orchestration-schema-worker-bd82df7e.json)〕

沿用上面的本机或跨主机命令，使用包含 approval 模块的同一版可执行文件。控制器为临时实例创建 schema_reader 和 workflow_resumer。前者只读部署信息，后者可保存检查点和事件，不能改写审批回执或部署记录。部署测试需要可创建临时角色的隔离数据库。 〔[T37-09.152](../../docs/progress/evidence/orchestration-schema-approval-e21fff3e.json)〕

需要查账的节点使用 `node.with_receipts(source)`。source 实现 SchemeReceiptSource，按 NodeSpec、NodeContext 和原操作号查证。查不到返回 Ok(None)，查询失败返回 Err，查实后返回最终节点输出。为读操作配置超时和租户权限。多个外部调用的中间值不可直接充当最终输出。 〔[T37-09.153](../../docs/progress/evidence/orchestration-schema-ledger-0726b6c1.json)〕

保留 Arc 类型的 owner，调用 `owner.clone().with_shared_receipts(source).with_lookup_timeout(Duration::from_secs(2))` 注册执行器，之后仍可通过 owner 执行相应的生命周期操作。查账默认每次 5 秒，零值跳过读取。应用应为下游 I/O 单独设置超时。 〔[T37-09.154](../../docs/progress/evidence/orchestration-scheme-resident-ledger-2da10f3b.json)〕

运行 `python3 -B tools/orchestration_schema_failover.py --local-only --independent-ledger`。跨主机命令沿用 T37-09.151 并增加 `--independent-ledger`。控制器新建两套隔离的临时数据目录。省略该参数运行原共享集群验收。 〔[T37-09.155](../../docs/progress/evidence/orchestration-scheme-independent-ledger-df2eafc7.json)〕

先通过 POSTGRES_SCHEMA 或受控版本迁移新增 orchestration_schema_grants。管理角色需要新表及 authorities 表的查询和写入权限，发布角色只读两张授权表并写 deployments，恢复角色只读三张表。已有作用域先用 authority() 获取当前代次 n，再由管理端签发 n+1，调用 publish_grant 并用新代次重签及部署快照。切换前暂停该作用域新准入，确认 restore_authorized 成功后恢复。旧 revise_authority 与显式 SchemaTrust 接口保持兼容，不能为签名模式提供有效授权。生产读取端禁止失败后退回旧模式。 〔[T37-09.156](../../docs/progress/evidence/orchestration-schema-authority-9d867e0c.json)〕

先准备下一代授权，将新根 minimum_epoch 设为本次代次，最低版本不得回退。旧根签署 grant.rotation_bytes(current, next)，新根签署 grant.signing_bytes()。暂停新准入，调用 rotate_root，按新根读取 verified_grant 并比对原决定，重签和安装该代快照。各读取端独立更新根与版本下限，恢复成功后才开放准入。旧根不可用时双签流程无法完成，需要独立的应急授权流程。 〔[T37-09.157](../../docs/progress/evidence/orchestration-schema-rotation-cec7c00d.json)〕

使用隔离数据库设置 PARROT_ORCHESTRATION_DATABASE_URL，运行 `python3.13 -B scripts/orchestration_scenarios.py decision-archive-postgres`。发布演练使用同一目标名和冻结的注册表依赖。 〔[T37-09.158](../../docs/progress/evidence/orchestration-release-archive-fe647049.json)〕

调试小栈问题时用 Cargo 目标运行器向测试程序传递 `RUST_MIN_STACK`。对整个构建设置该变量也会影响 rustc，可能在编译阶段就异常退出。 〔[T37-08.61](../../docs/progress/evidence/orchestration-agent-stack-52a49614.json)〕

自定义 ChildRunStore 继续支持 admit、get 和 update。接入 AgentActivity 前实现 admit_bound 或 admit_journaled，并提供 read_bound、requires_journal、revision 及 update_if_revision。需要接纳状态时单独实现 admit_with_status。缺少对应原子操作时会返回错误。 〔[T37-08.62](../../docs/progress/evidence/orchestration-agent-store-defaults-bb181c51.json)〕

自定义 ChildRunStore 要能在新建后读回同一条 Running 记录。写回终态或隔离损坏输出时必须返回严格增加的修订号。未来得及确认取消时按原 operation_id 查询原子运行，Journal 模式使用原节点和上下文恢复，不要派发新业务。 〔[T37-08.63](../../docs/progress/evidence/orchestration-agent-child-ack-d6371857.json)〕

当上游取消仍排队的 stdio 通知时，释放对应 Future 即可。不要据此认定已经写到子进程的字节可撤回。运行计量一旦封存，使用新的合法运行上下文发起后续工作。已派发的有副作用调用如果丢失回复，须查账后再决定下一步。 〔[T37-08.60](../../docs/progress/evidence/orchestration-mcp-queued-ed90b7be.json)〕

收到结算提交的 `OutcomeUnknown` 时先确认旧主库已停止，在新主库以同一 `scope` 和 `for_run` 身份调用 `provider_attempt`。若已核验，读取原结果。仍为 `Pending` 时保留预留，通过 `reconcile_provider_bill` 重新查询原账单。遇到收据冲突，暂停派发并对照外部账本核实，不自动删除去重记录。 〔[T37-08.59](../../docs/progress/evidence/orchestration-provider-promotion-79d04d0d.json)〕

历史数据升级顺序为停旧写入者，执行 `PostgresAgentStore::migrate`，升级全部读写者，按租户核对原始接纳与外部日志。即使旧版 `journal_required=false`，仍须确认原策略。用原 Journal 和请求上下文可以直接恢复有凭证的记录。受信管理员可对已核实的旧记录调用 `migrate_child_journal_mode(&record, binding, revision, mode)`，文件接口同步，PostgreSQL 需 `.await`。仅在确证从未要求 Journal 时选择 `ChildJournalMode::Unjournaled`，已知有日志选择 `Required`。保留原请求摘要，仅原本无绑定时传 `None`。无法核实时不要迁移。冲突或提交结果未知时重读记录与修订号，重新核对后再操作。 〔[T37-08.58](../../docs/progress/evidence/orchestration-agent-legacy-mode-6e88fc94.json)〕

升级时暂停旧写入者，先运行 `PostgresAgentStore::migrate`，再升级所有写入和恢复进程。核对历史未结子任务的 Journal 位置。旧分离式部署应使用原 Journal 和原请求上下文逐项恢复，无法核实的任务保留待确认。自定义 `ChildRunStore` 需实现或转发 `admit_journaled` 和 `requires_journal`，默认实现返回错误。仅在确认首次接纳无需 Journal 且同库没有历史日志时使用按 ID 对账。 〔[T37-08.57](../../docs/progress/evidence/orchestration-agent-journal-mode-10c41094.json)〕

启用 Journal 后，`reconcile_child` 只带子任务号，无法核对原输入和预算，会返回 `ReconciliationConflict`。请用原节点和上下文调用 `recover_attempt`，供应商待确认时先由可信宿主提交核实的回执。没有配置 Journal 的活动仍支持原接口。同一活动的所有恢复进程须使用相同存储配置。 〔[T37-08.56](../../docs/progress/evidence/orchestration-agent-journal-proof-ea4ccf6e.json)〕

升级时先让所有读取和恢复进程支持 `JournalStatus::ProviderReserved`，再启用新写者。Rust 穷举匹配须补齐该分支，可用 `pending_provider()` 同时读取两种待确认状态。回滚前先停止新写入并清点未结记录，旧版不能读取新状态。历史 `ProviderPending` 无预留证明，须凭外部原始用量核对。 〔[T37-08.55](../../docs/progress/evidence/orchestration-provider-reservation-8b72646e.json)〕

输入估算过期时节点失败，不扣调用次数。供应商调用超时后保留 `ProviderOutcomeUnknown`。启用 Journal 时先按原供应商、请求号和版本核实回执，使用 `resolve_provider_receipt` 提交，再继续运行。 〔[T37-08.54](../../docs/progress/evidence/orchestration-provider-node-deadline-6b37a7ab.json)〕

输入预估耗尽时间时返回 `NotDispatched`，不扣本次额度。调用已开始后超时保留供应商和请求号，按 `OutcomeUnknown` 查账。已入队帧不撤回，同步阻塞的驱动需另设 I/O 超时。 〔[T37-08.53](../../docs/progress/evidence/orchestration-provider-deadline-40180926.json)〕

收到 `Unknown` 后按原操作号查询外部状态，避免再次提交同一业务。`BudgetDelta.wall_time_ms` 受派发时的剩余预算限制。统计实际阻塞耗时请记录执行器起止时间，不能用预算扣减值代替。 〔[T37-05.77](../../docs/progress/evidence/orchestration-worker-deadline-745c7164.json)〕

设置 `PARROT_ORCHESTRATION_DATABASE_URL` 指向隔离测试库，再运行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres worker_interrupt_`。确认连接成功并运行五项测试。未设置连接时测试可能提前返回。收到进程内取消通知后，仍需按原操作号核对外部结果。 〔[T37-05.76](../../docs/progress/evidence/orchestration-worker-cancellation-9096c71a.json)〕

将 PostgreSQL 17 工具加入 PATH，执行 `python3 -B tools/orchestration_postgres_handoff.py --case lease --local-only --cycles 3`。`agent` 和 `mcp` 模式复用同一进程隔离。双机验证请用 `--host "$TEST_HOST" --port "$TEST_PORT" --image "$TEST_IMAGE" --remote-bin "$REMOTE_BIN"` 替换 `--local-only`，并提供与本地同一源码构建的 Linux 测试程序。不要混用两种模式。 〔[T37-05.75](../../docs/progress/evidence/orchestration-controller-matrix-6bfeafd7.json)〕

提交前若整批有任一领取失效，`poll` 回滚并返回空列表，调用方可按正常间隔再次轮询。提交后若租约或授权已经失效，`poll` 返回 `OutcomeUnknown(worker_id)`，需按 Worker、工作项和原操作凭证核对。`renew` 或 `execute_claim` 返回 `StaleWorker` 时终止当前尝试。不可重复操作不得自动补发。 〔[T37-05.74](../../docs/progress/evidence/orchestration-postgres-worker-delay-a9fb4eb6.json)〕

运行查询发生断连、回包丢失或修订冲突时，丢弃本次未完成的查询，重新调用 `inspect`。恢复后以新返回的检查点、队列位置和租约为准。查询失败不能按队列为空处理，也不能据此接管运行。 〔[T37-03.69](../../docs/progress/evidence/orchestration-inspection-handoff-60c08769.json)〕

同一租户要查询多个运行时，可用空 `run_id` 建立租户级服务与客户端，在服务端完成升级后开启 `with_dispatch_inspection()`。每次查询仍要指定具体运行号。固定运行客户端只能读取绑定的运行。断线时按查询失败处理，恢复后重新读取队列和租约。旧检查点若含其他应用或 Runtime 的活动上下文，应在原部署核实归属。 〔[T37-03.68](../../docs/progress/evidence/orchestration-inspection-scope-71671141.json)〕

处理旧快照时先核对活动步骤、原始操作号和执行意图。发现操作号不一致，应按原操作号查账并保留检查点。并行分支共享等待键时须用 `step_id` 定位。处理其他分支后，已恢复的等待状态随下一次检查点写入。 〔[T37-03.67](../../docs/progress/evidence/orchestration-legacy-resolution-6a2d2107.json)〕

入队前设置 `WorkItem.context.deadline_unix_ms`。已到期的入队返回 `Rejected`。只要父期限仍有效，租约过期后的新领取会分配更大的令牌。旧令牌调用 `renew`、`ack` 或 `nack` 会返回 `StaleWorker`。父任务到期后，下一轮轮询清理该项。已经产生的外部副作用仍要单独核对。 〔[T37-03.66](../../docs/progress/evidence/orchestration-memory-queue-421b2e1c.json)〕

未设置父截止时间也可能因租期耗尽而得到 Unknown。长任务应设置 `with_lease_ttl_ms` 并另行传入总截止时间。独立对账使用新的等待上限；初次存储读取与领取也需要后端超时。 〔[T37-10.64](../../docs/progress/evidence/orchestration-fsm-lease-bounds-27cc1cdd.json)〕

使用 FileDecisionAuditArchive 时每次打开均调用 with_verifier 注入可信验签器。枚举失败时停止清理，核对目录状态和原始清单。详见[归档操作](../../docs/PARROT_DECISION_ENGINE.md#不可变审计归档)。 〔[T37-10.65](../../docs/progress/evidence/orchestration-decision-archive-a004b80e.json)〕

归档任务保存原快照和绝对保留期限，持久化回执后再确认。详见[部署与重试](../../docs/PARROT_DECISION_ENGINE.md#绑定原始游标的版本化归档)。 〔[T37-10.66](../../docs/progress/evidence/orchestration-decision-versioned-archive-b24e497a.json)〕

归档写入不确定用 worker.reconcile，订阅确认不确定用 subscription.confirmed 比对完整回执。见[持久化订阅](../../docs/PARROT_DECISION_ENGINE.md#持久化归档订阅与提交对账)。 〔[T37-10.67](../../docs/progress/evidence/orchestration-decision-archive-ack-c97562b9.json)〕

只有明确旧主库停止、备库提升并核对状态后才允许恢复写入。详见[主备恢复判断表](../../docs/PARROT_DECISION_ENGINE.md#postgresql-同步备库提升)。 〔[T37-10.68](../../docs/progress/evidence/orchestration-decision-archive-ha-a5b46eb3.json)〕

超时返回 Unknown 后，按原操作号调用 `lookup_terminal` 查询已落盘回执。没有回执时等待原租约到期，再用 `reconcile` 读取业务账本。账本不能确认时保持 Unknown，切勿换操作号重发。 〔[T37-10.63](../../docs/progress/evidence/orchestration-fsm-deadline-2d96f447.json)〕

排查归档测试缺项时，先对照 `orchestration-locks/<case>.tests` 和 `orchestration.json` 的 `tests`、`ignored_tests`。同名用例按出现次数核对。若摘要不符或用例缺失，用同一提交在新目录重新打包。旧凭据缺少清单时同样需要重跑。 〔[T37-09.131](../../docs/progress/evidence/orchestration-release-inventory-69b1b942.json)〕

升级前核对旧续跑记录，挂起修订应为 1，终态修订应为 2。v1 文件中的异常正修订仍可读取供核查，不能推进或注入等待令牌。v2 的 Unknown 原因应非空白且在剩余预算内。发现异常时保留原始记录和操作号，对照业务回执处理，不可重新派发。 〔[T37-09.130](../../docs/progress/evidence/orchestration-scheme-history-20b689d5.json)〕

CI 出现 `Cargo target failure` 时，在同一源码版本按注解给出的包和测试目标复跑。多个包可能有同名用例，先确认目标，再按用例名过滤。仅有退出状态时查看原始日志，不能据此判断根因。 〔[T37-09.129](../../docs/progress/evidence/orchestration-ci-targets-cc3e3e32.json)〕

所有读取端先绑定相同的归档逻辑 URI 和后端，再在监督器启用 `with_event_retention`。冷检查点另启用 `with_payload_retention`。源读取失败时保留收据和游标，从备份恢复原对象并核对摘要。需要撤掉归档绑定时先停自动归档，调用 `restore_archived_run`，用无归档绑定的读取端核对源检查点和未确认批次，再切回在线存储。提交结果不明时，仅由仍获授权的消费者重读或重试最近的确认。 〔[T37-09.128](../../docs/progress/evidence/orchestration-scheme-subscription-archive-2faa354e.json)〕

接管前确认原库已停止、备用库已同步，再提升备用库。用原租户、运行、消费者标识和相同的游标存储重新订阅。第一次 `Poll` 应重放未确认的事件和原收据。业务端按事件号去重后再确认。最近一次确认可重试，确认了下一批后旧收据应被拒绝。遇到缺失历史先停止消费并核对来源。 〔[T37-09.127](../../docs/progress/evidence/orchestration-scheme-subscription-handoff-04d73612.json)〕

减小批量前优先确认在途批次。若已重启且持有原收据，可用同一消费者执行 `Ack`。批次大于当前上限时 `Poll` 仍返回 `Limit`。原收据丢失时临时恢复原批量，重读并按事件号去重。历史缺失或内容不一致时恢复原历史，不清空游标。 〔[T37-09.126](../../docs/progress/evidence/orchestration-scheme-short-pages-0ee2959c.json)〕

在已准备 Cargo 缓存的干净检出中指定空目录 `$OUT`，运行 `python3.12 -B scripts/check_release_archives.py --offline --output-dir "$OUT"`。核对 `orchestration.json` 和 `orchestration-locks/` 后执行 `python3.12 -B scripts/publish_crates.py --verified-dir "$OUT" --preflight`。第二步访问 crates.io 查询版本，不上传。遇到版本冲突或查询失败时停止发布。 〔[T37-09.125](../../docs/progress/evidence/orchestration-registry-consumers-4d35bdc3.json)〕

直接调用节点前已取消会返回 `NodeError::Cancelled`。当 Runtime 无法确认已派发的执行结果时，应按检查点中的 `operation_id` 查账。仅在确认业务结果后调用 `resume_from_checkpoint_with_resolution`。不要把 VM 退出当成外部业务撤销，也不要通过重跑 Scheme 脚本获取回执。 〔[T37-09.124](../../docs/progress/evidence/orchestration-scheme-interrupt-59ac773c.json)〕

Windows 消费者 CI 统一以 Python 3.11 调用 `scripts/ci_cargo_test.py`。该脚本透传测试输出及退出码，失败时向 GitHub Checks 报告最多十个不同的用例名称或 Rust 编译错误编号。MCP 标准输入输出初始化探针使用 Python，Windows 无需安装 POSIX shell。 〔[T37-09.123](../../docs/progress/evidence/orchestration-windows-wal-9c37cd35.json)〕

使用 Python 3.12 在同一提交先运行 `python3 -B scripts/check_release_archives.py --offline --output-dir "$OUT"`，再运行 `python3 -B scripts/publish_crates.py --verified-dir "$OUT" --preflight`。`OUT` 应指向仓库外尚不存在的目录。第二步只读访问公开注册表，无需令牌。返回 0 只代表没有已知版本冲突。 〔[T37-09.122](../../docs/progress/evidence/orchestration-registry-preflight-53128312.json)〕

同一记录中不要同时写 `(approved #f)` 和 `("approved" #t)`。两者表示同一映射键，原生节点会返回不可重试的转换错误。需要原样传输任意 Scheme 列表时使用 `PortableDatum`。已写入检查点的旧映射无法推断被覆盖的原值，涉及审批时应核对原始业务凭据。 〔[T37-09.121](../../docs/progress/evidence/orchestration-scheme-native-projection-41cc5d2a.json)〕

带可空附件的消息可以声明为 `(record (title text) (files (list (one-of media null))))`。`files` 字段必须存在，允许空列表和显式空值。媒体只允许 URI、内联字节、对象引用中的一种，不能混用。整个值必须在可移植 Datum 的深度、节点和编码预算内。 〔[T37-09.120](../../docs/progress/evidence/orchestration-scheme-media-schema-95f87682.json)〕

派发前准备超时返回 `Fenced`。开始写入派发领取后若无法确定提交结果，保留原操作号的 `OutcomeUnknown`。底层已返回带请求号的 `Unknown` 时保留请求号。重新调用 `reconcile_dispatch` 时，已过期请求最多用 5 秒核对授权、领取和已提交终态，不再调用业务查询或派发。仍为待确认时继续交由宿主核实。 〔[T37-09.119](../../docs/progress/evidence/orchestration-scheme-io-deadline-8595f3fe.json)〕

绑定回执的错误码和消息去除首尾空白后均须非空。完整 `Failed` 状态编码必须放入剩余字节预算。派发或查账返回无效失败时，保留原操作号并等待核实，禁止重新派发。历史 v2 记录若已经写入无效失败，新校验会拒绝加载或重放，须保留原记录并由宿主核实。v1 未绑定记录沿用原规则。 〔[T37-09.118](../../docs/progress/evidence/orchestration-scheme-failure-receipt-5b2bab08.json)〕

新增工作区模块后先暂存对应路径，再运行 `python3 apps/websearch/source_bundle.py --refresh`。检查清单差异，新增编译资源需要同步更新 `PATHS`。运行 `python3 apps/websearch/source_bundle.py --check` 和 `test_source_download.py` 相关测试，随后从真实归档构建。 〔[T37-09.117](../../docs/progress/evidence/orchestration-source-bundle-4e81b95f.json)〕

`dispatch_once` 返回 `OutcomeUnknown` 时，保存原操作号，通过 `reconcile_dispatch` 向可信账本只读查询。未找到唯一回执时保持等待，禁止重新提交业务。若领取写入本身丢失确认，保留 `Unknown` 中的请求号，先核实领取记录。 〔[T37-09.116](../../docs/progress/evidence/orchestration-scheme-dispatch-unknown-7969545b.json)〕

预算耗尽时不授权媒体。超时且子结果未确认时按原操作号对账。驱动若在一次轮询中同步阻塞，调用方可能晚于截止时间返回。驱动应自行设置 I/O 超时，避免长期占用调度线程。 〔[T37-08.52](../../docs/progress/evidence/orchestration-agent-deadline-4ecaa09b.json)〕

收到日志提交结果未知时保留原操作号和 Running 子记录。使用相同的作用域、请求、图版本和子任务号重新查账。仅在取得匹配的终态证明后恢复，缺少绑定时保持 Unknown，禁止重新派发业务。 〔[T37-08.51](../../docs/progress/evidence/orchestration-agent-journal-interruption-8bc298ef.json)〕

在恢复模式下，缺失目录或缺失 WAL 初始化标记都会拒绝打开。创建模式允许初始化目录，写者未退出前第二次打开应失败。普通文件不能替代日志目录。 〔[T37-09.115](../../docs/progress/evidence/orchestration-actor-receipts-96f736e0.json)〕

在 Linux 用非特权用户执行 `cargo test --locked -p parrot-orchestration-scheme-adapter --features durable-service --lib`。本轮在无网络容器使用临时文件系统，生产落盘仍需按实际卷验证。 〔[T37-09.114](../../docs/progress/evidence/orchestration-scheme-linux-64368ce6.json)〕

升级前先停止旧写者。单机文件存储要求所有写者遵循 `.guard` 锁，运行期间保留该文件。目录同步失败时按原操作号和续跑标识重读记录，已完成则只回放，无法确认时保持 `Unknown`。跨主机部署使用提供原子条件写入的服务。 〔[T37-09.113](../../docs/progress/evidence/orchestration-scheme-file-7ef628dd.json)〕

使用事务授权的自定义事件存储须实现 `verify_history_authorized`，同时检查完整事件序列、当前策略修订、操作范围和截止时间。默认实现拒绝放行。PostgreSQL 已实现。检查结束后不跨业务回调持有数据库锁，目标服务仍须按操作号去重并复核权限。 〔[T37-09.112](../../docs/progress/evidence/orchestration-scheme-callback-c6c09097.json)〕

启用 PostgreSQL 账本后，独立核账可能使旧流以原请求号的 `OutcomeUnknown` 结束。按原操作号读取核账结果，勿重新推理。已经入队的帧仍可消费，不能把内容帧当成结算凭证。每帧多一次短事务，需按实际吞吐压测。 〔[T37-08.50](../../docs/progress/evidence/orchestration-provider-fence-dd05bfbc.json)〕

接管时使用原租户、操作号、状态键、原序号与提案，追踪标识可更新。普通重试不得再次提交。原租约失效后，调用 `reconcile_compare_and_set`，已提交时固化回执，查不到时保留 `OutcomeUnknown`。客户端断开 FSM 后仍可从 Durable 读取已固化结果。 〔[T37-10.59](../../docs/progress/evidence/orchestration-decision-temporal-handoff-0ea1a705.json)〕

时序写入超时后保存原操作号和提案。已发送的转换可能完成，接管方应在原租约失效后通过 `reconcile_compare_and_set` 读取回执。即使原截止时间已过，仍可查账。未取得有效回执时保留 `OutcomeUnknown`。 〔[T37-10.58](../../docs/progress/evidence/orchestration-decision-temporal-process-3e6170fd.json)〕

启用适配器 `actor` 特性。在服务端注册 `temporal_machine("windows").build_engine()?`，向 `FsmTemporalStateBridge::new` 传入相同机器名和编译所得的 `definition_version()`。远端客户端的 `remote` 占位值不能替代定义版本。持久化部署要为机器配置 `FilePersistence` 或经验证的持久化实现。原有自定义后端的数据需显式迁移。 〔[T37-10.57](../../docs/progress/evidence/orchestration-decision-temporal-actor-cc43d8bf.json)〕

时序状态每次 `load` 都查询当前值。需要重启恢复时，在首次写入前保存 `ProbabilityRequestContext`、操作号、状态键、原序号和拟提交状态。每次新 CAS 使用不同幂等键，同一写入重试使用原键。遇到 `OutcomeUnknown` 调用 `reconcile_compare_and_set` 只读查账，未确认时禁止换键重发。 〔[T37-10.56](../../docs/progress/evidence/orchestration-decision-temporal-cas-29e23ed7.json)〕

升级前确认所有写入者在派发前都必须取得带令牌的意图租约。先停止不具备该机制的旧版本。新旧混跑时旧端遇到新版标记会拒绝该操作，须由新版处理。备份、恢复与清理时把版本标记、派发意图和结果一起保留。已经使用新版键后，回滚旧端无法读取相应结果，禁止删标记重发。 〔[T37-10.55](../../docs/progress/evidence/orchestration-fsm-scopes-18196a87.json)〕

使用 `DurableFsmBackend` 时，后端须在回执中原样返回请求幂等键。回执身份不符或内容不能解码时保留原记录，用请求操作号进入 `Unknown`，不可通过删除意图重发。同步引擎省略操作号仍可本地回放。 〔[T37-10.54](../../docs/progress/evidence/orchestration-fsm-receipts-cc5483c0.json)〕

自定义 `IdempotencyStore` 必须实现带令牌的 `renew_lease`、`put_lease` 与 `release_lease`。未配置周期续租时，回调前也要用剩余租期复核一次。配置 `with_lease_ttl_ms` 后首次复核就应用指定值，随后按剩余租期的一半续租。升级前先在测试存储验证续租，否则操作可能停在 `Unknown`。 〔[T37-10.53](../../docs/progress/evidence/orchestration-fsm-handoff-57708430.json)〕

双机验收需要一台有 PostgreSQL 17 工具的主机和一台已授权、可运行 PostgreSQL 17 容器的 Linux 测试机。确认 SSH 主机身份和非 root 账号后执行教程中的命令。测试隔离库不接受外部 TCP 连接。业务库的自动隔离与切换仍需部署环境验证。 〔[T37-06.51](../../docs/progress/evidence/orchestration-merchant-cross-host-8e507f8d.json)〕

托管事务回调只使用传入的连接更新业务表。重放不会再次调用回调。遇到 Unknown 时先确认旧主库已停，再对新主库只读查账。无记录不能作为未执行的证明，保留原意图与预留。 〔[T37-06.50](../../docs/progress/evidence/orchestration-merchant-promotion-5746ee96.json)〕

启用 `parrot-orchestration-durable` 的 `postgres` 特性。在商户数据库单独迁移 `PAYMENT_SCHEMA`，使用独立的只读查账连接。授权后用原始 `ExternalSubflowKey`、订单号和 `PaymentIntent` 构造 `PaymentOrder`，在宿主事务中调用 `post`。仅 `Posting::Inserted` 执行订单变更。`Replayed` 表示相同凭证已存在，冲突须回滚。提交响应不明时保留原操作号，向主库 `lookup`。只有查得匹配凭证才由受信结果端签名。回滚应用前先停止新写入并保留账本与只读恢复入口。 〔[T37-06.49](../../docs/progress/evidence/orchestration-merchant-journal-d4ba624b.json)〕

等锁后若凭证过期，写入返回 `DurableError::Conflict`。重读原子流程和 `missing_external_receipts`，用原操作号查询缺失或过期的凭证。保留父流程的预算预留和 `Unknown`，不得重新发起付款或退款。 〔[T37-06.48](../../docs/progress/evidence/orchestration-payment-expiry-2457848f.json)〕

启用 Durable 的 `postgres` 特性。由可信宿主在启动父流程前登记付款，启用 `receipt-http` 后可复用只读 HTTP 查询。输出和将接收结果的状态 Schema 必须允许 Map。 〔[T37-06.47](../../docs/progress/evidence/orchestration-payment-a8a2c72f.json)〕

```rust,ignore
use parrot_workflow_core::payment::{PaymentAction, PaymentIntent};
let capture = PaymentIntent {
    service: "payments".into(), merchant: "shop".into(),
    operation: "order-101".into(), currency: "CNY".into(),
    amount_minor: 10009, action: PaymentAction::Capture,
};
store.register_payment_subflow("order", 0, keys, capture.clone()).await?;
// Only after authenticating the original completed child output.
let refund = capture.full_refund(&verified_output, "refund-101".into())?;
store.register_payment_subflow("refund", refund_budget_version, keys, refund).await?;
```

两个调用对应不同子流程，退款应使用实际父步骤的预算版本。受信结果服务用账本流水调用 `intent.receipt(transaction)`，将所得 Map 作为 Completed 输出放入原有签名回执。禁止将请求方自行构造的结果作为账本证明。

[T37-06.46](../../docs/progress/evidence/orchestration-http-settlement-1159fe85-workflow.json)、[T37-08.34](../../docs/progress/evidence/orchestration-http-settlement-1159fe85.json) 为 `parrot-orchestration-durable` 和 `parrot-orchestration-agent-adapter` 启用 `receipt-http`。以下代码使用宿主注入的只读凭据和公钥。子流程应在派发前通过 `register_signed_external_subflow` 绑定两个独立公钥。模型路由器须使用 PostgreSQL 模式并绑定原运行。

```rust,ignore
use parrot_orchestration_durable::postgres::HttpExternalReceiptLookup;
use parrot_orchestration_agent_adapter::settlement::{
    HttpMcpSettlementAuthority, HttpProviderBillingAuthority,
};

let receipts = HttpExternalReceiptLookup::new(result_url, result_token, charge_url, charge_token)?;
let ready = workflow.reconcile_external_receipts(
    &receipts, std::time::Duration::from_secs(5), &stop,
).await?;
let bills = HttpProviderBillingAuthority::new(model_url, model_token, model_key, model_generation)?;
let verified = router.reconcile_provider_bill(request_id, &bills).await?;
let tools = HttpMcpSettlementAuthority::new(tool_url, tool_token, tool_key, tool_generation)?;
let settled = ledger.reconcile(operation_id, &tools).await?;
```

上面三个入口可以独立调用。宿主须检查回执状态。子流程返回空列表时继续检查父检查点和缺失角色。查询超时、拒绝或缺少凭证时保留预留，只重查原操作。协议与换钥要求见[外部账务只读协议](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md#外部账务只读协议)。

### 用派发标识跨服务对账

`pause`、`resume`、`cancel` 和 `inspect` 只按完整运行号查找唯一记录。多个分支或多个作用域同名时，查询返回 None，写入返回错误。改用原 `NodeContext` 调用 `pause_step`、`resume_step`、`cancel_step` 和 `inspect_step`。调用方必须先核实访问权限。已结束的记录不接受控制指令。 〔[T37-08.37](../../docs/progress/evidence/orchestration-agent-control-118c51ab.json)〕

远端队列返回取消后应检查父运行的最终状态。若为 Unknown，保留预留并按原操作号查子任务。`has_ready_receipt` 返回真时用 `resume_ready_checkpoint` 恢复。没有凭证时禁止重发模型调用。 〔[T37-08.38](../../docs/progress/evidence/orchestration-agent-cancel-receipt-971548f3.json)〕

调度端与 Worker 使用相同版本的部署及存储配置。确认父任务 Unknown 和预算预留后，使用新调度实例恢复。允许通过 Journal 和子任务凭证核对，禁止重新执行已记账操作。生产环境另需授权轮换、账本鉴权和存储分区验收。 〔[T37-08.39](../../docs/progress/evidence/orchestration-agent-handoff-31bcc388.json)〕

部署时指定经验证的 PostgreSQL 主备组合、同步级别和独立隔离机制。发现主库失联时，先确认旧主已失去写权限，再切换到已回放检查点的备库。验证控制器只管理新建的临时数据库，禁止用作生产选主工具。 〔[T37-08.40](../../docs/progress/evidence/orchestration-agent-replica-8abac768.json)〕

用 `python3 -B tools/orchestration_settlement_handoff.py --local-only` 复查独立进程写锁。需将 PostgreSQL 17 的工具目录放入 `PATH`。每条记录应满足 `blocked_ms < expires_ms <= release_ms`。双机命令和测试程序构建步骤见报告。 〔[T37-08.49](../../docs/progress/evidence/orchestration-settlement-locks-ee457352.json)〕

使用签名账单时先升级 Durable 服务，再升级调用方。旧服务无法识别 `CommitWithin`，调用方必须保留预留并以原操作号查账。自定义计费源如有时效限制，须分别实现 `lookup_with_validity` 或 `confirmed_with_validity`。旧方法默认用于永久账本事实。自定义存储若未实现限时提交，会返回 `Fenced`。 〔[T37-08.48](../../docs/progress/evidence/orchestration-settlement-validity-ee01399e.json)〕

通过 `McpSessionLedger::open_billing_http`、`open_http` 或 `open_stdio` 创建的连接自动校验持有权。自建传输时可选用 `StreamableHttpTransport::with_session_guard` 和 `JsonRpcStdioTransport::spawn_guarded`。丢失持有权后，停止使用旧实例，按原操作号查账。旧 stdio 子进程仍须回收。未挂接校验的普通传输不具备跨进程隔离能力。 〔[T37-08.47](../../docs/progress/evidence/orchestration-mcp-inflight-e4ba91a8.json)〕

在切换后的数据库上先按原租户、主体、路由、费率和操作号检查账本。修订 3 仍为预留时，使用受信的只读接口查原账单。修订 4 已结算时，复用持久化回执，禁止再发工具调用。若记录或事件不匹配、查账失败、未确认隔离旧写者，保持未知结果。测试中的具体修订号只适用于这一序列。 〔[T37-08.46](../../docs/progress/evidence/orchestration-mcp-promotion-baba2a31.json)〕

单库 CI 通过 `receipt-http` 的 `settlement` 测试启动两个独立连接池。双机验证另需 SSH 反向 Unix 套接字转发和只读挂载的 Linux 测试二进制。两种模式都要求隔离数据库。检查 `MCP_RECOVERED` 和 `MCP_STALE_REJECTED` 标记，并核对数据库修订号 6、隔离令牌 5、事件数 6。 〔[T37-08.45](../../docs/progress/evidence/orchestration-mcp-handoff-96b9e08a.json)〕

恢复时调用 `RunUsage::resume` 并检查返回值。新上限若低于历史用量，恢复失败且原状态不变。工具写入或取消收到不匹配回执时，保留操作号并只读查询。接管后旧连接关闭可能返回 `OutcomeUnknown`，不要对复用的会话标识补发 DELETE。 〔[T37-08.44](../../docs/progress/evidence/orchestration-mcp-settlement-16956f6f.json)〕

终止后核对父检查点的 consumed_external_calls、consumed_bytes、consumed_cost_micros 和 child_reservations。已核实计量的失败和取消应只保留实际用量。缺少计量时继续保留预留。队列回执与持久结果冲突时，使用原操作号对账。 〔[T37-08.43](../../docs/progress/evidence/orchestration-agent-direct-69bb9f15.json)〕

当父任务显示 Unknown，子任务仍为 Running，但 Journal 已持久化失败或执行器确认取消时，先调用 has_ready_receipt，随后用原检查点调用 resume_ready_checkpoint。返回 NodeFailed 或 Cancelled 时仍需读取终态检查点，核对已消耗预算和子任务修订号。Provider 调用缺少回执时保留原请求号，禁止重发。 〔[T37-08.42](../../docs/progress/evidence/orchestration-agent-stopped-ed6a9a82.json)〕

发生提交确认丢失时，先按原操作号检查 Journal 和账单。若只有计费记录，保留 Unknown、原预算预留和 Running 子任务，禁止重投或以取消结案。若 Journal 已提交 Completed，使用原检查点恢复一次，核对预算只结算一次，再验证旧令牌写入被拒绝。 〔[T37-08.41](../../docs/progress/evidence/orchestration-agent-lost-ack-b0f019e0.json)〕

父任务在写回 Agent 终态时中断，先按原子运行号查账。记录仍为 Running 时使用绑定的已完成 Journal 恢复。记录为 Completed 时先核对结果和计量。若没有可验证的记录，保留 Unknown，禁止重启 Agent 或补写取消。 〔[T37-08.36](../../docs/progress/evidence/orchestration-agent-drop-cas-e8a6752d.json)〕

对受信企业网关显式启用。模型侧先配置带租户的 `HttpProvider::gateway` 和有效令牌。启用 Provider 的 `postgres` 和 Agent 适配器的 `receipt-http` 特性。 〔[T37-08.35](../../docs/progress/evidence/orchestration-dispatch-receipt-afba1f86.json)〕

```rust,ignore
registry.register_billing_gateway(gateway)?;
let router = ProviderRouter::postgres(registry, policy, pool, scope, hold).await?
    .for_run(tenant, app, run)?;
let model_bills = HttpProviderBillingAuthority::new(billing_url, read_token, key, generation)?
    .with_opaque_receipts();
let session = ledger.open_billing_http(revision, dispatch_token, None).await?;
let tool_bills = HttpMcpSettlementAuthority::new(tool_url, tool_read_token, tool_key, generation)?
    .with_opaque_receipts();
```

部署端将请求头 `parrot-receipt-id` 与受信身份及真实账单关联。通过 `router.reconcile_provider_bill(request_id, &model_bills)` 和 `ledger.reconcile(operation_id, &tool_bills)` 分别确认费用。MCP 的操作号来自 `ledger.inspect()`，不要用服务端分配的临时会话号替换。显式外部结算的会话在正常关闭后仍会返回 OutcomeUnknown，直至独立确认。原有普通注册和 `open_http` 不发送此请求头。

## 派发标识的使用边界

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md)。

查找和控制命令共用一次加锁。不要通过前缀或按冒号拆分标识定位子运行。旧尝试和已结束记录拒写。丢弃执行 future 时核对本机所有权，远程对账不得覆盖新的活动记录。旧版离线回执缺少作用域和尝试编号，不能据此猜测目标分支。 〔[T37-08.37](../../docs/progress/evidence/orchestration-agent-control-118c51ab.json)〕

入队事务确认未插入且已有取消命令时返回 None，原有任务命中幂等键时继续查回执。入队后取消和失败均核对 ResolutionProof::Stopped。子任务已完成、凭证缺失、冲突或读取失败时保留原操作号、Unknown 检查点和预算预留。已完成时按持久 Journal 恢复输出和计量，再次提交旧检查点必须失败。 〔[T37-08.38](../../docs/progress/evidence/orchestration-agent-cancel-receipt-971548f3.json)〕

测试工作者以退出码 77 在 Journal 提交与子记录更新之间中止。父调度者必须落下 Unknown 和一份未结算预留并退出。重建调度器核对 Journal 后恢复父运行，重复恢复旧检查点应被拒绝。最后从原工作主机分别提交过期的队列取消回执和修订号 0 的子任务取消，检查两个写入都被拒绝、父检查点保持原值、子任务仍为完成、测试账单只有一笔。 〔[T37-08.39](../../docs/progress/evidence/orchestration-agent-handoff-31bcc388.json)〕

物理备库进入同步状态，主库使用 remote_apply。工作者写完 Journal 退出，调度进程保存 Unknown 和原预算预留。对比两库检查点版本、内容摘要、Journal 摘要、账单条数与队列令牌。切断复制后写入独立探测表，必须在 pg_stat_activity 观察到 SyncRep。旧主立即停机后探测客户端应失败。只有 pg_ctl status 明确返回 3 才允许提升，运行中、查询失败、超时或快照不一致均拒绝。提升后原快照须保持一致，探测行应不存在。最后恢复父运行并拒绝过期队列和子任务取消。 〔[T37-08.40](../../docs/progress/evidence/orchestration-agent-replica-8abac768.json)〕

验收控制器在目标行被独立会话锁住后才通知写入端生成短期证明。查询 `pg_blocking_pids` 核对写入端被指定持锁进程阻塞，数据库时钟必须早于到期时间。持锁端在到期后记录 `release_ms`，控制器再确认阻塞仍存在，随后才回滚释放锁。缺少标志、未实际等待、到期前解锁、时间顺序错误或测试退出失败均拒绝验收。 〔[T37-08.49](../../docs/progress/evidence/orchestration-settlement-locks-ee457352.json)〕

签名服务返回的起止时间与账单一起交给写入端，区间为左闭右开。Provider 在预算与尝试行更新后重读数据库时钟，过期回滚并返回原操作的 `OutcomeUnknown`。普通节点在回执写入等待结束后再复核。MCP 在 PostgreSQL 提交前取结算与提交时限的交集。内存持写锁校验，文件在临时文件刷盘后、替换前校验。TCP 服务对 `CommitWithin` 和 `Commit` 执行相同的命名空间检查。若时间无效，禁止改用 `Commit` 重试。以上约束覆盖检查时点，无法保证磁盘替换、复制或网络应答完成时间。 〔[T37-08.48](../../docs/progress/evidence/orchestration-settlement-validity-ee01399e.json)〕

当旧请求仍在等待响应时，接管方可能已经结清原预留并占用下一代。仅在顶层调用前读账本、调用后执行 CAS 会漏过二次协议操作。每次 POST、断流 GET、终止 DELETE、stdio 出队及对端消息回调前都须重新核对持久化记录。读取失败、记录不一致或本地已不确定时拒绝派发。读账本前后都要检查并发取消，旧实例不得重用。测试先完成接管再放行原回复，要求没有后续发包、没有旧回调、新预留不变。校验完成到实际执行之间仍有时间窗口，服务端必须在落账或执行业务时核验原凭证。额外读账成本须在真实服务负载下评估。 〔[T37-08.47](../../docs/progress/evidence/orchestration-mcp-inflight-e4ba91a8.json)〕

测试以实际结算 `COMMIT` 进入 `SyncRep` 为停主条件。断链组先确认复制连接为零，备库提升后逐项比较原检查点及三条事件。保留组先暂停重放，核实备库已刷盘且重放落后，停主后恢复重放，允许新增且只新增一条结算事件。两组均要确认旧主停止，再提升备库。原客户端通过旧地址连到新主并读回终态，旧请求和关闭都必须返回 `OutcomeUnknown`，测试服务不应收到连接。实际签名服务还需独立证明旧写者在接管瞬间已被隔离。 〔[T37-08.46](../../docs/progress/evidence/orchestration-mcp-promotion-baba2a31.json)〕

跨主机验收的版本序列为首次占用 1、初始化 2、工具调用 3、原账单结清 4、新连接占用 5、额度耗尽 6。已用额度为 2 次时，新连接初始化在派发前返回 calls 超限。旧签名世代和缺少隔离声明的回执不改变记录，合法回执重复查询不产生新事件。验收必须让原进程继续在线并在接管后尝试写入和关闭，服务端观察到新连接即失败。生产服务仍须独立保证隔离声明真实，并在派发与接管并发时强制校验写者。 〔[T37-08.45](../../docs/progress/evidence/orchestration-mcp-handoff-96b9e08a.json)〕

接管后禁止旧连接删除远程会话。`LedgerTransport::close` 持独占关闭锁，在可能发送 HTTP DELETE 前重新核对持久记录和未决标志。读失败、修订变化或结果未明时保留 Unknown，仍须回收本机 stdio 子进程。账本写入继续由 CAS 保护。复核与远端处理之间仍有时间窗口，网关必须按操作号和世代隔离旧连接。 〔[T37-08.44](../../docs/progress/evidence/orchestration-mcp-settlement-16956f6f.json)〕

不解析的 HTTP 错误、通知确认和删除响应按块计量，不保留正文，限制为 8 MiB 和 30 秒，并受更短的外层超时约束。stdio 读到完整行后只按实际所有者计一次，取消或异常截断时，旧协议归属当前运行，复用连接的 JSON-RPC 半行归属会话。写入或任务取消收到不匹配的响应时返回 `OutcomeUnknown`，查询仍报协议错误。

Agent 子任务终态提交后读取绑定的回执。只有可验证的终止原因和计量才能按实际用量释放余量。MarkUnknown 失败策略保持预留。PostgreSQL 远端执行器在每次尝试中独立保存回执。持久派发队列保存已测量的取消用量和步骤数，恢复跳过已经结算的票据。七路并发场景同时投递两项成功、两项无凭据结果、一项冲突取消及各一项已计费失败和确认取消。 〔[T37-08.43](../../docs/progress/evidence/orchestration-agent-direct-69bb9f15.json)〕

GraphRunner::terminal_journal 校验图、版本、运行号、原始输入、元数据与末事件游标。失败必须以对应步骤的 NodeStarted 和 RunFailed 结束。执行器确认取消使用原步骤号加 `:cancelled` 的 Interrupt。普通控制中断不能据此退还预算。恢复计步按已完成状态版本加本次终止尝试，校验委派上限。确认前逐项重验回执，CAS 冲突后只有重新读取同一绑定且完整内容一致才可继续。父检查点持久化失败时，重读同一子任务回执即可继续，不能再执行业务。 〔[T37-08.42](../../docs/progress/evidence/orchestration-agent-stopped-ed6a9a82.json)〕

在 PostgreSQL 主库等待同步回放时中断会话。仅在注入用例中使用 3 秒租约，避免 750 毫秒租约的续租先阻塞。主库必须使用 remote_apply。仅当当前库、应用名、活动状态、完整 SQL 和 SyncRep 唯一匹配时才能终止连接。无论成功或失败都要恢复备库回放。计费 INSERT 已落盘但 Journal 仍为 Executing 时，重复恢复必须保持原检查点、预留及修订号 0。终态 COMMIT 确认丢失时，写端须得到原运行号的 CommitUnknown。待复制追平后另行断链、停主、提升。两条路径均拒绝旧队列令牌及迟到的子任务取消。 〔[T37-08.41](../../docs/progress/evidence/orchestration-agent-lost-ack-b0f019e0.json)〕

`ActivityGuard` 在第一次等待终态写入之前进入 `Reconcile`。此时丢弃 future 仅取消本机执行并释放控制槽，不再使用原修订号写 Cancelled。只有 `Cancel` 阶段且无未决 Provider 操作才允许异步取消 CAS。`Finished` 阶段不再触及控制表。恢复时核对请求绑定、输出与计量。提交前中断时从版本 0 恢复，提交后丢确认时读取版本 1，两者重复恢复仍为版本 1。 〔[T37-08.36](../../docs/progress/evidence/orchestration-agent-drop-cas-e8a6752d.json)〕

配置 `register_billing_gateway` 时要求明确的 GatewayCodec、有效凭据以及无用户信息、查询串和片段的 HTTPS 基址，回环测试允许 HTTP。Router 必须绑定实际租户和已接纳的 PostgreSQL 尝试。每个调用在预留完成后创建独立的带标识客户端视图。并发普通调用和流式调用不能共用可变标识。模型返回成功后用量落账，保留 Pending 和额度直到取得独立凭证。只有明确未派发的尝试可以重新选路。 〔[T37-08.35](../../docs/progress/evidence/orchestration-dispatch-receipt-afba1f86.json)〕

`open_billing_http` 在初始化之前领取 MCP 逻辑会话，所有请求、通知、补读和关闭均携带同一个标识。正常关闭也保留 Reserved，并返回 `McpError::OutcomeUnknown` 提醒宿主查账。不能通过再次关闭、重连或新建会话释放额度。接管者按原操作号核验累计用量，包括此前代次。标准 `open_http` 和 stdio 不变。

两种网关均读取 `parrot-receipt-id`，值为上述查询标识。服务须将它与已认证的主体、真实业务请求、路由和最终账单持久关联，拒绝不一致的重复请求。标识不能充当权限凭证。账务查询客户端显式调用 `with_opaque_receipts()`，沿用原 GET 路径形状、挑战、签名世代和五分钟有效期上限。

| resource | 账单结构 | 签名域 |
| --- | --- | --- |
| provider-charge | `ProviderCharge { lookup_id, receipt, usage }` | `parrot.provider-charge.v1` |
| mcp-charge | `McpCharge { lookup_id, receipt_id, cumulative, exhausted }` | `parrot.mcp-charge.v1` |

签名方使用相应类型的 `SettlementStatement::signing_bytes`。查询端只接受配置的格式，核对摘要后按本地记录还原完整绑定，再执行预算和版本检查。升级时先部署服务端，再启用新客户端。切回普通模式前须先结清已预留的外部账单。切换协议时禁止重发原始推理或工具调用。
