# 编排开发者手册

第一天先做一个能被测试的节点。第二步把它放进一张会暂停的图。第三步模拟宿主退出，验证新进程能接管。等这三步都有可检查的结果，再加入模型、外部服务和审批。这样发生故障时，可以把业务逻辑错误、图定义错误和恢复错误分开定位。

## 从可执行工程开始

在仓库根目录运行以下两项。第一个程序只有一次纯内存转换，成功条件是断言通过。第二个程序展示更多控制流。外部项目按自己的依赖名引入 Tokio，不直接复制工作区别名。

```sh
cargo run --locked -p parrot-orchestration-runtime --example normalize
cargo run --locked -p parrot-orchestration-runtime --example orchestration_showcase
```

打开[完整示例](../api/graph.md)。为应用、运行时、流程、版本和本次运行各取一个可区分的标识。在 `FlowDefinition` 里给输入、状态和输出分别指定描述符。将节点的 kind 与 `NodeRegistry::with_executor` 的键逐字对齐。在当前线程运行时里先试一个快速纯函数。若函数需要等待网络，请切换到异步执行器，阻塞工作要另行隔离。

## 实现有外部效果的执行器

以写入订单备注为例。按照 [NodeExecutor](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L243) 的签名实现 `execute`，从 `NodeContext` 取得经过准入的输入。构造备注前校验长度、用户权限和租户。写入时使用可重查的业务标识。若启用外部取消，把取消句柄传给底层客户端，给已派发操作提供中断标识。测试执行过程中取消，随后主动查原备注，确认没有发生第二次写入。

需要消费消息时，由 `accepted_input` 提供接纳信息，确认动作放入 `on_commit`。提交失败时通过 `on_abort` 按持有的凭据退回。进程突然退出时这两个回调都可能没有机会执行，因此来源还要支持过期回收。做一次真正的重启测试，把消费者和进程内变量全部销毁，确认上一条消息仍能按原身份找到。

## 逐步接入其他应用

先把[流程节点](05-workflow-nodes.md)接进来，让人工任务产生一个明确等待点。再用[决策](06-decision-rules.md)替换固定审批条件，用[状态机](07-fsm-decision.md)检查业务状态。Actor 负责已有消息服务，优先共享受管运行时。Agent 负责读取附件并生成提议，MCP 仅提供授权工具。让 Scheme 宿主发起同一流程时，继续使用相同的版本、预算和身份边界。

每增加一个边界，保留一条正常样本和一条失败样本。发布前从干净消费者工程重建，执行[发布验收](10-qualification.md)，将旧版等待中的运行交给新版本恢复，检查回滚后的只读路径。没有恢复证据时限制为新建流程试用，不能把所有存量实例同时迁过去。

## 源码定位与公开成员

按全特性库存列出，成员按名称排序，枚举顺序不代表协议编码。源码行对应 `2a107d01`。表内只列直接公开成员，完整泛型、实现和特性条件以源文件为准。

|定义与位置|字段或枚举分支|固有方法或契约方法|
|---|---|---|
|[`parrot_orchestration_runtime::MemoryNode`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L514) struct L514|—|`new`|
|[`parrot_orchestration_runtime::NodeRegistry`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L3456) struct L3456|—|`executor_for`、`register`、`register_join_reducer`、`with_application_commands`、`with_executor`|
|[`parrot_orchestration_runtime::NodeExecutor`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L243) trait L243|—|`accepted_input`、`bind_schemas`、`child_attempt`、`child_steps`、`confirm_resolution`、`confirm_stop`、`execute`、`execute_with_cancel`、`failed_child_usage`、`input_receipt_id`、`interrupted_operation_id`、`on_abort`、`on_commit`、`recover_attempt`、`reservation`、`resolution_proof`、`usage`|
|[`parrot_orchestration_runtime::NodeError`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L66) enum L66|`Cancelled`、`Failed`、`NonRetryable`|—|
|[`parrot_orchestration_core::SchemaRegistry`](../../crates/parrot-orchestration/parrot-orchestration-core/src/schema_registry.rs#L67) struct L67|—|`admit`、`check_compatibility`、`deployment_pin`、`deployment_snapshot`、`freeze`、`get`、`register`、`register_validator`、`resolve_reference`、`restore_snapshot`、`retire`、`validate`|
|[`parrot_orchestration_core::SchemaKind`](../../crates/parrot-orchestration/parrot-orchestration-core/src/schema.rs#L11) enum L11|`Any`、`Bool`、`Bytes`、`Integer`、`List`、`Map`、`Media`、`Null`、`Number`、`Text`|—|
|[`parrot_orchestration_core::OrchestrationValue`](../../crates/parrot-orchestration/parrot-orchestration-core/src/value.rs#L5) enum L5|`Bool`、`Bytes`、`Integer`、`List`、`Map`、`Media`、`Null`、`Number`、`Text`|`at_pointer`、`numeric_cmp`、`text`、`validate`、`validated_digest`|
|[`parrot_orchestration_core::MediaValue`](../../crates/parrot-orchestration/parrot-orchestration-core/src/value.rs#L22) struct L22|`bytes`、`media_type`、`metadata`、`reference`、`uri`|—|
|[`parrot_orchestration_runtime::CancellationHandle`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L3520) struct L3520|—|`cancel`、`cancelled`、`is_cancelled`、`is_paused`、`new`、`pause`、`resume`、`resumed`、`subscribe`、`subscribe_pause`|

## 从第一张图到规则求值

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md)。

### 验证授权在重试和恢复时仍然有效

以下专项覆盖退避期间撤权、完成缓存、授权源中断、控制面取消、独立连接池撤权及队列输入隔离。数据库用例需要预先设置 `PARROT_ORCHESTRATION_DATABASE_URL` 指向专用测试库，未配置时不能作为数据库验收。见 [T37-03.36](../../docs/progress/evidence/orchestration-live-policy-a1a4a57e.json) 和 [T37-05.38](../../docs/progress/evidence/orchestration-live-policy-a1a4a57e-postgres.json)。

```sh
cargo test --locked -p parrot-orchestration-runtime --lib online_policy
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres worker::worker_online_policy
```

```sh
cargo test --locked -p parrot-orchestration-runtime --lib scoped_capability
cargo test --locked -p parrot-orchestration-scheme-adapter --lib scoped_capability
cargo test --locked -p parrot-orchestration-scheme-api --lib wire::tests::
```

第一组验证到期后不再派发，以及版本变化后拒绝恢复。第二组检查授权名称相同、策略版本不同的
continuation 产生不同摘要。第三组对比旧版消息字节并验证新策略不能被旧读者误读。
数据库专项需要真实 PostgreSQL，见[本版命令和环境](../../docs/progress/evidence/orchestration-policy-admission-4488a3e0.json)。

### 在付款中断后核对结果

复验固定退避和持锁退出可在主仓执行以下命令。

```sh
cargo test --locked -p parrot-workflow-runtime --lib workflow_activity_observes_declared_retry_delay
cargo test --locked -p parrot-orchestration-runtime --lib retry_tests::
cargo test --locked -p parrot-orchestration-durable --lib file_lock
cargo test --locked -p parrot-orchestration-durable --test activity process_exit_during_backoff
```

最后一项在第一次失败落盘后退出子进程。恢复时检查到期时间和操作号，最终调用账本应为两次。
测试会先用另一个操作号尝试接管，断言不会调用替代执行器，原检查点不变，再以原号恢复。
见[跨进程换号回归](../../docs/progress/evidence/orchestration-operation-binding-515b820b.json)。
核对[重试测试](../../docs/progress/evidence/orchestration-retry-policy-8162c018.json)与[文件锁测试](../../docs/progress/evidence/orchestration-durable-lock-8162c018.json)。

在主仓根目录执行以下测试，使用模拟付款处理器和真实文件存储。

```sh
cargo test --locked -p parrot-orchestration-durable --test activity
cargo test --locked -p parrot-workflow-runtime --lib payment_compensation_write_failure_requires_reconciliation
cargo test --locked -p parrot-orchestration-runtime --lib task_owner_
```

第一组的子进程分别在心跳提交和完成回执写入后退出。前者过期后按操作号进行只读对账，
后者从已确认记录恢复，两者都不能再次调用付款。第二组检查补偿登记缺失时手工提交 paid 仍被拒绝。
第三组检查父任务被丢弃及执行任务异常退出。对照[业务心跳](../../docs/progress/evidence/orchestration-activity-heartbeat-fa681816.json)、
[补偿登记](../../docs/progress/evidence/orchestration-compensation-proof-fa681816.json)和[任务中断](../../docs/progress/evidence/orchestration-task-owner-fa681816.json)的运行记录。

教程示例覆盖开发 profile。生产实现必须同时遵循
[`PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md`](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md) 中的 CAS、lease、scheduler、事件 cursor、Unknown 和恢复协议。

三方代码评审的有效问题、已记录但未落地的生产能力和验收优先级见
[`PARROT_ORCHESTRATION_THIRD_PARTY_REVIEW.md`](../../docs/PARROT_ORCHESTRATION_THIRD_PARTY_REVIEW.md)。

这份教程把常见场景串成一条可执行路径。每个应用都建立在同一套 Flow、NodeContext、Schema、事件、取消和 Durable 合同上。Workflow、Decision 和 Agent 保持平级，节点可以按需要使用内存执行器或 Parrot Actor。

### 创建一个纯内存节点

纯内存节点适合规则、转换和轻量流程，不需要启动 Actor Runtime。

从仓库根目录执行 `cargo run --locked -p parrot-orchestration-runtime --example normalize`。
成功时断言通过，退出码为 0。示例源码位于 `crates/parrot-orchestration/parrot-orchestration-runtime/examples/normalize.rs`，
也是 Runtime 的 Rust 文档测试。这里沿用工作区中 Tokio 的依赖名 `tokio_orchestration`。

```rust
use parrot_orchestration_core::{
    ExecutionPolicies, ExecutionProfile, FlowDefinition, NodeSpec, OrchestrationValue,
    SchemaDescriptor,
};
use parrot_orchestration_runtime::{InlineRuntime, MemoryNode, NodeRegistry};
use std::collections::BTreeMap;
use std::sync::Arc;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tokio_orchestration::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?
        .block_on(normalize())
}

async fn normalize() -> Result<(), Box<dyn std::error::Error>> {
    let flow = FlowDefinition {
        id: "normalize".into(),
        version: 1,
        input_schema: SchemaDescriptor::any("input")?,
        state_schema: SchemaDescriptor::any("state")?,
        output_schema: SchemaDescriptor::any("output")?,
        nodes: vec![NodeSpec {
            id: "normalize".into(),
            kind: "memory.normalize".into(),
            version: "1".into(),
            input_schema: SchemaDescriptor::any("node-input")?,
            output_schema: SchemaDescriptor::any("node-output")?,
            config: OrchestrationValue::Null,
            execution: ExecutionProfile::Inline,
            timeout_ms: None,
            max_attempts: 1,
            required_capabilities: Default::default(),
            metadata: BTreeMap::new(),
        }],
        transitions: vec![],
        policies: ExecutionPolicies::default(),
    };

    let registry = NodeRegistry::default().with_executor(
        "memory.normalize",
        Arc::new(MemoryNode::new(|context| match context.input {
            OrchestrationValue::Text(value) => Ok(OrchestrationValue::text(value.trim())),
            value => Ok(value),
        })),
    );
    let runtime = InlineRuntime::new("demo", "inline", flow, registry)?;
    let result = runtime
        .run("normalize-1", OrchestrationValue::text(" hello "))
        .await?;
    assert_eq!(result.output, OrchestrationValue::text("hello"));
    Ok(())
}
```

### 条件分支和并行 Join

从仓库根目录执行 `cargo test --locked -p parrot-orchestration-runtime --lib durable_failure_`。
三个用例分别演示付款与错误分支并行、两节点仅剩一步预算、节点成功但流程输出非法。
第一个用例先读取 `payment-1`，再提交付款结果。恢复后应读到原校验错误，检查点版本不变。
对照[测试记录](../../docs/progress/evidence/orchestration-runtime-terminal-eae8bb97.json)检查输出。

边可以判断上游输出、已更新状态或本步已接纳事件。默认图是 DAG，循环必须显式开启并同时受 `LoopPolicy` 和 `max_steps` 限制。

```rust
TransitionSpec {
    from: "classify".into(),
    to: "approve".into(),
    condition: TransitionCondition::OutputEquals(OrchestrationValue::text("vip")),
}
```

在已注册 `graph.deploy/v1` 并授予权限的外部工程中，[T37-03.42](../../docs/progress/evidence/orchestration-branch-conditions-489a28d0.json) 的 Scheme 调用如下。Rust 测试节点分别提供补丁、事件类型和明确失败。状态中 `a/b` 的首项为 `"match"` 时命中 equal，flag 存在且值为 Null 时仍命中 exists。

```scheme
(component-call "graph.deploy/v1"
  '("rules" 1 (("source" "scheme") ("equal" "scheme") ("exists" "scheme")
               ("paid" "scheme") ("caught" "scheme"))
     (("source" "equal" "state-equals" "/a~1b/0" "match")
      ("source" "exists" "state-exists" "/flag")
      ("source" "paid" "event-accepted" "order.paid")
      ("source" "caught" "failure"))))
```

```sh
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml scheme_routes_state
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test workflow_commands
```

第二条命令验证文件收件箱。付款在运行前到达或等待后接纳，进程在提交后退出，恢复后只执行 input 和 receipt。错误类型和历史事件两个分支都不能执行。

运行 `cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test feed`。监控接受前三条快照，业务只确认第一条。服务写入确认后退出，两位调用者均收到 Unknown。重启后分别从第四条和第二条开始。再尝试用业务身份提交快照或读取另一个消费者的位置，均应拒绝。设置隔离的 `PARROT_ORCHESTRATION_DATABASE_URL`，运行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres feed_service_handoff`。两个连接池先后服务同一消费者，游标到达第四条后旧快照无法使其倒退。 〔[T37-05.62](../../docs/progress/evidence/orchestration-subscription-rpc-46b87a26.json)〕

执行 `cargo test --locked -p parrot-orchestration-durable --test local_feed --test runtime_atomic`。写入五条事件，在第三条建立监控快照。第一次重连以游标零调用 `read_feed_page` 会得到 `CursorExpired`。保存摘要后再调用 `ack_feed_snapshot`，下次读取从第四条开始。若期间快照变化，重新拉取后再次核对。另一个逐笔消费者使用 `read_feed` 从第一条开始。独立进程确认首条后退出，重连只收到第二条，未确认前不会继续送第三条。 〔[T37-05.61](../../docs/progress/evidence/orchestration-shared-feed-a5e4d159.json)〕

在隔离 PostgreSQL 库设置 `PARROT_ORCHESTRATION_DATABASE_URL`，运行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres feed`。同一份 `tests/support/feed.rs` 核验快照与逐条消费。文件缺字段、游标损坏、身份不匹配或跳号会报冲突。遇到确认结果未知时先重新读取已确认位置并核对本地业务结果。

配置隔离数据库，执行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres retention::feed_retention:: -- --nocapture`。确认数据库连接已启用，未配置时测试会提前返回。四项场景见 `tests/postgres/feed_retention.rs`。让前 3 条过期并保持第 4 条在线。监控从快照确认到 3，业务游标仍为 1。业务重连两次都应读到第 2 条的相同事件号。再执行多段补读、缺段和损坏回滚、旧策略与回读失败保护，回填后核对原始事件和消费者位置。 〔[T37-05.54](../../docs/progress/evidence/orchestration-feed-archive-d960de71.json)〕

设置隔离库的 `PARROT_ORCHESTRATION_DATABASE_URL`，运行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres -- --nocapture feed:: feed_ approval_race_and_replay compensation_dispatch_is_unique durable_queue_cancel_wins`。检查 10 项实际执行。先订阅并读取第 1 条，不确认就取消。使用同一消费者重连，应收到同一个事件号。确认后读取第 2 条，关闭接收端，游标仍停在 1。另一个消费者从 0 开始。对照审批竞争、退款重放和定时器重新领取的事件次数。 〔[T37-05.53](../../docs/progress/evidence/orchestration-lifecycle-feed-c4eca9f8.json)〕

准备隔离库并设置 `PARROT_ORCHESTRATION_DATABASE_URL`。在 Unix 运行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres retention:: -- --nocapture`，确认实际连接 PostgreSQL，检查 21 项通过。重点看并发修改只有一个版本生效、改回原配置后旧实例仍被拒绝、迁移地址后旧目录无法读取、缺事件时保留旧数组、两条旧消息中有一条不符时整批不变。 〔[T37-05.52](../../docs/progress/evidence/orchestration-retention-migration-cbe17a7e.json)〕

在 Unix 隔离 PostgreSQL 中配置 `PARROT_ORCHESTRATION_DATABASE_URL`，运行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres -- --nocapture retention::payload:: subflow_window::`。确认数据库可写且 11 项实际执行。129 条已确认投递分两次迁出，第一次保留检查点，第二次迁出最后一条和检查点。损坏第二个 Outbox 对象，回填应回滚且事件段仍在外部。恢复对象后再次回填，核实检查点相同、待投递数为零。 〔[T37-05.51](../../docs/progress/evidence/orchestration-payload-retention-1d324ce2.json)〕

在配置了 `PARROT_ORCHESTRATION_DATABASE_URL` 的隔离库执行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres subflow_window:: -- --nocapture`。确认实际连库。验证子定时器和事件等待可取消，父子分别追加 513 和 257 条历史后，归档并竞争恢复只产生一次结算。破坏任一方历史应拒绝结算。 〔[T37-05.50](../../docs/progress/evidence/orchestration-subflow-window-9d6bb584.json)〕

在隔离的 PostgreSQL 实例设置 `PARROT_ORCHESTRATION_DATABASE_URL` 后，运行以下五项测试。没有连接配置时数据库测试会提前返回。 〔[T37-06.45](../../docs/progress/evidence/orchestration-worker-heartbeat-1915c44e.json)〕

```sh
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres -- worker::activity_claim worker::revoked_claim --nocapture
```

先看 `managed_factory_binds_each_concurrent_activity_to_its_own_claim` 如何并发处理两份工作。再看 `remote_progress_outlives_initial_lease_and_survives_process_loss`。正常路径持久化四次心跳，故障路径在第二次心跳后以 75 退出。控制端读到进度 2，过期后保留 Unknown，不自动重派。测试替身返回结果后，核验原操作号和持久输出。生产环境必须将替身换成受信的只读业务查询。

运行 `cargo test --locked -p parrot-workflow-runtime --lib durable_timer_ -- --nocapture`。一个场景正常投递，另一个场景先写入再丢失确认。即使允许三次尝试，后者也只调度一次，使用领取的 `timer_id` 恢复，确认后输出 `delivered`。 〔[T37-06.44](../../docs/progress/evidence/orchestration-timer-unknown-52194c1b.json)〕

准备可写隔离库并配置 `PARROT_ORCHESTRATION_DATABASE_URL`，执行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres -- --nocapture production::bounded:: production::node_queue::bounded_process_recovery`。检查四项通过及数据库连接。追加 4097 条历史，按每页 31 条恢复，验证发件箱只含新增事件，归档后旧游标可跨越新旧分界。另用每页 1 条执行五类独立进程退出场景。 〔[T37-05.49](../../docs/progress/evidence/orchestration-recovery-window-3992d017.json)〕

在 Unix 隔离环境配置 `PARROT_ORCHESTRATION_DATABASE_URL`，运行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres retention:: -- --nocapture`，必须观察到 6 项用例且数据库实际可连接。以 257 条事件为例，0、128 和 256 是三个段的起点。包含 Unknown 和决策审计的前两段分别保留 30 天和 60 天。第 8 天只允许最后一段移出。读取从 127 开始的 129 条后，下一游标是 256。第二段回读失败应保留在线数据，修复后重试仍只有三个外部对象。 〔[T37-05.48](../../docs/progress/evidence/orchestration-event-retention-8331ce0f.json)〕

在隔离库设置 `PARROT_ORCHESTRATION_DATABASE_URL`。运行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres node_queue:: -- --nocapture`。一个测试循环五种子进程退出。81 在业务落库后退出，先证明没有外部回执时不能前进，再提供回执让第二节点运行。82 和 83 在整批提交前退出，分别核对费用 2 和 6。84 和 85 分别删除票据及破坏回执，原检查点不变且无新增业务写入。未配置数据库时不能据此验收。 〔[T37-05.47](../../docs/progress/evidence/orchestration-node-queue-dd95d04c.json)〕

设置隔离数据库的 `PARROT_ORCHESTRATION_DATABASE_URL` 后运行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres durable_queue -- --nocapture`。用 `z` 和 `a` 观察跨租户顺序按票据位置而非名称排列。子进程在首次提交前以 79 退出，确认恢复前检查点为空、原票据保持不变。启动 `serve` 后等租约到期，运行完成。另一个测试在首次提交前通过独立连接池取消，检查业务调用数为零。未配置数据库时不能认定验收通过。 〔[T37-05.46](../../docs/progress/evidence/orchestration-start-queue-f53b1886.json)〕

设置隔离库 `PARROT_ORCHESTRATION_DATABASE_URL` 并运行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres class_quota -- --nocapture`。第一个租户持有唯一的 cpu 单位，第二个租户仍有总槽位，但申请同一类别应被拒绝。另一个测试在执行中以 73 退出，租约到期前不能抢占，到期后第二个租户成功，旧检查点保持 InFlight。未配置数据库时不能用这组结果验收。 〔[T37-05.45](../../docs/progress/evidence/orchestration-class-quota-a1cbfadf.json)〕

运行 `cargo test --locked -p parrot-orchestration-agent-adapter --test application_stack agent_receipt`。子运行已产生结果但终态写回失败时，观察父流程进入 Unknown。重新加载后伪造输出应被拒绝。确认原回执后，父子合计两步、两次外部调用、32 字节、123 微单位费用，重放旧检查点不能再次结算。 〔[T37-08.24](../../docs/progress/evidence/orchestration-agent-receipt-07950da7.json)〕

设置指向隔离库的 `PARROT_ORCHESTRATION_DATABASE_URL` 后运行 `cargo test --locked -p parrot-orchestration-agent-adapter --features postgres --test application_stack postgres:: -- --ignored --test-threads=1`。子进程在 Journal 提交后以 77 退出。只读核对时子记录版本仍为 0，恢复后为 1，业务表按本次应用 ID 统计只有一行。

准备隔离 PostgreSQL 并设置 `PARROT_ORCHESTRATION_DATABASE_URL`，执行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres shutdown_ -- --nocapture`。核对 9 项执行。`shutdown_preserves_receipts_and_fences_late_payment` 同时处理已付款、失联付款和读取任务。停机后分别检查成功、原号 Unknown 和取消，三个结果都已确认且租约归零。`shutdown_during_locked_admission_returns_the_claim_without_dispatch` 演示停机与开工竞争，原付款只退回一次。 〔[T37-05.57](../../docs/progress/evidence/orchestration-worker-shutdown-098ec504.json)〕

将 `PARROT_ORCHESTRATION_DATABASE_URL` 指向隔离的 PostgreSQL 测试库后执行以下测试。缺少数据库配置会跳过涉及数据库的测试逻辑。 〔[T37-05.58](../../docs/progress/evidence/orchestration-receipt-pull-70692079.json)〕

```sh
cargo test --locked -p parrot-orchestration-durable --features receipt-http --test postgres production::operation_receipts:: -- --nocapture
```

在 `two_owners_pull_only_missing_roles_without_redispatch` 中，首个读者取得结果但费用暂不可查，预留仍为 40。接管者只查费用，两名竞争者中恰好一人结算为 7。再看 `reconcile_claim_after_process_exit_without_touching_queued_sibling`，子进程完成 SQL 测试写入后以 81 退出。接管者只查已领取的节点，另一个排队节点正常派发，最终两行各写入一次。

下方 `production::operation_receipts::` 测试现在包含七项。`independent_revocation_between_proof_and_commit_blocks_settlement` 在验签完成后由独立进程撤销权限。原检查点应保持不变，恢复原公钥后仍须使用新修订重签。`pending_sibling_retains_its_charge_during_managed_settlement` 验证第二笔缺少结果时先结算第一笔，费用从 80 变成 47，补齐后为 10。 〔[T37-05.56](../../docs/progress/evidence/orchestration-receipt-authority-e222c77c.json)〕

设置隔离 PostgreSQL 地址 `PARROT_ORCHESTRATION_DATABASE_URL`。运行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres production::operation_receipts:: -- --nocapture`。先到的费用凭证不能推进运行，手工提交同名输出也会被拒绝。再写入结果，两名恢复者中只有一个完成，预算从 40 结算至 7。将过滤器换成 `production::node_queue::bounded_process_recovery` 验证进程在业务提交后退出，未派发节点不能接收回执，已提交节点只对账，不再执行。 〔[T37-05.55](../../docs/progress/evidence/orchestration-operation-receipts-943c330f.json)〕

执行 `cargo test --locked -p parrot-orchestration-runtime --test failure_policy operation_usage`。两个并行节点各预留 40，先取得费用 7 的回执，剩余总占用为 47。新实例再取得另一笔费用 3，最终为 10。重复提交旧检查点不会二次退回。旧格式缺少原分配证明时保留全部预留。 〔[T37-03.51](../../docs/progress/evidence/orchestration-operation-usage-81649581.json)〕

执行 `cargo test --locked -p parrot-orchestration-runtime --test failure_policy missing_parallel_receipt`。节点 a 的回执可读，b 的执行中断。两次恢复都应返回 `b` 和 `payment-b`，检查点不变，两节点总执行次数保持为 2。PostgreSQL 队列测试还验证删除或破坏第二条回执时报告 `payment-step-b`。 〔[T37-03.50](../../docs/progress/evidence/orchestration-runtime-missing-receipt-07c8e3f9.json)〕

运行 `cargo test --locked -p parrot-orchestration-runtime --lib concurrency_tests`。用例把 Provider 并发设为 1，依次放入两个 Provider 节点和一个 CPU 节点。第一个 Provider 阻塞时，第二个等待，CPU 节点完成。释放第一个后第二个继续，最终用量清零。另用配置了隔离数据库的 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres parallel_profile_requires` 复验生产配置。未设置数据库时该测试会提前返回。 〔[T37-03.49](../../docs/progress/evidence/orchestration-concurrency-3a218824.json)〕

运行 `cargo test --locked -p parrot-orchestration-runtime --lib wave_tests`。三条分支各需 4 字节、一次调用和 3 微单位费用。用 12 字节、3 次调用和 9 微单位费用验证恰好够用，再提前消费任一维度的一单位。检查拒绝时调用数为零，重放保留相同原因。宽度取 1、2 和 3。 〔[T37-03.48](../../docs/progress/evidence/orchestration-wave-admission-5ab3ce75.json)〕

运行 `cargo test --locked -p parrot-orchestration-runtime --test failure_policy`。检查缺失操作号时同批调用数为零。子任务保留 4 步，确认使用 2 步后连同父步骤一共记 3 步。两个 `in_flight` 用例在预留资源后丢弃运行 future，再用新的 Runtime 读取检查点并恢复。 〔[T37-03.47](../../docs/progress/evidence/orchestration-failure-policy-b59ba040.json)〕

运行 `cargo test --locked -p parrot-orchestration-runtime --test join_policy`。观察 `b`、`c`、`a` 的优先级顺序。两票时选中 `b`、`c`，若 `b` 已明确失败则选 `c`、`a`。全部前驱都未调度会跳过汇合，仅有一个成功且其他分支均已结束则两票汇合失败。运行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml scheme_routes_state`，检查原生节点声明 `("merged" "scheme" "join" "quorum" 2)`、未命中分支、非法票数与未授权归约器。 〔[T37-03.46](../../docs/progress/evidence/orchestration-join-policy-0105065d.json)〕

运行 `cargo test --locked -p parrot-orchestration-runtime --test loop_policy`。等待测试将 Runtime 重建两次，第三次调度前返回 loop_iterations。Scheme 节点可写成 `("repeat" "scheme" "loop" "visits" 2 #f)`。宿主必须允许循环，脚本不能放宽模板策略。执行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml scheme_loop_header` 检查两次进入后正常退出，以及零值、超额和遗漏声明的拒绝。 〔[T37-03.45](../../docs/progress/evidence/orchestration-loop-policy-2856356f.json)〕

执行 `cargo test --locked -p parrot-decision-runtime --test expressions`。订单测试用 25 乘以 4，金额达到 100，已付款且下单日期为闰日。FirstMatch 在 12 步内返回 ship，11 步预算返回 PredicateBudgetExceeded。执行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml frozen_scheme_invoice_expression_replays_at_exact_window_end`，检查窗口 [0,5) 中的 0 和 4 毫秒命中，5 毫秒不命中，冻结 Schema 拒绝字符串时刻。 〔[T37-10.49](../../docs/progress/evidence/orchestration-decision-expressions-5e47d675.json)〕

在 PostgreSQL 17 工具可用的环境执行 `python3 -B tools/orchestration_queue_failover.py --case decision-cache --local-only`。检查 `warm`、`revoked` 两轮的 `calls` 均为 `[1,0,0,1,1]`。`access_revision` 应为 3，`fixed` 和 `fresh` 是部署修订 1 和 2，两者选择的策略版本分别为 2 和 1。 〔[T37-10.62](../../docs/progress/evidence/orchestration-decision-cache-handoff-0f696873.json)〕

运行 `cargo test --locked -p parrot-decision-core -p parrot-orchestration-agent-adapter --test fact_cache --test mcp_fact`。断连用例先得到 Unknown，恢复连接后主动重读，再次读取命中缓存，服务端仅收到一次工具请求。并发测试暂停首个读取，第二个先返回 7，首个随后返回 3。迟到请求得到原操作号，第三次仍读到 7。 〔[T37-10.61](../../docs/progress/evidence/orchestration-decision-fact-cache-935a8014.json)〕

在具备建 Schema 权限的一次性 PostgreSQL 测试库设置 `PARROT_ORCHESTRATION_DATABASE_URL`，运行 `cargo test --locked -p parrot-decision-runtime --features postgres --test compiled_policy postgres::shared_cache::fact_deadline:: -- --ignored --nocapture`。七项应全部通过。缓存等待 600 毫秒而请求只剩 400 毫秒时，命中不能返回、未命中不能派发。回填受阻时，核对原操作号、禁止自动重试、缓存为空且唯一连接仍可用。 〔[T37-10.60](../../docs/progress/evidence/orchestration-decision-fact-deadline-5948f48c.json)〕

设置隔离测试库 `PARROT_ORCHESTRATION_DATABASE_URL`，运行 `cargo test --locked -p parrot-decision-runtime --features postgres --test compiled_policy postgres::shared_cache:: -- --ignored --nocapture`。六个用例覆盖首次授权、跨进程命中和撤权、过期与篡改、等待期间撤权、撤权后重新授权以及冲突回填。`waiting_repeatable_reader_sees_revocation_after_lock` 在连接默认可重复读时阻塞读者，撤销权限并释放锁后须返回 `Denied`。`revoke_regrant_during_dispatch_rejects_late_fill` 的迟到响应须保留原操作号并返回不可自动重试的 `OutcomeUnknown`。 〔[T37-10.52](../../docs/progress/evidence/orchestration-decision-shared-cache-23a76084.json)〕

执行 `cargo test --locked -p parrot-decision-runtime --test compiled_policy` 对照遍历与编译路径，再配置隔离 PostgreSQL 执行下方数据库命令。两组各 7 项。查看 `snapshot_collision_and_run_admission_are_one_transaction`，并发提交同一个运行号和两个不同快照，只有一方生效，失败方的快照不存在。`independent_process_restores_exact_input_snapshot_and_policy` 验证回滚后旧运行继续使用原策略和事实，新运行可以复用同一事实但缓存键不同。 〔[T37-10.51](../../docs/progress/evidence/orchestration-decision-index-facts-2b252ba0.json)〕

配置隔离库 `PARROT_ORCHESTRATION_DATABASE_URL`，执行 `cargo test --locked -p parrot-decision-runtime --features postgres --test compiled_policy postgres:: -- --ignored --nocapture`。查看 `tests/compiled_policy/postgres.rs` 的 `promotion_rollback_kill_and_new_process_recovery`。先让版本 2 接收全部灰度流量，再切主版本和回滚，独立进程恢复的 `fixed` 仍使用 2，新运行使用 1。停用时两条路径均拒绝，解除后可继续原运行。另三项测试覆盖竞争、撤权、损坏及错误样例。 〔[T37-10.50](../../docs/progress/evidence/orchestration-decision-deploy-2ba6c8db.json)〕

执行 `cargo test --locked -p parrot-decision-runtime --test compiled_policy`。打开测试 `rejected_publication_preserves_the_live_version_and_never_leaves_a_draft`，比较合法样例和多写一条 evaluated_rules 的样例。后者发布失败，v1 仍生效。执行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml decision_table_cache_and_replay_share_frozen_order_schema` 验证冻结订单 Schema 拒绝字符串价格，整数输入发布成功。 〔[T37-10.48](../../docs/progress/evidence/orchestration-decision-compiled-b7fc0e96.json)〕

设置专用测试库的 PARROT_ORCHESTRATION_DATABASE_URL 后运行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres production::history:: -- --nocapture`。应有 6 项通过。并发测试构造 257 条事件，两个监督器合计只归档一次，生成三段。从序号 127 读取 129 条应返回 127 至 255，下一游标为 256。故障测试篡改最后一条事件，归档失败后应查不到任何段或段引用。仅在隔离测试库内调整时间和事件内容。 〔[T37-05.44](../../docs/progress/evidence/orchestration-postgres-history-949792aa.json)〕

为测试提供专用 PostgreSQL 数据库和 PARROT_ORCHESTRATION_DATABASE_URL，执行 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres production:: -- --nocapture`。检查环境变量确已设置，数据库缺失时集成测试可提前返回。用例 concurrent_tenants_share_weighted_slots_and_renewal 将全局额度设为 3，每租户额度设为 2。租户 A 预留 2 份后，B 预留 2 份会失败，预留 1 份可成功。crashed_process_holds_capacity_until_database_expiry 验证进程退出后的配额释放，recovery_reserves_saved_width_before_consuming_pause 验证原暂停运行的恢复预算。 〔[T37-05.43](../../docs/progress/evidence/orchestration-production-quota-dec5e9aa.json)〕

在仓库根目录运行 `cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test workflow_restart`。查看 orders 函数，ACTIVITY 版本 1 执行纯计算，版本 2 发货，WAIT_EVENT 使用独立版本。七个进程依次启动、收款、尝试替换发货实现、提交后退出、再次尝试替换、恢复、重复恢复。两次替换都必须失败。发货节点在创建唯一文件前核对已持久化操作号，原版本只能发货一次。 〔[T37-03.44](../../docs/progress/evidence/orchestration-deployment-0df87959.json)〕

在上面的 Scheme 边中，把 `("source" "paid" "event-accepted" "order.paid")` 改成 `("source" "paid" "priority" 5 "event-accepted" "order.paid")`。Rust 使用 `let edge = edge.with_priority(5);`。DAG 汇合仍等待全部前驱结束。启用优先级后，多份输入按命中边优先级及来源节点 ID 排序。 〔[T37-03.43](../../docs/progress/evidence/orchestration-edge-priority-6c018f51.json)〕

运行 `cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test workflow_restart`。观察 open 先派发 payment，收到付款后 ship 排在 audit 前。外部 VM 的 scheme_routes_state 测试中，early 先派发，但 late 进入 merged 的边优先级更高，故列表为 late、early。

运行 `cargo test --locked -p parrot-decision-core --test predicate_boundaries`。缺失 risk 时不应命中允许规则。整数 9007199254740993 应大于浮点阈值 9007199254740992.0，作为同一上限时 Schema 应拒绝这个整数。 〔[T37-10.47](../../docs/progress/evidence/orchestration-predicate-truth-a0656312.json)〕

```rust
let result = runtime
    .run_parallel("fanout-1", input, &CancellationHandle::new())
    .await?;
```

### Schema 和多媒体

### 用 Scheme 定义订单约束

部署脚本可以返回 `'(record (prices (list integer)) (paid bool))`。宿主取得 Datum 后按以下顺序安装。

```rust
let compiled = Arc::new(SchemeSchema::from_datum("order", 1, &datum)?);
let schema = compiled.descriptor().clone();
let mut schemas = SchemaRegistry::default();
let key = schemas.register_validator(compiled, CompatibilityMode::Exact, vec![])?;
schemas.freeze(&key)?;
flow.input_schema = schema;
let runtime = InlineRuntime::new("billing", "local", flow, nodes)?
    .with_schema_registry(Arc::new(schemas))?;
```

订单必须同时包含 prices 和 paid 两个字段。prices 中的字符串 "5" 不能替代整数 5。
从仓库根目录运行外部消费者，查看完整的 VM、持久恢复和迁移用例。

```sh
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --lib schemas::
```

四项测试位于 `integration/parrot-scheme-rust-orchestration/src/schemas.rs`。
其中一个用例修改已完成检查点中的输出，使用原幂等键重新读取时应失败。
另一个用例以同一版本号分别注册支付和退货迁移，只有产生合法目标状态的迁移会通过。

### 媒体输入与 JSON 投影

Scheme datum 是第一性来源。需要交换时可以使用受控 JSON Schema 子集。媒体值只使用一个传输来源，URI、内联字节和持久引用不能同时存在。持久引用使用显式 namespace/key 字段。

```rust
let image = OrchestrationValue::Media(MediaValue {
    media_type: "image/png".into(),
    uri: Some("https://media.example/image.png".into()),
    bytes: None,
    reference: None,
    metadata: BTreeMap::from([(String::from("alt"), String::from("invoice"))]),
});
let input_schema = SchemaDescriptor::json_projection(
    "invoice-input",
    1,
    serde_json::json!({
        "type": "object",
        "required": ["image"],
        "properties": {"image": {"type": "object"}}
    }),
    SchemaKind::Map,
)?;
```

### Decision 应用

Decision 规则在纯内存模式执行，规则版本、命中列表和解释都会返回。外部时间、随机数和 Provider 调用必须由应用显式注入。

```rust
let decision = rules.evaluate_with(&input, ConflictStrategy::ErrorOnTie)?;
println!("version={} hits={:?}", decision.explanation.policy_version, decision.explanation.matched);
let node = DecisionNodeExecutor::new(rules)?;
let registry = NodeRegistry::default().with_executor("decision", Arc::new(node));
```

### DecisionTable 和组件边界

DecisionTable 的列是输入路径，行是固定值和输出。表格会 lowering 成 RuleSet，因此仍然使用同一套冲突策略、谓词预算、解释和 replay。

```rust
let table = DecisionTable {
    id: "shipping".into(),
    version: "v1".into(),
    input_schema: any_schema("input"),
    output_schema: any_schema("output"),
    columns: vec!["country".into(), "tier".into()],
    rows: vec![DecisionTableRow {
        id: "cn-vip".into(),
        priority: 10,
        values: vec![OrchestrationValue::text("CN"), OrchestrationValue::text("vip")],
        output: OrchestrationValue::text("express"),
    }],
    default_output: OrchestrationValue::text("standard"),
};
let rules = table.to_ruleset()?;
```

### 输入快照、Unknown、动作提案和治理

生产入口先通过 `DefaultInputAdapter` 固定租户、来源、请求 id 和输入摘要，再把外部事实写入 `FactSnapshot`。同一 snapshot id 只能写入同一 digest，恢复时若内容不同会得到 CAS 错误。

```rust
let input = DefaultInputAdapter.adapt(
    raw_input,
    rules.input_schema.clone(),
    InputAdaptationContext {
        tenant_id: "tenant-a".into(),
        source: "http".into(),
        request_id: "request-1".into(),
        logical_time: 42,
    },
)?;
let snapshot = FactSnapshot::new(
    "snapshot-1",
    "tenant-a",
    1,
    42,
    facts,
    fact_sources,
)?;
let outcome = decision_executor.evaluate_outcome(&input.value);
```

`DecisionOutcome::Unknown` 必须原样进入事件和恢复记录。`ActionProposal` 只表示待执行的意图，必须经过 `GovernancePolicy::authorize`，高风险结果得到 `RequireApproval` 后交给 Workflow HumanTask 或 Actor 审批流程。

`ProviderFactGateway` 是 MCP 或公司事实服务的统一边界。调用请求必须包含 capability、deadline、tenant、request id 和 idempotency key。网关拒绝无 capability、已过期 deadline 或空身份请求，并将 provider 失败映射为可重试 Unknown。普通模式只会复用仍有效且身份相符的缓存，跨进程防止重复派发需要下述持久对账模式。

#### 使用 MCP 作为事实来源

MCP 事实服务复用现有 Agent 会话。下面的 provider 不直接操作 JSON，而是把 MCP `AgentValue` 结果转换为编排权威值：

```rust
use parrot_agent_mcp::{McpCapabilities, McpSession, StreamableHttpTransport};
use parrot_decision_core::ProviderFactGateway;
use std::sync::Arc;
use parrot_orchestration_agent_adapter::McpFactProvider;

let transport = StreamableHttpTransport::new(&endpoint, token)?;

let session = Arc::new(tokio::sync::Mutex::new(McpSession::new(transport)));
session
    .lock()
    .await
    .initialize("2025-06-18", McpCapabilities::default())
    .await?;
let facts = Arc::new(McpFactProvider::new(session, "customer-facts"));
let gateway = ProviderFactGateway::new(facts, ["facts.read".to_owned()]);
```

`FactRequest.fact_name` 必须对应 MCP 工具名。网关会先执行 capability、deadline、身份和幂等 admission。工具返回的 `structured` 字段优先，文本、数据和媒体内容只在没有结构化字段时作为显式回退。断连后的写调用或回复丢失返回 `Unknown`，恢复流程应按幂等键对账，不能盲目重放工具副作用。可复现测试见 `tests/mcp_fact.rs` 和证据批次 `orchestration-decision-mcp-adapter-20261225`。

事实缓存通过 `FactCache` 注入。默认的 `InMemoryFactCache` 适合单进程，`FileFactCache::new_in_namespace` 支持单机重启和多进程复用。通过 `ProviderFactGateway::with_cache` 和 `with_cache_ttl_ms` 配置后，缓存键按 tenant、provider、fact name、required capability 和 idempotency key 隔离，逻辑时间过期会触发下一次 provider 读取。文件 cache 只证明本机恢复，跨主机仍需要带 fencing 和事务的 Durable Service。

#### 演练回执丢失与进程恢复

使用具备去重能力的业务工具 `customer_profile` 和只读工具 `profile_status` 时，将上例最后两行改为以下代码。宿主提供持久目录 `root`。每次重启必须复用相同命名空间和业务幂等键。

```rust
use parrot_orchestration_durable::FileDurableServiceStore;
use parrot_orchestration_runtime::DurableNamespace;

let scope = DurableNamespace::new("decision", "test", "tenant-a", "run-1");
let events = Arc::new(FileDurableServiceStore::new_scoped(root, &scope));
let provider = McpFactProvider::new(session, "customer-facts")
    .with_durable_recovery(events, scope, "customer_profile", "facts.read", "profile_status")?;
let gateway = ProviderFactGateway::new(Arc::new(provider), ["facts.read".to_owned()]);
```

服务端回显 `operation_id`，返回 `status`。完成时还要提供 `source_version` 和 `value`。在仓库根目录运行以下命令，stdio 用例需要 Python 3。

```sh
cargo test --locked -p parrot-agent-mcp --test json_rpc --test stdio_rpc
cargo test --locked --manifest-path integration/parrot-mcp-orchestration/Cargo.toml --all-targets
```

观察 `json_rpc_restart_queries_status_then_replays_offline`。首次请求由服务端接收后断线，结果为 Unknown。第二个客户端只调用 `profile_status`，第三个客户端在服务端停机后返回相同事实和来源版本。若查询返回 `not_found`，仍须保留 Unknown，因为状态索引可能尚未同步。

### 评分、Temporal 和 policy replay

从仓库根目录运行独立进程例程，需要可用的本机回环 TCP。

```sh
cargo test --locked --manifest-path integration/parrot-fsm-process-orchestration/Cargo.toml decision_recomputes_exact_distribution_after_actor_restart
```

例程传入 `state=Pending`、`event=score` 和空业务输入，分别用显式推断预算与默认配置求分布。核对 Approved 为 3/10，Pending 为 7/10。目标关闭后复用原账本应返回相同结果和摘要。换新策略版本却沿用原幂等键时必须报错。新一代目标使用全新账本，独立重算后结果也应一致。

`ScorePolicy` 负责确定性阈值和 tie-break，并拒绝非有限分数、越界概率和非有限阈值。`ErrorOnTie` 会把并列最高分报告为冲突。`calibrate_probabilities` 生成 Brier 报告。冷却、有效期和计数使用 `TemporalRule` 与 `TemporalState`，时间必须由调用方显式传入。需要跨重启或多 worker 更新时，将状态写入 `TemporalStateStore`。`FileTemporalStateStore` 使用 sequence CAS，旧 worker 的更新会失败并重新读取最新状态。策略变更使用 `RuleSet::diff`，旧 run 仍固定旧 policy version，紧急停用使用 `DecisionPolicyRegistry::set_kill_switch`。

完整生产实现还要绑定输入适配、feature snapshot、策略生命周期、概率/FSM、时间状态、解释审计、replay/diff、灰度实验、外部事实/MCP、缓存、安全治理和指标。每一项都需要独立测试与证据。教程示例只演示 lowering，不能替代生产门禁。

### Experiment arm 和 Shadow evaluation

`DecisionExperiment` 只负责稳定选择实验 arm。它使用 salt、tenant 和 subject id 计算固定
分桶，相同身份在重试和恢复时得到相同 policy version。实验统计、曝光持久化和自动 promotion
由上层 runtime 或部署服务负责。

```rust
let experiment = DecisionExperiment {
    id: "checkout-copy".into(),
    salt: "checkout-copy-v1".into(),
    arms: vec![
        ExperimentArm {
            id: "control".into(),
            policy_id: "checkout".into(),
            policy_version: "v1".into(),
            weight: 90,
        },
        ExperimentArm {
            id: "candidate".into(),
            policy_id: "checkout".into(),
            policy_version: "v2".into(),
            weight: 10,
        },
    ],
};
let arm = experiment.select("tenant-a", "user-1")?;
```

发布新策略前可以用 `RuleSet::shadow_evaluate` 做只读比较。它返回两个完整
`DecisionResult`、输出是否相同以及命中规则是否相同，不执行 `ActionProposal`。比较结果可以
写入审计事件，不能代替正式 policy selection，也不能把 candidate 的输出直接交给副作用执行器。

## 组装状态组件

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md)。

FSM 通过 `parrot-orchestration-fsm-adapter` 接入 Decision。依赖方向固定为
`parrot-orchestration-core`、`parrot-orchestration-runtime`、FSM adapter、
`parrot-fsm-core` 或可选的 `parrot-fsm-actor`。

```rust
let backend = Arc::new(FnFsmBackend::new(|request| async move {
    // Call a typed parrot-fsm-core StateMachineEngine here. The backend must
    // persist its DecisionRecord before returning a probabilistic result.
    Ok(FsmResponse {
        output: serde_json::json!({"$type": "text", "value": "approved"}),
        operation_id: Some(request.idempotency_key),
        unknown: false,
    })
}));
let fsm_node = FsmNode::new(backend.clone());
let registry = NodeRegistry::default()
    .with_executor("decision", Arc::new(decision_node))
    .with_executor("fsm.transition", Arc::new(fsm_node));
```

推荐的 FSM 节点分工如下：

- `fsm.transition` 提交一个带幂等键的状态转移。
- `fsm.evaluate` 只返回规则命中，不提交状态。
- `fsm.distribution` 和 `fsm.belief` 返回 exact rational 或受标记的 approximate 结果。
- `fsm.simulate` 只执行有界计划，并使用独立 CPU budget。
- `fsm.replay` 校验完整 DecisionRecord、definition digest、snapshot version 和 RNG record。

FSM Context 与 OrchestrationValue 之间必须使用显式 tagged conversion。Media、Bytes、Reference 和 Symbol 不能隐式变成字符串。FSM action 先写 Durable effect intent，再由 outbox publisher 执行，CAS 失败或结果 Unknown 时不得自动重做外部副作用。

**复现 action 与检查点的原子提交**

```sh
cargo test --locked -p parrot-orchestration-fsm-adapter --features actor effects:: -- --nocapture
```

跟随 `src/effects/tests.rs` 的 `candidate`。订单从 new 转为 paid，invoice action
只返回意图。测试为父范围授予 `fsm.effect.invoice`，准备候选，提交后才能看见对应待发项。
同版本竞争者提交失败，不能多出另一张发票。另一个测试在写完业务回执后、ack 前退出子进程，
新发布者读取文件账本后只补 ack。验证恢复端的执行和查询计数均为 0。业务结果未知的场景
则必须先查账，原执行次数保持 1。见[六项验收](../../docs/progress/evidence/orchestration-fsm-effects-32789806.json)。

### 运行真实 FSM Actor consumer

仓库中的 `integration/parrot-fsm-orchestration` 是一个独立 consumer fixture。它不依赖
编排核心的 Actor 类型，而是在 consumer 中启动 `ThreadActorSystem`，把
`FsmServiceActor` 注册在 `/user/parrot-fsm`，再通过 `RemoteFsmClient`、
`DynEngineBackend` 和 `FsmNode` 执行节点。JSON 与 `+datum` 两种 Wire 都会经过相同的
tagged projection，重复 event id 会返回同一转移结果，缺失 instance 会保留结构化错误：

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 RUSTFLAGS='-C debuginfo=0' \
  cargo test --manifest-path integration/parrot-fsm-orchestration/Cargo.toml \
  --locked --all-targets --no-fail-fast
```

当取消句柄与后端 future 竞态时，`FsmNode` 返回稳定 operation id 的 `Unknown` 检查点。
这个结果要求恢复流程先查询 FSM 状态，再决定是否建立新的 generation。它不会把可能已经
接纳的状态转移当成普通取消重新执行。

生产部署还需要启用 generation fencing、tenant capability、Wire deadline、cancellation、replay nonce、结构深度限制和 exact rational 保真。完整整数区间、极大分布参数、NaN evaluator、负 Scheme timeout 和超大文件都必须返回失败结果。

### FSM snapshot 持久化

单机需要跨重启恢复时，可以使用 `parrot-fsm-core::FilePersistence`。它把每个 instance 写入独立的 JSON snapshot，并在 `with_instance_lock` 中使用操作系统文件锁。写入经过临时文件、`fsync`、原子 rename 和目录同步，旧 worker 退出后锁由内核释放。恢复和更新仍然必须检查 snapshot version，不能把旧版本结果覆盖新版本：

```rust
let persistence = Arc::new(FilePersistence::<String, ContextMap>::new("./var/fsm"));
let engine = StateMachine::builder::<String>("risk")
    .initial_state("created".into())
    .persistence(persistence)
    // states and transitions omitted
    .build_engine()?;
let restored = engine.restore("risk-42")?;
```

`FilePersistence` 适用于单机多进程和恢复 conformance。跨主机部署仍要使用实现相同 fencing、CAS、事务事件和备份恢复语义的 Durable Service。FSM snapshot 不能单独证明外部 action 已完成，action 结果仍需要 effect intent、outbox 和 operation reconciliation。

### 独立 FSM 与 Decision 概率策略

FSM 不要求依附 Decision。独立 Parrot 服务可以直接创建 FSM instance，并由业务 Actor、
Workflow、Agent 或 Scheme 宿主调用：

```rust
let backend = FnFsmBackend::new(|request| async move {
    // A standalone service can use the same backend without a Decision run.
    standalone_fsm_service(request).await
});
let result = backend.execute(FsmRequest {
    operation: FsmOperation::Transition,
    machine_id: "risk-review".into(),
    definition_version: "v3".into(),
    instance_id: "risk-review-1".into(),
    input: serde_json::json!({"event": "approve", "input": {}}),
    tenant_id: "tenant-a".into(),
    trace_id: "trace".into(),
    span_id: "span".into(),
    deadline_unix_ms: None,
    budget: BudgetSnapshot::new(100, 30_000),
    idempotency_key: "risk-review-1:approve".into(),
    metadata: serde_json::json!({}),
}).await?;
```

需要把 FSM operation 接入编排恢复时，在具体 backend 外包一层
`DurableFsmBackend`：

```rust
let durable = DurableFsmBackend::new(
    Arc::new(FsmServiceBackend::new(...)),
    Arc::new(memory_or_company_idempotency_store),
    "risk-decision",
);
```

成功响应按 operation key 持久化并可在进程重启后重放。另一个 worker 已经持有相同 key
时得到 `unknown=true`，恢复流程应先 reconcile。backend 已接受但无法确认完成时 lease
保持有效，避免自动重复外部 effect。示例只证明 adapter contract，跨主机 fencing、真实
Durable Service 和崩溃窗口需要独立场景证据。

具体恢复查询使用 `DurableFsmBackend::reconcile(&request)`。它只会在旧 fencing lease
过期后尝试领取 operation，调用底层 `FsmBackend::reconcile` 查询已经提交的 terminal
response。查询不到结果时仍保持 Unknown，并释放本轮临时 lease。`FsmBackend` 默认返回
`None`，因此生产 backend 必须接入自己的 operation ledger，不能在 reconcile 中盲目重新
执行副作用。`fsm.transition` 和 `fsm.actor` 未配置 `event_id` 时由 adapter 生成稳定的
`run_id:node_id:step_id` event id，FSM 端可以对相同事件做精确去重。

需要一次性带权选择时，Decision 使用 `StatelessProbabilistic` profile。它只声明候选、
权重、策略版本和业务解释，实际采样、seed、预算和 replay 由 FSM backend 完成。需要
多步状态、belief、Monte Carlo 或精确概率时，改用 `StatefulFsm` 并绑定真实 instance。
Decision 不另建一套概率分布实现。

在编排运行中调用概率 backend 时，使用 `ProbabilityRequestContext` 传播租户、request
id、trace/span、deadline、父级预算、幂等键和 replay digest。adapter 会通过
`ProbabilityResult::validate_for` 校验 seed、样本数和 replay digest，防止 backend 超出
父级预算或改变回放身份。FSM 返回明确的 Unknown
会得到 `DecisionError::OutcomeUnknown`，保留 operation id，恢复流程必须先 reconcile
或 resolve，不能把它当成普通概率错误重试。

保留本次请求和上下文。恢复时导入 `parrot_decision_core::DecisionProbabilityBackend`，对同一绑定的 backend 调用 `reconcile_probability_with_context(request, context).await`。查询得到 `Ok` 后再恢复节点。仍是 Unknown 时记录原操作号，按有界退避继续查账。同键参数冲突时先核对原始请求，禁止换键重发。

如果使用图节点，按以下步骤复现：

1. 给 `DecisionNodeExecutor::new(rules)?` 绑定 `with_probability_backend`。在 `NodeRegistry` 中按 `DecisionProfile::StatelessProbabilistic.node_kind()` 注册。
2. 将 `NodeSpec.version` 设为策略版本，`config` 设为 Map。示例的 `policy_id` 为文本 `policy`，`max_samples` 为整数 2，`seed` 为整数 17。输入必须满足策略 Schema。
3. 调用 `run_with_checkpoint_store`。发生 Unknown 时从同一运行记录中按操作号定位 `active_nodes` 中的目标节点。对该节点调用 `reconcile_probability_node(active, deadline_unix_ms)`。
4. 仅在查询成功时传入原检查点、原操作号、查询输出和有效的取消句柄，调用 `resume_from_checkpoint_with_resolution`。并行图中保留其他未解决节点。

```sh
cargo test --locked -p parrot-decision-runtime --lib probability_graph
```

从仓库根目录复现计算前、完成后两处崩溃：

```sh
cargo test --locked --manifest-path integration/parrot-fsm-process-orchestration/Cargo.toml decision_recovers_lost_receipt_without_reexecuting_after_target_exit
```

测试以独立进程启动 mTLS 服务端。退出码 71 表示派发意图已落盘，尚未计算。退出码 72 表示结果已落盘，响应尚未返回。用例验证派发次数、查询次数和离线结果。对外服务需自行绑定已认证租户，示例中的固定租户仅用于本机验收。

评分或评级属于确定性规则输出，应记录在 `score` 或 `rating` 字段。概率结果应记录
在 `distribution`、`sample`、`seed` 和 `probability_digest` 字段，不能把评分当作概率
恢复或审计。需要让 TemporalState 与 FSM 实例共用状态时使用
`FsmTemporalStateBridge`。它实现异步 `AsyncTemporalStateStore`，对 FSM 发送带版本的
`temporal_load` 和 `temporal_compare_and_set` 操作。

## 接入 Actor

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md)。

跨应用组合由 Workflow 负责生命周期，由 AgentActivity 负责值、追踪、元数据和剩余额度映射，再由 Decision 负责确定性策略校验。仓内场景测试覆盖了这条完整路径，也覆盖了取消从 Workflow 到 Agent 子运行的传播。

```sh
cargo test --locked -p parrot-orchestration-agent-adapter \
  --test application_stack
```

宿主应为每个 Workflow run 提供 `RunContextOverrides`。Agent 子节点会以当前 Workflow 节点 span 作为父 span，并继承 tenant、metadata、deadline 和剩余 budget。Agent 运行失败或被取消时，Workflow 收到结构化失败或取消结果，Decision 不会获得不完整输入。

### Parrot Actor 节点

### 验证业务已提交但目标进程退出

从仓库根目录运行以下两组测试。

```sh
cargo test --locked -p parrot-orchestration-parrot-adapter --features remote --test thread tell::
cargo test --locked --manifest-path integration/parrot-actor-orchestration/Cargo.toml durable_tell -- --nocapture
```

第一组验证传输完成但没有业务回执、并发领取、撤回先到、领取先到、确认丢失及记录损坏。第二组用独立 TCP 进程写入测试账本。查看 `integration/parrot-actor-orchestration/src/lib.rs` 的 `DurableService::handle`。运行 lost-reply 在账本同步写入后、登记回执之前退出，退出码 72 为预期故障。发送方持有 Unknown 检查点。新进程在 `recover_tell` 中先拒绝其他操作的凭证，再两次导入相同的原凭证。恢复时没有 Actor 连接，原运行最终输出 Null。真实服务应把文件替换为已认证的事务账本。

### PostgreSQL 同步备库提升与 Actor 恢复

确认 PATH 下可用同版本的 pg_ctl、initdb、pg_basebackup 和 psql。使用普通用户从仓库根目录运行。脚本在独立临时目录创建两个仅使用 Unix socket 的实例，完成后关闭并回收。

```sh
python3 -B tools/orchestration_actor_failover.py --local-only
python3 -B tools/orchestration_actor_failover.py --host "$HOST" --port "$PORT" --image "$IMAGE" --remote-bin "$ACTOR_TEST"
```

第一条运行本机十轮，已接入 PostgreSQL CI。第二条使用下节的 Linux 验证机配置，两个接管方向共二十轮。输出中 promotion 为 before-recovery 或 after-recovery。前者检查未结算记录在提升后可恢复，后者要求 replicated 和 final 两份摘要相同。两种模式均使用同机主备与独立测试账本。

运行 `cargo test --locked --manifest-path integration/parrot-actor-orchestration/Cargo.toml --lib direct_tell_timeout` 可复验直接 tell 两种超时。远端矩阵中查看 `tell-timeout` 行，预期 `crash_exit=74`、`stale_version=3`、`final_version=5`。目标在业务落盘后等待对应的取消消息，恢复端不持有目标连接。 〔[T37-04.16](../../docs/progress/evidence/orchestration-actor-tell-timeout-85efd7f7.json)〕

查看 `partial-success` 行。`fail-delivery` 进程先让末帧发送返回 `Retryable`，再让关闭失败。两次都检查运行仍为 Unknown 且没有可用的完成证明。存储重启后 `recover` 只接收序号 1 的末帧。双机模式下两个角色在不同主机。检查版本由 3 变为 5，重复恢复不得再发帧。 〔[T37-04.15](../../docs/progress/evidence/orchestration-actor-sink-679362a8.json)〕

### 双机恢复持久 tell 和部分流

按本节双机测试的配置准备同一提交的 Linux 测试可执行文件、镜像和私有 SSH 通道。执行以下命令。完整覆盖需要 10 轮。

```sh
python3 -B tools/orchestration_handoff.py --case actor-receipt --host "$HOST" --port "$PORT" --image "$IMAGE" --remote-bin "$ACTOR_TEST" --cycles 10
```

奇数轮 Linux 发起，偶数轮 macOS 发起。目标退出后，先重启单实例文件服务，再由另一台机器从检查点核实同一凭证两次。再次重启服务，原发起端确认旧版本写入被拒绝。依次覆盖 tell 进程退出、回执超时和流式成功、取消、失败。测试使用合成凭证，不要把真实账单或密钥放入测试环境变量。

### 验证业务已提交但流没有终帧

```sh
cargo test --locked -p parrot-orchestration-parrot-adapter --features remote --lib receipt::
cargo test --locked --manifest-path integration/parrot-actor-orchestration/Cargo.toml partial_stream -- --nocapture
```

第一组包含 130 帧分页校验、篡改、旧生产者、冲突终态及丢确认。第二组分别运行 partial-success、partial-failed 和 partial-cancel。TCP 目标先输出序号 0 的数据，再同步写入测试账本，以退出码 73 模拟发送末帧前退出。查看 `integration/parrot-actor-orchestration/src/lib.rs` 中的 `recover_partial`。新进程用两个独立存储句柄导入同一凭证。成功场景只补发序号 1，失败与取消均没有补发，三个原检查点各自达到相应终态。

### 验证离线恢复和并发打开

从主仓运行以下真实 TCP 场景。

```sh
cargo test --locked --manifest-path integration/parrot-actor-orchestration/Cargo.toml bound_stream -- --nocapture
```

第一个场景同时打开同一操作并在完成后重试，目标只记录一次打开。第二个场景模拟消费端 close 丢失，关闭生产者。新进程只读取持久检查点和日志，核验原地址、租户、版本、输入和权限，补发序号 1 的末帧。再次读取不投递。最后由 `resume_ready_checkpoint` 完成原运行。示例在 `integration/parrot-actor-orchestration/src/lib.rs` 的 `recover_bound_stream`。

`ActorNodeAdapter` 默认使用 ask。`with_tell` 用于 fire-and-forget，`with_stream` 接收带有 chunks 的流式响应。请求中会携带 run、node、step、attempt、tenant、trace、deadline 和 metadata。

```rust
let actor = Arc::new(
    ActorNodeAdapter::new(actor_ref)
        .with_timeout(Duration::from_secs(5))
        .with_stream(),
);
let registry = NodeRegistry::default().with_executor("actor.worker", actor);
```

Actor stopped、Actor not found、消息处理错误和类型不匹配会作为不可重试失败。明确的 mailbox admission 错误才允许重试。ask/stream 超时和 tell receipt 超时会返回 `NodeOutcome::Unknown`，因为超时不能证明远端没有处理请求。每次请求都带有稳定 operation id 和幂等键，恢复时应先 reconcile 再决定是否重试。启用 `remote` feature 后可用 `ActorNodeAdapter::remote_tell(remote_ref)`，它复用 `RemoteActorRef::deliver_with_ack`，只有 handler completion receipt 才完成。远端请求使用 adapter 内部 binary-safe wire projection，核心 JSON/Scheme Datum 表示不变。同一 receipt fixture 已覆盖两个 `RemoteActorSystem` 节点的 mem、真实 TCP、真实 QUIC 和 CA 验证的 TCP mTLS transport，并验证阻塞 handler 能观察 `ActorCancelRequest`。独立双进程 TCP/QUIC、证书轮换和断线恢复仍需独立门禁。Actor supervision 仍由 Parrot Runtime 负责。

### 逐块传输

打开 `parrot-orchestration-parrot-adapter` 的 `remote` 特性。两端都使用支持 v1 消息的 adapter。服务端创建共享的 `ActorStreamServer`，构造参数分别是非零会话上限和最长生命周期。在 Actor 的 ask 和单向消息入口检查发送方与租户授权，将 `ActorStreamCommand` 传给 `handle`。只有 Open 能调用工厂。生产器按需返回 `Chunk`，最后显式返回 `Complete`。Cancel 由单向入口处理。执行远端操作时，使用业务幂等账本防止重复效果。

客户端对每次调用分配独立的有界通道。下例的 `consumers` 为宿主已有的有界 Tokio 发送端，消费任务应与节点同时启动。消费任务收到 `(id, receiver)` 后逐条读取，核对 `sequence`，只有收到 `is_final` 才认可完整结果。队列拒绝接纳时应在宿主做前置限流。生产用途可以用自定义 `StreamSink` 将确认点放在写入事务之后。

```rust
let adapter = ActorNodeAdapter::new(Box::new(remote_ref))
    .with_timeout(Duration::from_secs(15))
    .with_incremental_stream(move |id| {
        let (sink, receiver) = ChannelStreamSink::channel(std::num::NonZeroUsize::MIN);
        // A rejected receiver is dropped. The writer detects the closed channel.
        let _ = consumers.try_send((id.clone(), receiver));
        sink
    });
```

旧的 `with_stream` 适合有限聚合回复。新模式的节点输出 Schema 应允许含 `summary` 与 `last_sequence` 的 Map。Unknown 时按 `operation_id` 核对持久记录，不能凭接收端已经收到部分数据就认定成功或从头重发。

在仓库根目录执行下列实测用例。

```sh
cargo test --locked -p parrot-orchestration-parrot-adapter --features remote --test remote
cargo test --locked -p parrot-orchestration-parrot-adapter --lib stream::tests
cargo test --locked --manifest-path integration/parrot-actor-orchestration/Cargo.toml incremental_stream_interruptions
```

第一项在 mem、TCP、QUIC 和 TCP mTLS 下阻塞接收器，验证没有多余的第三次拉取。第二项检查容量、跳号、过期和取消隔离。第三项启动独立 TCP 进程，在收到第一块后分别强制终止目标、取消请求和丢弃调用任务。演示使用回环地址，生产部署需独立配置认证和授权。

### 持久化输出与重放

服务端和消费端分别连接同一命名空间。在同机示例中使用相同目录的 `FileAtomicDurableStore`。服务端在收到首个 Open 时先登记随机数，随后按拉取请求生成帧并在回复前提交。

```rust
let journal = ActorStreamJournal::new(Arc::new(FileAtomicDurableStore::new(directory)));
let server = ActorStreamServer::new(
    std::num::NonZeroUsize::new(32).unwrap(),
    Duration::from_secs(60),
).with_journal(journal.clone());
```

在 `with_incremental_stream` 的工厂中先保存传入的完整调用身份，然后用 `journal.subscribe(id.clone(), "primary", downstream)` 包装本次接收器。注册失败时应拒绝交付。接收器用调用身份和序号去重，成功接收一帧后才返回。应用重启或进程断开后，重新创建底层接收器，使用原始调用身份和同一订阅名恢复。

```rust
let available = journal.progress(&id).await?;
let delivered = journal.replay(&id, "primary", downstream.clone(), 64).await?;
```

当 `delivered.next_sequence` 落后于 `available.next_sequence` 时继续读下一页。追平时若 `summary` 缺失，需要检查生产端是否仍在运行。确认已中断后按原操作 ID 对账。收到 `Some(Null)` 是合法的空摘要。出现游标提交结果未知时，用相同订阅重新读取。独立审计下游使用另一订阅名。存储与业务效果之间没有分布式事务，重复投递的风险需要接收器幂等处理。

```sh
cargo test --locked -p parrot-orchestration-parrot-adapter --lib stream::journal::tests
cargo test --locked --manifest-path integration/parrot-actor-orchestration/Cargo.toml durable_stream_replays
```

第二个测试通过真实 TCP 完成业务请求，模拟最终接收器关闭失败，终止服务端，再在独立进程中补发未确认的终帧。测试还验证了零条读取、独立审计订阅、终帧幂等和错租户拒绝。

#### 跨机回执和消费恢复

测试机准备条件见双机恢复 Scheme 等待点。在 Linux 构建独立 Actor 测试程序，再将其在验证机上的绝对路径传给本机控制器。

```sh
cargo test --locked --manifest-path integration/parrot-actor-orchestration/Cargo.toml --lib --no-run
python3 -B tools/orchestration_handoff.py --case actor --host "$HOST" --port "$PORT" --image "$IMAGE" --remote-bin "$ACTOR_TEST" --cycles 6
```

目标 Actor 同步写入业务操作号后以退出码 71 结束，调用端应得到带原操作号的 Unknown。控制器先读业务账本，确认操作已落盘。测试接收端承诺按操作号去重，所以另一端可在目标重启后用原操作号取回完成回执。对于没有去重能力的业务，必须先核实结果，避免重复产生副作用。

流测试用两个独立连接访问 Actor 与 Durable 服务。主订阅收到序号 0、1，关闭失败后只确认 0。重启服务并切换消费主机后，按原调用标识重放两次，总共仅收到一次序号 1。独立审计订阅可分页读取两帧，其他租户被拒绝。[双机回执和流恢复](../../docs/progress/evidence/orchestration-actor-handoff-81a20006.json)覆盖两种交接方向，服务及文件账本留在同一主机，未验证生产 CA 或并发写入账本。

## 存储和宿主扩展

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md)。

需要把 runtime 接到公司公共持久化平台时，使用 `DurableServiceClient<T>`。它把服务 ABI
投影成 runtime 已有的七个 store trait，业务节点不需要知道服务端使用 PostgreSQL、文件或
其它数据库。

```rust
use parrot_orchestration_durable::service::{
    DurableServiceClient, TcpDurableServiceTransport,
};
use parrot_orchestration_runtime::{
    DurableNamespace, EventStore, IdempotencyStore, TimerStore,
};
use std::sync::Arc;
use std::time::Duration;

let client = DurableServiceClient::new(
    Arc::new(
        TcpDurableServiceTransport::new("127.0.0.1:9700")
            .with_timeout(Duration::from_secs(5)),
    ),
    DurableNamespace::new("orders", "runtime-a", "tenant-a", "run-1"),
);
let events = client.read("run-1").await?;
let claim = client.claim_due(now_unix_ms, "worker-a".into(), 30_000).await?;
```

公司服务必须把 `DurableServiceOperation::Commit` 当成一个事务处理。重复 event/outbox id
只有 payload 完全一致时才成功，stale CAS、旧 fencing token、错误 tenant 和过期 timer claim
必须失败。连接超时或进程崩溃时不要把结果猜成成功，保留 Unknown，并用 operation id 进行
对账。`TcpDurableServiceTransport` 和 `serve_tcp` 只是教程和 conformance fixture，生产
transport 需要认证、trace、deadline、重试预算和断线后的 Unknown 处理。

在 `lost_commit_reply_is_unknown_and_reconciled_after_process_restart` 中，代理等独立服务确认提交后丢弃成功回执。
客户端收到 Unknown 并核对原请求 ID。重启后，客户端读取同一 run 的版本 1、唯一事件及尚未投递的 outbox 记录，
逐项校验内容，整个过程没有重发写请求。见 [丢回复验证](../../docs/progress/evidence/orchestration-durable-lost-reply-bd32048c.json)。
仓外 fixture 会先启动独立 Durable Service 进程，杀掉服务后使用同一个 namespace 重连，检查
事件、checkpoint、幂等结果和 timer claim 是否恢复，再验证重复 ack 被 fencing。运行命令：

```sh
cargo build --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --bin durable_service
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --all-targets --no-fail-fast
```

本机基础服务收据为 `docs/progress/evidence/orchestration-company-durable-service-20261226.json`，租户绑定和传输不确定性收据为 `docs/progress/evidence/orchestration-company-durable-service-unknown-20261226.json`。
真实公司 RPC、PostgreSQL、TLS/mTLS、多主机和长稳仍需独立环境验收。

### Scheme 宿主和 Rust Procedure

### 从 C 调用 Scheme 节点

在 macOS 或 Linux 安装 Rust、C11 编译器和 Python 3，在仓库根目录执行以下命令。

```sh
sh integration/parrot-scheme-rust-orchestration/native/check.sh
```

脚本用锁文件构建动态库，校验 FFI 依赖并独立编译同目录的 `consumer.c`。宿主声明 `(2 "tenant-a" 5000 #t "…")`，其中源码固定调用 `ffi.lookup/v1` 并给结果加上 `1/3`。传入 `(2 1/3)`，回调返回 `ORCH_PENDING`，另一线程用同一运行及令牌完成查询。期望 `ORCH_RESULT` 得到精确的 `2/3`。把授权改为 `#f` 时查询回调次数必须为零。

回调拒收结果时按已有游标调用 `parrot_orch_run_observe`。它重读已结束运行的事件和原结果，不再调用查询。收到 `ORCH_UNKNOWN` 时保留未知状态并对账。进程重启后不能复用旧指针或回调令牌。

### PostgreSQL 调度与进程退出

准备隔离 PostgreSQL 数据库，将连接串放入环境变量 PARROT_ORCHESTRATION_DATABASE_URL。
下列命令先检查变量，避免没有真实数据库时测试提前返回。

```sh
: "${PARROT_ORCHESTRATION_DATABASE_URL:?set an isolated PostgreSQL test database}"
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres worker:: -- --nocapture
```

观察十个用例。两个租户按 2 比 1 调度，重开调度器后仍使用上一次的剩余名额。
读取任务在领取进程退出后重新分配，付款操作保留 charge-1 等待查询。
整图用例将 order 交给另一个执行器，450 毫秒租约内多次续期，约 900 毫秒后返回 processed。
原运行时保存完成检查点。其余断言检查重复执行、伪造输入、旧版本以及跨租户访问。
参见[测试日志](../../docs/progress/evidence/orchestration-worker-queue-eac1a4c2.json)。

第六项 `worker_parallel_reservations_publish_one_revision_before_dispatch` 同时领取 left 和 right。
左侧报告可重试失败后，检查右侧凭证仍然有效。右侧完成才允许左侧第二次进入队列，
此时版本递增，最终结果按顺序为 retry-ok 和 done。参见[修复前后对照](../../docs/progress/evidence/orchestration-worker-parallel-26515527.json)。

单独重跑四个控制面恢复用例。

```sh
: "${PARROT_ORCHESTRATION_DATABASE_URL:?set an isolated PostgreSQL test database}"
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres worker::worker_restart_ -- --nocapture
```

单节点测试让子进程在 Worker 保存结果后以 77 退出。父进程加载 InFlight，显式恢复后只看到一次
NodeCompleted，旧检查点不可复用。并行测试中断父 future，先保留部分回执，再验证不同轮次的
结果能合并，只有已确认失败的分支重试。付款测试让租约到期，错误操作号必须被拒绝，按原操作号
对账后才能继续。[四项各五轮通过](../../docs/progress/evidence/orchestration-worker-recover-28749c7e.json)。

### 区分取消、暂停请求与执行结果

在仓库根目录复验[T37-03.40](../../docs/progress/evidence/orchestration-control-ack-c8693cf4.json) 的两个独立消费者场景。

```sh
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml -- control::scheme_cancel_preserves_unknown control::scheme_pause_at_node_boundary
```

付款场景先收到 `accepted`，随后观察到 `unknown` 和原操作号 `charge-1`。授权核实已付款后，运行变为 `completed`。重放原取消命令仍返回 `accepted`，付款调用次数为一。暂停场景先收到 `accepted`，释放第一个节点后才能观察到 `paused`。继续执行后首节点调用次数仍为一。

### 受管运行跨进程控制

将 `PARROT_ORCHESTRATION_DATABASE_URL` 指向独立测试库，允许建表。在仓库根目录复验[T37-05.42](../../docs/progress/evidence/orchestration-postgres-control-337b23e1.json)。

```sh
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres supervisor::control:: -- --nocapture
```

确认日志列出六项测试且已配置数据库。子进程在提交取消后立即退出，父进程等待租约过期后执行 `recover_page`。断言新令牌更高、终态为 Cancelled、步数为零。付款场景中取消返回 Accepted，检查点记录 Unknown，授权核对后按原操作号结算，调用次数为一。此处使用同机 PostgreSQL 和模拟支付。

### 重启后重放控制命令

```sh
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test workflow_commands journal_ -- --nocapture
cargo test --locked -p parrot-orchestration-runtime --lib durable_journal_
```

首个用例让进程接纳付款事件并完成 Resolve。进程退出后，另一实例重放两条原命令，
分别取得 waiting 和 completed，事件数及检查点版本与原回执一致。当前运行仍是 completed。
第二个用例暂停抢到执行权的实例，确认竞争者返回未知结果，再注入两次存储回复丢失和记录损坏。
参见[定向报告](../../docs/progress/evidence/orchestration-command-journal-e60bd51a.json)。

### 重启后恢复 Scheme 部署

在主仓根目录运行以下命令。测试自行建立隔离的文件后端。

```sh
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --lib durable_catalog_ -- --nocapture
```

观察 writer=true 和 writer=false 的两次独立进程执行。首个进程部署 checkout 并处理订单 42，
等到成功回执可由另一控制面读取后退出。第二个进程直接查询 approved，原命令号返回 accepted，
新命令号携带相同业务幂等键返回 completed，
同一运行替换输入被拒绝，Agent 调用计数保持为零。其余用例验证并发发布、故障回读和策略漂移。
[首批四项](../../docs/progress/evidence/orchestration-scheme-catalog-a524217f.json)之外，
[第五项](../../docs/progress/evidence/orchestration-start-repair-34f7b49a.json) 让写进程在幂等回执提交前以 75 退出。检查点已经完成。
等原租约过期后，首个新宿主恢复成功回执，第二个新宿主直接读取它，均未执行 Agent。
命令日志包括额外两次子进程测试，请勿重复统计。

### 从 Scheme 启动订单流程并对账

从仓库根目录运行独立消费者的四个用例。

```sh
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --lib control::
```

源码见 `integration/parrot-scheme-rust-orchestration/src/control.rs`。先读 `orders`、`bind` 和
`deploy_with_profile`。Rust 先部署一个 Workflow，将 AgentActivity 和 Decision 连起来。
把 `workflow.inline_runtime()` 的克隆交给 `MemoryControlPlane`，再把同一运行时、控制面、
操作者和预算交给 `SchemeControl::new`。每项操作单独调用 `bind`。保留 `Host` 到请求结束，
销毁宿主会撤销旧 Context。脚本必须来自可信部署，动态数据只通过 `request` 传入。

```scheme
(import (rnrs) (parrot actor) (parrot component))
(component-call "orders.start/v1" (request))
```

脚本入口和下游操作都需要授权。以下请求是 Datum，字符串中的 42 是业务运行号。

| 服务 | 参数 | 预期行为 |
| --- | --- | --- |
| orders.start/v1 | `("42" "new" "paid")` | 返回 `"accepted"`，同命令重放不重复调用 Agent |
| orders.inspect/v1 | `("42")` | 完成后返回 `("completed" "approved" ())`，末项是待对账操作号列表 |
| orders.events/v1 | `("42" 0 64)` | 返回游标之后的事件编号和种类，页大小为 1 至 64 |
| orders.pause/v1 | `("42" "p" "check")` | 请求暂停，轮询直到检查点变为 paused |
| orders.resume/v1 | `("42" "r")` | 恢复暂停流程 |
| orders.cancel/v1 | `("42" "c" "lost reply")` | 请求取消，外部效果不明时查询得到 unknown |
| orders.resolve/v1 | `("42" "verify" "charge-1" "paid")` | 有权限的对账方核实后写入结果，同命令重放不再扣款 |

暂停、取消与对账各用独立场景。刚接纳时首个检查点可能尚未写入。读取状态时应设置等待上限。
命令回执只表明控制面已处理该请求，最终状态以检查点为准。默认 PortableV1 使用文本状态。
精确数场景选择 PortableSExpr1 和 SchemeProjection::PortableDatum，通过 Scheme 节点把 1/3 加为 2/3。
订单场景中的 Agent 使用本地 GraphRunner 和 Rust 节点，不需要外部模型密钥。
[运行记录](../../docs/progress/evidence/orchestration-scheme-control-cf33aab2.json)仅覆盖本机已部署的图。

### 等待点和精确数恢复

v1 文件恢复示例 `terminal_record_survives_exit_before_token_completion` 先让旧 VM 挂起，再由子进程写入 Completed 并退出。恢复方按命名空间和 continuation ID 加载记录，核对 operation ID 和 payload digest，在新 VM 中重新创建等待点并调用 `replay_continuation`。同一 token 的第二次完成返回 false。此过程不保存 VM 栈，也不跨进程传递旧 token。

精确数值示例见 `integration/parrot-scheme-rust-orchestration/src/lib.rs` 的
`exact_rational_crosses_the_runtime_node_in_both_directions`。Rust 将 `1/3` 编码为
`+datum` 字节，节点以原生 Datum 交付到 VM。Scheme 执行 `(+ (request) 1/3)`，
Rust 解析结果后用精确 `2/3` 比较，未经过 JSON 或浮点近似。

```sh
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --all-targets
```

[验收记录](../../docs/progress/evidence/orchestration-scheme-exact-4b748ecf.json) 还覆盖负有理数、超出 i64 的整数和错误输入。

**复现 v2 独立进程交接**

从仓库根目录运行。用例自动创建临时文件后端和随机回环端口。

```sh
cargo test --locked -p parrot-orchestration-scheme-adapter --features durable-service
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml durable::federation -- --nocapture
```

在 `integration/parrot-scheme-rust-orchestration/src/durable/federation.rs` 按以下顺序阅读。

1. `request` 固定受信定义和截止时间，`suspend` 创建 VM 等待点并写 Pending。旧进程退出时 token 一起失效。
2. `worker` 核对绑定和输入摘要，通过 SchemeNode 执行加法。用 `commit_continuation` 写入精确结果。传输主动丢掉成功回执，必须得到带请求 id 的 Unknown。
3. 重启 Durable 服务。再次读取同一条记录，`recover` 拒绝错误 generation 与摘要。新 VM 的第一个 token 完成返回 true，再次发布返回 false。导出的 Datum 必须等于精确有理数 `2/3`。
4. 再看取消与完成竞争。任意一方可以获胜，持久修订号只能为 2。取消获胜时新 VM 报 Cancelled。业务结果未知时 token 保持 Pending，由宿主负责对账与超时处理。

第二条命令应有 4 项通过。[实测记录](../../docs/progress/evidence/orchestration-scheme-handoff-9d174e0f.json)
包含连续 20 轮的摘要。这组测试使用独立进程和同机 TCP，生产多机测试须另行配置。

#### 双机恢复 Scheme 等待点

本机需能用已知主机密钥和批处理 SSH 登录测试机。测试机需允许 Unix socket 反向转发和 Docker。两端检出同一提交，校准时钟，使用包含 Python 3.10 以上版本且可运行 Linux 测试程序的镜像。先在 Linux 验证机执行

```sh
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --lib --no-run
```

将 Cargo 打印的测试程序在 Linux 主机上的绝对路径作为 `SCHEME_TEST`。在本机仓库根目录运行

```sh
python3 -B tools/orchestration_handoff.py --host "$HOST" --port "$PORT" --image "$IMAGE" --remote-bin "$SCHEME_TEST" --cycles 8
```

本机启动绑定单个请求的服务。远端容器关闭外部网络，通过专用目录下的 SSH 套接字接入。每轮先拒绝错误的操作、节点、流程、摘要、权限或预算，再挂起真实 VM。成功分支写入后丢弃回复，取消分支写入 Cancelled。强制终止服务进程后，保留同一目录重启。另一台机器用新 VM 校验终态和旧版本冲突。
每四轮覆盖两个方向及两种终态。首行记录机器架构和程序摘要，随后每轮一条 JSON，只有四个角色各执行一个测试并返回成功标记才算通过。[双机实测](../../docs/progress/evidence/orchestration-scheme-handoff-b5038b8f.json)的 8 轮均为版本 2。SSH 的认证范围限于此测试通道。

`parrot-orchestration-scheme-api` 只定义 VM 无关的编排 ABI。实际 Scheme host 必须通过目标
`parrot-orchestration-scheme-adapter` 接到仓库已有 `interop/scheme` 和 `parrot-scheme-rust`。
`parrot_scheme::Datum`、`HostReference`、`CapabilityRegistry`、`PendingToken`、共享模板和
resident runtime 都由 canonical host 提供。当前 `SchemeNode` 示例代表迁移后的 adapter API，
旧 `InlineSchemeHost` 只在 `compatibility` 特性下编译。用 `cargo test --locked -p parrot-orchestration-scheme-api --features compatibility` 验证迁移窗口。

Rust 节点可以注册 canonical `SchemeNode`。节点使用 `parrot_scheme::Context` 执行受信任
Procedure，获得节点输入 datum，并在同一条路径上继承 deadline、取消、预算和 capability。

```rust
let node = SchemeNode::new(scheme_context, "billing.check.ss", "(import (rnrs) (parrot actor)) (request)");
let registry = NodeRegistry::default().with_executor("scheme.billing", Arc::new(node));
```

有状态 VM 使用 resident actor 节点，避免每次节点调用重新创建 VM：

```rust
let (actor, _backend) = SchemeActor::start_local(Default::default(), "billing.ss", source).await?;
let node = ResidentSchemeNode::new(actor);
let registry = NodeRegistry::default().with_executor("scheme.billing", Arc::new(node));
```

外部 native callback 完成异步操作时调用 `complete_pending`，失败时调用 `fail_pending`。
这两个 helper 直接操作 canonical `PendingToken`，不会把 JSON datum 或自建 continuation
状态机写入编排层。

### Scheme 错误与取消

`SchemeNode` 和 `ResidentSchemeNode` 都遵守同一套结果映射。外部系统已接纳但没有确认
时返回 `NodeOutcome::Unknown`，deadline 也采用这一保守结果。显式取消返回
`NodeError::Cancelled`，权限、转换和编译问题返回不可重试错误。应用应使用稳定的
`run_id:step_id` 作为未知操作的对账键，并在恢复时先查询 Durable 结果，不能凭错误文本
自动重试。

在仓库根目录执行下面的回归用例，观察取消发生在排队和投递中时的区别。

```sh
cargo test --locked -p parrot-orchestration-scheme-adapter --all-features --lib -- resident_ restartable_
```

`resident_queue_deadline_does_not_wait_for_cancel_lock` 在 Actor 仍被占用时返回，
释放锁后原实例还能处理消息。`restartable_interrupted_delivery_retires_vm_until_explicit_restart`
在 Scheme 循环里分别丢弃 future、取消、触发超时，每次都验证旧 VM 已失效。
`resident_unknown_identity_survives_restart_and_generation_changes` 则核对两次重启
前后的业务键。生产调用需要先完成对账，测试用的内存计数器没有外部副作用。

使用兼容 ABI 时，回复的 call id 必须与请求匹配。取消通过 `SchemeHost::cancel` 传播，事件通过
`SchemeHost::publish` 观察。VM 不应在 Actor mailbox 中执行阻塞调用，异步 Procedure 必须使用
bounded continuation queue 和共享 resident runtime。

### 复现服务端写入成功但回执丢失

在仓库根目录运行以下测试。

```sh
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml durable::
```

`service_restart_after_lost_ack` 建立独立的本机服务，先拒绝错误 generation，
再让真实写入成功后丢弃回复，检查旧 VM 仍挂起。服务重启后，新 VM 加载版本 2 并恰好消费一次投影。
`simultaneous_clients_have_one_winner_even_for_identical_values` 检查并发创建和终态 CAS
分别只有一个赢家。测试源在 `integration/parrot-scheme-rust-orchestration/src/durable.rs`。

## Agent 应用接入

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_GUIDE.md)。

对指定模型启用 `parrot-agent/native-media`，用 `NativeMedia::new(tenant, model, store, formats, limits)` 创建配置并传给 `HttpProvider::native` 返回值的 `with_native_media`。`store` 必须是从受信身份建立的租户专属句柄。选用 `NativeMediaFormat::{Png, Jpeg, Wav, Mp4VideoUrl}` 的子集。仅对已确认支持 `video_url` 的服务配置 MP4。原生模式和公司网关模式互斥。禁用前先停接新媒体请求，核对在途请求和账单后再恢复文本模式。 〔[T37-08.28](../../docs/progress/evidence/orchestration-native-media-d9faa3f7.json)〕

先重新执行 `PROVIDER_STREAM_SCHEMA` 增加 `touched`、`archive_digest` 和索引。旧记录从升级时开始计算活动时间。所有副本升级后再启用归档。由受信维护进程调用 `server.archive_expired(tenant, grace, limit, archive)`。宽限期为正且最多 3652.5 天，每批至多 256 条。宿主负责租户鉴权、超时、加密、不可变写入和限长读取，归档包含完整请求及未确认输出。恢复时调用 `server.restore_archived(tenant, request_id, archive)`，再用原请求和当前授权重新附着。回滚前先停归档、回填并确认无待恢复对象，保留扩展列。 〔[T37-08.27](../../docs/progress/evidence/orchestration-provider-archive-984dbbb4.json)〕

启用 `parrot-agent-providers` 的 `remote,postgres` 特性并执行 `PROVIDER_STREAM_SCHEMA`。副本使用相同 scope、容量、最长运行时间和 PostgreSQL 写库。Actor 异步调用 `PostgresProviderStreamServer::handle`，租户和主体来自认证上下文，授权回调复核模型、工具和媒体。调用 `RemoteProvider::open_durable_stream(&request)` 创建，恢复时用原请求调用 `resume_durable_stream`。循环读取 `next()`，先按部署、租户、提供方、请求号和帧号幂等提交业务，再调用 `ack(sequence)`。确认响应丢失时可重试同一确认。丢弃读者仅断开消费，主动停止使用 `cancel()`。禁止换请求号自动重试未决推理。请求及未确认帧含敏感信息，需限制数据库权限并启用存储加密。终帧确认后保留请求摘要和消费位置以防重发。 〔[T37-08.26](../../docs/progress/evidence/orchestration-provider-stream-c7aa3d23.json)〕

远端两端启用 `parrot-agent-providers/remote`。为每个模型服务共享一个 `ProviderStreamServer::new(provider, capacity, max_lifetime)`，在目标 Actor 收到 `ProviderStreamCommand` 后调用 `server.handle(authenticated_tenant, command, authorize)` 并返回 `ProviderStreamReply`。宿主每次都要认证调用者并检查服务访问权，授权回调在打开时核对模型、媒体和工具。客户端在 `metadata` 中提供文本型 `parrot.tenant_id` 并设置 `streaming` 能力。该字段只能用来核对身份。调用 `ProviderRouter::stream_into` 时并发消费有界通道。断开只能请求终止，业务费用待对账。 〔[T37-08.25](../../docs/progress/evidence/orchestration-actor-provider-a1ec5517.json)〕

公司端点符合参考协议时，将 HttpProvider::gateway 的 codec 显式选为 Arc::new(JsonLinesGateway)，同时声明 ProviderCapabilities.streaming。原 JsonGateway 仍只接受普通请求。自定义网关可实现 GatewayStreamCodec 以适配其他 NDJSON 结构。消费端处理 Delta、累计 Usage 和唯一 Completed。收到 OutcomeUnknown 后使用原请求号查询服务端结果。 〔[T37-08.23](../../docs/progress/evidence/orchestration-gateway-stream-bb194b1c.json)〕

共享存储启用 `parrot-agent-durable/postgres`，宿主按可信租户选择连接池和命名空间。下面的 `pool` 是 PostgreSQL 连接池，`runner` 为已配置的 `Arc<GraphRunner>`。

```rust
use parrot_agent_durable::postgres::PostgresAgentStore;
use parrot_orchestration_agent_adapter::AgentActivity;
use std::sync::Arc;

let db = Arc::new(PostgresAgentStore::new(pool, "orders", "payments", "merchant")?);
db.migrate().await?;
let activity = AgentActivity::new(runner)
    .with_journal(db.clone())
    .with_child_run_store(db);
```

生产迁移可直接使用 `postgres::POSTGRES_SCHEMA`。执行上下文中的应用、运行时和租户须与构造参数一致。多写者必须按修订号提交。若 Journal 已完成、子记录仍在运行，使用原图和完全相同的输入、元数据重入以补写结果。`ProviderPending` 和 `ProviderReserved` 先核实回执，不能直接覆盖为取消。

调用 Provider 前启用 Journal 和 ChildRunStore。遇到 `ProviderOutcomeUnknown` 时保留父操作号、子运行、供应商和请求号。用受信服务核验原始回执及账单，再按当前版本执行 `GraphRunner::resolve_provider_receipt`。恢复子图后用最终子运行结果对账，不能把单个模型回复当成整个 Agent 的结果。仅当未发送且没有输出时可自动换路。升级时先部署能识别 `ProviderPending` 的所有读者。

Agent 继续管理 Provider、MCP、Session、流式输出、工具审批和多媒体配额。`AgentActivity` 只负责把 Agent `GraphRunner` 接入通用 NodeExecutor，转换值和错误，保持 Agent 专属策略在 Agent crate 内。

```rust
let agent_activity = Arc::new(
    AgentActivity::new(Arc::new(agent_runner))
        .with_journal(Arc::new(agent_store.clone()))
        .with_child_run_store(Arc::new(agent_store)),
);
let registry = NodeRegistry::default().with_executor("agent", agent_activity);
let result = orchestration.run("agent-child", request).await?;
```

Agent 的媒体引用会保留 URI 或内联内容，不能绕过 Agent 的 allowlist、租户和媒体大小限制。需要 URI 时注入 `MediaStore`，`AgentActivity::with_media_store` 会在转换前调用 `MediaStore::authorize_uri`，只接受 store 返回的 canonical `MediaRef`。

授权结果仅在本次执行内有效，按租户、URI、媒体类型和请求元数据完整匹配。
同一 URI 指向不同修订或表示形式时，输入与元数据中的引用分别使用各自的授权结果。
异步授权未结束时，取消返回 `NodeError::Cancelled`，父期限到达返回携带
`run_id:step_id` 的 Unknown。这两个分支都不创建子运行。MediaStore 实现须让出执行权，
避免在异步回调中同步阻塞。

生产环境同时注入 `ChildRunStore` 时，子运行关系会带独立 revision。`AgentActivity` 在 admission 后记录 revision，完成、失败、取消和 future drop 都使用 `update_if_revision`。旧 worker 只会收到 `VersionConflict`，已经完成或失败的子运行不会被回退覆盖。Agent 输出先完成 `AgentValue -> OrchestrationValue` 转换，转换失败会以同一 revision 标记 child `Failed`，不能先持久化 `Completed` 再返回适配错误。恢复已有 `Completed` child 时会再次执行相同转换，发现旧记录含非法输出则通过专用 `quarantine_completed_if_revision` 原子改为 Failed，避免错误终态被永久 replay。入口取消时 Activity 立即返回 `NodeError::Cancelled`，不执行媒体授权或 child admission。媒体授权和同步策略完成后还会再次检查取消和父 deadline，过期请求在 child admission 前返回 Unknown。child 已 admission 但尚未启动时观察到取消，会用同一 revision 写入 `Cancelled`，写回失败则返回稳定 operation id 的 Unknown。future 被丢弃时 inspection 和 child ledger 都保持 `Cancelled`，不会出现局部 Failed、持久 Cancelled 的分裂状态。控制记录的锁中毒会被恢复为可继续清理的 guard，避免一次已隔离的内部 panic 让宿主进程再次崩溃。Memory/File 后端的恢复、stale worker、输出失败、deadline、预取消、future drop 和锁中毒回归见 `orchestration-agent-child-cas-20261225`、`orchestration-agent-output-admission-20261226`、`orchestration-agent-output-recovery-quarantine-20261226`、`orchestration-agent-deadline-recheck-20261225`、`orchestration-agent-pre-cancel-admission-20261227`、`orchestration-agent-future-drop-status-20261227`、`orchestration-agent-activity-lock-recovery-20261227`。

## 开发自定义等待

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_GUIDE.md)。

升级时暂停旧写入者，从主仓执行 `psql -X -v ON_ERROR_STOP=1 -d "$DATABASE_URL" -f crates/parrot-orchestration/parrot-orchestration-durable/sql/receipt_conflicts.sql`。使用只读审计账号。逐条隔离返回的运行，`dual_settlement` 表示已有两份结算来源，`missing_claim` 表示外部凭证与未领取状态冲突。脚本成功退出后仍需查看结果行。按业务账本核对原操作号、交易、结果和费用，不凭时间先后删除记录。已清理的尝试需要单独审计。 〔[T37-03.65](../../docs/progress/evidence/orchestration-legacy-conflicts-bcf984f5.json)〕

升级前按 `application_id, runtime_id, tenant_id, run_id, step_id, attempt` 关联 `orchestration_node_attempts` 与 `orchestration_operation_receipts`。若前表 `result` 非空且后表已有同一尝试，暂停该运行，核对原操作号、权威终态和费用，保留两份证据。新版本阻止并存写入，旧数据需独立对账。仅有签名费用时等待同一交易的业务结果，禁止重发业务操作。 〔[T37-03.64](../../docs/progress/evidence/orchestration-class-handoff-000eca95.json)〕

遇到订阅游标回退冲突，先停下消费者并核对当前主库和确认记录。按业务已处理的事件 ID 去重，从核实后的持久游标重连。不要把上一条投递的序号直接写成已确认位置。RPC 返回异常快照时客户端得到 `Unknown`，本地尝试确认结构不合法的快照会返回 `Conflict`。 〔[T37-03.63](../../docs/progress/evidence/orchestration-feed-validation-472cec78.json)〕

业务订阅恢复时使用同一运行和消费者标识调用 `feed_cursor`。`ack_feed` 返回 `Unknown` 就重新连接并查询位置。已确认则从下一条继续，未确认则先用原事件号对账再决定是否处理。`Conflict` 需要检查运行范围、序号、头记录和归档快照。禁止重置为零或用监控快照跳过逐笔消费。游标约束只防止回退和跳号，同一名称同时启动多个流仍可能重投。 〔[T37-03.62](../../docs/progress/evidence/orchestration-feed-promotion-8a3892aa.json)〕

运行 `python3 -B tools/orchestration_queue_failover.py --local-only` 前把 PostgreSQL 17 的 `initdb`、`pg_ctl`、`pg_basebackup`、`psql` 加入 PATH。双机使用 `--host`、`--port`、`--image`、`--standby-image` 和 `--remote-bin` 替代本机参数。远端可执行文件使用相同提交的 `cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres --no-run` 构建。两端使用同一 PostgreSQL 主版本，非 root 远端账户能运行 Docker 并允许 SSH 转发私有套接字。控制器只操作新建临时集群。 〔[T37-03.61](../../docs/progress/evidence/orchestration-queue-promotion-2f486a8d.json)〕

启动和每个恢复指令分别生成幂等键。重试 `resolve_step` 保留原运行号、步骤号、操作号、结果和原键。换用 `resolve`、改目标或结果都属于新请求。底层 `DurableRuntime::run` 仍允许原启动键重放已经完成的启动请求。旧检查点缺少 `resolution_digests` 时按空集合读取。旧恢复缓存命中但无法核对摘要会拒绝，先查业务账本与检查点，禁止盲目换键重发。Rust 代码使用结构体字面量创建 `RunAdmission` 时补充 `resolution_digests: Default::default()`。升级应先更新所有检查点写入方，防止旧写入方丢弃新增字段。 〔[T37-03.60](../../docs/progress/evidence/orchestration-resolution-intent-e58d5533.json)〕

同键审批先调用只读 `orders.steps/v1`，参数为 `("42")`，返回 `(version ((node step kind operation) ...))`。`kind` 为 `"waiting"` 或 `"unknown"`。选取目标行，向单独授权的 `orders.resolve-step/v1` 提交 `("42" "right" version step operation 2/3)`。示例服务名来自外部工程，版本为快照中的精确正整数。重试原命令要保留命令号和全部参数。若版本已变化且要发出新操作，重新检查剩余步骤并使用新命令号。已完成的命令返回原回执，当前运行状态用 inspect 查询。 〔[T37-03.59](../../docs/progress/evidence/orchestration-step-command-1714d25e.json)〕

多个并行节点可能都在等同一类业务结果。只传操作号时，存在多个匹配会返回 InvalidInput。调用 InlineRuntime::ready_step_resolution 获取含步骤号的回执，或从检查点选取目标活动步骤。使用 StepResolution 指定 step_id、operation_id 和 output，再调用 DurableRuntime::resolve_step 或 PostgresRunSupervisor::resolve_step。不同步骤使用不同幂等键，重复提交同一指令沿用原键。自动恢复可直接调用 resume_ready_checkpoint。 〔[T37-03.58](../../docs/progress/evidence/orchestration-step-resolution-87ac7e34.json)〕

升级旧运行时，先停领并等待租约释放，核对该版本的所有自定义等待契约。配置好全部 `with_application_wait` 后，调用 `supervisor.bind_application_waits(run_id, revision).await?`。返回数包含之前已匹配的等待。策略不明时保留 Receipt。成功后再恢复通知，不能将返回数用作业务完成数。若发现版本、租约或策略冲突，应重新检查部署与检查点。 〔[T37-03.57](../../docs/progress/evidence/orchestration-wait-routing-2c5a6bf5.json)〕

在 Linux 使用 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --features postgres-contracts --lib --no-run` 构建服务与客户端。将 Linux 产物绝对路径赋给 REMOTE_BIN，按 T37-05.71 准备容器镜像与私有 SSH 环境，在双机命令增加 `--migrate-service`。此模式不能与 `--local-only` 同用。 〔[T37-05.72](../../docs/progress/evidence/orchestration-scheme-migrate-ce2afa0a.json)〕

准备 PostgreSQL 17 工具，以普通用户在仓库根目录运行 `python3 -B tools/orchestration_scheme_mtls.py --local-only`。双机验证按外部 Scheme 工程 README 构建 Linux 测试程序，改用 `--host "$TEST_HOST" --port "$TEST_PORT" --remote-bin "$REMOTE_BIN" --image "$WORKER_IMAGE"`。控制器创建隔离数据库和临时测试凭证，使用私有套接字。严禁将该控制器接入生产库。 〔[T37-05.71](../../docs/progress/evidence/orchestration-mtls-promotion-2cb97362.json)〕

升级时在把日志移交给 Store 前调用 `let reader = Arc::new(db.capability_authority());`。旧代码可用 `PostgresCapabilityAuthority::new(db.pool().clone())`。即使 URL 相同，独立建立的读取池也无法匹配。管理员可以用单独的发布池，必须写入同一份策略历史。每台机器各自构建配套的日志和授权读取器。所有包装器都要转发 `event_policy_domain()` 并保留事务要求。 〔[T37-05.70](../../docs/progress/evidence/orchestration-policy-domain-0fb6d92d.json)〕

把 `PostgresCapabilityAuthority` 与 `PostgresAtomicDurableStore` 指向同一可写数据库、同一 schema 和同一策略域。给业务账号策略查询权限，发布权限保留给管理员。授权代理须透传 `requires_atomic_event_policy`，日志代理须实现事务追加。禁止客户端直接持有原始日志写权限。发现 Fenced 时核实策略修订、委托、资源和到期时间。若已提交外部业务，按原操作号只读对账。内存授权只提供操作前后检查。 〔[T37-05.69](../../docs/progress/evidence/orchestration-policy-cas-5101b7eb.json)〕

启用 Durable 的 `service-mtls` 和 Scheme adapter 的 `durable-service`。用各自信任根、证书链和私钥建立 `MtlsServiceConfig` 与 `MtlsDurableServiceTransport`。向 `with_route` 传入已核准的客户端叶证书、精确命名空间和受限处理器。Scheme 使用 `provision` 或 `restore` 创建受实时授权约束的处理器，禁止将通用原始存储直接暴露给 Scheme 客户端。更换客户端证书时先在新配置中登记新叶，在所有副本上调用 `rotate`，替换客户端后移除旧叶并再次轮换。紧急撤权直接移除旧叶。不得回退到明文端口。示例位于 Durable 的 `service::mtls` 模块。 〔[T37-05.68](../../docs/progress/evidence/orchestration-service-mtls-5dc2ec00.json)〕

定时器领取、确认或改期因订阅写入阻塞返回 Fenced 时，停止使用旧凭证，重新领取到期任务。若外部操作已经派发，先以原操作号核对回执。释放同代已续租的运行租约时，以数据库有效期为准。收到 Unknown 时应先读回持久状态，不能把确认丢失当作事务已经回滚。 〔[T37-05.67](../../docs/progress/evidence/orchestration-feed-expiry-6483e3a5.json)〕

**只读 HTTP 查账** 〔[T37-05.66](../../docs/progress/evidence/orchestration-http-core-61466367.json)〕

通用业务选择 Durable 的 `default-features = false` 和 `features = ["receipt-http-core"]`，使用 `HttpOperationReceiptLookup`。结果和收费服务使用不同的只读凭据。Workflow 子流程继续使用 Durable 的 `receipt-http` 和 `HttpExternalReceiptLookup`。Agent 调用方仍启用 Agent 适配器的 `receipt-http`。直接调用 `ReceiptHttpClient::read` 的旧客户端须用原始业务键的 `lookup_id()` 生成规范标识，大写输入会在本地被拒绝。生产使用 HTTPS，回环明文仅供本机测试。

**选择 PostgreSQL 构建** 〔[T37-05.65](../../docs/progress/evidence/orchestration-postgres-core-fb27aa00.json)〕

在工作区中依赖 Durable 时使用 `default-features = false` 配合 `features = ["postgres-core"]`，可启用通用监督器、工作队列、应用等待、租约和操作回执。含 Workflow 节点的监督器、收件箱、子流程和专属 Activity 存储选择 `features = ["postgres"]`。需要 HTTP 查账时选择 `receipt-http`。切换前确认最终 Cargo 依赖树、执行相同数据库迁移，并将仍有 Workflow 等待或收件证明的运行留在原部署。精简构建不会自动迁移在途运行。

**升级 PostgreSQL 取消处理** 〔[T37-05.64](../../docs/progress/evidence/orchestration-application-cancel-19646037.json)〕

先停止旧控制器，备份并执行存储的 `migrate()`，确认 `orchestration_application_cancellations` 已建立。所有控制器使用相同流程、节点配置和策略。业务系统优先调用 `submit_application_control`，只有无副作用、无需释放资源的等待可注册为 Passive。取消返回 Accepted 只表示已受理，应继续查询相同命令直到取得终态。收到 Conflict 时核对修订、部署配置、尝试号及两代证明，保留原记录。回退前先用新版完成待处理的新格式取消。

**按使用场景选择 Durable** 〔[T37-05.63](../../docs/progress/evidence/orchestration-durable-standalone-b0706ad3.json)〕

- 本地持久化、订阅或服务宿主只依赖通用能力时，在工作区内使用路径依赖并设置 `default-features = false`。接入正式发行版本之前，核对该版是否包含此特性拆分。
- 使用 Workflow 文件收件箱的进程保留默认特性。以相同的目录和命名空间创建 `FileCheckpointStore` 与 `FileExternalEventInbox` 并开启 `with_checkpoint_binding()`。绑定模式下不能改用 `FileAtomicDurableStore` 作为收件确认依据。
- 收到 `DurableError::Conflict` 时先重新加载旧检查点并核对租户、步骤、尝试次数、声明有效期及运行版本。不得删除回执、伪装为普通事件、复写旧历史或直接确认。没有可核实的执行结果时保留 Unknown。
- 关闭默认特性不会迁移旧数据。切换前停止相关写入，保留旧目录与租户映射。旧回执可随完整事件前缀保存，仍有新回执待处理的运行应继续交给具备收件验证能力的进程。

启用 Durable 的 `postgres` 特性，先升级数据库结构。以流程中已部署的 `inventory.check` 节点为例，所有控制器在启动和接管前配置相同策略。 〔[T37-03.56](../../docs/progress/evidence/orchestration-application-wait-c6d2918c.json)〕

```rust,ignore
use parrot_orchestration_durable::postgres::ApplicationWaitPolicy;
let mut supervisor = supervisor.with_application_wait(
    "inventory.check", "1", ApplicationWaitPolicy::Receipt,
)?;
// 宿主先验证租户并保存可信回执。以下参数来自原检查点和已核对的操作。
supervisor.notify_application_wait(run_id, revision, step_id, attempt, operation_id).await?;
let reports = supervisor.recover_page(&stop).await?;
```

执行器实现 `NodeExecutor::resolution_proof`，从业务存储读取原操作结果。若未就绪则返回 `Pending`，后续继续扫描。不要在查账时重发业务请求。只对无外部副作用的等待选用 `Passive`，取消由授权宿主通过 `submit_application_control` 提交。迁移时须核实旧等待语义，无法确认时保留 `Receipt`。

## 提交前验证

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md)。

复查[源码清单](../../docs/progress/evidence/orchestration-bundle-ci-8e6510ff.json)和[运行时续租](../../docs/progress/evidence/orchestration-renew-admission-66ac6c83.json)时，从主仓根目录执行以下命令。

```sh
python3 -B apps/websearch/source_bundle.py --check
cargo test --locked -p parrot-orchestration-runtime --lib -- durable_renewal_ durable_dropped_renewal
```

七项测试覆盖首次租约短于配置、读取检查点超过原租期、读取期间发生接管、丢弃后停止续租、执行期间发生接管、心跳请求阻塞、心跳退出与业务同时就绪。检查[执行期中断复验](../../docs/progress/evidence/orchestration-renew-loss-3fb2d37b.json)时核对三点。接管前后的在途检查点应相同。没有回执时再次运行仍返回 Unknown。提供原操作的确认回执后恢复成功，原节点累计调用一次。

另有九项[准入和提交故障测试](../../docs/progress/evidence/orchestration-lease-bounds-5268f121.json)。运行 `cargo test --locked -p parrot-orchestration-runtime --lib tests::lease_tests::`。在并行审批场景中，先让写回成功后丢失回执，观察调用方收到 Unknown。使用同一幂等键提交另一分支应返回 InvalidInput，按原分支原输出重试应得到 Waiting。确认检查点版本只增长一次。

执行 `cargo test --locked -p parrot-orchestration-runtime --lib lease_boundary_`。预期旧接口无法取得租约、持有者提交无法退回按键写入、错误键和无效令牌及过期租约均不生成检查点。 〔[T37-03.74](../../docs/progress/evidence/orchestration-lease-admission-d1b19e2c.json)〕

运行 `cargo test --locked -p parrot-orchestration-runtime --lib fixed_lease_`。应有六项通过。检查旧启动没有新建检查点，旧决议没有推进并行步骤，迟到同步加载产生零次写入，业务回执恢复只执行一次，丢失确认可重放，清理超时保留原错误。 〔[T37-03.75](../../docs/progress/evidence/orchestration-fixed-lease-b781babd.json)〕

运行 `cargo test --locked -p parrot-orchestration-runtime --lib checkpoint_boundary_`。两项均应通过。设置隔离测试库的 PARROT_ORCHESTRATION_DATABASE_URL 后执行 `cargo test --locked -p parrot-orchestration-durable --features postgres-core --test postgres postgres_checkpoint_boundary_ -- --nocapture`，验证同版本竞争、旧令牌和不一致令牌拒绝及新令牌推进。无数据库时该集成用例提前返回，不能作为实库证据。 〔[T37-03.76](../../docs/progress/evidence/orchestration-checkpoint-boundary-c248aa33.json)〕

运行 `cargo test --locked -p parrot-orchestration-durable --test work_lease` 和 `cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test contract work_lease_restart`。后者分别在持有租约和释放后重启服务，同名新持有者取得更大令牌，旧请求返回 Fenced，新租约仍可续租。 〔[T37-05.82](../../docs/progress/evidence/orchestration-work-lease-9465b00f.json)〕

运行 `cargo test --locked -p parrot-orchestration-durable --test claim_receipts`，应通过七项。测试保持请求号不变并改变回执，检查异常结果保留请求号，旧定时器存储拒绝领取和确认且未删除或新增记录。 〔[T37-05.83](../../docs/progress/evidence/orchestration-claim-receipts-b6119c25.json)〕

运行 `cargo test --locked -p parrot-orchestration-durable --test claim_receipts event_`。再运行 `cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test contract event_cursor_survives_restart`。首次读取三条中的第一条，重启后冲突追加失败，零页长查询保持位置 1，继续读到第二、第三条并到达页尾。 〔[T37-05.84](../../docs/progress/evidence/orchestration-event-cursor-8107a9c6.json)〕

执行 `cargo test --locked --no-fail-fast -p parrot-orchestration-durable --test outbox_delivery --test claim_receipts`，再执行 `cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --test contract lost_outbox_ack`。独立服务确认写入后模拟断连，客户端保留原请求号，重启后相同业务记录再次入队仍不出现在 pending 中。 〔[T37-05.85](../../docs/progress/evidence/orchestration-outbox-settlement-18743b21.json)〕

验证[过期键的接管和容量](../../docs/progress/evidence/orchestration-memory-claims-4ff78118.json)时，先把 `PARROT_ORCHESTRATION_DATABASE_URL` 指向独立 PostgreSQL 测试库。

```sh
cargo test --locked -p parrot-orchestration-runtime --lib memory_idempotency_
cargo test --locked -p parrot-orchestration-durable --features postgres --test postgres -- --exact unrelated_claim_preserves_expired_fence_across_backends --nocapture
```

第一条命令检查内存租约、容量和重新领取。第二条命令在旧租约过期后领取另一个订单，旧接口仍须拒绝写入原订单。原订单的两个接管者只能有一个成功。核对 `PostgreSQL expired claim and takeover verified`，缺少该行时不能认定 PostgreSQL 已执行。

复验[文件幂等领取恢复](../../docs/progress/evidence/orchestration-terminal-claim-1a1e5b17.json)时，在主仓运行以下命令。

```sh
cargo test --locked -p parrot-orchestration-durable --lib -- idempotency_terminal_result idempotency_claim_must_still
```

应有六项通过。进程退出用例中，子进程持锁写完结果后以 77 退出。父进程核对这一退出码，确认残留领取存在，再尝试领取并核对原结果。损坏文件用例另行确认解码错误不会导致领取被清除。

在检出文档子模块的仓库根目录执行 `bash docs/conformance/orchestration_core.sh`。
该脚本需要 Rust 工具链和 jq。它使用锁定的 Core 和 serde_json 产物编译独立消费方，
验证包含音频、能力和条件边的流程定义与 Unknown 事件往返，再检查缺失节点、非法环和零步数预算。
宿主执行顺序、分支、Join 和循环限制另由 Runtime 测试验证。

```sh
cargo test -p parrot-orchestration-core --offline
cargo test -p parrot-orchestration-runtime --offline
cargo test -p parrot-orchestration-durable --offline
cargo test -p parrot-orchestration-parrot-adapter --offline
cargo test -p parrot-workflow-runtime -p parrot-decision-core --offline
cargo test -p parrot-orchestration-agent-adapter -p parrot-orchestration-scheme-api --offline
cargo test --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --locked
cargo test --manifest-path integration/parrot-fsm-orchestration/Cargo.toml --locked --all-targets
cargo fmt --all -- --check
cargo clippy -p parrot-orchestration-core -p parrot-orchestration-runtime \
  -p parrot-orchestration-durable -p parrot-orchestration-parrot-adapter \
  -p parrot-workflow-runtime -p parrot-decision-core \
  -p parrot-orchestration-agent-adapter -p parrot-orchestration-scheme-api \
  --all-targets --offline -- -D warnings
```

这些命令只证明仓内组件和静态合同。parrot-scheme-rust 接入、完整工作区、跨平台、压力和长稳结果必须使用同一候选的独立报告记录，不能由组件测试代替。

控制面和 worker conformance 还可以运行：

```sh
cargo test -p parrot-orchestration-runtime worker_queue_ --offline
cargo test -p parrot-orchestration-runtime memory_control_plane_ --offline
```
