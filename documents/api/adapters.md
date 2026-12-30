# Actor 节点与 AgentActivity

**实验 / 慎用**。在应用装配层把具体适配器注册成 NodeExecutor。业务只传业务请求、预算和操作号，统一返回结果或待确认状态。

## 共享 Actor 实例

```rust
use parrot_orchestration_parrot_adapter::ActorRuntimeRegistry;
let systems = ActorRuntimeRegistry::default();
let host = systems.register_shared("shared", system.clone(), 32)?;
let node = host.bind("tenant", "app", "price.lookup", "/price")?;
let profile = host.profile();
```

`system` 是已运行的 Arc<ThreadActorSystem>。将 node 注册到 `price.lookup`，NodeSpec.execution 采用 profile。绑定时校验实际路径，执行时需匹配租户、应用、节点与执行配置。另建实例用 `dedicated`，指定归属、系统配置和并发上限。停止登记的共享运行时只应影响其管理的任务。

## 调用方式与证据

| 需要 | 调用 | 结果处理 |
|---|---|---|
| 请求业务结果 | `ActorNodeAdapter::new(actor)` | ActorNodeRequest 输入，ActorNodeResponse 输出 |
| 无业务返回值 | `with_tell` | 按接纳或回执语义处理。需要完成凭据时显式装配 DeliveryReceiptProvider |
| 远端确认 | `remote_tell`，开启 remote | 核对操作号。失联、回执丢失、状态不确定都需要对账 |
| 聚合结果 | `with_stream` | 一次取回响应；大结果优先改用增量拉取 |
| 增量与背压 | `with_incremental_stream` 加 ChannelStreamSink | 使用有界队列。消费者慢时暂停后续拉取，核对序号与终帧 |
| 需要重启恢复 | `with_durable_tell` 或 `with_durable_stream` | 明确 journal 作用域和消费身份，检查回执和游标后再续做 |

父剩余预算、绝对期限、节点限制和 `with_timeout` 取最短。`ActorCancelRequest` 的旧通知只能请求协作停止。即使调用 Future 被丢弃也需保留未决操作，切勿据此重试收费动作。

## Agent 子运行

`AgentActivity::new(Arc<GraphRunner>)` 连接图与模型运行器。按部署注入 `with_child_run_store`、`with_journal` 和 `with_media_store`，用 `with_media_uri_policy` 限定来源。对同一运行的多个步骤使用 `inspect_step`、`pause_step`、`resume_step`、`cancel_step`，避免控制其他子运行。恢复时 `reconcile_child` 对齐子状态、费用与外部效果，再决定父步骤结果。

[Actor 独立消费者](../../integration/parrot-actor-orchestration/README.md) · [Agent 适配器](../../crates/parrot-orchestration/parrot-orchestration-agent-adapter/src/lib.rs)
