# Actor 节点与 AgentActivity

**锁版可用** 的范围包括基础节点绑定、调用模式与回执接口。远程逐跳期限和跨机接管仍属**实验 / 慎用**。在应用装配层把具体适配器注册成 NodeExecutor。业务传入请求、预算和操作号，统一返回结果或待确认状态。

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

## 远程增量流的逐跳期限

启用 `parrot-orchestration-parrot-adapter` 的 `remote` 特性。传入实际的 `RemoteActorRef`，接收方处理 `ActorStreamCommand`。下面的函数为每次调用创建独立队列，把有界接收端交给宿主处理。

```rust
use parrot_orchestration_parrot_adapter::{
    ActorNodeAdapter, ActorStreamId, ChannelStreamSink, StreamChunk,
};
use std::{num::NonZeroUsize, time::Duration};

fn remote_stream(
    remote: parrot_remote::RemoteActorRef,
    consume: impl Fn(ActorStreamId, tokio::sync::mpsc::Receiver<StreamChunk>)
        + Send + Sync + 'static,
) -> ActorNodeAdapter {
    ActorNodeAdapter::new(Box::new(remote))
        .with_timeout(Duration::from_secs(2))
        .with_incremental_stream(move |id| {
            let (sink, rx) = ChannelStreamSink::channel(NonZeroUsize::MIN);
            consume(id.clone(), rx);
            sink
        })
        .require_stream_hop_budget()
}
```

`consume` 应启动独立消费任务并立即返回。托管节点也可在 `with_incremental_stream` 后调用 `require_stream_hop_budget()`。普通本地引用和聚合流不支持该选项，执行前会返回不可重试的配置错误。

1. 开启流和后续每次拉取都走 [Ask 的逐跳预算](remote.md)。每一跳必须支持 TLV 26，缺少能力时不会重发普通 Ask。
2. 每次拉取只允许一帧。容量为一的队列填满后，第二次写入会等待消费，期间不会请求第三帧。等待时间从同一截止点扣除。
3. 终帧必须带摘要。超时、断线或丢失终帧可能返回 `Unknown`，保留原操作号核对消费游标和业务回执。取消通知不证明生产者已停止。

普通通道只限制排队条数。参见[三节点、TCP、QUIC 和本机 mTLS 测试](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/tests/remote.rs)。

## 限制单帧大小

**实验 / 慎用**。同一会话从发出拉取到响应返回只保留一个在途请求，生产者阻塞时并发拉取会被拒绝。取消不需要等待空闲额度。配置单帧策略时，分别在生产端和消费端安装限制。下面的 256 KiB 是示例参数。

```rust
use parrot_orchestration_core::ValueLimits;
use parrot_orchestration_parrot_adapter::ActorStreamServer;

let limits = ValueLimits {
    max_encoded_bytes: 256 * 1024,
    max_depth: 32,
    max_nodes: 4096,
};
let server = ActorStreamServer::new(NonZeroUsize::MIN, Duration::from_secs(30))
    .with_value_limits(limits);
let adapter = remote_stream(remote, consume).with_stream_value_limits(limits);
```

生产端按 Core 带类型标签的编码计字节，包括引号、转义和二进制值的编码开销。等于上限允许通过。普通块和终帧超限时停止生产，保留未决记录，超限内容不会追加到日志。客户端独立校验，超限时不会交给业务消费者。通过适配器回放时相同检查仍然生效，未确认的帧保留原序号。

未配置时沿用原有行为。服务端和客户端各自执行本地策略，当前没有在连接上交换这两个限额。单帧值上限不能用作完整 Wire 帧长度或整条连接的内存上限。直接调用独立恢复对象时，宿主还要对恢复用的消费端设置等效限制。参见[额度与回放测试](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/stream/journal.rs)。

## Agent 子运行

`AgentActivity::new(Arc<GraphRunner>)` 连接图与模型运行器。按部署注入 `with_child_run_store`、`with_journal` 和 `with_media_store`，用 `with_media_uri_policy` 限定来源。对同一运行的多个步骤使用 `inspect_step`、`pause_step`、`resume_step`、`cancel_step`，避免控制其他子运行。恢复时 `reconcile_child` 对齐子状态、费用与外部效果，再决定父步骤结果。

[Actor 独立消费者](../../integration/parrot-actor-orchestration/README.md) · [Agent 适配器](../../crates/parrot-orchestration/parrot-orchestration-agent-adapter/src/lib.rs)

## adapter 负责转换，不负责改变语义

Actor adapter 把 Parrot Actor 的 ask、tell、stream 转成编排节点。AgentActivity 把 Provider 或工具调用转成活动节点。adapter 可以增加连接、重试和协议字段，但不能把 Unknown 改成 Failed，也不能把 accepted 改成 completed。

## AgentActivity 的输入输出

AgentActivity 输入通常包含模型请求、工具清单、媒体引用、Session turn 和预算。输出应包含结构化结果、Usage、provider_id、finish_reason 和可选的 operation receipt。模型输出先过 Schema，再交给业务节点。

## 取消和恢复

适配器实现 execute_with_cancel，把取消传到下游。已经派发的调用实现 interrupted_operation_id 和 resolution_proof。恢复只查询原操作，不重新建立一个新模型请求或工具调用。

## 测试 adapter

纯单测验证映射。集成测试验证真实 Actor、Provider 或 MCP。故障测试验证首字节后断线、回执丢失、取消晚到、版本不匹配和租约过期。adapter 的测试不能只断言错误字符串。
