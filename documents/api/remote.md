# 远程 Actor 与 Wire

**实验 / 慎用** 的范围包括网络配置、证书轮换与跨语言取消。固定 type key、请求和回复类型之后，再接入真实节点。

## 连接与寻址

```rust
use parrot_remote::{RemoteActorSystem, RemoteConfig, NodeAddr};
let cfg = RemoteConfig::tcp("source.test", Some(bind))
    .with_mtls(credentials, Vec::<String>::new());
let source = RemoteActorSystem::new(cfg, lookup)?;
source.start().await?;
source.connect(&NodeAddr::tcp("target.test", addr)).await?;
let remote = source.remote_ref("parrot://target.test/target")?;
```

`bind` 和 `addr` 是 SocketAddr，`credentials` 为节点 TLS 配置。`lookup` 是实现 `LocalLookup` 的 Arc，将本地路径解析为可接受消息的 Actor 引用。证书与节点身份必须匹配。示例展示成功路径，启动后的所有退出路径都要调用 `source.shutdown().await`。开发网络的免认证配置不要用于生产。

## 消息选择

| 目标 | 入口 | 失败处理 |
|---|---|---|
| 请求计算值 | ActorRefExt::ask 或显式超时调用 | 校验返回类型。超时后按操作号查结果 |
| 只要求发送接纳 | `tell` 或 `deliver_with_hop_budget` | 发送成功不能证明目标已执行。需要处理结果时另取回执 |
| 要求远端确认 | RemoteActorRef::deliver_with_ack | 明确确认点，确认丢失不等于业务失败 |
| 有序大结果 | [增量流适配](adapters.md) | 按块预算处理，追踪连续已消费序号 |

Wire 1.0 的帧版本、路由和业务消息版本各自演进。`Frame::try_route_hint` 对过长输入返回错误。两端用相同编码、type key 和固定向量测试。连接恢复后重新核验对端能力与授权。按 [Wire 测试](testing.md) 检查方向、帧长和协议限制。

## 调用端期限

使用 `RequestDeadline::after` 建立单调时钟截止点，同一请求的重试沿用原截止点。超出本机时钟范围的时长立即到期。只有显式 `RequestDeadline::unbounded()` 才关闭期限。

`RemoteActorRef` 的 Ask、诊断 Ask、Tell 和 `deliver_with_ack` 从创建 future 开始扣时。首次轮询前已到期会在编码前拒绝。Ask 的预算包含等待回复和解码，普通 Tell 只等待发送接纳，完成回执还要等远端回复。已发出的请求可能在调用方超时后提交。写操作要保留操作号，超时后先查账。

该期限只约束调用端。普通 Wire 1.0 帧不提供跨主机强制停止保证。需要远端取消时必须核对对端协议与授权。详见[远程引用测试](../../crates/parrot-remote/src/ref_.rs)。

## 显式逐跳预算

**实验慎用**。Rust 的普通 Ask 可通过 `RemoteActorRef::ask_with_hop_budget` 要求每跳协商。沿用本页的 `remote` 引用，`message` 应是两端已注册的可远程传输消息。

```rust
use std::time::Duration;

let reply = remote.ask_with_hop_budget(Box::new(message), Duration::from_secs(3)).await?;
```

连接双方通过 TLV 26 协商。中继等待写队列后重新计算剩余整毫秒，目标查找完成后将剩余时间交给 Actor。下一跳不支持时拒绝发送。小于 1 毫秒或超过 `u32` 毫秒范围的预算无法表示。旧的 Ask 方法继续沿用调用方期限。

带完成回执的 Tell 使用独立的 TLV 27，同时要求每跳支持 `TELL_COMPLETION`。以下调用等待处理完成，收不到回执时按操作号先查账。

```rust
remote.deliver_with_ack_and_hop_budget(Box::new(message), Duration::from_secs(3)).await?;
```

### 单向通知

对于允许丢弃过期消息的通知，使用独立的 TLV 28。下例在创建 future 时开始计时。

```rust
let pending = remote.deliver_with_hop_budget(Box::new(message), Duration::from_secs(3));
pending.await?;
```

首跳缺少能力会返回错误。中继缺少下一跳能力时，有接纳回执的路径会拒绝，无回执的路径会丢弃。这时发送方可能已经收到成功。对于扣款、写库存等操作，应保留操作号并查询持久回执。

| 路径 | 期限如何生效 | 成功能证明什么 |
|---|---|---|
| 普通直连 | 在分配序号前扣除发送队列等待。过期帧推进排序并归还额度 | 发送方已接纳 |
| 有序会话 | 会话建立、刷新和再次尝试共用一个截止点。接收端等待和目标查找继续扣时 | 取决于会话。即使确认接收队列已接纳，也可能在业务执行前过期 |
| 完成回执 | 使用上节的 TLV 27，等待处理器返回 | 收到了远端处理成功的确认。持久化仍由业务约定 |

三种逐跳预算均不覆盖批量、持久消息或控制帧。相对预算不能精确扣除网络在途时间，已开始的操作可能继续执行。见[测试与验收](testing.md)及[三节点内存场景](../../crates/parrot-remote/tests/ask_budget.rs)。

### 重启与有序会话

计划内停机前，先停止新发送并等待需要的业务回执，再执行 `remote.close_ordered_session(Duration::from_secs(3)).await?`。该操作会取消未完成的会话投递。接收节点需要重启恢复时，在两次启动中使用相同节点名、独占的持久目录和相同的 `realm`。

```rust
let cfg = cfg.with_ordered_receiver_state(parrot_config::OrderedReceiverState {
    directory: state_dir.into(),
    realm: "orders".into(),
});
```

仅凭同名节点上线无法证明旧会话已退役。缺少持久身份且没有完成退役时，新接收者可能被拒绝。此时保留原操作号并核对接收端记录，避免盲目重试。

TCP 直连示例要先执行 `source.connect`，再调用 `source.remote_ref`。首次连接前缺少路由会返回 `UnknownNode`。同名目标进程重启后可显式连接新地址，原引用会使用新连接的协商结果。复验命令为 `cargo test --locked -p parrot-remote --test ask_budget`，包含三节点内存路由和独立 TCP 目标进程。测试仅在本机回环使用开发配置。

## 实际验证

```sh
cargo test --locked -p parrot-orchestration-parrot-adapter --features remote --test remote
```

[远程测试](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/tests/remote.rs) 展示内存、TCP、QUIC 和临时 CA 下的 mTLS 流程。临时证书用例无法证明目标环境 CA 管理与轮换策略。

## RemoteActorRef 的完成含义

Ask 等待类型化回复。普通 tell 只等待发送接纳。deliver_with_ack 等待约定的完成回执。不同方法的成功语义不相同，应用 API 要明确向用户解释。

## Wire 和期限

Wire 帧版本、路由提示、业务消息版本和 hop budget 分开演进。每一跳扣减同一个绝对期限。中继不支持所需能力时拒绝，而不是静默降级。

## 远程 Unknown

连接超时、回复丢失或远端重启都可能产生 Unknown。保留 request_id 和 operation_id，使用远端的 receipt 或业务查询确认。远程引用重连后重新检查能力、授权和目标版本。

## 关闭与会话

Ordered session 关闭时停止新发送，等待必要回执，再释放会话。接收端重启要使用持久身份和独占目录。仅仅同名重新上线不能证明旧会话已退役。
