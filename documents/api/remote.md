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
| 只要求接纳 | tell | 接纳后处理失败需独立事件或业务通知 |
| 要求远端确认 | RemoteActorRef::deliver_with_ack | 明确确认点，确认丢失不等于业务失败 |
| 有序大结果 | [增量流适配](adapters.md) | 按块预算处理，追踪连续已消费序号 |

Wire 1.0 的帧版本、路由和业务消息版本各自演进。`Frame::try_route_hint` 对过长输入返回错误。两端用相同编码、type key 和固定向量测试。连接恢复后重新核验对端能力与授权。按 [Wire 契约](../../docs/WIRE_INTEROP_CONTRACT.md) 检查方向、帧长和协议限制。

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

这两种扩展暂不覆盖普通单向 Tell、批量、持久消息或控制帧。相对预算不能精确扣除网络在途时间，已开始的操作可能继续执行。见[协议细节](../../docs/WIRE_INTEROP_CONTRACT.md#relative-ask-budget)及[三节点内存场景](../../crates/parrot-remote/tests/ask_budget.rs)。

TCP 直连示例要先执行 `source.connect`，再调用 `source.remote_ref`。首次连接前缺少路由会返回 `UnknownNode`。同名目标进程重启后可显式连接新地址，原引用会使用新连接的协商结果。复验命令为 `cargo test --locked -p parrot-remote --test ask_budget`，包含三节点内存路由和独立 TCP 目标进程。测试仅在本机回环使用开发配置。

## 实际验证

```sh
cargo test --locked -p parrot-orchestration-parrot-adapter --features remote --test remote
```

[远程测试](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/tests/remote.rs) 展示内存、TCP、QUIC 和临时 CA 下的 mTLS 流程。临时证书用例无法证明目标环境 CA 管理与轮换策略。
