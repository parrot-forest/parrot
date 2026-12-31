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

## 实际验证

```sh
cargo test --locked -p parrot-orchestration-parrot-adapter --features remote --test remote
```

[远程测试](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/tests/remote.rs) 展示内存、TCP、QUIC 和临时 CA 下的 mTLS 流程。临时证书用例无法证明目标环境 CA 管理与轮换策略。
