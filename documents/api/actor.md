# 第一个 Actor

在仓库根目录创建 `first-counter` 子目录。下面两份文件组成独立工程，路径依赖指向本仓当前源码。业务只需直接依赖主包和 Tokio。Cargo 包名是 `parrot-actor`，Rust 库名为 `parrot`。

## 依赖与开关

```toml
[package]
name = "first-counter"
version = "0.1.0"
edition = "2024"

[dependencies]
parrot-actor = { path = "../crates/parrot", features = ["actor-macros"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }

[workspace]
```

## 消息、状态和类型化引用

保存为 `first-counter/src/main.rs`。`#[actor]` 为 Counter 生成托管包装、请求类型与调用引用。`#[tell]` 表示只等接纳，`#[ask]` 表示需要回复。示例使用包含宏的 prelude；稳定门面使用 `parrot::stable::prelude::*` 时可显式导入 `parrot::stable::actor`。

```rust
use parrot::prelude::*;
use std::time::Duration;

enum Command {
    Add(u64),
    Read,
}
struct Counter;

#[actor(message = Command, state = u64)]
impl Counter {
    fn pre_start(&self) -> ActorResult<u64> {
        Ok(0)
    }

    #[tell(Command::Add(n))]
    fn add(&self, n: u64, state: &mut u64) {
        *state += n;
    }

    #[ask(Command::Read)]
    fn read(&self, state: &u64) -> u64 {
        *state
    }
}

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn count(system: &std::sync::Arc<ThreadActorSystem>) -> Result<()> {
    let raw = system
        .spawn_typed::<_, CounterRequest>(CounterManaged::from(Counter), "/counter")
        .await?;
    let client = CounterRef(raw);
    let requests = CounterRequests(client.clone(), WaitPolicy::Within(Duration::from_secs(2)));
    for n in [2, 3] {
        client.add(n).await?;
        println!("{}", requests.read().await?);
    }
    client.0.stop().await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let system = start_thread(Default::default())?;
    let result = count(&system).await;
    close_thread(&system).await?;
    result
}
```

## 运行与预期

```sh
cargo run --manifest-path first-counter/Cargo.toml
```

依次输出 `2` 和 `5`。`CounterManaged` 把业务状态交给引擎，`CounterRequests` 只改变请求等待策略。Read 必须等 Add 处理后才能观察新值。计数器停止和宿主关闭是两次独立操作。测试中把 `pre_start` 改为返回错误，用就绪凭证确认失败，在初始化成功前不要对外公布地址。

## 迁移现有 Actor

已有 `Message` 与 `TypedReceive` 的实现可以沿用原协议。为每条消息声明其关联结果，使用 `ref_for` 缩小可发送的类型集合。已有动态接收器继续通过 `ActorRefExt::ask` 和 `tell` 调用，运行时需额外处理类型不符。仅确实需要动态接线时才转换成擦除引用，转换后复核请求期限。

[完整 API 示例](../../crates/parrot/examples/api_showcase.rs) · [生命周期诊断](lifecycle.md) · [测试与验收](testing.md)

## 什么时候用 ask、tell 和 stream

Ask 适合需要一个类型化结果的请求。Tell 适合只需要把命令交给目标的请求。Stream 适合结果天然分段、接收方可以逐块处理的请求。选择模式时先定义业务完成条件，而不是看方法名。

Ask 超时后可能已经执行。Tell 的 accepted 只代表接纳。Stream 没有终帧时不能自动完成。三种模式都需要稳定 request_id，涉及外部写入时还需要 operation_id。

## 消息类型的设计

消息结构包含业务字段、版本和幂等身份。不要把 tenant 或权限放在用户可修改的正文中。Actor adapter 从受信调用上下文注入这些字段，并在接收端再次核对。

回复类型也要版本化。旧客户端收到新字段时可以忽略可选字段，但不能把未知的关键字段当成默认值继续执行。

## 关闭和重启

正常关闭先停止新消息，再等待需要完成的 Ask、Tell receipt 和 Stream 终帧。被强制中断的请求进入可查证状态。Actor 重启后从 Journal 或业务账本恢复，不从最后一条内存消息猜测状态。

## 最小验收

测试参数错误、邮箱满、目标重启、Ask 回复丢失、Tell accepted 后退出、Stream 缺块和取消竞态。每个测试都检查业务副作用次数。
