# 生命周期与请求诊断

**稳定入口** 覆盖 `parrot_api::stable` 的生命周期、请求和错误类型。自定义引擎、线程隔离和监督实现需要单独验证。创建、就绪、停止与清理分开观察。

## 启动与退出

1. 单一 Thread 系统由 `start_thread` 创建，并由创建方 `close_thread`。需要托管引擎时选 `start_managed`，需要手工装配时选 `empty_facade`，两者均通过 `close_facade` 关闭。
2. 对支持就绪收据的类型化创建入口，保存 `StartupReceipt`，核对 `same_creation` 后使用 `wait_until`。等待过期仍须检查是否已启动。初始化失败不要发布引用。
3. 单个实例异常选择 OneForOne。需要同组重建时先确认共享依赖能同时恢复，再考虑 OneForAll。DeathWatch 用于观察指定实例的终止，不能代替业务确认。
4. 退出先停止上游接纳，处理完已确认工作，再请求 `stop`。检查 `retirement_status`，按上限等待 `wait_retirement_until`，最后关闭拥有的系统。

## 诊断一次请求

下面的片段假定 `client` 是已有的 TypedActorRef，`message` 是它接收的消息。将父期限穿过多次调用时复用同一份 deadline。

```rust
use parrot::stable::prelude::{ExecutionOutcome, RequestDeadline};
use std::time::Duration;

let limit = RequestDeadline::after(Duration::from_secs(2));
if let Err(err) = client.ask_diagnosed(message, limit.wait_policy()).await {
    eprintln!("{:?} {:?}", err.stage(), err.kind());
    match err.outcome() {
        ExecutionOutcome::NotAdmitted => eprintln!("未接纳，检查容量和剩余期限"),
        ExecutionOutcome::Unknown => eprintln!("按原操作号对账"),
    }
}
```

`WaitPolicy::Within` 在调用时创建相对等待。`Until` 使用绝对单调时刻。`Inherit` 继承默认设置。显式 `Unbounded` 会取消等待上限。业务重试应同时受总期限、每次上限、退避与 `ReplaySafety` 约束。

## 引擎与示例

| 场景 | 可执行源码 | 观察点 |
|---|---|---|
| 线程亲和 | [local_runtime](../../crates/parrot/examples/local_runtime.rs) | 本地状态和引用跨线程限制 |
| Actix | [actix_basic](../../crates/parrot/examples/actix_basic.rs) | 执行上下文与关闭 |
| 子级失败 | [typed_supervision](../../crates/parrot/examples/typed_supervision.rs) | 重启策略与旧引用 |
| 实例终止 | [typed_death_watch](../../crates/parrot/examples/typed_death_watch.rs) | 目标身份、通知次数 |
| 超时 | [operation_timeouts](../../crates/parrot/examples/operation_timeouts.rs) | 业务结果与等待超时的区别 |

从仓库根目录执行 `cargo run --locked -p parrot-actor --example typed_supervision`。其余示例替换末尾名字。

## 生命周期状态

创建、启动、运行、等待、暂停、完成、失败、未知和关闭是不同阶段。Actor 的停止、Runtime 的取消、Provider 的连接关闭和 Scheme VM 的关停不能用一个布尔值代替。

## 请求诊断

诊断接口只读，返回状态、版本、活动步骤、最后事件、等待原因、预算和未决操作摘要。它不应该触发恢复、重试或 resolve。控制命令通过独立接口提交。

## 关停顺序

停止新接纳，停止 claim，等待已派发工作，保存未决操作，关闭外部连接，最后释放 Runtime。强制关停后由恢复器检查 lease 和 operation receipt。
