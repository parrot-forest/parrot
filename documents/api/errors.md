# 错误、期限与 Unknown

**稳定入口** 是 Core 的 `NodeOutcome`、Runtime 的 `RuntimeError` 和 Actor stable 门面的诊断结果。错误类型表达的是系统知道的事实，业务不能把超时、取消和 Unknown 合并成一个可重试布尔值。

## 结果分类

| 结果 | 含义 | 默认动作 |
|---|---|---|
| `NotAdmitted` 或准入错误 | 请求没有进入处理边界 | 依据错误原因限次退避，原操作通常可以重试 |
| `Completed` | 节点或运行返回了受校验的结果 | 保存结果和事件 |
| `Waiting` | 已保存等待键和原因，尚未满足外部条件 | 等事件、计时器或人工决定，不重复执行当前节点 |
| `Cancelled` | 协作式停止已被运行时观察到 | 保存取消事件，释放属于本次运行的资源 |
| `Failed` | 处理器明确失败，是否重试由策略和副作用类别决定 | 检查 `retryable` 与剩余预算 |
| `Unknown` | 可能已经产生外部效果，但结果未知 | 用原 `operation_id` 对账，确认前禁止发起新副作用 |

## 期限预算

期限使用绝对截止时间在父子调用间传递。每一跳都扣除排队、建连、处理和重试消耗，子节点只能收紧父预算。达到截止时间只说明等待边界结束，不说明远端没有执行。对于不支持强取消的适配器，应在派发前拒绝需要强取消的操作。

```rust
let operation_id = ctx.run_id.to_string() + ":" + &ctx.step_id;
match executor.execute(ctx).await? {
    parrot_orchestration_core::NodeOutcome::Unknown { operation_id, reason } => {
        // 持久保存 operation_id 和 reason，交给只读 reconcile 流程。
        record_pending(operation_id, reason).await?;
    }
    outcome => settle(outcome).await?,
}
```

`Unknown` 的对账函数只能读取可信回执并提交已确认结果。它不能在“查不到”时再发起一次写入。重试前比较操作号、租户、版本、输入摘要和副作用类别。重复操作必须得到相同结果或明确冲突。

## 常见误用

- 把 `tell` 返回成功当成业务处理完成
- 把取消通知送达当成远端已经停止
- 把网络连接断开当成外部写入没有发生
- 用日志文本判断检查点已经持久化
- 在 `Unknown` 分支生成新的操作号

这些行为会丢失可对账事实。使用事件、回执、检查点和外部账本的组合证据进行裁定。

[NodeOutcome](../../crates/parrot-orchestration/parrot-orchestration-core/src/lib.rs) · [RuntimeError](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs) · [期限适配](../../crates/parrot-orchestration/parrot-orchestration-parrot-adapter/src/deadline.rs) · [请求失败契约](../../docs/REQUEST-FAILURES.md)
