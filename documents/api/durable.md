# 持久化、领取与对账

**锁版可用** 的扩展点包括 Runtime 中的存储 trait。具体文件、PostgreSQL 和服务协议按部署环境隔离。使用前检查目标实现是否真正支持所需方法，继承默认实现可能返回不支持。

## 按事务选择接口

| 契约 | 调用顺序 | 冲突或中断 |
|---|---|---|
| CheckpointStore | load → compare_and_set，带租约使用 compare_and_set_fenced | 冲突后重新读版本和分支，不用 save 强行覆盖 |
| AtomicDurableStore | commit 或 commit_with_validity | 只有同一后端的事务能力才能证明同时提交 |
| EventStore | append_batch_if → read_from | 用返回游标续读，持久消费成功后再推进 |
| IdempotencyStore 与 LeaseStore | 固定命名空间与操作键，取得当前领取权 | 旧持有者迟到须拒绝。过期不证明外部调用没有执行 |
| OutboxStore | enqueue → pending → ack_for_tenant 或 nack_for_tenant | 发布成功但未确认时由接收端去重或查账 |

## 计时器消费

```rust
let claims = timers.claim_due(now_ms, owner.to_owned(), ttl_ms).await?;
for claim in claims {
    match wake_and_persist(&claim).await {
        Ok(()) => timers.ack(&claim).await?,
        Err(_) => timers.nack(&claim, retry_at_ms).await?,
    }
}
```

`timers` 实现 TimerStore。`wake_and_persist` 是应用实现的幂等唤醒函数，失败分支假定可以安全重试。先写入等待状态和唤醒凭证，再确认领取。遇到未知外部效果时先持久登记未决，避免再次发起相同副作用。不要继续用已弃用的 `due`。

## 从参考实现到部署

单写者示例可用 FileCheckpointStore、FileEventStore、FileTimerStore 或 FileAtomicDurableStore。锁文件和内部记录格式不属于应用接口。跨机部署使用满足所需原子性和隔离级别的后端。PostgreSQL 特性、迁移和租约要在独立数据库上验证。先模拟写入后丢回复，再测试旧领取者迟到、跨租户同名操作、重复定时与中途重启。

[存储实现](../../crates/parrot-orchestration/parrot-orchestration-durable/src/lib.rs) · [服务独立消费者](../../integration/parrot-durable-service-orchestration/README.md) · [恢复教程](../orchestration/02-durable-recovery.md)

## 持久化接口怎样组合

CheckpointStore 保存当前状态，EventStore 保存历史，TimerStore 保存到期工作，OutboxStore 保存外发消息，LeaseStore 保存写权，IdempotencyStore 保存操作身份。生产装配时逐项检查能力，不因某个后端名字包含 durable 就默认安全。

## claim、ack、nack

Timer、事件和队列工作都应使用 claim。claim 返回租约或收据，业务推进成功后 ack，暂时无法处理时 nack。读取到一条记录不等于已经拥有处理权。

## 文件与数据库

文件实现适合单机和测试，需要 fsync、原子 rename 和锁检查。数据库实现需要条件更新、事务锁和 fencing。两种实现都不能把业务操作的成功混成存储提交成功。

## 对账

未知操作保留 operation_id、请求摘要和预算预留。恢复器查询同一个操作，核对租户、业务对象、金额和版本，再提交 resolution。没有证明就保持 Unknown。
