# 事件、追踪与指标

**锁版可用** 的观测边界是运行事件、`TraceContext`、Runtime `EventBus` 和不带业务高基数标签的 `Metrics`。日志和指标只描述执行事实，不能替代回执、检查点或业务账本。

## 关联标识

每个入口生成或继承 `trace_id`。一次运行固定 `run_id`，每个节点有 `step_id`，外部写入有稳定 `operation_id`，重试另增 `attempt`。把这些字段同时放进事件和结构化日志。租户、模型、消息正文、媒体 URI 和能力令牌不要作为 Prometheus 标签。

## 订阅运行事件

```rust
use parrot_orchestration_runtime::EventBus;

let bus = EventBus::new(512);
let mut events = bus.subscribe();
bus.publish(event);
let next = events.recv().await?;
```

`EventBus` 是当前进程的广播通道。慢订阅者可能收到 lag 错误，持久审计和断线续读应使用注入的 `EventStore` 与游标。运行时自己的生命周期事件和应用节点发布的领域事件要区分事件类型。

## Prometheus 端点

Runtime `Metrics::response` 只在已认证的 `can_scrape` 为真时返回 `/metrics`。健康端点只暴露可用性，不输出完整注册表。重点指标包括运行完成、失败、Unknown、重试、租约丢失、检查点冲突、队列深度、活动 worker、运行时延和定时器投递延迟。

建立告警时优先关注 Unknown 增长、租约丢失、检查点冲突、队列持续满和消费游标停滞。不要把一次短暂的等待当作故障，也不要把指标归零当作数据已经清理。

[EventBus 与 RunResult](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs) · [Metrics 实现](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/metrics.rs) · [Trace 契约](../../docs/TRACE.md) · [观测设计](../../docs/OBSERVABILITY.md)
