# 部署拓扑与容量

先用单进程内存路径验证业务协议，再按需求增加远程、分区和持久化。每个应用可以共享一个 Actor Runtime，也可以建立专用实例。共享只共享运行时资源，不能共享停止权限、租户状态或业务回执。

## 三种部署档位

| 档位 | 组件 | 适合场景 | 必须补充的证据 |
|---|---|---|---|
| Local | Thread 或 Actix Actor、内存图、内存事件 | 单机业务和单元测试 | 生命周期、容量和关闭 |
| Connected | Remote、Node、Directory、mTLS、分片策略 | 多进程和跨节点调用 | 协商、回执、取消、重连和写权 |
| Durable | 持久 Inbox、Checkpoint、Timer、Outbox、租约和外部账本 | 长任务与故障接管 | 提交前后退出、重复、Unknown 对账和迁移 |

普通 Actor 只需 Local 的依赖。Workflow、Decision、Agent 和 FSM 通过编排适配器接入 Connected 或 Durable。Scheme 只有在需要脚本节点或配置时才装配 VM 宿主。不要为了“以后可能需要”把所有组件放进最小服务。

## 容量参数

成员数、驻留实体、在途操作、队列条数和字节、监督扇出、连接并发、流窗口、缓存和线程都必须是显式策略。启动前运行试算，失败时说明触发的具体预算，不改变原配置。更改键编码、哈希种子或分区数会改变持久映射，必须执行迁移并保持写权唯一。

## 共享与隔离

共享运行时的注册表按 `tenant_id`、`application_id` 和 `runtime_id` 隔离。借用方只能取消和关闭自己提交的工作。专用实例由创建方负责健康探测、排空、停止和升级。适配器不应持有宿主的全局关闭句柄。

[运行时共享设计](../../docs/PARROT_ORCHESTRATION_ARCHITECTURE.md) · [分布式实施计划](../../docs/PARROT_DISTRIBUTED_IMPLEMENTATION_PLAN.md) · [分片配置](../api/sharding.md)
