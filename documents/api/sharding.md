# 分片、目录与写权

**锁版可用** 的入口是 `ShardHostPolicy` 的安装校验、现有 `ShardFactory` Actor 分片和 `MemoryEntity` 的本机受管执行契约。**实验慎用** 的入口包括 `PartitionLayout`、自动空闲钝化和跨进程接管。生产迁移、按分区的权威组切换、冷恢复和故障接管仍需要宿主、Directory 与外部存储一起验证。

## 首选 Scheme 配置

打开 `parrot-node/scheme`。已有 `ShardConfig`、`ShardFactory` 与运行中的 `RunningNode` 时，按以下顺序安装。

```scheme
;; Evaluate at startup with ShardHostPolicy::from_scheme.
(let ((capacity 1024) (workers 128))
  (list (cons 'max-members 32)
        (cons 'vnodes-per-member 256)
        (cons 'workers-per-supervisor workers)
        (cons 'max-supervisors (div capacity workers))
        (cons 'authority-parallelism 8)
        (cons 'observation-interval-ms 500)
        (cons 'probe-dial-timeout-ms 500)
        (cons 'probe-parallelism 4)
        (cons 'probe-failure-threshold 3)))

```

```rust
use parrot_node::sharding::ShardHostPolicy;
let policy = ShardHostPolicy::from_scheme(text, &config)?;
let router = node.install_shards_with_policy(config, factory, policy).await?;
assert_eq!(router.host_policy(), policy);
let path = router.path("item-42")?;
```

## 版本化逻辑分区

Direct 是默认值，保持历史的 `key -> physical ring` 规则。需要稳定逻辑桶时显式设置
`PartitionLayout`。布局包含 `layout_id`、单调 `revision`、`partition_count`、`hash_seed`、
`key_codec` 和可选的 `authority_group_map`。相同布局和键在 Rust、Scheme、TOML、JSON
消费者中必须得到相同的分区编号。布局安装后不可热改，改变持久键映射必须走迁移。

```rust
use parrot_node::sharding::{PartitionKeyCodec, PartitionLayout, PartitionMode, ShardConfig};

let layout = PartitionLayout {
    layout_id: "orders".into(),
    revision: 2,
    mode: PartitionMode::Partitioned,
    partition_count: 256,
    hash_seed: 17,
    key_codec: PartitionKeyCodec::LengthPrefixed,
    authority_group_map: vec!["directory-a".into(); 256],
    ..PartitionLayout::default()
};
let config = ShardConfig::new("orders", members, "directory-a", routes);
let router = node
    .install_partitioned_shards_with_policy(config, layout, factory, policy)
    .await?;
let partition = router.partition_for("customer-42")?;
assert_eq!(router.partition_layout().partition_count, 256);
```

Serde 可直接读取同一结构的 TOML 或 JSON。启用 `parrot-node/scheme` 后，使用
`PartitionLayout::from_sexp`、`from_scheme` 或 `from_scheme_datum` 读取原生 alist。
当前实现先算分区，再用分区令牌选宿主。每个实体仍单独占用一条 Directory 记录。安装时只接受空组映射或所有分区都指向已配置的组。设置不同组会在发布路由前失败。所有宿主须自行核对布局版本与参数。

## 受管内存实体

当业务状态很轻、无需为每个键建立 Actor 注册项时，可以使用
`RunningNode::install_memory_shards` 或
`install_memory_shards_with_options`。`MemoryEntityFactory` 只在一个已提交的所有权代次中调用一次，返回的 `MemoryEntity` 在该键的有界队列中按顺序处理消息。它复用 Actor 分片的 Directory claim、generation、fencing、`passivate`、`close` 和成员重排语义，但业务对象运行在受管异步任务中，不占用一个 Parrot runtime child 或普通 Actor 的直接子节点名额。

```rust
use parrot_api::types::{ActorResult, BoxedFuture, BoxedMessage};
use parrot_node::sharding::{MemoryEntity, MemoryEntityFactory, PartitionLayout};

struct Counter { total: u64 }
impl MemoryEntity for Counter {
    fn receive<'a>(
        &'a mut self,
        message: BoxedMessage,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let value = message.downcast::<u64>().map_err(|_| {
                parrot_api::errors::ActorError::MessageHandlingError("counter input".into())
            })?;
            self.total += *value;
            Ok(Box::new(self.total) as BoxedMessage)
        })
    }
}

let factory: MemoryEntityFactory = std::sync::Arc::new(|_entity| {
    Ok(Box::new(Counter { total: 0 }))
});
let router = node.install_memory_shards_with_options(
    config,
    PartitionLayout::partitioned("orders", 256),
    factory,
    policy,
    Default::default(),
).await?;
```

同一键只允许一个活动代次，消息按键串行，不同键由不同的受管任务并发推进。`MemoryEntity::stop` 可释放业务资源，失败会阻止该代完成退役。业务状态不会因为进程退出自动恢复，需在处理期间通过 `ShardEntity::write_value` 或应用自己的 Durable Store 保存。跨进程单次加载、迁移和外部效果 fencing 仍按实验范围验证，不能把本机场景测试当作生产接管证明。

## 按族开启空闲钝化

默认关闭。启用 `parrot-node/scheme` 后，可用静态关联表构造策略。可计算的 Scheme 表达式用 `from_scheme`，已有原生 Datum 用 `from_scheme_datum`。以下调用替换上一例的安装调用，同一个族只能安装一次。

```rust
use parrot_node::sharding::ShardLifecyclePolicy;

let idle = ShardLifecyclePolicy::from_sexp(
    "((idle-ttl-ms 600000) (scan-interval-ms 1000) (max-passivations-per-scan 16))"
)?;
let router = node.install_shards_with_options(config, layout, factory, policy, idle).await?;
assert_eq!(router.lifecycle_policy(), idle);
```

示例在最后一次业务处理结束十分钟后允许回收，每秒检查一次，每批至多 16 个。TTL 允许 1 到 604800000 毫秒，扫描间隔允许 10 到 60000 毫秒，批量允许 1 到 1024。省略 TTL 或传 Scheme `#f` 可以关闭。Rust、TOML、JSON 使用下划线字段，并调用 `validate()`。

回收期间，同键新请求保留在途额度和已经启用的字节计量，等旧代释放且工作线程对应的 Actor 退出后按序派发。停止失败会拒绝暂存请求，应查明原因后显式重试退役。慢停止会延后同族的下一批扫描及控制操作。已提交到 Directory 的值可以重新载入。业务内存状态需在应用侧持久化，暂存消息没有进程崩溃恢复保证。详见[分片与写权](../architecture/boundaries.md)和[测试与验收](testing.md)。

只读关联表用 `from_sexp`，宿主已有 Datum 用 `from_scheme_datum`。Rust 直接构造或用 Serde 读 TOML、JSON 后调用 `validate(&config)`。静态配置见 [shard-policy.sexp](../../crates/parrot-node/examples/shard-policy.sexp)。未知字段、归一化重名和无效范围都应在安装前失败。

## 容量核对

`max_entities` 默认 1024，`max_inflight` 默认 256，各自范围 1 至 4096。`max_members` 上限 64。示例允许 8 组，每组 128 个 worker，最多覆盖 1024 个实体。`vnodes_per_member` 调整哈希环采样密度，不能拿来配置业务分区数量。更改哈希设置前排空整族并保持所有宿主一致。

## 操作与恢复

成员变化通过 `update_members`，单键退役通过 `passivate`，宿主退出时 `close`。旧资源释放后仍可能占用目录记录。检查剩余资源槽、快照字节和迁移期间新旧键的并集。读取所有权后在受保护写事务中复核票据，失败则停止旧代写入。

## 版本化布局迁移

需要改变 `PartitionLayout` 时，使用 `prepare_layout_migration` 和
`apply_layout_migration`。准备阶段只生成可序列化的计划，不改变当前路由。应用阶段会再次
校验源布局仍是当前版本，按 `Prepare -> Drain -> Transfer -> Acquire -> Commit -> Complete`
推进计划，并在排空回执返回后才报告完成。计划包含源布局和目标布局，调用方应在自己的控制面
保存它，以便进程重启后重新提交同一个计划。旧计划、回退版本、不同 `layout_id` 或隐式变更
Directory 权威组都会被拒绝。

```rust
use parrot_node::sharding::{ShardMigrationPhase, ShardMigrationPlan};

let mut target = router.partition_layout();
target.revision += 1;
target.mode = PartitionMode::Partitioned;
target.partition_count = 256;
let plan: ShardMigrationPlan = router.prepare_layout_migration(target)?;
let complete = router.apply_layout_migration(plan).await?;
assert_eq!(complete.phase, ShardMigrationPhase::Complete);
```

需要控制器重启恢复时，可使用 `ShardMigrationController` 配合注入的
`ShardMigrationStore`。`FileShardMigrationStore` 提供临时文件写入、`fsync` 和原子 rename，
适合单控制器或开发环境。生产环境应实现同一 trait 接入已有 Durable/控制服务，保存计划、键
游标、快照摘要、未决操作和回退结果。`ShardMigrationPlan::plan_revision` 随阶段、游标和
终态变化单调递增，控制器用 `ShardMigrationStore::compare_and_save` 拒绝旧控制器覆盖新阶段。
File store 只在同一进程的克隆之间提供这个比较写入保护，跨进程生产后端必须在数据库或控制
服务事务中实现原子 CAS 和 fencing token。恢复时只有当前布局仍是 source，或已经完整等于
target，控制器才会继续，介于两者之间的状态会返回错误并保留人工对账。

这是当前的锁版可用控制面 API。它提供阶段版本、比较写入和排空围栏，不替代业务状态复制、
外部效果对账、跨进程 CAS/fencing 或多 Directory 权威组切换，生产使用仍需通过双进程故障验收。

### 迁移快照 SPI

业务快照不属于 `ShardRouter` 的内部状态。迁移控制器通过应用注入的
`ShardMigrationSnapshotStore` 读写它们，避免把业务序列化格式、数据库表或对象存储 SDK
塞进 `parrot-node`。快照必须带 `family`、规范化 `key`、`source_generation`、
`state_revision`、目标 `layout_revision`、payload 和 SHA-256 摘要。当前单机参考实现的
payload 上限是 16 MiB，同一个 key 的 state revision 只能前进。同 revision 的完全相同快照
可重复提交，摘要或元数据不同会返回冲突，旧 revision 会被拒绝。

```rust
use parrot_node::sharding::{
    FileShardMigrationSnapshotStore, ShardMigrationSnapshot, ShardMigrationSnapshotStore,
};

let snapshot = ShardMigrationSnapshot::new(
    "orders", "order/42", 7, 19, 3, encoded_state,
)?;
let store = FileShardMigrationSnapshotStore::new(data_dir);
store.transfer(&snapshot).await?;
let restored = store.acquire("orders", "order/42", 3).await?;
assert_eq!(restored.state_revision, 19);
```

`ShardMigrationController::transfer_snapshots` 会在 `Transfer` 阶段校验批次族、目标布局和
重复 key，再调用 `transfer_batch`。`acquire_snapshots` 按调用方给出的 key 顺序调用
`acquire_batch`，并复核后端返回的族、key 和布局版本。`apply_with_snapshots` 把两者接入
`Prepare -> Drain -> Transfer -> Acquire -> Commit -> Complete`，每个阶段边界仍通过
`ShardMigrationStore::compare_and_save` 持久化。默认批量实现逐项执行，因此重试必须依靠每项
操作的幂等性。具备事务能力的后端可以覆盖批量方法，在自己的事务中同时提交快照和迁移账本。

`FileShardMigrationSnapshotStore` 只适合开发、单机演示和故障语义测试。它使用同族文件 lease、
fsync、原子替换和内容摘要，不提供跨主机 fencing、数据库事务、对象存储生命周期、业务外部
效果对账或双机故障接管。生产实现应在公司 Durable Service、数据库或对象存储之上实现这个
SPI，并把路由 gate、fencing ticket、业务快照、回执和 outbox 放在可证明的事务边界内。
在没有共同写入屏障时，迁移必须停写并保留 `Unknown`，不能把文件 store 的成功当成生产迁移
完成。

启用 `parrot-node` 的 `postgres` feature 后，可使用
`PostgresShardMigrationSnapshotStore` 和 `SnapshotRoute` 接入
[`007_migration_snapshots.sql`](../../deploy/postgres-shards/007_migration_snapshots.sql)。构造
store 时同时提供 source 和 target route。Transfer 会用 source `route_proof` 校验
`gate_version`、layout、Directory ticket 和 `require_current`，所以 source 必须仍为 active。
Acquire 允许目标处于 sealed 或 active。sealed 只校验目标 ticket，active 还会重新执行完整
`require_route`。数据库函数在事务里验证 payload、SHA-256、16 MiB 上限、目标 layout、同
revision 幂等、同 revision 冲突和旧 revision 拒绝。`transfer_batch` 和 `acquire_batch` 使用
同一事务。提交返回错误时结果是 Unknown，调用方应使用 `observe` 或原快照重试，不能将网络
断开解释成失败或成功。该后端仍属于实验 / 慎用范围，必须在真实 PostgreSQL 场景通过
`tools/shard_routing_gate.sh --rust` 后再扩大流量。

[分片寄存器](../../crates/parrot-node/examples/sharded_register.rs) · [目录读](../../crates/parrot-remote/examples/directory_read.rs) · [持久目录](../../crates/parrot-remote/examples/durable_directory.rs) · [围栏 SQL](../../deploy/postgres-shards/001_fence.sql)

## 目录、分区和写权

Directory 负责发现和代次，PartitionLayout 负责逻辑键到分区的稳定映射，目标存储负责真正的写权。成员健康和路由缓存都不能代替数据库或业务存储的 fencing。

## 布局迁移

layout_id、revision、partition_count、hash_seed 和 key_codec 共同决定映射。改变其中任一项都要
通过版本化迁移计划排空、迁移和复核。旧布局和新布局不能同时对同一写入提供权威答案。权威
组切换属于独立的 Directory 迁移，不能借布局迁移接口隐式完成。

## 空闲钝化

钝化只适合可恢复或可重建的实体。停止旧 Actor 后才释放目录记录。业务内存状态需要应用自己持久化，暂存消息没有自动跨进程恢复保证。

## 容量

max_entities、max_inflight、max_members、vnodes_per_member、workers_per_supervisor 和 probe_parallelism 分别控制不同资源。调大一个参数不能解决另一个资源的瓶颈。
