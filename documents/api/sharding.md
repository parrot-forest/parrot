# 分片、目录与写权

**锁版可用** 的入口是 `ShardHostPolicy` 的安装校验。生产迁移和故障接管需要宿主、Directory 与外部存储一起验证。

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

只读关联表用 `from_sexp`，宿主已有 Datum 用 `from_scheme_datum`。Rust 直接构造或用 Serde 读 TOML、JSON 后调用 `validate(&config)`。静态配置见 [shard-policy.sexp](../../crates/parrot-node/examples/shard-policy.sexp)。未知字段、归一化重名和无效范围都应在安装前失败。

## 容量核对

`max_entities` 默认 1024，`max_inflight` 默认 256，各自范围 1 至 4096。`max_members` 上限 64。示例允许 8 组，每组 128 个 worker，最多覆盖 1024 个实体。`vnodes_per_member` 调整哈希环采样密度，不能拿来配置业务分区数量。更改哈希设置前排空整族并保持所有宿主一致。

## 操作与恢复

成员变化通过 `update_members`，单键退役通过 `passivate`，宿主退出时 `close`。旧资源释放后仍可能占用目录记录。检查剩余资源槽、快照字节和迁移期间新旧键的并集。读取所有权后在受保护写事务中复核票据，失败则停止旧代写入。

[分片寄存器](../../crates/parrot-node/examples/sharded_register.rs) · [目录读](../../crates/parrot-remote/examples/directory_read.rs) · [持久目录](../../crates/parrot-remote/examples/durable_directory.rs) · [围栏 SQL](../../deploy/postgres-shards/001_fence.sql)
