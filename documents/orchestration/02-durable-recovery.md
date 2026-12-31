# Durable 与未知结果恢复

设订单已经扣款，工作者在写入检查点之前退出。恢复程序能看到旧进度，却无法据此判断支付是否发生。把运行记录、执行权和业务事实分开查，就能避免重复扣款，也能解释为什么某些记录需要人工介入。

## 用两名写者做验收

在独立测试命名空间建立同一运行的两个读取者，保存旧修订。第一个写者正常提交新检查点。第二个使用原修订尝试写回，预期冲突且原终态不变。接着让原租约失效，由接管者领取新令牌，刻意把最新修订交给旧写者。旧写者即使知道最新内容也必须被拒绝。第一组验证比较并交换，第二组验证写权隔离。只做第一组会遗漏旧工作者复活后覆盖接管者的风险。

将应用、运行时、租户和运行标识分别改变一次，重复读取、领取和确认。记录看不到数据、权限拒绝或作用域错误等具体结果。只换运行号不足以验证租户隔离。文件存储还要在进程退出后重开目录，测试锁拥有者仍存活和已经退出两种情况。文件名相同、修改时间较早，都不能单独证明锁已失效。

## 重启后按证据推进

1. 读取原请求、部署版本、预期修订和待处理步骤。若只有运行级中断标志，先查步骤绑定，禁止将中断标志当成支付单号。
2. 查已经提交的派发回执。若只能证明工作者收到了请求，保留未知状态。若业务平台已确认成功，校验金额、币种、原操作、租户和计量信息。缺少费用证明时不得自行退回全部预留。
3. 在有效租约下提交解析结果。若提交超时，先重读当前版本。另一实例已完成时比较最终内容，绝不能以覆盖式保存来消除冲突。
4. 从持久游标继续消费事件。让发布端发送成功后在记录确认前退出，消费者应按事件身份识别第二次投递。观察业务表的写入次数，单看消息系统的发送次数不能判断是否重复扣款。

## 定时器与发件箱各自确认什么

定时器确认代表到期工作的处理结果。到期扫描应走领取协议，保存完整领取凭据，推进运行后再确认。暂时无法推进时按后端约定退回。领取过期后原工作者迟到确认的测试必须保留。发件箱确认针对外发记录，远端成功而本地确认丢失时可能再次发布。若存储实现只保证检查点更新原子性，应用还要证明事件和发件记录在何处提交。不能只凭后端名称推断存在跨表事务。

## 源码定位与公开成员

按全特性库存列出，成员按名称排序，枚举顺序不代表协议编码。源码行对应 `2a107d01`。表内只列直接公开成员，完整泛型、实现和特性条件以源文件为准。

|定义与位置|字段或枚举分支|固有方法或契约方法|
|---|---|---|
|[`parrot_orchestration_runtime::CheckpointStore`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L782) trait L782|—|`atomic_store`、`bind_run_tenant`、`compare_and_set`、`compare_and_set_fenced`、`dispatch_queue`、`inspect_dispatch`、`load`、`run_tenant`、`save`、`verified_history_len`、`wait_cancelled`|
|[`parrot_orchestration_runtime::LeaseStore`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L2320) trait L2320|—|`acquire`、`acquire_run_lease`、`release`、`release_fenced`、`renew`|
|[`parrot_orchestration_runtime::TimerStore`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L2445) trait L2445|—|`ack`、`claim_due`、`due`（弃用）、`nack`、`schedule`|
|[`parrot_orchestration_runtime::OutboxStore`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L2005) trait L2005|—|`ack`、`ack_for_tenant`、`enqueue`、`nack`、`nack_for_tenant`、`pending`|
|[`parrot_orchestration_runtime::IdempotencyStore`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L1028) trait L1028|—|`claim`、`claim_lease`、`get`、`put`、`put_lease`、`release`、`release_lease`、`renew_lease`|
|[`parrot_orchestration_runtime::EventStore`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L1439) trait L1439|—|`append`、`append_batch`、`append_batch_if`、`read`、`read_from`|
|[`parrot_orchestration_runtime::AtomicDurableStore`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L1610) trait L1610|—|`commit`、`commit_with_validity`|
|[`parrot_orchestration_runtime::DurableError`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L1322) enum L1322|`Conflict`、`Fenced`、`Store`、`Unknown`|—|
|[`parrot_orchestration_runtime::DurableNamespace`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L1340) struct L1340|`application_id`、`run_id`、`runtime_id`、`tenant_id`|`check_run_scope`、`key`、`new`|
|[`parrot_orchestration_runtime::RunCheckpoint`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L549) struct L549|`active_nodes`、`admission`、`checkpoint_version`、`completed`、`completed_nodes`、`events`、`fencing_token`、`flow_id`、`flow_version`、`input`、`output`、`pending`、`run_id`、`state`、`status`、`steps`、`terminal`|`for_cas`|
|[`parrot_orchestration_runtime::TimerClaim`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L2423) struct L2423|`claim_id`、`expires_unix_ms`、`fencing_token`、`owner`、`timer`|`expiration`|
|[`parrot_orchestration_durable::FileCheckpointStore`](../../crates/parrot-orchestration/parrot-orchestration-durable/src/lib.rs#L1443) struct L1443|—|`new`、`new_in_namespace`、`new_scoped`|
|[`parrot_orchestration_durable::postgres::PostgresRunSupervisor`](../../crates/parrot-orchestration/parrot-orchestration-durable/src/postgres/supervisor.rs#L52) struct L52|—|`archive_completed_page`、`archive_feed_page`、`archive_payloads_page`、`bind_application_waits`、`cancel_queued_start`、`dispatch_queued_start`、`drive_subflow`、`enqueue_start`、`for_run`、`migrate_confirmed_effects`、`migrate_inline_history`、`new`、`notify_application_wait`、`production`、`recover_page`、`recover_subflow_page`、`resolve`、`resolve_step`、`restore_archived_run`、`resume_paused`、`retention_change`、`retention_revision`、`revise_retention`、`serve`、`serve_subflows`、`start`、`start_ticket`、`submit_application_control`、`with_application_wait`、`with_event_retention`、`with_external_receipt_lookup`、`with_feed_retention`、`with_operation_receipt_lookup`、`with_payload_retention`、`with_recovery_window`|

## 存储与提交协议

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md)。

### Checkpoint

```text
pub struct RunCheckpoint {
    pub run_id: RunId,
    pub flow_id: FlowId,
    pub flow_version: FlowVersion,
    pub version: u64,
    pub status: RunStatus,
    pub state: RunState,
    pub pending: BTreeMap<NodeId, Vec<PendingInput>>,
    pub active_nodes: Vec<ActiveNode>,
    pub budget: BudgetSnapshot,
    pub lease: Option<LeaseSnapshot>,
    pub last_event_sequence: u64,
    pub updated_unix_ms: u64,
}
```

Checkpoint 写入必须支持：

- `load(run_id)`
- `insert_if_absent(checkpoint)`
- `compare_and_set(run_id, expected_version, next)`
- `mark_unknown(run_id, operation_id, reason)`
- `complete(run_id, expected_version, result)`

`save` 不能作为生产路径的唯一写入 API。保留 `save` 仅用于初始化和测试。

### LeaseStore

```text
pub struct Lease {
    pub key: String,
    pub owner: String,
    pub fencing_token: u64,
    pub acquired_unix_ms: u64,
    pub expires_unix_ms: u64,
}

#[async_trait]
pub trait LeaseStore: Send + Sync {
    async fn acquire(&self, key: String, owner: String, ttl_ms: u64)
        -> Result<Lease, DurableError>;
    async fn renew(&self, key: &str, owner: &str, fencing_token: u64, ttl_ms: u64)
        -> Result<Lease, DurableError>;
    async fn release(&self, key: &str, owner: &str, fencing_token: u64)
        -> Result<(), DurableError>;
}
```

所有 checkpoint、timer、task 和 outbox 写入都带 fencing_token。存储层拒绝过期 token，即使旧 worker 仍然存活也不能覆盖新 worker 的结果。

### IdempotencyStore

```text
pub enum IdempotencyState {
    Claimed { owner: String, fencing_token: u64, expires_unix_ms: u64 },
    Completed { result: RunResult, completed_unix_ms: u64 },
    Unknown { operation_id: OperationId, reason: String },
}

#[async_trait]
pub trait IdempotencyStore: Send + Sync {
    async fn get(&self, key: &str) -> Result<Option<IdempotencyState>, DurableError>;
    async fn claim(&self, key: String, owner: String, ttl_ms: u64)
        -> Result<ClaimResult, DurableError>;
    async fn complete(&self, key: &str, owner: &str, fencing_token: u64, result: RunResult)
        -> Result<(), DurableError>;
    async fn mark_unknown(&self, key: &str, owner: &str, fencing_token: u64,
        operation_id: OperationId, reason: String) -> Result<(), DurableError>;
    async fn release(&self, key: &str, owner: &str, fencing_token: u64)
        -> Result<(), DurableError>;
}
```

Claim 过期后只能由新的 owner 通过租约规则接管。旧 owner 的 complete 必须失败，防止迟到响应覆盖新结果。

### TimerStore

Timer 使用 claim、ack、nack 三阶段，禁止 destructive pop。

```text
pub struct TimerRecord {
    pub timer_id: String,
    pub run_id: RunId,
    pub due_unix_ms: u64,
    pub state: TimerState,
    pub attempt: u32,
    pub payload: OrchestrationValue,
}

pub enum TimerState {
    Scheduled,
    Claimed { owner: String, fencing_token: u64, expires_unix_ms: u64 },
    Delivered,
    Cancelled,
}
```

流程：

1. `schedule` 使用 timer_id 去重。
2. poller 查询 due Scheduled timers。
3. `claim` 获得 owner 和 fencing token。
4. 发送 `TimerDelivered` command。
5. command 成功后 `ack`，状态变为 Delivered。
6. delivery 失败执行 `nack`，恢复 Scheduled 并增加 attempt。
7. claim 过期后由 recovery worker 重新开放。

### 文件存储边界

旧键中每个字段均无 `/` 且拼接结果最多 127 字节时保持原格式。其他情形取 `ns2:` 加 SHA-256 十六进制摘要，输入依次为 `parrot.durable.namespace.v2` 和 application、runtime、tenant、run 各自的 8 字节大端长度与 UTF-8 原文。旧目录按拼接结果的十六进制定位。旧文件系统单组件上限 255 字节，若旧目录可存在且仍存在，所有 scoped 操作报告错误。禁止混跑旧写者。先备份并根据可信业务证据核实每条记录归属，再离线迁移。 〔[T37-05.60](../../docs/progress/evidence/orchestration-namespace-4e457b08.json)〕

目录枚举只处理已发布的 JSON 文件。写入中的临时文件即使能反序列化也不得参与投递。已发布文件损坏、路径与归属不符或历史记录存在重复 ID 时拒绝处理。运行时和文件后端使用 `OutboxRecord::same_effect` 比较租户、消息号、操作号及内容，重复入队不能重置确认或计数。 〔[T37-05.59](../../docs/progress/evidence/orchestration-outbox-files-745fbe09.json)〕

文件聚合后端对包含副作用的提交、直接入队和确认先取得命名空间级文件锁，再取得对应运行的文件锁。普通检查点写入只使用运行锁。确认在锁内重新加载最新检查点及事件，保留并发提交。无运行归属的直接入队写入 service-outbox，旧格式中已有运行归属的记录继续在原处确认。批量提交按命名空间扫描一次，同一消息跨运行幂等，冲突拒绝整个批次。枚举要检查重复消息，扫描时间随文件总量增长。

在本地文件系统以常驻 .lck 文件的独占锁保护临界区。
文件描述符关闭或进程退出时释放锁。禁止删除在用锁文件。升级前先排空旧写入进程。
旧 .lock 仅在超过原期限及宽限期并确认进程已退出时清除。损坏标记拒绝自动回收。 〔[T37-05.37](../../docs/progress/evidence/orchestration-durable-lock-8162c018.json)〕

文件适配器继续保留，但必须显式拒绝生产 profile。加固要求：

- lock file 写入 owner、pid、创建时间和随机 token。
- 启动时检查 stale lock，并只在 owner 进程不存在且超过 grace period 时回收。
- event 文件使用 append-only segment，而不是每次读改写完整数组。
- Timer 使用 claim 文件和 ack 文件。
- Idempotency claim 保存过期时间和 owner。
- API 返回 `SingleProcessOnly` capability，scheduler 不得在 production profile 选用。

### SQL Durable 参考实现

公司级 Durable Service 或 PostgreSQL adapter 采用下列逻辑表。字段类型可以按具体数据库映射，但约束不能省略。

```sql
create table orchestration_runs (
  tenant_id text not null,
  application_id text not null,
  run_id text not null,
  flow_id text not null,
  flow_version bigint not null,
  status text not null,
  checkpoint_version bigint not null,
  state jsonb not null,
  budget jsonb not null,
  last_event_sequence bigint not null,
  lease_owner text,
  fencing_token bigint,
  lease_expires_at timestamptz,
  updated_at timestamptz not null,
  primary key (tenant_id, run_id)
);

create table orchestration_events (
  tenant_id text not null,
  run_id text not null,
  sequence bigint not null,
  event_id text not null,
  event_type text not null,
  payload jsonb,
  payload_digest bytea not null,
  occurred_at timestamptz not null,
  primary key (tenant_id, run_id, sequence),
  unique (tenant_id, event_id)
);

create table orchestration_idempotency (
  tenant_id text not null,
  key text not null,
  state text not null,
  owner text,
  fencing_token bigint,
  expires_at timestamptz,
  operation_id text,
  result jsonb,
  primary key (tenant_id, key)
);

create table orchestration_timers (
  tenant_id text not null,
  timer_id text not null,
  run_id text not null,
  due_at timestamptz not null,
  state text not null,
  owner text,
  fencing_token bigint,
  lease_expires_at timestamptz,
  attempt integer not null,
  payload jsonb not null,
  primary key (tenant_id, timer_id)
);

create table orchestration_outbox (
  tenant_id text not null,
  outbox_id text not null,
  run_id text not null,
  sequence bigint not null,
  payload jsonb not null,
  published_at timestamptz,
  attempts integer not null,
  primary key (tenant_id, outbox_id)
);
```

Checkpoint 和 Event 的写入必须在一个数据库事务中完成。Outbox publisher 使用 `select for update skip locked`，发布成功后 ack。数据库不可用时，worker 不得继续执行新的副作用节点。

`DurableCommitRequest::prepare` 在校验当前持久版本和租约后，把读取版本或预先加一的候选规范为唯一后继版本。拒绝越级版本、溢出、快照内和批次中的异运行事件、非零且与外层不同的 fencing token，以及同批次同一 outbox ID 的不同记录。快照中的零 token 沿用外层令牌，服务必须独立校验调用方权限。内存和文件后端核对已存在效果的租户。PostgreSQL 写入前检查 `bigint` 上界，JSON 快照与版本列和令牌列同值。读取旧记录时仍以数据库列为准。

当前仓库提供可编译的参考实现 `parrot-orchestration-durable::postgres::PostgresAtomicDurableStore`。
它以 `postgres` feature 选择性引入 `sqlx`，默认构建仍保持无数据库依赖。该实现使用上面的四段
namespace 主键和一个数据库事务完成 checkpoint、Event batch 与 outbox effect intent 的提交，
在事务开始时锁定 run 行，校验 checkpoint version、event sequence 和 fencing token，允许完整一致
的 event/outbox 重放，拒绝错误 run、不同 payload、stale CAS 和旧 fencing token。它还提供
`CheckpointStore`、`EventStore` 和 `OutboxStore` 视图，所有视图沿用相同 namespace 和冲突语义。
`POSTGRES_SCHEMA` 是 company Durable Service 的最小 SQL conformance fixture，服务端实现可以
替换 SQL 驱动，但必须保持同一请求/响应和事务语义。

PostgreSQL 17.7 单实例验证见 `orchestration-postgres-live-db6b657e`。迁移时在事务内获取专用 advisory lock。
幂等 claim 在唯一键冲突时仅允许空结果且租约已过期的行被接管，续期、写结果和释放都校验
数据库时钟和租约 token。worker 租约忽略调用者的时钟，释放只将截止时间归零，避免令牌重用。
已提交的数据经立即停机重启和独立数据库还原后，六张表的记录数与摘要一致。多副本、跨主机
网络故障、主库崩溃和并发 outbox publisher 仍需验收。

#### 运行租约与阻塞后的有效期复核

1. 预留 `parrot:run-lease:v1:<run_id>`。启用前盘点同名前缀并迁移冲突键，停掉旧写入者，等待旧幂等请求结束。旧二进制不会检查运行租约，不能混写。旧版幂等 token 仍可用原 token 完成；仅持有键的旧调用需等过期后重新领取。
2. 事务第一条语句设置 READ COMMITTED，取得 run advisory lock 后再读检查点，避免连接池默认 REPEATABLE READ 的旧快照漏掉首次登记。新令牌严格大于检查点和持久化租约历史代次。有效期内即使 owner 同名也不能重领。使用原令牌续租，释放时保留历史代次。
3. 保存、CAS、原子提交在写入后用物化 CTE 先锁租约行，再用数据库 `clock_timestamp()` 判断有效期和令牌相等性。没有登记行时兼容原有版本检查。有登记行且校验失败时返回 Fenced，整个事务回滚。校验点到提交期间持有行锁，其他领取者必须等待。此约束只保护同一数据库内的写入，下游执行器仍须按 operation id 幂等。
4. 幂等租约采用数据库生成的 UUID。旧版无令牌 claim 使用独立的 `legacy:` 标记，只有旧版领取可按键结束。续租、令牌释放和结果提交先用独立语句取得行锁，再执行带有效期判断的 DML。仅在 UPDATE 的 WHERE 里调用时钟会在锁等待前求值。
5. [真实故障与复验](../../docs/progress/evidence/orchestration-postgres-run-fceea788.json)覆盖只锁不改、跨连接池时间偏差、独立进程退出、等待首次登记和晚到的原子提交。该批次只使用单机 PostgreSQL 17.7。

#### PostgreSQL 定时器的时间和代次

- `claim_due(cutoff, owner, ttl_ms)` 的 cutoff 仅用于按业务时间筛选到期行。领取的新有效期和过期接管判断都使用数据库时钟。提前推进 cutoff 会选中未来任务，调用方应传入可信调度时间。旧版破坏性读取 `due` 也不得越过有效领取。
- 每批以 `due_unix_ms, timer_id` 排序，用 `FOR UPDATE SKIP LOCKED` 选取最多 1,024 行，同一条 SQL 内批量更新，数据库为每行分配 UUID 并将 fencing token 加一，结果按相同顺序返回。排序只保证单批内部顺序。跳过的锁定行必须在后续轮询补领。代次耗尽会使本批全部回滚，运营侧须排查溢出行，禁止重置代次后盲重试。
- ack/nack 先锁行，再核对命名空间、run、timer、claim、owner、代次和实时有效期。迟到请求返回 Fenced。nack 成功后保留代次，只更新到期时间并清空领取字段。空白 owner、零 TTL、无法表示为 bigint 的调度时间和重试时间均被拒绝。
- 升级前应先排空使用客户端时钟的旧 worker，检查历史异常时间和过期领取。验证覆盖数据库时钟偏差、锁等待至过期、跳过锁定行、代次溢出整批回滚与负数转换保护。

#### Outbox 并发写入

原子提交和独立 enqueue 共用同一条插入路径。先执行带完整命名空间唯一键的 INSERT ON CONFLICT DO NOTHING。若影响行数为 0，在 READ COMMITTED 事务的下一条语句中以 FOR SHARE 读取胜出行，要求 operation_id 与 jsonb payload 相同，否则返回 Conflict。重放不会覆盖 attempts 或 delivered。不同 run 提交重叠的 outbox ID 时按 ID 排序取得写锁。重试次数超出 PostgreSQL integer 范围时拒绝写入，整笔提交回滚。见[并发和溢出复验](../../docs/progress/evidence/orchestration-postgres-outbox-13c4548a.json)。

#### PostgreSQL 提交回执丢失

显式事务内部的语句出错后不执行 COMMIT。最终 COMMIT 和自动提交写入失去回执时，传输 I/O、TLS、协议异常、连接类 SQLSTATE 08、40003、57P01、57P02 保守地返回 `DurableError::Unknown`。明确的 SQL 约束错误仍按数据库错误处理，版本冲突和过期代次保持 Conflict、Fenced。只读调用不走写入分类。

原生后端使用 `postgres:v1:` 加 JSON 数组作为对账定位信息，字段依次为 application、runtime、tenant、固定 run 范围、操作类型、业务键、版本或代次。没有版本时写 0。它可以定位业务状态，同一键的多次尝试可能共享定位信息，不能直接用作逐请求去重令牌。保留上层请求号和提交前快照。检查点提交应核对期望版本、事件、outbox 的 operation_id 和 payload。计数增量需对照提交前持久计数和并发写入记录，无法判断时保持 Unknown，禁止盲重试。

[真实断连注入](../../docs/progress/evidence/orchestration-postgres-ack-d2070a50.json)在一次性数据库内使专用连接等待同步副本。仅在监测到目标 COMMIT 或自动提交 nack 正等待 SyncRep 时结束该连接。另一个连接核对版本 2、代次 7、一个事件及一个仅递增一次的 outbox 记录。10 轮均通过。该场景独立于尚未提交时的事务中断。

#### 跨主机工作进程接管

两端构建相同源码和锁文件的 PostgreSQL 集成测试。控制器启动本机隔离数据库，SSH 仅转发该集群的 Unix socket。另一台主机用无网络、只读容器运行测试程序。每轮创建独立 application，依次执行 owner、challenge、takeover、stale、verify 五个阶段。原进程必须在收到对端写入的竞争信号后以 71 退出，保留未释放的运行租约、幂等令牌和定时器。对端根据数据库时间等待过期，以相同 owner 取得新代次，原子提交并完成幂等记录。第一台主机用原始凭据重新启动，拒绝释放、续租、CAS、写幂等结果、确认和退回定时器。接管端最后确认新定时器并释放租约。

[跨主机六轮验收](../../docs/progress/evidence/orchestration-postgres-handoff-fbfe11cc.json)覆盖 macOS arm64 与 Linux x86_64 各自持有、接管三轮。每轮回读版本和代次均为 2，事件与效果各一份，无残留定时器。此结果只涉及两个工作进程共享 PostgreSQL，未涉及数据库跨主机复制、企业服务、网络分区或生产证书。

#### 同步复制和提升验收

同机 PostgreSQL 17.7 双实例使用物理流复制。脚本创建隔离的临时主库，以 pg_basebackup 建立备库。等待 `pg_stat_replication` 显示 streaming 和 sync，确认主库的 `synchronous_commit=remote_apply` 后才开始提交。客户端收到成功响应并连接仍处在恢复状态的备库后，脚本核对版本 2、代次 8、一个事件和一个 outbox 记录。按 immediate 模式停止主库并等待退出，再提升备库。Rust 用例检查全部业务内容，旧租约过期后拒绝提交，同名新持有者取回第 9 代，旧令牌无法释放。最终版本为 3，事件和效果均保持一份。

[十轮同机验收](../../docs/progress/evidence/orchestration-postgres-promotion-b5b8d874.json)只覆盖已同步的主备。生产部署需自行提供旧主隔离、选主、应用连接路由和新备库重建。异步复制可能丢失主库已确认的代次，网络分区时不可在旧主仍可接受写入的条件下直接提升。

### Company Durable Service ABI 与 consumer conformance

v1 的枚举末尾增补 `Feed(FeedOperation)` 和 `Feed(Box<FeedReply>)`，穷尽匹配需更新。先升级服务端，后部署客户端。旧端拒绝新操作时不得降级为读取原始事件。`FeedService::new` 从存储取得可信作用域，要求认证宿主提供运行、消费者、`Business` 或 `Monitor`。每个消费者名称只授权给同一类身份，禁止以监控权限复用业务名称。生产侧每次路由先检查认证及撤销，回环测试端口不承担身份认证。 〔[T37-05.62](../../docs/progress/evidence/orchestration-subscription-rpc-46b87a26.json)〕

`Replay` 逐条补读，`Page` 可返回过期快照，单页 1 至 1024 条。`Cursor` 读取最后确认值。`Ack` 核对序号和事件号，`AckSnapshot` 额外要求监控授权及原游标。双方检查范围、页长、连续序号、事件身份、快照摘要结构及正文缺失。快照的最终等值比较由后端执行。客户端遇到丢响应或错误类型时保留 Unknown，重连后先查询原消费位置。请求号只用于关联一次传输。

协议 v1 增加 `RunLeaseAcquire { run_id, owner, ttl_ms }` 和 `LeaseReleaseFenced { lease }`。返回值分别为 Lease 和 Unit。通用 `LeaseStore` 以默认报错兼容未实现的后端。服务端先检查 run、owner 和保留键前缀。运行租约的首次领取必须使用专用请求，续期复用 LeaseRenew。禁止通过普通 LeaseAcquire 注册运行租约。对未升级的服务，不支持新操作时禁止回退到无 fencing 的操作；先升级全部服务端，确认业务请求能路由到支持该能力的后端，再升级调用者。Rust 下游对公开枚举的穷尽匹配需适配新增变体。

[单机服务接管测试](../../docs/progress/evidence/orchestration-postgres-service-e0d98471.json)启动两个独立服务进程，各自使用独立 PostgreSQL 连接池，指向同一数据库。服务 A 确认提交后在写响应前退出，客户端保留 Unknown 和原请求号。服务 B 查询版本、事件和 outbox 的完整内容，等待过期后获取下一代租约。重新启动的服务 A 拒绝旧代次释放和 CAS，B 提交新版本并精确释放。两次读取均验证事件和效果未重复。数据库仍是单实例，TCP 仅在本机回环地址使用。

公司级 Durable Service 不直接暴露某个 SQL driver 或 Actor 引用，而是实现
`parrot-orchestration-durable::service` 的 VM-neutral 请求合同。合同由以下类型组成：

- `DurableServiceRequest` 携带 protocol version、稳定 request id、四段 namespace 和一个明确操作。
- `DurableServiceOperation` 覆盖原子 commit、checkpoint load/save/CAS、
  `CheckpointBindTenant` / `CheckpointTenant` 租户准入恢复、event append/read/cursor、outbox
  enqueue/pending/ack/nack、idempotency lease、worker lease 和 timer claim/ack/nack。
- `DurableServiceResponse` 回传相同 request id。确定性错误使用 `Store`、`Conflict` 或 `Fenced`，
  transport 在请求可能已送达但响应未确认时使用 tagged `Unknown { operation_id, reason }`。
  任何类别都不能把连接断开、超时或未知提交状态伪造成 `Unit`。
- `DurableServiceClient<T>` 把该合同投影为 runtime 的 `AtomicDurableStore`、`CheckpointStore`、
  `EventStore`、`OutboxStore`、`IdempotencyStore`、`LeaseStore` 和 `TimerStore`。客户端收到错误
  response 类型、版本或 request id 不匹配时 fail closed。

服务端必须按下列顺序执行 `Commit`：

1. 校验 application/runtime/tenant/run namespace 和 admission policy version。
2. 锁定 run aggregate 或等价的事务 advisory key，读取 checkpoint version、event sequence 和
   fencing token。
3. 拒绝旧 fencing token、stale CAS、错误 run、错误 tenant 和部分新事件批次。
4. 对 event id 和 outbox id 做同内容幂等重放检查。相同 id 的不同 payload 必须回 `Conflict`。
5. 在同一个数据库事务中写 checkpoint、event batch 和 outbox effect intent，再提交事务。
6. 连接在响应前断开时，调用方只能保留 Unknown 或通过 operation id reconciliation 查询，不能自动
   重发可能已经提交的副作用。

`CheckpointBindTenant` 必须把绑定持久化到与 checkpoint 相同的 durable namespace，服务重启后
`CheckpointTenant` 负责恢复该绑定。绑定请求中的 tenant 必须等于 namespace tenant，固定 run
namespace 只能查询和绑定该 run，错误 tenant 或 run 统一返回 `Conflict`。客户端收到错误的
tenant response variant 时必须 fail closed，不能把缺失绑定猜成当前请求 tenant。

所有非 `Commit` 操作也必须在 dispatch 前执行 operation admission。固定 run namespace
拒绝不一致的 `run_id`，event batch 内的事件必须属于同一 run，checkpoint、timer 和 event
操作不能使用空 run id。Outbox 记录的 tenant 必须等于请求 tenant，idempotency/lease/timer
的 key、owner 和 claim id 不能为空。空 request id、跨租户 outbox/timer、混合 run event batch
和路径或 key 级别的越权请求都在服务边界返回 `Store` 或 `Conflict`，不会抵达底层 store。
连接、读取响应、响应解码或 deadline 失败由 `TcpDurableServiceTransport` 映射为 `Unknown`，
并保留 request id 作为 operation id。调用方必须先 reconcile，再决定是否 resolve 或重试。
版本、ID 或类型不符的响应同样无法证明提交失败。只有关联正确的明确错误才按 Store、Conflict 或 Fenced 处理。
服务端返回的结构化 Unknown 保留后端 operation ID。传输层 Unknown 中的 request ID 只用于关联本次尝试，
跨重启的业务对账还需要 run、事件与 outbox 标识。TCP 参考实现没有通用的按请求 ID 查询接口。
每次请求由客户端独立生成带 `durable-client-` 前缀的 UUID v4，避免容器复用进程号及重启后计数器归零造成冲突。服务原样回显请求号。重复发送时重新生成请求号，沿用原业务操作键。旧回复无法确认新请求的结果，应保留新请求号并进入 Unknown 对账。
提交完成且回复丢失的独立进程验证见 `orchestration-durable-lost-reply-bd32048c`。

Lease 和 timer 操作必须原子校验 owner、claim id、fencing token 和 expiry。过期 claim 可以被新
worker 重新 claim，旧 worker 的 ack/nack/renew 统一返回 `Fenced`。Outbox publisher 在发布失败
时执行 nack 并保留记录，发布成功后才 ack，重复 publish 必须使用 `operation_id` 做消费者幂等。

仓外 `integration/parrot-durable-service-orchestration` 是可复现的外部 consumer/conformance
fixture。它通过 `TcpDurableServiceTransport` 连接独立服务进程，使用 namespace-scoped
`FileDurableServiceStore`，验证原子 checkpoint/event/outbox、cursor zero-limit、跨租户拒绝、
stale CAS/fencing、idempotency lease、outbox 重投、timer claim fencing 和服务重启后的恢复。
`TcpDurableServiceTransport` 和 `serve_tcp` 仅用于 fixture，生产应替换为带认证、超时、重试和
tracing 的公司 RPC transport。该 fixture 已通过本机 macOS 2 项进程场景、严格 Clippy 和
runtime/durable 回归，证据为
`progress/evidence/orchestration-company-durable-service-20261226.json`。这份证据不关闭
PostgreSQL 17、公司真实 RPC、TLS/mTLS、跨主机分区、多副本 fencing、故障注入或长稳门禁。

## 原子提交和归档

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md)。

和 [T37-05.39](../../docs/progress/evidence/orchestration-runtime-commit-7ec6294c-durable.json) 将通用 Runtime 的每次检查点持久化接入原子后端。每个运行单独持有已提交事件数。首次从零开始，后续只提交新增事件。重试、预算预留、暂停、恢复、等待、处理结果和终态都复用同一写入口。提交时附带预期版本、事件序号和 fencing token。仅在提交成功后推进游标并通知 EventBus。事务提交回执丢失返回 Unknown，禁止把已提交的输入当作失败执行 on_abort。订阅者应从上次确收的持久游标续读。 〔[T37-03.37](../../docs/progress/evidence/orchestration-runtime-commit-7ec6294c.json)〕

恢复活动检查点时完整读回持久日志，与检查点开头逐条比较。缺少后缀时再读存储中的原始快照核对事件和版本，下一次提交补写历史。不对补写内容广播或生成 outbox。冲突、倒序或存储版本不符时拒绝，需先核对数据。此路径读取完整历史，超长历史的分段校验及独立归档待验证，已经终结的旧运行需单独迁移。

应用通过 OutboxProjection 对新增事件生成确定性待投递记录。拒绝空租户、其他租户、空操作号、空 outbox 号、已尝试或已送达的初始记录。外部业务派发仍须由 drainer 和下游幂等回执保证。提交后业务回调、任意外部 RPC、独立业务库不属于这次数据库事务。

### 一致性等级

```text
pub enum ConsistencyLevel {
    Memory,
    LocalAtomic,
    DurableSingleWriter,
    DurableMultiWriter,
}
```

生产 scheduler 只能选择 `DurableMultiWriter`。`Memory` 只用于单元测试，`LocalAtomic` 只用于单进程开发，`DurableSingleWriter` 只用于明确的单 worker 部署。

### 事务边界

一次节点提交必须在一个 Durable transaction 中完成：

```text
begin transaction
  verify run checkpoint version
  verify fencing token
  verify idempotency state
  append node events with next sequences
  update checkpoint
  update idempotency result or unknown state
  insert outbox records
commit
```

transaction 失败时，内存结果全部丢弃。外部副作用已经发生但 transaction 未提交时，节点保持 Unknown，不能根据数据库失败重放副作用。

### 数据库隔离

默认使用 Read Committed 加显式行锁。以下场景必须使用 `select for update` 或等价 CAS：

- run checkpoint
- idempotency key
- timer claim
- human task version
- worker lease
- event sequence allocator

Event append 和 checkpoint update 使用同一事务。禁止依赖数据库默认的 last-write-wins。

### Retention 和归档

每个 tenant 配置：

```text
pub struct RetentionPolicy {
    pub event_days: u32,
    pub checkpoint_days: u32,
    pub outbox_days: u32,
    pub unknown_days: u32,
    pub audit_days: u32,
    pub archive_uri: Option<String>,
}
```

归档流程先生成不可变 segment 和 checksum，再标记 archived，最后删除在线数据。Unknown、审计和未完成人审任务不能在 retention 到期前删除。

策略版本初始为 1。`revise_retention` 在 READ COMMITTED 事务中锁定租户策略行，核对期望版本与原始策略，递增版本并写入 `orchestration_retention_changes`。变更号和版本均在租户命名空间内唯一，回执保存原策略、目标策略和监督器 owner。只允许在目标版本仍有效时幂等重试，后续变更发生后只查历史回执。切换逻辑存储名时检查整个租户的段、检查点和消息引用。新期限适用于后续归档，延长期限不会自动回填已外移数据。宿主负责管理接口鉴权及 owner 身份，绑定单一运行的监督器无权修改策略。 〔[T37-05.52](../../docs/progress/evidence/orchestration-retention-migration-cbe17a7e.json)〕

内嵌历史迁移在运行及租约锁内核对运行版本、隔离令牌、租户、图部署和连续事件，使用原 Runtime 验证检查点，原地替换 events 字段，保留业务版本和更新时间。要求事件表与数组完全一致，不自动填补缺失事件。旧消息迁移使用已验证检查点中的指定事件和原纯函数投影，锁内重新核对检查点与历史摘要，按投递号排序并逐项检查操作号、正文和交付状态。失败整批回滚，未知确认时间以迁移时间为保留起点。旧数组转换和旧消息核对均可能读取全部历史，批量部署须安排维护窗口。

新增可选 `with_payload_retention`。按应用、Runtime、租户和部署图扫描，单次扫描按运行独立提交。归档前在运行锁下复核已完成、无活动节点、无待决命令或未结审批、租约过期及配置一致。所有历史段都须已外移。按序核对事件主键、数量、指针、分段和整段摘要。任一未确认的关联投递阻止整次运行迁出。已交付载荷以首次确认时间加 `outbox_days` 为门槛，每个运行每次最多处理 128 条。全部关联载荷迁出且运行最后更新时间满足 `checkpoint_days` 后再迁出检查点。 〔[T37-05.51](../../docs/progress/evidence/orchestration-payload-retention-1d324ce2.json)〕

原子提交在新建 Outbox 行时写 `source_run_id`。首次确认写 `delivered_at`，重复确认保留原值。旧行保留空值，禁止根据事件号推断归属或时间。每个对象的键包含逻辑存储、命名空间、运行、对象类型、摘要及检查点版本和隔离令牌或投递号和操作号。先写不可覆盖对象并回读，成功后才在同一事务替换数据库正文。事务失败可留下可重复利用的外部对象。读取及回填拒绝缺失、摘要或身份不符。回填以单个运行的事务恢复同库段、检查点及事务消息，保留原确认状态和版本。外部访问受单次 30 秒超时控制，事务总时长仍随数据规模增长。

`with_recovery_window` 同时覆盖独立父子运行检查。父运行由 `parent_header` 按页验完整摘要，子运行经 `inspect_child` 以相同窗口生成运行证据，使用配套的 Runtime 校验检查点。再次读取仍须验证摘要。等待时先查同库的持久取消回执，再决定是否查询外部服务。扫描仍遍历完整事件前缀。 〔[T37-05.50](../../docs/progress/evidence/orchestration-subflow-window-9d6bb584.json)〕

生产监督器的 `with_recovery_window` 在 `advance` 路径启用。按连续序号读取并校验运行号、事件号、总长度及完整 SHA-256。逐页累积规范 JSON 数组的摘要状态，保留图节点的最后调度、完成输出、循环计数、重试见证及必要终态。接管 InFlight 时二次检查仍要重扫，比较原版本、摘要和执行证据。每次提交先用已验证的摘要状态加上本次恢复中此前写入的事件，核对当前数据库摘要，再把新增事件和效果原子提交。全局事件序号等于历史总数加上本次恢复已提交的新增条数。旧的证据项不能作为新投递意图。恢复成功结果只返回本次新增事件。内存开销取决于单页大小、图规模、活动步骤、单条载荷和恢复后新增事件数。读取时间仍随历史长度增长。父子扫描见 T37-05.50。公开全量读取和初次运行仍需单独治理。 〔[T37-05.49](../../docs/progress/evidence/orchestration-recovery-window-3992d017.json)〕

PostgreSQL 生产监督器的事件保留按应用、Runtime、租户固定在 `orchestration_event_retention`。普通绑定只允许相同策略重入，显式更新见 T37-05.52。默认仍在同一数据库分段。显式配置后，新段与历史同库段均须在原有归档准入和租约锁内核实。天数以数据库时钟相对运行最后更新时间向下取整。取游标保留期、事件期以及段中适用的保护期最大值。NodeUnknown 适用 unknown_days，决策、部署、迁移与命令领取和结算适用 audit_days。未决运行或审批整次跳过。仅配置事件保留时不执行其他正文清理，启用方法见 T37-05.51。 〔[T37-05.48](../../docs/progress/evidence/orchestration-event-retention-8331ce0f.json)〕

整条历史和分段摘要通过后，按逻辑存储名、应用、Runtime、租户、运行、段起点及内容摘要派生对象键。宿主负责把相同逻辑名绑定到同一可信存储。文件后端只接受预建的独占 Unix 目录，临时文件同步后用硬链接创建目标并同步目录。同键不同内容拒绝覆盖。每次外部写入或读取限时 30 秒。回读比对后在事务内将段正文置为空字节并更新归档时间。失败回滚后可能留下已发布对象，重试复用相同键。读空正文必须从后端查回并校验，不能解释为空历史。默认检查点读取仍需完整事件，事务持锁时间随历史及外部 I/O 增长，生产对象锁与异地恢复待验收。

## 恢复操作与接管检查

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_GUIDE.md)。

自动续租启用后，如果最终确认超时或回执丢失，用同一运行号和幂等键重试。决议还需保持步骤、操作号、输出和版本条件一致。并行分支未齐时，恢复可能返回 Waiting。存储若仍持有原租约，应在其到期后重试。 〔[T37-03.73](../../docs/progress/evidence/orchestration-lease-bounds-5268f121.json)〕

自定义 IdempotencyStore 直接读写仍可使用 get 和 put。供持久运行使用时须实现 claim_lease、renew_lease、put_lease 和 release_lease。缺省租约操作返回 Fenced。按键领取和释放也需显式实现。 〔[T37-03.74](../../docs/progress/evidence/orchestration-lease-admission-d1b19e2c.json)〕

默认模式到期返回 Unknown 时，沿用原始运行标识、请求和幂等键查找检查点及回执。业务执行时间可能超过初始租期时显式配置 `with_idempotency_lease_ttl_ms`。外部写入仍需在存储提交点核对令牌。 〔[T37-03.75](../../docs/progress/evidence/orchestration-fixed-lease-b781babd.json)〕

只读实现可保留 load 和 save。需要普通 CAS 时实现 compare_and_set，持久运行还须实现 compare_and_set_fenced 或提供 atomic_store。包装器应把完整的运行标识、预期版本、令牌和检查点转发给后端的原子方法。缺省带令牌写入返回 Fenced，包括令牌 0。 〔[T37-03.76](../../docs/progress/evidence/orchestration-checkpoint-boundary-c248aa33.json)〕

运行期间失去续租时，`<run_id>:in-flight` 表示运行级不确定状态。请读取原检查点中的活动步骤和操作绑定，用原业务操作号查询回执。不要把运行级标识当作新请求发送。取消是协作式的，阻塞调用和已发出的请求仍可能完成。 〔[T37-03.72](../../docs/progress/evidence/orchestration-renew-loss-3fb2d37b.json)〕

对长任务使用 `DurableRuntime::with_idempotency_lease_ttl_ms`。配置值是请求的续租时长。初始租约和后续响应可能更短，心跳会根据实际剩余时间提前。自定义存储须保持键和令牌不变，拒绝旧执行者续租和提交。 〔[T37-03.71](../../docs/progress/evidence/orchestration-renew-admission-66ac6c83.json)〕

嵌入式应用可使用 `MemoryIdempotencyStore::bounded(1024)` 限制所有克隆合计持有的不同键数。默认实例不设键数上限。过期键需要按原键重新领取。结果占用的名额持续保留，满额后应停止接收新任务并按业务保留策略安排存储，避免清空仍需重放的结果。该配置不限制单个结果的字节数。 〔[T37-03.70](../../docs/progress/evidence/orchestration-memory-claims-4ff78118.json)〕

重启后若同时发现结果和领取文件，先通过 `get` 读取结果。已完成的操作直接重放。后续领取、提交或续租会在键锁内清理残留。结果无法解码时保留现场并排查存储，禁止直接删除领取文件或重发业务操作。 〔[T37-05.81](../../docs/progress/evidence/orchestration-terminal-claim-1a1e5b17.json)〕

升级工作租约前先停止旧写入者，排空在途操作并升级全部服务端和客户端。旧实现可能删除已释放文件，无法确定历史代次时使用新命名空间并隔离旧请求。保留完整 Lease，续租用 renew，释放用 release_fenced。仅凭键和 owner 释放返回 Fenced。调用方时间参数为兼容保留。 〔[T37-05.82](../../docs/progress/evidence/orchestration-work-lease-9465b00f.json)〕

旧定时器存储需要显式实现 claim_due、ack 和 nack。领取时保留定时器，确认时校验当前代次，退回时在同一写锁内安排重试。异常回执返回 Unknown，按原请求号和业务标识对账，不自动释放可疑令牌。部署时校准服务端与客户端时钟。 〔[T37-05.83](../../docs/progress/evidence/orchestration-claim-receipts-b6119c25.json)〕

自定义 EventStore 要显式实现 append_batch_if。按运行加锁或使用数据库事务，先核对预期序号与批内事件，再一起提交。消费端只在业务处理完成后保存本页进度。遇到异常回执时保留上次确认的位置并重新查账。 〔[T37-05.84](../../docs/progress/evidence/orchestration-event-cursor-8107a9c6.json)〕

作为 Durable Service 后端时，OutboxStore 需要实现 ack_for_tenant 和 nack_for_tenant，持锁核对记录租户再写入，缺省方法拒绝更新。普通存储也应实现 nack 持久化尝试次数。收到 Unknown 时按业务操作号对账，消费方持久化去重结果。 〔[T37-05.85](../../docs/progress/evidence/orchestration-outbox-settlement-18743b21.json)〕

执行新版 `POSTGRES_SCHEMA` 后，使用与运行相同的命名空间创建 `PostgresAtomicDurableStore`。从 `feed_cursor(run, consumer)` 获取最后确认的序号，调用 `read_feed(run, after, limit)` 分页，或使用 `stream_feed(run, consumer, sender, stop)` 跟随新事件。页大小为 1 至 1024。业务提交后才调用 `ack_feed(run, consumer, sequence, event_id)`。消费端按事件号去重，同名订阅可能重复接收。通道关闭或取消不会自动确认。升级前历史不会自动重建为订阅事件。 〔[T37-05.53](../../docs/progress/evidence/orchestration-lifecycle-feed-c4eca9f8.json)〕

业务事件不携带原始正文。租户、运行、节点、步骤、Worker 和追踪字段仍可见，宿主不得把敏感信息编码进这些标识，须在分配读取权限前验证租户。日志采用独立空间，默认不清理。

更新 `POSTGRES_SCHEMA`，为生产监督器配置 `with_event_retention(policy, archive).await?` 后显式调用 `with_feed_retention()?`。运行 `serve` 或在 `archive_completed_page` 后调用 `archive_feed_page`。读端先用 `with_event_archive` 绑定同一存储。只有在线表的旧客户端无法逐条读取已迁出的事件，启用前先升级读端。停用自动归档并逐运行调用 `restore_archived_run` 后才可切换存储地址。 〔[T37-05.54](../../docs/progress/evidence/orchestration-feed-archive-d960de71.json)〕

监控用 `read_feed_page`。遇到 `FeedPage::CursorExpired(snapshot)` 时先原子替换本地统计，再用原游标和快照调用 `ack_feed_snapshot`，从 `snapshot.through` 继续。快照已变时重新读取。业务消费者使用独立名称和 `read_feed` 或 `stream_feed`，逐条处理并确认。监控确认会跳过快照覆盖的单条事件，不能与业务共用消费者名称。

升级时先停止旧归档写入者，执行 `POSTGRES_SCHEMA`，再部署支持版本校验的进程。使用租户级生产监督器的 `retention_revision()` 获取本实例版本，调用 `revise_retention(change_id, expected, policy, archive).await?`。回执丢失时通过 `retention_change(change_id)` 核对原始提交。重新以当前策略绑定所有写入者，禁止以旧操作号提交不同策略。切换地址前先回填该租户各个流程的所有外部对象，确认读取端已准备好新后端。同一逻辑存储名必须始终绑定同一后端。 〔[T37-05.52](../../docs/progress/evidence/orchestration-retention-migration-cbe17a7e.json)〕

历史迁移需使用原部署和可信管理入口。备份后排空在途操作。对具备生产准入记录和过期运行租约的运行调用 `migrate_inline_history(id, version)`。已分段的历史无需转换。对达到事件游标保留期且已完成的运行，先回填外部检查点和消息，再核实旧投递凭据及原投影，逐个事件调用 `migrate_confirmed_effects(id, version, event_id)`。不确定来源的行继续保留，禁止猜测归属。

升级时先由迁移工具执行 `POSTGRES_SCHEMA`，再升级全部读写者。给查询和重放使用的 `PostgresAtomicDurableStore` 配置 `with_event_archive`。在生产监督器上先调用 `with_event_retention(policy, archive).await?`，再调用 `with_payload_retention()?`。仅配置事件归档时不会外移检查点或 Outbox。`serve` 自动依次扫描，也可手动分别调用 `archive_completed_page` 和 `archive_payloads_page`。扫描游标独立，当前页迁出零条不保证后续页为空。 〔[T37-05.51](../../docs/progress/evidence/orchestration-payload-retention-1d324ce2.json)〕

回退前停止自动归档，保持原存储和策略可读，逐个运行调用 `restore_archived_run(id).await?`。核对无需归档绑定的查询和 Outbox 重放成功后再移除绑定。回填保留同库事件分段和原游标格式，旧数组格式的读取者仍不兼容。外部对象保留，重新启动归档会再次迁出符合期限的数据。

`drive_subflow` 由子部署执行。父子检查点都要支持 `cursor_v1`，若历史已迁出，监督器也要配置可读取原段的归档后端。遇到摘要不符须先恢复原段，禁止据此补发子流程。 〔[T37-05.50](../../docs/progress/evidence/orchestration-subflow-window-9d6bb584.json)〕

在 PostgreSQL 生产监督器上调用 `with_recovery_window(64)?`，允许 1 至 128 条。`recover_page`、`resume` 和 `resolve` 经此实例完成时，`RunResult.events` 仅含本次调用新增事件。通过 `EventStore::read_from` 从全局游标读取完整历史。启动和普通 `load_checkpoint` 保留既有行为。需要已使用 `cursor_v1` 的检查点。旧内嵌历史须先按原路径迁移。 〔[T37-05.49](../../docs/progress/evidence/orchestration-recovery-window-3992d017.json)〕

先部署包含 `orchestration_event_retention` 的迁移。预建宿主独占的 Unix 目录，用 `FileEventArchive::new("archive://events", root)` 构造实例并包装成 `Arc`。`RetentionPolicy` 的五个天数均须为正，`archive_uri` 设为相同逻辑名称。先让全部读取器通过 `with_event_archive(policy.clone(), archive.clone())` 使用同一物理存储，再对生产监督器调用 `with_event_retention(policy, archive).await`。同租户策略不匹配会被拒绝。未挂载或摘要错误时停止读取并恢复原制品。在线正文移出后，回退到旧客户端前须先恢复数据库正文并完成全量校验。当前未提供自动回填工具。 〔[T37-05.48](../../docs/progress/evidence/orchestration-event-retention-8331ce0f.json)〕

迁移 `orchestration_node_attempts` 表后在生产监督器上启用并发控制器和默认本地派发器。退出后由 `recover_page` 或 `serve` 处理。缺失派发证据时保留原检查点，按业务操作号查回执。不要删除未完成运行的尝试记录。旧快照没有节点票据，只能走原回执路径。Rust 代码直接构造 `RunAdmission` 时应显式初始化 `dispatch_queue`，旧 JSON 缺省为空。 〔[T37-05.47](../../docs/progress/evidence/orchestration-node-queue-dd95d04c.json)〕

先执行数据库迁移并绑定 `ConcurrencyPolicy`。用 `supervisor.enqueue_start(id, input, budget, context).await?` 获得票据。服务进程用 `serve` 自动领取，也可调用 `dispatch_queued_start(&stop)`。用 `start_ticket(id)` 检查状态。`cancel_queued_start(id)` 返回 `Cancelled` 才证明排队取消成功。`Started` 表示首个检查点已提交，后续使用运行控制接口。`Expired` 和 `Rejected` 不再派发，原运行号保留。授权查询失败时保留排队记录直到重试、撤销或过期。直接 `start` 保持即时准入语义，同类资源已有排队请求时可能返回额度不足。 〔[T37-05.46](../../docs/progress/evidence/orchestration-start-queue-f53b1886.json)〕

先运行数据库迁移。所有共享生产命名空间的租户须使用一致的 `ConcurrencyPolicy`。原来未固定类别策略的部署应保留旧实例完成已有运行，使用新的 Runtime ID 切换策略。不同 Runtime ID 之间的类别额度独立，切换时避免两边同时派发同一业务。资源不足时监督器返回 `ResourceExhausted`，不会创建新的持久排队项。 〔[T37-05.45](../../docs/progress/evidence/orchestration-class-quota-a1cbfadf.json)〕

对同一作用域启用 `AgentActivity::new(runner).with_journal(journal).with_child_run_store(children)`。重建时保留原图、媒体策略与租户。父流程进入 `Unknown` 后，用 `inline_runtime().has_ready_receipt(&cp)` 只读检查，调用 `resume_ready_checkpoint` 时传入原持久检查点存储。无绑定或仍在执行的记录保留待对账。不要用新请求号重发。 〔[T37-08.24](../../docs/progress/evidence/orchestration-agent-receipt-07950da7.json)〕

指定租户先用 `PostgresOperationReceipts::revise_authority` 配置不同的业务与费用公钥，执行器的 `resolution_proof` 和队列 `recover_attempt` 委托给同一修订的 `PostgresOperationReceipts::managed`。轮换后重建执行器。原始派发时将 `OperationReceiptKey::new` 和 `lookup_id()` 交给受信两方。通过 `HttpOperationReceiptLookup::new(result_url, result_token, charge_url, charge_token)` 建立独立只读凭据，再对 `PostgresRunSupervisor::production` 的返回值调用 `with_operation_receipt_lookup(kind, version, Arc::new(source), timeout)`。同一节点类型与版本只绑定一次。旧系统可保留主动提交。未查询到完整凭证时禁止重发原操作。 〔[T37-05.58](../../docs/progress/evidence/orchestration-receipt-pull-70692079.json)〕

先迁移 `POSTGRES_SCHEMA`，更新所有读写进程后再启用托管。对 `orchestration_operation_authorities` 只向工作人员授予 SELECT，授权管理员另有 INSERT。禁止修改、删除或截断历史。`PostgresOperationReceipts::authority(&db)` 返回当前版本与公钥。管理员调用 `revise_authority(&db, expected, Some(keys))`，初始期望值为 0，传入 `None` 停用两方。遇到提交结果不明先重读版本。工作进程用 `managed(db)` 建立实例，签名者用 `signing_bytes_at(revision)`。版本变化后重建实例、重签未决交易的两份原始事实，不得重做交易。启用后禁止运行不核对托管版本的旧程序。恢复旧公钥也须发布新修订。 〔[T37-05.56](../../docs/progress/evidence/orchestration-receipt-authority-e222c77c.json)〕

升级前先执行新版本 `POSTGRES_SCHEMA` 或 `PostgresAtomicDurableStore::migrate()`，确认 `orchestration_operation_receipts` 已存在，再部署监督器。监督器需读取权限，回执接收进程需读写权限。回滚应用时保留表及待对账数据。按租户创建 `PostgresOperationReceipts::new(db, keys)`，两把公钥必须不同。派发前将 `OperationReceiptKey::new(node, ctx, operation)` 与请求一起交给业务和账务系统。两方各自对 `OperationStatement::signing_bytes()` 的返回值签名，共用同一交易号，调用 `record` 提交各自的凭证。将执行器的 `resolution_proof`、`recover_attempt` 分别委托给 `proof` 和 `recover_attempt`，读取失败时保留原操作号的 Unknown。访问密钥、租户路由及业务凭证正文仅限受信服务，禁止把测试密钥带进生产。 〔[T37-05.55](../../docs/progress/evidence/orchestration-operation-receipts-943c330f.json)〕

普通写节点实现 `interrupted_operation_id`、`reservation` 与只读 `resolution_proof`。可确认结果和用量时返回 `ResolutionProof::Metered { output, usage, steps: 0 }`。已确认失败或取消时可返回 `Stopped` 并携带 `Some((usage, 0))`。暂缺结果时返回 `Pending`，不要用零用量代替未知费用。 〔[T37-03.51](../../docs/progress/evidence/orchestration-operation-usage-81649581.json)〕

外部写节点通过 `interrupted_operation_id` 给出稳定业务操作号。`recover_attempt` 只能查询原操作，查不到凭证则返回 `Ok(None)`。遇到 `Unknown` 应保存运行、节点和操作号，缺少可信结果时禁止再次派发。 〔[T37-03.50](../../docs/progress/evidence/orchestration-runtime-missing-receipt-07c8e3f9.json)〕

为每个节点调用 `node.with_resource("provider-call", 1)?` 等方法。用 `ConcurrencyController::new(policy)?` 创建控制器，通过 `runtime.with_concurrency(controller.clone())?` 绑定。共享同一控制器才能共同限制进程内的用量。`controller.usage()` 返回活动单位、等待数和分类用量。生产多前驱 DAG 节点应显式选择汇合策略。切换配置前先处理在途操作。 〔[T37-03.49](../../docs/progress/evidence/orchestration-concurrency-3a218824.json)〕

即使并发宽度只有 1，启用并行模式后也应按同一批全部分支的首轮总需求设置预算。三条分支各需一次调用时，额度 2 会整批拒绝。通过准入后，另为可能发生的重试预留空间。 〔[T37-03.48](../../docs/progress/evidence/orchestration-wave-admission-5ab3ce75.json)〕

辅助查询可用 `flow.with_error_policy("optional", EdgeErrorPolicy::Ignore)?` 忽略明确失败。需要向原服务核查的写操作可选择 `EdgeErrorPolicy::MarkUnknown` 并实现 `interrupted_operation_id`。先配置检查点存储，核对操作号和权威回执后恢复。不要用成功值替代仍待确认的业务结果。 〔[T37-03.47](../../docs/progress/evidence/orchestration-failure-policy-b59ba040.json)〕

在 DAG 中用 `node.with_join_policy(JoinPolicy::Quorum { required: 2 })?` 要求两个成功输入。显式优先级越小越优先，同级按来源 ID 排列。`FirstSuccessful` 允许其他分支明确失败，`Any` 沿用普通失败处理。需要自定义结果时，先用 `NodeRegistry::register_join_reducer` 绑定标识、版本和纯函数实现。变更实现须换版本。等待和结果未知仍须对账。 〔[T37-03.46](../../docs/progress/evidence/orchestration-join-policy-0105065d.json)〕

在零入度起点后设置循环入口，启用 `flow.policies.allow_cycles`，使用 `node.with_loop_policy(LoopPolicy { max_iterations: 3, counter_key: "round".into(), allow_reentry: false })?`。显式退出边负责正常结束。次数耗尽会失败。旧图请升级版本，旧的在途循环保留原读取器。 〔[T37-03.45](../../docs/progress/evidence/orchestration-loop-policy-2856356f.json)〕

订单金额使用最小货币单位的整数。用 NumericExpr::Binary 计算总价，用 Predicate::Numeric 比较阈值。将业务时刻放进输入，以 DateExpr::Path 引用。输入整数代表 Unix 毫秒。RuleRef 绑定本策略的规则 ID。未知结果不命中，风控规则应设置拒绝或人工复核的默认输出。对 Predicate 穷举匹配的 Rust 消费者需要处理四个新增分支。 〔[T37-10.49](../../docs/progress/evidence/orchestration-decision-expressions-5e47d675.json)〕

切换后先核对已提交的授权和选版。旧授权更新冲突时重新读取当前修订。重新授权后允许首次读取重新填充，部署发生变更后旧运行仍使用原策略版本。参考 [Decision 主备验收](../../docs/PARROT_DECISION_ENGINE.md#验证主备切换后的缓存和选版)。 〔[T37-10.62](../../docs/progress/evidence/orchestration-decision-cache-handoff-0f696873.json)〕

普通缓存只用于可重复的事实读取。旧版未确认记录按未命中处理。显式空值和缺失事实含义不同。并发冲突返回原幂等键，调用方应核对来源。更换版本时停止旧写者，保留业务日志和原始操作号。详见 [Decision 外部结果和计量](../../docs/PARROT_DECISION_ENGINE.md#外部结果和计量)。 〔[T37-10.61](../../docs/progress/evidence/orchestration-decision-fact-cache-935a8014.json)〕

使用 Unix 毫秒设置 `FactRequest.deadline` 和 `now_unix_ms`。为连接池和 PostgreSQL 配置合适的超时。网关保留会话原有的更短 `statement_timeout`。派发前预算不足会拒绝请求。派发后超时或无法确认回填结果时，使用 `OutcomeUnknown` 中的操作号查账，禁止自动重发。事务提交期间断连仍可能已经写入。 〔[T37-10.60](../../docs/progress/evidence/orchestration-decision-fact-deadline-5948f48c.json)〕

升级 `POLICY_SCHEMA` 后，管理员调用 `revise_cache_access(principal, &resource, expected, enabled)`。初始修订为 0，提交状态未知时先用 `cache_access` 查询。工作进程对 `decision_cache_access` 只读，对 `decision_shared_cache` 可查询、插入和更新。管理员可追加授权和删除缓存，清理进程调用 `purge_shared_cache(limit)` 时传入 1 至 1024 的批量上限。为缓存单独配置 32 字节完整性密钥和毫秒 TTL。执行 `PostgresDecisionCache::evaluate(run, version)` 前先绑定事实和输入。外部事实用 `PostgresFactProvider` 绑定明确路由。主体来自认证上下文，禁止将外部请求中的任意身份直接用于构造缓存。 〔[T37-10.52](../../docs/progress/evidence/orchestration-decision-shared-cache-23a76084.json)〕

先更新 `POLICY_SCHEMA`，为工作进程授予 `decision_fact_snapshots` 的 SELECT 和 INSERT 权限。运行有外部事实时，使用 `admit_with_facts(run, &input, &snapshot)`，重启使用 `recover_with_facts(run)`。`PinnedDecision::evaluate()` 只执行纯策略，`cache_key()` 生成与快照摘要绑定的缓存键。不要混用旧的仅选版接口。应用在调用前把所需事实投影进 `DecisionInput`，时间不得早于快照。输入和事实正文在库内按原始编码保存，应配置存储加密、租户隔离与最小权限，禁止将正文写入普通日志。 〔[T37-10.51](../../docs/progress/evidence/orchestration-decision-index-facts-2b252ba0.json)〕

在 `parrot-decision-runtime` 开启 `postgres` 并执行 `postgres_policy::POLICY_SCHEMA`。`PostgresPolicyStore::new` 接收连接池、已认证租户、应用、策略、公钥表和可信 Schema 注册表。用 `PolicyPackage::bind` 生成各版本的状态与摘要，写入 `PolicyDeployment`，在服务外使用 Ed25519 签署 `signing_bytes` 返回的原始字节。首版修订号为 1，之后每次递增 1。调用 `publish` 并保存变更号，回执未知时先用 `current` 对账。禁止按不确定结果递增修订号重发。 〔[T37-10.50](../../docs/progress/evidence/orchestration-decision-deploy-2ba6c8db.json)〕

新运行使用 `admit(run_id)`，恢复使用 `recover(run_id)`，从返回值的 `executor()` 构造固定版本的 Decision 节点。缺少选版记录时恢复失败。撤销旧签名公钥后，依赖该公钥的历史版本也拒绝恢复。紧急停用沿用相同版本和灰度，使用新修订及新变更号，将 `disabled` 设为真并传空包列表。恢复服务时重新验证全部引用的包。

部署 Decision 时创建 `DecisionPolicyRegistry::production()`，由审核方提供 `PolicyExample` 输入和完整预期 DecisionResult。使用 `register_verified` 登记，调用 `select` 后将同一租户、应用、受信灰度配置与选择记录传给 `admit_verified`，再用 `DecisionNodeExecutor::from_verified` 创建节点。默认注册表允许历史注册方式。新增 RolloutTarget::Allowlist，使用穷举匹配的消费者需补分支。 〔[T37-10.48](../../docs/progress/evidence/orchestration-decision-compiled-b7fc0e96.json)〕

先将所有监督器与读取端升级并运行迁移。`serve` 自动扫描符合保留期的成功运行。也可用 `supervisor.archive_completed_page().await?` 触发一页，返回 runs、segments、events 三个计数。一个运行失败时该运行回滚，之前已提交的运行保留。收到 Storage 错误请核查权限、事件序号与摘要。恢复时使用 `load` 或 `read_from`，禁止直接把数据库中的 checkpoint 列按旧版数组结构解码。 〔[T37-05.44](../../docs/progress/evidence/orchestration-postgres-history-949792aa.json)〕

开启 postgres 特性，在新运行时命名空间运行数据库迁移。用 PostgresCapabilityAuthority 发布租户策略，将对应 CapabilitySet 交给按版本目录构造的 InlineRuntime。按生产加固设计 §25.3 的配置节构造 ProductionConfig，调用 `PostgresRunSupervisor::production(pool, tenant, runtime, owner, config).await?`。owner 标识工作进程，独立进程使用独立名称。所有副本共用相同配置。按运行预留并发宽度，过大时可在创建新运行前下调预算，已有运行按原预算接管。 〔[T37-05.43](../../docs/progress/evidence/orchestration-production-quota-dec5e9aa.json)〕

使用 `store.production_usage(owner).await?` 查看全局、租户预留并发及该 owner 持有的运行数量。不要依据一次读取结果决定能否启动，最终判定由租约事务完成。

读取事件时先调用 `plane.event_page(tenant, run, None, limit).await?`。处理成功后再持久保存已消费的条数，按租户和运行隔离。当前页的 `next` 为 `None` 只表示此次已读到底。之后轮询时使用已消费条数构造 `EventCursor`，避免从头重复消费。设置 `limit = 0` 能探测是否有后续记录，不推进位置。对历史缺失或内容冲突，请停止推进并核查迁移记录。

需要自动接管时开启 postgres 特性并迁移数据库。为每个租户和部署配置 `PostgresRunSupervisor::new(pool, tenant, runtime, policy)`。策略含唯一 owner、lease_ms、poll_ms、page_size 和 parallel。启动调用 start，分别提供业务取消和控制器关闭句柄。另一个控制器用 serve 持续扫描，消费有界通道中的 RecoveryReport；也可由宿主周期调用 recover_page。扫描器只接管已登记的活动运行。需显式恢复时提供当前版本，遇到 Superseded 应重新读取快照。参见 [T37-05.40](../../docs/progress/evidence/orchestration-postgres-supervisor-4134ff37.json)。

和 [T37-05.39](../../docs/progress/evidence/orchestration-runtime-commit-7ec6294c-durable.json) 使用原子后端时直接把该实例传给 Runtime。无需单独配置 EventStore。若显式传入，须共用同一 Arc。应用可通过 `with_outbox_projection` 注册纯函数，按租户、运行号和事件号生成稳定投递标识。普通检查点后端无法接收此配置。提交丢回执时先读取原检查点与事件流，对账后推进，不能重发业务请求。 〔[T37-03.37](../../docs/progress/evidence/orchestration-runtime-commit-7ec6294c.json)〕

Scheme 订单进入审批或决策前，先注册并冻结验证器。用 `DecisionNodeExecutor::new_with_registry`
或 `from_table_with_registry` 构建规则节点，再将同一快照传给 `with_schema_registry`。
离线回放用 `replay_with_registry`。无注册表入口会拒绝未绑定的 Scheme 数据。

配置节点预留时，把 `parrot.budget.bytes`、`parrot.budget.external_calls` 和
`parrot.budget.cost_micros` 写入部署的 `NodeSpec.metadata`，值为非负整数。
调用次数必须能表示为 `u32`。执行器可用 `reservation` 声明下限，成功时用 `usage` 退回差额。
未声明的普通节点维度不会自动测量。Actor 默认至少计一次调用。AgentActivity 按当前执行范围内
Provider 和 MCP 的实际调用计数。自定义执行器创建新 Tokio 任务时，应取得
`parrot_agent_runtime::RunUsage::current()`，在新任务中使用同一计量器的 `scope` 包裹操作，
并在父节点完成前等待所有派生任务退出。不要把内存计量器当作跨进程账本。

Subflow 会为未显式设置的维度预留剩余余额。并行子流程应显式分配额度，避免抢占同一余额。
升级自定义 `SubflowStore` 时需实现原子 `claim_start`，返回记录和本次是否创建成功。
手写 `SubflowRecord` 新增 `usage: None`。旧序列化记录仍可读，无用量回执时按预留值保守结算。

升级 Rust 调用方时，手写的 `RunCheckpoint` 需补充 `admission`，状态匹配要处理
`Failed` 和 `Cancelled`。旧序列化记录可读取，但不能自动恢复历史权限和额度。
不要对已有运行手动清空该字段。生产升级前需校验旧记录，无法确定授权时暂停迁移。

使用 PostgreSQL 时先运行 `migrate()` 或由部署工具应用 `POSTGRES_SCHEMA`。CAS 以 load 返回的版本为 expected，成功后再加载就能看到版本加一。收到 Conflict 后重新读取并合并，收到 Fenced 后停止当前 worker。普通工作租约用不同的 owner 区分进程，必须调用 `release_fenced(&lease)` 精确释放。

需要在进程退出后接管同一 run 时，先调用 `acquire_run_lease(run_id, owner, ttl_ms)`。将返回的 `fencing_token` 传给检查点和原子提交，续租时使用原 key、owner 和 token。释放后重新领取会递增代次。启用后禁止独立追加事件，需通过 `AtomicDurableStore::commit` 写入事件和检查点。该能力由调用方显式启用。升级前参考[迁移与锁顺序](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md#运行租约与阻塞后的有效期复核)。

使用 DurableServiceClient 时导入 `LeaseStore` 后同样调用 `acquire_run_lease` 和 `release_fenced`。先升级所有服务端。提交返回 Unknown 时保留请求号，通过其他实例检查 checkpoint 版本、事件 ID 和 outbox 业务键。若已完整落库，直接接续后续步骤；无法判定时继续对账，不得自动重发。

数据库主备切换前先隔离旧主库，确认目标副本已应用提交。提升后核对版本、事件和 outbox，等待旧租约过期，重新获取更高代次。该流程已在同机同步复制上验证，异步副本和双主分区风险另行验收。

验证不同机器上的工作进程接管时，检查持有者存活期间同名竞争是否失败、重启后的旧工作进程是否能改写新结果，以及最终是否遗留定时器。可参考[跨主机验收步骤](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md#跨主机租约接管)。

运行时提供可替换的 `EventStore`、`CheckpointStore`、`IdempotencyStore`、`LeaseStore`、`TimerStore` 和 `AtomicDurableStore` 契约。内存实现用于测试，`parrot-orchestration-durable` 的文件实现包含 `FileAtomicDurableStore`，适合单进程部署和故障场景，数据库或公司级服务可以按同样的 trait 接入。事件批次的完整重放是幂等的，错误 run、冲突 payload 和部分新事件仍会被拒绝。Timer claim 的 `ack/nack` 必须同时匹配 claim id、owner 和 fencing token，过期或旧 token 一律 `Fenced`。PostgreSQL adapter 的 `read_from` 是基于 SQL cursor 的分页实现，并校验 cursor 与 run 的绑定，零 limit 只返回空页且保留当前位置。Atomic commit 对批内重复 event id 做顺序稳定的去重，相同内容只落一条，冲突内容立即失败。

PostgreSQL 的 `claim_due` 接收业务调度截止时间。传入未来时间会提前选中尚未领取的任务，无法抢占有效领取。每批最多 1,024 条，遇到锁定行会跳过，空批次也要继续轮询。领取的 TTL 从数据库写入时开始计算，应包含本批排队及业务处理时间。超时后先对账，避免重复执行外部操作。

同一 outbox ID 只允许相同 operation ID 和载荷重放。重复 enqueue 不改变已完成的投递或重试次数。内容冲突后排查业务键复用，避免无条件改用新 ID 再次派发。

收到 PostgreSQL Unknown 时保存原请求、对账定位信息和写入前状态。核对 checkpoint、事件和 outbox 的内容。特别是 nack 可能已经增加 attempts，不能因断连再增加一次。并发更新无法区分时继续保留未知状态。

`MemoryControlPlane` 在 `RunCommand::Start` 返回 Accepted 前会先 claim 幂等租约，再启动后台任务，并在半 TTL 处自动续租。并发相同 key 的第二个 Start 会收到明确的 in-flight rejection。嵌入式实现仍是进程内 fencing，生产多主机长流程应改用公司 Durable Service，不应把内存 claim 当作跨主机 fencing。

Start admission 同时校验 `RunRequest.capabilities`。请求中的每个 capability 都必须由 `InlineRuntime::with_capabilities` 授权，未授权请求在 claim 幂等租约之前返回 `Rejected`，不会启动后台任务。通过 admission 的集合会原样收窄节点上下文，不会自动获得 runtime 其余 capability。生产服务应在共享 Durable Service 中保留同样的策略版本和事务边界。

控制面还会把 command id 与 owner tenant 一起保存，Start 的幂等 key 也会在内存 store 前加上 tenant namespace。Cancel、Pause、Resume、Resolve 和 AcceptExternalEvent 只能操作同一 tenant 的 run，外部事件 payload 也必须匹配 envelope，跨租户请求按 `RunNotFound` 处理，避免泄露运行是否存在。相同 command id 被另一租户提交时会明确拒绝。

恢复和 Resolve 会从 checkpoint 的 active node context 继承 tenant、trace、deadline、metadata、fencing 和 capability scope。控制面使用 `CheckpointStore::bind_run_tenant` / `run_tenant` 保存并恢复 run 的租户准入绑定，因此重建 `MemoryControlPlane` 时仍会先做租户校验，再接受 inspect、Resume、Resolve 或外部事件命令。`MemoryCheckpointStore` 适合进程内 conformance，`FileCheckpointStore` 和 namespace-scoped PostgreSQL store 会把绑定放在持久化边界中。旧 checkpoint 没有 active context 且后端没有 tenant binding 时只使用 runtime 默认值，生产部署必须配置可恢复的 tenant binding，不能依赖控制面进程内 map。

```rust
let durable = DurableRuntime::new(
    runtime,
    Arc::new(checkpoints),
    Arc::new(idempotency),
).with_event_store(Arc::new(events));
let first = durable.run("external-request-1", "run-1", input).await?;
let replay = durable.run("external-request-1", "run-2", other_input).await?;
assert_eq!(first, replay);
```

外部调用返回未知结果时，重复 `run` 会继续返回 Unknown。拿到供应商或公司平台的
对账结果后，使用 `DurableRuntime::resolve` 提交同一个 operation id，运行才会继续。

CAS 冲突、租约冲突和重复 Timer 会返回结构化错误。外部副作用仍需要业务对账或幂等协议。

对于可能跨 worker 接管的副作用，使用 `IdempotencyLease` fencing API。`DurableRuntime`
内部调用 `claim_lease`、`put_lease`、`renew_lease` 和 `release_lease`，File/Memory store 会在 token 不匹配
或过期时返回 `DurableError::Fenced`。旧 worker 即使在网络恢复后收到迟到回复，也不能释放
新 worker 的 claim 或覆盖其结果。续租不改变 token，长任务必须在 TTL 过半前执行续租。
新写的 Durable backend 应实现这四个方法，key-only 的旧方法只用于迁移兼容。Runtime
可以用 `DurableRuntime::with_idempotency_lease_ttl_ms(ttl_ms)` 启用自动续租。未启用时，
应用必须自己调用 `renew_lease`，不能让副作用运行超过 claim TTL。

## 公司存储接入

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_GUIDE.md)。

公司服务接入使用 `parrot-orchestration-durable::service::DurableServiceClient<T>`，不需要
让 runtime 依赖公司的 SDK。客户端通过 `DurableServiceTransport` 发送带版本、request id 和
四段 namespace 的操作。仓库提供的 `TcpDurableServiceTransport` 只用于本地 conformance，
生产环境应把同一 trait 接到公司认证 RPC。

```rust
use parrot_orchestration_durable::service::{
    DurableServiceClient, TcpDurableServiceTransport,
};
use parrot_orchestration_runtime::{
    DurableNamespace, EventStore, OutboxStore,
};
use std::sync::Arc;
use std::time::Duration;

let transport = TcpDurableServiceTransport::new("127.0.0.1:9700")
    .with_timeout(Duration::from_secs(5));
let durable = DurableServiceClient::new(
    Arc::new(transport),
    DurableNamespace::new("billing", "runtime-a", "tenant-a", "run-1"),
);
let page = durable.read_from("run-1", None, 100).await?;
let pending = durable.pending("tenant-a", 100).await?;
```

`CheckpointStore` 的 `bind_run_tenant` / `run_tenant` 也会通过同一 service ABI 传输。首次
Start 时先绑定 run tenant，控制面重建后先恢复绑定再接受 Resume、Resolve、inspect 或外部
事件命令。绑定 tenant 必须匹配 namespace，重复绑定不同 tenant 或查询其它固定 run 返回
`Conflict`，客户端收到错误的 tagged response 时 fail closed。

确定性的服务错误仍是 `Store`、`Conflict` 或 `Fenced`。TCP transport 在连接失败、响应读取
失败、响应解码失败或 deadline 到期时返回 `DurableError::Unknown { operation_id, reason }`，
因为请求可能已经被服务端接纳。必须用该 operation id 对账，不能把 Unknown 变成普通可重试
失败或 `Unit`。

调用前保留 run、预期检查点版本、事件 ID 与内容、outbox ID 和业务 operation ID。
传输层 Unknown 中的 ID 仅标识单次 RPC。恢复连接后先读检查点和事件，再核对 outbox 或业务系统回执。
pending 列表不包含已投递项，空列表不能证明提交失败。证据不足时继续保留 Unknown，禁止直接重发。

服务端必须把 `Commit` 映射为一个事务，并在响应前完成 checkpoint、事件和 outbox intent
的 CAS/fencing 校验。连接在响应前断开时调用方保留 Unknown，通过 operation id 对账后才能
调用 `resolve`。`ack`、`nack`、`renew`、`put_lease` 和 `release_lease` 的旧 token 统一视为
`DurableError::Fenced`。

可复现的独立进程验证：

```sh
cargo build --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --bin durable_service
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --all-targets --no-fail-fast
cargo clippy --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --all-targets -- -D warnings
```

该 fixture 覆盖服务重启重连、namespace admission、原子 commit、cursor、幂等 lease、outbox
重投和 timer stale claim。它是服务合同的基线，不能替代公司真实 RPC 的 TLS/mTLS、多副本、
跨主机 fencing、故障注入和长稳验收。结果收据位于
`docs/progress/evidence/orchestration-company-durable-service-20261226.json`。
