# 测试设计与发布验收

为一个候选版本出具验收结论时，先写明版本、平台、特性和依赖。测试矩阵中的每个结论都应能定位到命令、环境、原始输出和业务断言。历史记录只能展示方法或同版本结果。下列实验使用隔离数据，涉及停进程、网络中断或数据库主备切换的部分必须在可销毁环境完成。

## 用同一笔订单设计八组实验

|实验|控制变量|判定标准|
|---|---|---|
|单元|固定时钟和随机源，只改变谓词顺序|解释与声明顺序相符，预算边界可重现|
|集成|同一份图换内存、文件和数据库存储|比较共同承诺的终态和事件顺序，分别记录额外保证|
|场景|审批通过、拒绝、到期和撤回|只执行正确分支，补偿只覆盖已生效操作|
|故障|接纳前、提交后回包前、确认后分别退出|能区分未派发、未知和已确认，外部账本无重复|
|边界|限制值减一、等于限制和加一|超限在规定阶段拒绝，未吞掉原有有效记录|
|跨平台|相同样本在目标系统读写并交叉读取|数值、编码、错误意义一致，文件语义分别有证据|
|性能|固定到达速率、消息大小和慢消费者比例|报告吞吐、排队、尾延迟、拒绝率和资源水位|
|长稳|固定候选和负载，包含多轮故障与恢复|无意外重启，积压有界，退压后资源能回落|

## 识别最容易漏掉的假通过

执行测试过滤器后检查实际运行数量。名字拼错或缺少特性可能导致零项通过。需要数据库的测试还要证明真正连接到了专用实例。丢包实验应记录目标事务是否已经提交，只有客户端超时日志不能证明命中了预定窗口。跨平台构建成功只说明编译通过，要在目标环境启动进程并读取另一平台产生的样本。

性能实验分开预热、稳态和退压三段。对比相同成功吞吐下的尾延迟，同时报告被拒绝的请求。若新版本拒绝掉大部分慢请求，仅比较成功请求延迟会误判。长期运行应保留时间序列、进程身份、样本空洞和重启次数。中途缺了一个小时的记录，不能用首尾时间相减声称跑满全程。

## 准许发布的条件

本地成功后用候选归档而非工作区路径构建最小消费者，验证特性、许可证和锁文件。独立记录远程流水线、注册表可见版本与可安装结果。未运行的系统标记为待验证，不能合并不同提交的测试数量来证明同一个制品可以上线。

## 源码定位与公开成员

按全特性库存列出，成员按名称排序，枚举顺序不代表协议编码。源码行对应 `2a107d01`。表内只列直接公开成员，完整泛型、实现和特性条件以源文件为准。

|定义与位置|字段或枚举分支|固有方法或契约方法|
|---|---|---|
|[`parrot_orchestration_runtime::RunInspection`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L3791) struct L3791|`active_nodes`、`checkpoint`、`last_error`、`lease`、`queue_position`、`recent_events`|—|
|[`parrot_orchestration_runtime::ExecutionDispatcher`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L396) trait L396|—|`dispatch`、`local_receipts`、`recover`|
|[`parrot_orchestration_durable::postgres::RecoveryReport`](../../crates/parrot-orchestration/parrot-orchestration-durable/src/postgres/supervisor.rs#L26) struct L26|`run_id`、`status`|—|
|[`parrot_orchestration_durable::postgres::WorkerShutdownReport`](../../crates/parrot-orchestration/parrot-orchestration-durable/src/postgres/worker/service.rs#L25) struct L25|`acknowledged`、`cancelled`、`returned_unstarted`、`unknown`|—|
|[`parrot_orchestration_core::BudgetError`](../../crates/parrot-orchestration/parrot-orchestration-core/src/lib.rs#L103) enum L103|`BytesExhausted`、`ConcurrencyExhausted`、`CostExhausted`、`ExternalCallsExhausted`、`StepsExhausted`、`WallTimeExhausted`|—|
|[`parrot_orchestration_runtime::RuntimeError`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L76) enum L76|`Backpressure`、`Cancelled`、`CapabilityDenied`、`CheckpointFlowMismatch`、`Flow`、`InvalidInput`、`InvalidOutput`、`MissingExecutor`、`NoEntry`、`NodeFailed`、`NodeTimeout`、`Paused`、`ResourceExhausted`、`StepBudgetExceeded`、`Suspended`、`Unknown`、`Waiting`、`WallTimeExceeded`|—|

## 故障矩阵与测试分层

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md)。

| 故障 | 本地状态 | 是否自动重试 | 处理方式 |
|---|---|---:|---|
| worker 在节点开始前崩溃 | InFlight checkpoint | 否 | 新 worker 标记 Unknown 或按 side effect policy 恢复 |
| 纯函数节点超时 | Running | 是 | 退避重试，超过上限失败 |
| 外部写入超时 | Unknown | 否 | reconcile 后调用 resolve |
| Actor mailbox full | Queued | 是 | admission retry，带 backoff |
| Actor stopped | Failed | 取决于 supervision | 由 supervision 恢复后再重试 |
| Event publisher 崩溃 | Outbox pending | 是 | publisher 重新读取并按 event id 去重 |
| Timer delivery 崩溃 | Claimed | 是 | lease 过期后重新 claim |
| idempotency owner 崩溃 | Claimed | 是 | claim 过期后 fencing 接管 |
| checkpoint CAS conflict | 未提交 | 是 | 丢弃本地结果并重新读取 |
| Scheme continuation 断线 | Pending | 是 | continuation store 恢复，过期则失败 |
| MCP 写操作丢回复 | Unknown | 否 | 查询 task 或供应商对账 |
| 人工任务超时 | Assigned | 由策略决定 | escalation、expire 或自动拒绝 |
| 补偿失败 | CompensationFailed | 否 | 保留原故障，进入人工处理 |

### 测试和验收矩阵

### Core

- ID、版本、digest、Schema 引用和兼容性。
- DAG、环、不可达节点、多 entry、terminal 和 JoinPolicy。
- 条件边 priority 和稳定排序。
- Value 深度、节点数、编码大小、非有限数字和媒体来源。
- capability deny、租户作用域、过期和 delegation depth。
- budget 传播和单调消耗。

### Runtime

- 顺序、条件、并行、All、Any、Quorum、FirstSuccessful 和 reducer Join。
- bounded concurrency、队列满、租户公平性和资源类别。
- cancellation propagation、grace period 和 Unknown 转换。
- timeout、指数退避、jitter、retry budget 和 deadline。
- checkpoint CAS 冲突、worker 接管和重复 command。
- EventStore cursor、断线重连、慢消费者和 cursor expired。
- 调度器公开路径不得把内部不变量当作 panic 前提。lease renew、单作业选择和 blocked outcome 即使在正常控制流中已经检查，也必须把缺失状态转换为 `WorkerError::StaleWorker` 或结构化 `RuntimeError`，以便损坏检查点、并发恢复和未来版本漂移保留可观测失败边界。收据为 `orchestration-invariant-error-boundary-20261227`。

### Durable

- 两个独立进程同时 claim、renew、complete。
- stale lock、进程杀死、磁盘满、rename 失败和数据库重启。
- timer claim、ack、nack、lease expiry 和重复 delivery。
- outbox 事务、publisher 重启、重复发布和 consumer ack。
- PostgreSQL 或公司服务的隔离级别、索引、迁移和备份恢复。

### Actor

- Thread、Actix、共享 runtime、dedicated runtime 和 runtime health。
- ask、tell、stream、backpressure、cancel、stopped、closed、full 和 response mismatch。
- actor 迟到回复、重复回复、网络断开和 deadline 过期。

### Workflow

- Activity heartbeat、retry、unknown、reconcile 和 idempotency。
- Timer 长时间等待、重启恢复和重复 delivery。
- WaitEvent inbox、correlation、乱序、重复和过期事件。
- HumanTask ACL、审批、拒绝、超时、升级和重复提交。
- Subflow parent-child cancel、budget、trace、failure 和 recovery。
- Compensation reverse order、重复补偿、补偿失败和人工介入。
- 多版本 state migration、迁移失败回滚和旧 run 继续执行。

### Decision

- 输入适配、事实/特征快照、schema/type checker、DecisionTable lowering 和表达式 AST 静态限制。
- 三值逻辑、缺失值、数值/字符串/集合/长度/时间谓词，执行时受节点数、深度、CPU、内存和 deadline 预算约束。
- FirstMatch、Priority、Collect、DenyOverrides、PermitOverrides、MostSpecific 和 ErrorOnTie 冲突策略，结果必须记录命中和未命中原因。
- decision、actions、obligations、advice、risk、confidence、explanation 和 Unknown 结构化结果。动作只作为提案交给 Workflow 或 Actor。
- 一次性概率规则复用 FSM backend 的 seed、样本预算、校准和 replay digest。评分、阈值、概率和置信度使用不同字段和审计语义。
- FSM 状态、计数器、冷却、窗口聚合、有效期和事件序列。长等待交给 Workflow Timer、WaitEvent 和 HumanTask。
- registry 的 Draft、Canary、Active、Retired、promotion、rollback、租户覆盖、kill switch 和策略签名。
- feature snapshot、外部事实来源、MCP/Provider 调用、缓存键、实验分桶、稳定 hash、只读 `RuleSet::shadow_evaluate` 和结果 diff。
- explanation/audit event 必须包含规则、谓词结果、特征来源、版本、预算、Trace 和脱敏字段。Replay 禁止外部副作用。
- 大规则集编译时间、执行延迟、内存上限、Unknown 比例、冲突率、缓存命中率和外部事实延迟指标。

Decision 组件没有成功实现和对应证据时，T37 Decision 任务和全局 Orchestration 目标都保持进行中。

#### Decision 与 FSM Actor 的联合预算

按[精确分布契约](../../docs/PARROT_DECISION_ENGINE.md#精确分布与真实-actor)执行。测试应核对线上实际传递的联合状态上限、支持集上限、自动迁移开关和迭代上限。精确分支按分子与分母断言，不以近似小数替代。[进程复验](../../docs/progress/evidence/orchestration-decision-fsm-probability-d32f8a0b.json)使用 3 个外层步骤、已消耗 1 个，确认服务端收到 2，实际计算使用 1。重启后更换客户端证书并重新计算。

服务端分离执行与只读状态查询。网关按认证主体授权并验证实际加载的定义，查询仅访问 `lookup_terminal`。客户端恢复进程重新打开原文件账本并通过 `reconcile_probability_with_context` 领取恢复租约。原始租约默认 60 秒，`FileIdempotencyStore::with_lease_ttl_ms` 只影响后续新申请，不缩短其他持有人的现有租期。线上按持久化延迟和调度抖动保留余量，长任务同时配置 `DurableFsmBackend::with_lease_ttl_ms` 做续租。丢失令牌时禁止提交。

图调度外层中断可能抢在后端回调之前发生。执行器实现 `NodeExecutor::interrupted_operation_id` 后，通用调度器在取消或超时时生成带原操作号的 Unknown，禁止按 `max_attempts` 重派。执行前已取消时返回 Cancelled。默认实现保留普通节点的重试策略。概率节点与独立 FSM 节点均接入此保护。[图节点验收](../../docs/progress/evidence/orchestration-decision-graph-45403fc9.json)验证概率路径。

[在途故障验收](../../docs/progress/evidence/orchestration-decision-fsm-recovery-7ad875cf.json)覆盖本机独立服务进程在计算前和回执前退出。判定矩阵见[概率对账](../../docs/PARROT_DECISION_ENGINE.md#概率回执丢失与对账)。

### Agent、Provider 和 MCP

- Provider 原生增量流、取消、deadline、fallback、预算和 Unknown。
- 文本、图片、音频、视频、文件、多媒体引用和 tenant ACL。
- Tool approval、idempotency、input/output schema 和 side effect classification。
- MCP JSON-RPC id、多路并发、notification、SSE、reconnect、task 和 cancel。
- AgentActivity lossless conversion、pause、resume、cancel、trace 和 budget。

### Scheme

- ABI major/minor negotiation、digest、版本、权限和预算。
- Rust -> Scheme -> Rust、Scheme -> Rust -> Scheme 多跳调用。
- pending continuation、VM 重启、过期、重复 callback 和 cancellation race。
- FFI ownership、buffer free、错误码、异常转换和跨平台布局。

### 压力和长稳

- 1、10、100、1,000、10,000 个并发 run。
- 1、10、100 个并行节点和不同 branch duration。
- 24 小时长稳，定期 kill worker、重启 publisher、延迟数据库和断开 Actor。
- 结果确定性、事件序列连续性、checkpoint 不回退、内存不持续增长。
- Linux、macOS、Windows native，以及 Core 的 wasm32-unknown-unknown 和 wasm32-wasip1。

#### Windows 文件存储与锁归属

Durable 文件后端首先在同一目录写临时文件，完成文件同步并关闭写句柄。Unix 执行 rename 后对父目录 fsync。Windows 将父目录转换为可用于长路径的绝对路径，在阻塞线程调用 `MoveFileExW`，同时传入 `MOVEFILE_REPLACE_EXISTING` 和 `MOVEFILE_WRITE_THROUGH`。系统调用失败时保留 OS 错误，禁止先删除旧目标再写。此策略限同卷本机文件系统，写穿标志不能单独证明断电持久性。

Durable 与 Decision 文件审计在判断锁是否可回收时，先校验到期和宽限条件。Windows 用 `OpenProcess(PROCESS_SYNCHRONIZE)` 查询锁记录中的 PID，零等待返回已退出或 PID 不存在时才允许回收。拒绝访问或等待异常均保留锁，关闭进程句柄。其他无法探测进程的系统保守保留锁。PID 被新进程复用时可能延迟回收，因此不能把共享网络卷上的不同主机当作同一 PID 命名空间。

[Windows 交叉验证](../../docs/progress/evidence/orchestration-windows-file-8f27047c.json)包括真实父子进程、锁归属、覆盖提交、回执丢失与服务重启。CI 在 Windows 原生运行以下命令。

```sh
cargo test --locked --all-targets --no-fail-fast -p parrot-orchestration-core -p parrot-orchestration-runtime -p parrot-orchestration-durable -p parrot-workflow-core -p parrot-workflow-runtime -p parrot-decision-core -p parrot-decision-runtime
cargo test --locked --manifest-path integration/parrot-durable-service-orchestration/Cargo.toml --all-targets --no-fail-fast
```

#### 常驻 Runtime 短时故障复验

在 macOS 或 Linux 上准备 Python 3.9+、Rust 和 ps，从仓库根目录运行。

```sh
python3 docs/conformance/orchestration_soak.py --seconds 120 --interval 10
```

脚本编译并固定各测试可执行文件，打印摘要。保持同一 Runtime 进程，每批执行 100 次。
每次检查结果、步骤、事件归属和 CAS 修订号。每批用 13 条分页验证顺序与内容，并在批次
边界释放有界历史。周期性运行独立进程故障测试，覆盖 Actor 流中断、Scheme 服务重启与
FSM 发布进程退出。独立夹具在后台执行，常驻进程继续处理批次。只计入完全处于故障周期内的批次，任一轮没有重叠批次时拒绝通过。
每轮读取常驻进程 RSS，比较首尾四分之一样本的中位数，默认增长上限 16384 KiB。
不足三次采样、任何用例未执行或运行失败都拒绝通过。可用 `--max-growth-kib` 调整本地阈值。

[120 秒本机记录](../../docs/progress/evidence/orchestration-resident-smoke-32789806.json)
覆盖 101600 次运行和 11 轮故障，旧脚本在故障期间暂停工作。改进后的[重叠运行记录](../../docs/progress/evidence/orchestration-soak-overlap-9176496c.json)覆盖 155200 次运行和 12 轮独立故障。故障期间完成 49900 次，任一轮至少完成 3100 次。常驻负载与故障夹具分进程执行。命令可延长至 86400 秒，仍须独立补齐同一业务链路上的故障、
多机故障和长期内存趋势分析。短时窗口不作为 24 小时验收。

临时 PostgreSQL 17 环境的组合验证可在同一常驻进程运行期间叠加以下故障。需要非 root 账户，并将数据库 bin 目录加入 PATH。

```sh
CARGO_TARGET_DIR=target python3 -B docs/conformance/orchestration_soak.py --seconds 120 --interval 10 --postgres
```

每轮依次验证 Actor、Scheme 和 FSM 进程故障以及事务延迟、连接终止和恢复提交。数据库延迟窗口使用两次独立查询确认同一个后端 PID 正在 PgSleep。只统计完整落入两次观察之间的批次。窗口无重叠、延迟无法证实、三表数量不一致、正常提交失败或客户端未观察到预期中断均判失败。

[120 秒组合复验](../../docs/progress/evidence/orchestration-resident-postgres-03c417b9.json)包含 194900 次运行和 11 轮故障，确认延迟窗口内完成 14400 次。常驻 Runtime 使用内存持久化后端，数据库故障由独立客户端触发。结果仅证明并发故障期间仍有进展。对同一业务操作的数据库延迟影响、24 小时运行和多机故障仍需验证。

#### 固定 Linux 长稳制品

构建与执行可分开。构建阶段以 `--prepare` 指定一个空目录，固定五个二进制和四份脚本源码的 SHA-256。归档构建时以 `--source-commit` 提供打包时核实的完整提交号。运行阶段使用只读目录和 `--prepared`，启动前与退出后均检查摘要。程序、脚本或数据库模式与清单不一致时拒绝通过。执行阶段只需要 Python、ps 和 PostgreSQL 的服务端与客户端工具。

Linux x86_64 以非 root 用户运行，无外部网络，临时数据库仅使用本机 socket。预跑通过后开始 86400 秒计时，独立故障轮次间隔 60 秒。验收需核实部署清单、相同进程、无重启和 OOM、单调时钟累计时长、每轮重叠、完整事务回滚、内存增长、最终摘要与退出码。[预跑及启动记录](../../docs/progress/evidence/orchestration-linux-soak-start-ee65e66d.json)只证明短时预跑和容器启动。常驻 Runtime 的事务仍使用内存，数据库由独立进程注入故障，同一业务链路的持续验证单列。

#### PostgreSQL 事务中断

在非 root 的 macOS 或 Linux 上把 PostgreSQL 17 的 `initdb`、`pg_ctl` 和 `psql` 放入 PATH，执行 `python3 docs/conformance/orchestration_postgres_fault.py --cycles 20`。脚本只创建临时 Unix socket 集群，清除继承的目标库配置，退出时关闭并移除实例。

每轮在写入 Outbox 前暂停 500 ms。独立连接确认服务端正在等待，再用一个 MVCC 快照查验检查点、事件和 Outbox。正常延迟轮要求三表一起可见。中断轮仅终止该测试库的等待连接，要求客户端在初始提交处失败，三表数量和关联结果均不变。删除触发器后在新命名空间验证后续提交。[20 轮记录](../../docs/progress/evidence/orchestration-postgres-delay-df8bddb5.json)包含 41 组完整数据和 20 次预期中断。单独验证数据库事务仍未覆盖同操作恢复、跨主机故障切换或与 24 小时负载同时运行。

### 完整工作区门禁

发布前必须在同一个 immutable commit 上通过：

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --all-targets --locked --no-fail-fast
cargo doc --workspace --no-deps
cargo test --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --locked
```

任何失败都必须保留原始日志、环境、提交和 artifact。定向 crate 通过不能替代完整工作区门禁。

### 性能和可靠性目标

以下是首个生产 profile 的工程目标，最终数值以 benchmark 环境和部署规模校准：

- 纯内存节点 p50 小于 1 ms，p99 小于 10 ms。
- Runtime 单进程 1,000 个并发 run 不出现无界 task 创建。
- Event append p99 小于 100 ms，cursor replay 不丢事件。
- Timer delivery 在 due 后 5 秒内完成，重启后不丢 Timer。
- checkpoint CAS conflict 比例低于 1%，冲突时无状态回退。
- worker kill 后活动 run 在 lease expiry 加 recovery window 内恢复。
- 24 小时长稳内存无持续增长趋势。

### 内存执行延迟复验

在仓库根目录执行 `bash docs/conformance/orchestration_latency.sh`，需要 Rust 和 jq。按锁文件编译 release 库和独立调用方，5 个新进程各预热 500 次，单线程串行执行 10,000 次单节点整数透传，检查结果、步数及事件归属。每次另外向 MemoryEventStore 追加一条事件。每批 250 条，以 17 条分页逐项核对和回放。耗时采用最近秩法，输出纳秒。执行延迟包含调度和生成事件，事件追加单独计时，分页和校验不计入。

`orchestration-runtime-latency-6bd2eec3` 在本机 macOS arm64 的五轮执行 p50 为 2.792 至 3.083 微秒，p99 为 3.084 至 6.500 微秒。内存追加 p99 为 0.625 至 1.083 微秒，回放 50,000 条完全一致。该基线仅覆盖固定规模内存流，数据库、远端 Actor、并发尾延迟和 24 小时稳定性仍须单独验证。
- cancellation grace period 到期后所有未确认外部写操作均进入 Unknown。

性能报告必须同时提供吞吐、延迟、错误率、队列深度、存储 I/O、CPU、内存和恢复时间。

## 独立消费者与长稳验收

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_GUIDE.md)。

增加或移动 Rust 源文件后，先将目标路径加入 Git 索引，再运行 `python3 apps/websearch/source_bundle.py --refresh` 并核对清单差异。PostgreSQL 作业的 Cargo 失败目标可在 GitHub Checks 中查看。 〔[T37-09.139](../../docs/progress/evidence/orchestration-bundle-ci-8e6510ff.json)〕

发布流程使用隔离的 PostgreSQL 17 实例。在候选包测试中启用 `--postgres-contracts`，从同一提交导出的 Scheme 和 MCP 工程分别执行审批恢复和 Provider 结算。保留 `orchestration.json` 中的 `postgres` 记录、对应工程的锁文件和两份 `*.postgres` 输出。正式上传前会再次校验这些证据。仅运行默认检查的结果可用于只读预检。 〔[T37-09.138](../../docs/progress/evidence/orchestration-packaged-postgres-4f5be660.json)〕

先核对 `source.json` 和 `orchestration.json` 的提交，再核对各消费工程的锁文件、测试清单与忽略项。候选 `3e44c134` 的 206 个通过项包含四个 Scheme 回调竞态用例。独立 mTLS 控制器和 PostgreSQL 专项需另行运行。注册表只读预检只反映查询时的版本和校验和。 〔[T37-09.137](../../docs/progress/evidence/orchestration-packaged-checks-3e44c134.json)〕

排查 CI 时，先核对作业对应的主仓提交。查看 GitHub Checks 中的 Cargo 目标和 Rust 测试名称，在原生目标系统复跑。退出码 101 本身无法定位失败原因。文档检出失败时，先核对主干任务是否可以使用 `PARROT_DOCS_READ_TOKEN`，再核对文档仓库的只读访问权限和主仓固定的文档提交是否可达。不要把令牌或私有进度日志粘贴到公开报告。发布前须取得同一候选的完整远端结果。 〔[T37-09.136](../../docs/progress/evidence/orchestration-ci-reporting-76439d08.json)〕

### 外部消费者场景索引

先在主仓根目录运行 `python3 scripts/orchestration_scenarios.py` 列出消费工程与测试全名。
追加下表第一列的组名即可运行。例如 `python3 scripts/orchestration_scenarios.py actor-stream`。
各组使用独立的 `Cargo.lock` 和公开接口。开发时可直接在对应工程中复用测试设置和断言。

| 组名 | 入口与示例 | 成功条件及失败后的处理 |
| --- | --- | --- |
| `actor-call` | [ActorNodeAdapter](../../integration/parrot-actor-orchestration/src/lib.rs) | 保留父追踪和操作号。超时后取消原操作，目标退出后按原号查业务回执。 |
| `actor-stream` | [ActorStreamJournal](../../integration/parrot-actor-orchestration/src/lib.rs) | 重复打开只启动一个生产者。关闭确认丢失后按检查点重放未确认的尾部。 |
| `durable` | [DurableServiceClient](../../integration/parrot-durable-service-orchestration/tests/contract.rs) | 原子提交可读回。旧式写入不得覆盖令牌租约，丢回包后重启查原结果。 |
| `feed` | [EventFeed](../../integration/parrot-durable-service-orchestration/tests/feed.rs) | 监控与业务游标分离。超出授权范围拒绝访问，响应无法核实时保留原游标。 |
| `decision-audit` | [DecisionAuditCursorStore](../../integration/parrot-durable-service-orchestration/tests/contract.rs) | 校验签名后按游标增量导出。拒绝记录替换，确认丢失时由新实例接管。 |
| `runtime-join` | [三分支合并](../../integration/parrot-durable-service-orchestration/tests/runtime_join.rs) | 重开检查点后分别恢复审批和付款。无关操作号或过期版本不能推进状态，终态重放不重复扣款。 |
| `workflow-compensation` | [反向补偿](../../integration/parrot-durable-service-orchestration/tests/workflow_compensation.rs) | 按后进先出执行。人工处理保留失败节点，未确认的退款须查原单，禁止重发。 |
| `workflow` | [WorkflowRuntime](../../integration/parrot-durable-service-orchestration/tests/workflow_restart.rs) 和[审批及付款命令](../../integration/parrot-durable-service-orchestration/tests/workflow_commands.rs) | Waiting 时交付原事件，审批只允许一个控制器提交。确认前退出后从日志恢复决议。 |
| `fsm` | [FsmNode](../../integration/parrot-fsm-orchestration/src/lib.rs) | 验证 JSON 与 Datum 投影和状态版本竞争。查账过程不得再触发状态迁移。 |
| `decision-fsm` | [FsmProbabilityBackend](../../integration/parrot-fsm-process-orchestration/src/lib.rs) | 重启后复算分布，只读已提交修订。丢失回执使用原操作号查询。 |
| `mcp-fact` | [McpFactProvider](../../integration/parrot-mcp-orchestration/src/lib.rs) | 保留结构化事实。派发后断连先查询状态，恢复后离线重放。 |
| `provider-settlement` | [Provider 结算](../../integration/parrot-mcp-orchestration/tests/provider_settlement.rs) | 需要 PostgreSQL。拒绝其他租户的账单，未知结果保留原请求。确认后重放无需再次联络结算方。 |
| `mcp-session` | [MCP 账本](../../integration/parrot-mcp-orchestration/src/ledger.rs) | 恢复剩余额度，拒绝旧持有者。发送后取消须保留预留额度，直到账务确认。 |
| `scheme-datum` | [to_datum 与 from_datum](../../integration/parrot-scheme-rust-orchestration/src/lib.rs) | 精确保留带标签值，拒绝重复键。纯转换没有外部派发或恢复步骤。 |
| `scheme-schema` | [SchemeSchema](../../integration/parrot-scheme-rust-orchestration/src/schemas.rs) | 校验多媒体和记录，拒绝无效源码。迁移使用目标流程的冻结 Schema。 |
| `scheme-approval` | [内存和文件审批](../../integration/parrot-scheme-rust-orchestration/src/schemas/approval.rs) | 从 VM 获取订单结构和数据，在新进程重建冻结快照。 |
| `scheme-approval-postgres` | [数据库审批](../../integration/parrot-scheme-rust-orchestration/src/schemas/approval.rs) | 需要 PostgreSQL。关闭原连接池，重新创建 VM 并恢复原订单。 |
| `scheme-runtime` | [SchemeControl](../../integration/parrot-scheme-rust-orchestration/src/control.rs) | 执行租户图，检查修订与授权。仅在节点边界恢复，取消后保留未决业务结果。 |
| `scheme-node` | [共享宿主](../../integration/parrot-scheme-rust-orchestration/src/lib.rs) 和[中断处理](../../integration/parrot-scheme-rust-orchestration/src/interrupt.rs) | 拒绝歧义返回值，丢弃 future 后按原操作号恢复，外层超时不重发。 |
| `scheme-control` | [Workflow、Decision 和 AgentActivity](../../integration/parrot-scheme-rust-orchestration/src/control.rs) | 共享控制面保持租户隔离。策略漂移拒绝登记，丢确认后读取原目录。 |
| `scheme-feed` | [SchemeEventSubscription](../../integration/parrot-scheme-rust-orchestration/src/control/subscription.rs) | 整批读完再确认。游标不一致时停止推进，重启重放未确认批次。 |
| `scheme-dispatch` | [独占派发](../../integration/parrot-scheme-rust-orchestration/src/durable/federation/live/restart.rs) | 重建原路由。授权期间取消或领取确认丢失后不得调用业务回调。 |
| `scheme-resolution` | [决议与查账](../../integration/parrot-scheme-rust-orchestration/src/durable/federation/live/restart/settlement.rs) | 拒绝不匹配的凭证。并发读取只能提交一次，查询超时保留原领取。 |
| `scheme-mtls` | [连接与凭证轮换](../../integration/parrot-scheme-rust-orchestration/src/durable/federation/live/mtls.rs) | 仅授权操作进入日志，拒绝不合约的连接。提交后更换凭证仍需查原操作。 |

补偿状态写入冲突时，重新读取原运行的状态和领取账本。保留最初的错误原因，使用原操作号查询未确认回执。不要清空栈或创建新退款。自定义存储可在持有写锁或事务时调用 `record.should_write(previous.as_ref())`。返回 `Ok(false)` 时保留已提交终态并向调用方返回成功。返回错误时终止本次写入。账本和状态分开存储时，恢复仍须校验二者是否一致。

多租户文件部署使用 `FileSubflowStore::new_scoped`。在父运行读取子流程前调用 `validate_parent`，核对应用、运行时、租户和父运行。直接使用存储接口时不要将已绑定的对象交给其他租户。`SubflowRecord` 本身没有租户字段。若使用 `FileSubflowStore::new` 或 `MemorySubflowStore`，宿主应为不同租户分配独立目录或实例。

使用同一份 `DurableNamespace` 构造 `FileCompensationStack::new_scoped` 和 `FileCompensationStateStore::new_scoped`。将后者交给 `CompensationRunner::with_state_store`。运行号为空的绑定允许同一租户下的多个具体运行。直接调用只接收运行号的存储接口时，宿主仍须限制对象访问。自定义共享后端须实现 `validate_stack_context` 和 `validate_state_context`，默认实现兼容由宿主隔离的旧存储。

审批和事件存储可分别使用 `FileHumanTaskStore::new_scoped` 与 `FileExternalEventInbox::new_scoped`。审批时传入当前版本和有效审批人。并发冲突后重读任务，已经到期时保留原记录。拒绝提交不会自动将任务标记为 `Expired`。在工作流中通过 `claim_for_step` 提供完整上下文。直接发布事件时，宿主须将事件路由到正确的运行实例。

### 从工作区到发布

```sh
cargo test -p parrot-orchestration-core
cargo test -p parrot-orchestration-runtime
cargo test -p parrot-orchestration-parrot-adapter
cargo test -p parrot-workflow-runtime -p parrot-decision-core
cargo test -p parrot-orchestration-agent-adapter -p parrot-orchestration-scheme-api \
  -p parrot-orchestration-scheme-adapter
cargo test --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --locked
cargo fmt --all -- --check
```

FSM 适配还需要执行：

```sh
cargo test -p parrot-fsm-core -p parrot-fsm-actor -p parrot-fsm
cargo test --manifest-path interop/fsm-scheme/Cargo.toml
cargo test -p parrot-orchestration-runtime --test scenarios
cargo test -p parrot-decision-runtime --all-targets
```

发布前还要执行完整工作区、独立进程 federation、未知结果恢复、跨平台、压力和长稳门禁。没有对应成功报告的任务保持未验证状态。

### 离线复核 Linux 24 小时长稳

外部事实接入与升级另见 [Decision 网关的操作号、重试和指标语义](../../docs/PARROT_DECISION_ENGINE.md#外部结果和计量)。处理 `UnknownReason` 的调用方在升级前应支持新增的 `ExternalOutcomeUnknown`，以保留供应商的原操作号。

从已固定的启动收据读取容器 ID。在运行该任务的 Docker 主机或已配置的 Docker context 上执行下面的命令。仅导出状态、ID 和重启次数，避免将环境变量写入收据。用新的空目录保留每组采样。

```sh
start=docs/progress/evidence/orchestration-linux-soak-start-ee65e66d.json
id=$(jq -er '.long_run.container' "$start")
out=$(mktemp -d)
docker inspect "$id" | jq -e '.[0] | {Id,RestartCount,State}' > "$out/state.json"
docker logs "$id" > "$out/run.ndjson"
python3 tools/orchestration_soak_audit.py "$start" "$out/state.json" "$out/run.ndjson"
```

退出码 2 和 `passed=null` 表示仅采样，退出码 1 表示证据异常。若采样时恰好退出，应重新抓取同一容器的终态和完整日志。退出码 0 才能提交该轮验收，需同时归档原始日志、状态和核对报告。脚本检查源码和制品摘要、容器身份、无重启和 OOM、持续时间、每轮延迟提交、断开回滚、恢复提交、两段独立故障窗口的完整批次及 RSS 首尾四分位样本中位数之差。最后一次采样之后仍可能有批次，用末段时长限制增量。单个批次时间戳与 PgSleep 观察由固定执行程序在线验证，日志只保留重叠计数，离线不能还原每个时间戳。

这项测试的常驻进程运行内存图。数据库和 Actor、FSM、Scheme 故障由独立进程注入。该结果只能证明所记录版本的并行负载，尚需验证同一生产业务链路。

## 核验长稳样本

> 实践摘编，命令在仓库根目录执行，涉及外部服务时先准备独立测试环境。参见[原始资料](../../docs/PARROT_ORCHESTRATION_TUTORIAL.md)。

从仓库根目录运行以下命令，复核固定提交 `4d70c0c2`。无需访问 Docker 或数据库。 〔[T37-09.33](../../docs/progress/evidence/orchestration-linux-soak-final-4d70c0c2-20261229.json)〕

两份历史审计可按报告 stages 中的命令逐一执行。3b169ec7 与 4acf90c5 都应返回 passed=true、fault_cycles=1403、production_gate=false。 〔[T37-09.160](../../docs/progress/evidence/orchestration-linux-soak-pair-20261230.json)〕

启动状态下审计器返回退出码 2 和 passed=null。结束时重新取得同一容器的完整日志和退出状态，以这份启动凭证再次运行审计器。 〔[T37-09.161](../../docs/progress/evidence/orchestration-linux-soak-start-d6b60963.json)〕

运行 `bash tools/orchestration_windows_cross.sh`，应有 12 个成功的 Cargo 检查和一个 Intel amd64 COFF 对象。原生验证另查同一提交的六个 Windows 作业和实际执行步骤。 〔[T37-09.162](../../docs/progress/evidence/orchestration-windows-cross-d6b60963.json)〕

切到干净且无相邻 Scheme 仓库的副本，运行 `python3.12 -B scripts/check_orchestration_scheme_consumer.py --profile release --features legacy --output "$(mktemp -d)/consumer"`。确认报告中 profile 为 release、actor 包含 parrot_envelope_legacy。再换到 default，用新目录复验，确认不含该特性。数据库与主备切换场景仍需单独执行。 〔[T37-09.163](../../docs/progress/evidence/orchestration-scheme-isolation-76b3c933.json)〕

运行 `cargo test --locked --manifest-path interop/scheme/Cargo.toml --test resident_deadline`，检查两种 VM、短子期限、迟到回复和零值边界。 〔[T37-09.164](../../docs/progress/evidence/orchestration-resident-time-e7fe8f86.json)〕

```sh
python3 -B tools/orchestration_soak_audit.py \
  docs/progress/evidence/orchestration-linux-soak-current-4d70c0c2-20261228.json \
  docs/progress/evidence/orchestration-linux-soak-final-4d70c0c2-20261229-inspect.json \
  docs/progress/evidence/orchestration-linux-soak-final-4d70c0c2-20261229.ndjson
```

核对 `passed=true`、`fault_cycles=1403`、`runs=100145600` 和 `rss_delta_kib=0.0`。更换提交后要使用新启动收据、同一容器的终态和完整日志。

使用同一持久化后端调用 `SchemeContinuationService::provision` 登记等待路由，再创建 Pending 记录。服务进程重启后使用 `restore`。每个恢复者调用 `service.dispatch_once(|record, remaining| async move { submit(record.operation_id, remaining).await }).await`。宿主提供的 `submit` 返回 `Result<SchemeContinuationState, SchemeContinuationError>`。 〔[T37-09.87](../../docs/progress/evidence/orchestration-scheme-dispatch-c7c244ee.json)〕

在仓库根目录执行下面的本机回归，覆盖正常提交、两处丢回执和业务落盘后进程退出。双机回归要求两端检出同一提交，在 Linux 使用同一测试命令将过滤器换为 `--no-run`，把可执行文件的绝对路径放入 `REMOTE_BIN`。远端需要可用的 Docker、带 Python 3 且兼容该二进制的镜像、可用的私有 SSH 套接字转发和已验证的主机密钥。运行时只向受信测试工作者开放隔离后端。 〔[T37-09.88](../../docs/progress/evidence/orchestration-scheme-dispatch-handoff-7972de14.json)〕

```sh
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --lib dispatch_once_across_services
python3 -B tools/orchestration_handoff.py --case scheme-dispatch \
  --host "$TEST_HOST" --port "$TEST_PORT" --remote-bin "$REMOTE_BIN" \
  --image "$TEST_IMAGE" --cycles 24
```

八种场景分三组运行，依次为自由竞争、本地先领取、远端先领取。每组的 `claim-ack` 和 `business-before` 保留版本 1 且业务记录为零。其余六轮均检查唯一业务回执、版本 2 和新 VM 返回的精确数 `2/3`。

在项目根目录执行 `python3 -m unittest discover -s apps/websearch/tests -p test_source_download.py -v`。按报告解包后在全新 target 构建。 〔[T37-09.99](../../docs/progress/evidence/orchestration-workspace-source-8e524b68.json)〕

使用 Rust 1.98.1、wasm32-unknown-unknown 和 wasm-tools 1.261.0 重建。WASM 应为 191996 字节，完整哈希见报告。 〔[T37-09.100](../../docs/progress/evidence/orchestration-gateway-wasm-4657e65e.json)〕

构建 `interop-matrix` 后运行 `PARROT_TEST_MATRIX_BINARY="$PWD/target/debug/interop-matrix" python3 -B interop/tests/matrix_lifecycle.py`。另执行真实 JVM 探针，窗口内成功响应和超限拒绝都须验证。 〔[T37-09.111](../../docs/progress/evidence/orchestration-matrix-path-b43b3d32.json)〕

运行 `make test-jvm-apps` 检查 JVM 请求与存储契约。本机请求 15 项和存储 20 项通过。独立 JAR 内容和实现接口核验见证据中的 jvmjar。 〔[T37-09.110](../../docs/progress/evidence/orchestration-jvm-jar-5ec23837.json)〕

已发布与未发布错误分别在两种封装下重复执行 50 轮。观察首次 Pending、后台完成和未读错误析构，避免用睡眠猜测调度顺序。 〔[T37-09.109](../../docs/progress/evidence/orchestration-child-error-e64ce3de.json)〕

运行 `cargo test --locked -p parrot-api-derive --doc` 验证 14 个工作区示例。按证据的 indexprep 与 indexfixed 重新导出并检查 39 个归档。 〔[T37-09.108](../../docs/progress/evidence/orchestration-offline-macros-61129358.json)〕

用 `cargo test --locked --manifest-path integration/parrot-fsm-process-orchestration/Cargo.toml --all-targets` 运行外部进程用例。退出码 71 对应计算前退出，72 对应已提交未回包，只有后者可离线回放终态。 〔[T37-09.107](../../docs/progress/evidence/orchestration-process-receipt-e772694d.json)〕

运行 `cargo test --locked -p parrot-orchestration-durable --lib expiry_at_publish`，验证旧租约无法确认、改期、写入或续租，且重开后可重新领取原到期时间的定时器。 〔[T37-09.106](../../docs/progress/evidence/orchestration-file-write-fencing-38e542b5.json)〕

执行 `cargo test --locked -p parrot-actor --lib operation_timeout_contracts::reconstruction`，再加 `--features parrot_envelope_legacy` 复跑。两组应各有 126 项，含七种 Actor 实现的 14 项首次初始化失败重建。 〔[T37-09.105](../../docs/progress/evidence/orchestration-actor-init-960aec71.json)〕

在 Linux 编译外部 Scheme 测试可执行文件，按报告设置测试主机、端口、镜像和远端程序路径。执行 `python3 -B tools/orchestration_scheme_mtls.py --read-expiry --host "$TEST_HOST" --port "$TEST_PORT" --image "$WORKER_IMAGE" --remote-bin "$REMOTE_BIN"`。应先有六条本机、再有六条远端客户端记录。 〔[T37-09.104](../../docs/progress/evidence/orchestration-scheme-expiry-client-886da0e3.json)〕

在隔离的 PostgreSQL 17 实例设置 PARROT_ORCHESTRATION_DATABASE_URL，执行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --features postgres-contracts live::mtls::policy::read_expiry -- --nocapture`。检查四条等待和五条提交记录中到期时间位于前后时间戳之间。 〔[T37-09.103](../../docs/progress/evidence/orchestration-scheme-pg-expiry-6f4b549d.json)〕

运行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml read_expiry`。确认八项通过。写后到期时管理员可以核实终态，原客户端不得继续读取。 〔[T37-09.102](../../docs/progress/evidence/orchestration-scheme-read-expiry-ead4f788.json)〕

执行 `rustup toolchain install nightly-2026-12-15 --profile minimal --component miri,rust-src` 后按指南运行。检查测试输出中出现计时器退役用例。 〔[T37-09.101](../../docs/progress/evidence/orchestration-miri-toolchain-bd754033.json)〕

执行原生 `check.sh` 后检查 `native 512 KiB stack and caller-thread delivery passed`。回调中检查当前线程与调用线程一致。 〔[T37-09.97](../../docs/progress/evidence/orchestration-native-stack-21301f16.json)〕

在隔离缓存中复验打包，再按指南运行消费者矩阵。逐组比对升级与回滚前后的归档及锁文件。 〔[T37-09.98](../../docs/progress/evidence/orchestration-cold-packages-21301f16.json)〕

执行 `cargo test --locked -p parrot-orchestration-durable windows_replace` 检查退避和过期。Windows 另运行 `windows_reader_without_delete_sharing` 检查占用期间旧内容可读。 〔[T37-05.73](../../docs/progress/evidence/orchestration-durable-replace-e47a63f0.json)〕

在 Actor 独立工程运行 `cargo test --locked stream`，确认并发打开只启动一次生产者，恢复仅投递未确认的尾帧。 〔[T37-04.22](../../docs/progress/evidence/orchestration-actor-stream-e36e662f.json)〕

运行 `cargo test --locked -p parrot-orchestration-parrot-adapter --test thread tell::parent_deadline`。预期过期发送零投递、过期领取仍可撤回、正常领取可补登迟到回执。设置隔离测试库环境变量 `PARROT_ORCHESTRATION_DATABASE_URL` 后运行证据中 tell-postgres 命令，未配置时数据库测试会提前返回。 〔[T37-04.23](../../docs/progress/evidence/orchestration-actor-tell-deadline-ef0c93cb.json)〕

运行 `cargo test --locked -p parrot-orchestration-parrot-adapter --test thread stream::`。确认过期绑定未分配接收端、过期预留未创建生产者、服务端时限传递到工厂、调用中断无需解锁即可释放会话。 〔[T37-04.24](../../docs/progress/evidence/orchestration-actor-stream-admission-a1898210.json)〕

先执行 `bash tools/orchestration_layer_dependencies.sh`，再按[受管分片试点](../../docs/PARROT_DISTRIBUTED_IMPLEMENTATION_PLAN.md)运行安装、变更和满载验证。 〔[T37-04.25](../../docs/progress/evidence/orchestration-shard-policy-a7be4e13.json)〕

运行 `cargo test --locked -p parrot-orchestration-parrot-adapter --features remote --test thread budget`，核对调用端六项和流服务端三项。父预算 100 ms 已使用 90 ms 时，本次调用最多还可用 10 ms。 〔[T37-04.26](../../docs/progress/evidence/orchestration-actor-budget-5e5427d2.json)〕

运行 `cargo test --locked -p parrot-orchestration-parrot-adapter --features remote --test remote attempt::` 和 `cargo test --locked -p parrot-orchestration-parrot-adapter --test thread attempt::`。宿主须在调用 `handle` 前认证授权，并允许控制消息与业务并发。调用方通过 `on_prepared` 保留票据，`lookup` 只查状态。 〔[T37-04.28](../../docs/progress/evidence/orchestration-actor-attempt-2acb27b6.json)〕

按[计算配置](../../crates/parrot-node/examples/shard-policy.ss)或[静态数据](../../crates/parrot-node/examples/shard-policy.sexp)准备策略。运行 `cargo test --locked -p parrot-node --features scheme --test shard_router shard_policy`，验证解析、配置等价性、非法输入和真实分片安装。 〔[T37-04.27](../../docs/progress/evidence/orchestration-shard-scheme-c4a7df5b.json)〕

从仓库根目录运行 `python3 -B tools/orchestration_handoff.py --case scheme-grant --local-only`。检查五条结果，覆盖提交或查账期间取消、完成，以及读取结果时撤权。双机请按报告构建同版本 Linux 测试程序，运行 `python3 -B tools/orchestration_handoff.py --case scheme-grant --host "$TEST_HOST" --port "$TEST_PORT" --remote-bin "$REMOTE_BIN" --image "$WORKER_IMAGE"`。应输出十轮结果，后五轮交换 `owner` 与 `resolver`，每轮 `after_restart` 与 `resolver` 一致。 〔[T37-09.96](../../docs/progress/evidence/orchestration-scheme-grant-6202635d.json)〕

用同版本含 `postgres-contracts` 的 Linux 测试程序，在隔离的 PostgreSQL 17 环境按报告中的两条命令分别运行。每组应有八个结果，覆盖两个发起端和四种状态。 〔[T37-09.95](../../docs/progress/evidence/orchestration-scheme-recheck-584f5e2d.json)〕

从仓库根目录运行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml during_live_check -- --test-threads=4`。四项测试由第二个客户端在授权期间写入取消或完成结果。业务提交及查账次数均应为零，原终态保持不变，撤权后应返回 `Fenced`。准备隔离 PostgreSQL 17 环境后运行 `python3 -B tools/orchestration_scheme_mtls.py --local-only`，复验挂起、恢复、撤权和重新授权。 〔[T37-09.94](../../docs/progress/evidence/orchestration-scheme-callback-452db98f.json)〕

运行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml late_grant_does_not_authorize`。两项测试各注入 5.1 秒延迟，检查重启前后仍为挂起且无二次派发。 〔[T37-09.159](../../docs/progress/evidence/orchestration-scheme-grant-timeout-92a6122a.json)〕

独立集群模式沿用下节的 PostgreSQL 17 工具和双机参数。启动两个临时主库，其中一个配置物理备库。只在本轮初始化的测试库安装插入触发器。 〔[T37-09.93](../../docs/progress/evidence/orchestration-scheme-commit-88348316.json)〕

```sh
export PATH="$(pg_config --bindir):$PATH"
python3 -B tools/orchestration_scheme_failover.py --local-only --interrupt-commit
python3 -B tools/orchestration_scheme_failover.py --interrupt-commit \
  --host "$TEST_HOST" --port "$TEST_PORT" --remote-bin "$REMOTE_BIN" \
  --image "$TEST_IMAGE" --standby-image postgres:17
```

检查每轮的 `blocked_write=SyncRep`、`outcome=Unknown` 及 `old_primary_stopped=true`。下表的两列事件数来自 `events_before_reconciliation` 和 `final.events`，合并统计两个数据库。Journal 场景多一条竞争者失去领取权的 `lost` 事件，只有 `effect` 计入业务笔数。

| 场景 | 对账前 | 对账后 | 业务笔数 | 恢复结果 |
| --- | ---: | ---: | ---: | --- |
| business-before | 5 | 5 | 0 | 保留原领取和 Pending |
| business-after | 6 | 7 | 1 | 从回执补终态，恢复 `2/3` |
| journal-before | 7 | 8 | 1 | 从回执补终态，恢复 `2/3` |
| journal-after | 8 | 8 | 1 | 直接读回 `2/3` |

`before` 表示目标事务未送达备库，`after` 表示已写入备库 WAL 但尚未回放。两者都在确认返回前停止原主库。

在非 root 账号下使用 PostgreSQL 17 的 `pg_ctl`、`initdb`、`pg_basebackup` 和 `psql`。本机命令创建临时主备库。双机命令需要远端预置 PostgreSQL 17 镜像、与当前提交一致的 Linux 测试程序和支持 Unix socket 转发的 SSH。 〔[T37-09.92](../../docs/progress/evidence/orchestration-scheme-replica-564e19e4.json)〕

```sh
export PATH="$(pg_config --bindir):$PATH"
python3 -B tools/orchestration_scheme_failover.py --local-only
python3 -B tools/orchestration_scheme_failover.py \
  --host "$TEST_HOST" --port "$TEST_PORT" --remote-bin "$REMOTE_BIN" \
  --image "$TEST_IMAGE" --standby-image postgres:17
```

双机每轮必须出现 `blocked_write=SyncRep` 和 `old_primary_stopped=true`。领取确认丢失时应有 5 条事件、版本 1 和零笔业务记录。业务落盘后退出时从 6 条增至 7 条，恢复版本 2 和精确数 `2/3`。普通领取与终态确认丢失时前后都应为 7 条，摘要不变。

在仓库根目录执行本机断链测试。双机模式沿用上一组工作者构建和 SSH 参数，两个主机交换角色。 〔[T37-09.91](../../docs/progress/evidence/orchestration-scheme-partition-4e1e737e.json)〕

```sh
python3 -B tools/orchestration_handoff.py --case scheme-partition --local-only
python3 -B tools/orchestration_handoff.py --case scheme-partition \
  --host "$TEST_HOST" --port "$TEST_PORT" --remote-bin "$REMOTE_BIN" \
  --image "$TEST_IMAGE" --cycles 8
```

每轮核对 `service_exit=null`、`offline_checked=true`，且 `denied`、`reconnected` 均大于零。Journal 场景须有一次 `conflicts=1`。只有业务写入前断链应为版本 1、零业务记录，其他三种场景为版本 2、一笔业务记录和精确数 `2/3`。

按上面的命令运行 24 轮。对每一轮服务退出检查 `offline_checked=true`，`service_exit` 为 87 或 88。`business-before` 必须是零业务记录和 Pending。`business-after`、`journal-before`、`journal-after` 均应有一笔业务记录，恢复版本 2 和精确数 `2/3`。 〔[T37-09.90](../../docs/progress/evidence/orchestration-scheme-service-crash-9e4fbce4.json)〕

使用 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --lib reconcile_dispatch` 验证恢复。业务受理时按作用域和操作号保存 `SchemeDispatchReceipt { scope, pending, outcome }`，原始 pending 取自派发回调。恢复时调用 `service.reconcile_dispatch`，回调接收作用域、等待记录和剩余时间。只读查询独立账本，返回 `Ok(Some(receipt))` 或 `Ok(None)`。重复查账不得触发扣款或退款。检查 `integration/parrot-scheme-rust-orchestration/src/durable/federation/live/restart/dispatch.rs` 的 `reconcile` 及同目录 `settlement.rs`。双机复现使用上面的 24 轮命令，原验收收据记录的是当时的 12 轮。 〔[T37-09.89](../../docs/progress/evidence/orchestration-scheme-reconcile-f30656a5.json)〕

运行 `cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --lib dispatch_once`。双进程场景检查一次业务落盘和新 VM 恢复。回执丢失场景检查回调零次及重启后拒绝再次领取。

**交叉检查与原生运行** 〔[T37-09.86](../../docs/progress/evidence/orchestration-windows-consumers-2bc5a5a2.json)〕

在安装了 Zig、Rust 和 file 的 macOS 或 Linux 机器上执行以下命令。脚本逐一检查六组工作区目标和六个独立工程，输出 Windows C 对象的类型。最后一行会在当前宿主执行真实 C 回调。

```sh
rustup target add x86_64-pc-windows-gnu
tools/orchestration_windows_cross.sh
sh integration/parrot-scheme-rust-orchestration/native/check.sh
```

Windows 原生测试在 Git Bash 中运行 `CC=clang sh integration/parrot-scheme-rust-orchestration/native/check.sh`。预期程序输出 `native Scheme ABI v2 passed`，退出码为零。交叉检查只有编译证据，未覆盖 DLL 装载与线程行为。

运行重启与故障注入专项。 〔[T37-09.85](../../docs/progress/evidence/orchestration-scheme-route-b9d4ccad.json)〕

```sh
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --all-targets durable::federation::live::restart::
```

观察 `restart/faults.rs` 的两个用例。第一个延迟首次读取，让另一宿主先写登记并创建等待。相同记录成功，不同代次返回 Fenced。第二个在写入完成后丢弃回复或撤销授权。两者都先返回 Unknown。重启后只允许仍有授权的宿主恢复，原等待流仍为空。另一个进程用例先显式创建等待，再让两个服务竞争完成和取消。重启后读取唯一终态。

在仓库根目录执行独立工程的 TCP 与 VM 测试。 〔[T37-09.84](../../docs/progress/evidence/orchestration-scheme-live-1794ee7a.json)〕

```sh
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --all-targets durable::federation::live:: -- --nocapture
```

1. 先以未发布的策略创建挂起记录，应被拒绝。发布正确租户的策略后重试，完成与取消只能有一个提交成功。
2. 撤销授权并发布新的策略版本。用旧记录恢复，VM 仍挂起，持久记录保持原有终态。
3. 验证错误过程、过期、显式拒绝、委托超限均被拒。去掉取消权限后仍可按完成权限写入并从新 VM 恢复精确值。
4. 注入读期间修订变化和写后授权源不可用。读取拒绝返回数据，写后返回 Unknown，日志中仍能核对已提交的唯一结果。

### 注册 Scheme 内存过程

的外部消费者由宿主提供 `pricing` 第一版。过程读入字符串并追加 `-priced`。发布脚本的请求值是宿主计算的源码摘要。下面两段代码分别交给具有注册和部署权限的脚本执行。 〔[T37-09.82](../../docs/progress/evidence/orchestration-scheme-register-6f4bf14d.json)〕

```scheme
(import (rnrs) (parrot component) (parrot actor))
(component-call "node.register/v1" (list "pricing" 1 (request)))
```

```scheme
(import (rnrs) (parrot component) (parrot actor))
(component-call "graph.deploy/v1"
  '("orders" 1 (("first" ("pricing" 1)) ("second" ("pricing" 1)))
    (("first" "second"))))
```

```sh
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --lib memory_procedure_ -- --nocapture
```

输入 `item` 应得到 `item-priced-priced`。只有部署权限的脚本不能注册节点。错误摘要、越权能力、未注册的版本、已关闭的过程宿主和目录超限都被拒绝。子进程退出后，父进程先尝试篡改源码并确认失败，再用原过程重新打开目录并执行新订单。

### 从 Scheme 组装订单图

使用宿主授权的 `billing` 和 `invoice`。共享邮箱先返回 `approved-1`，专用邮箱也从 `approved-1` 开始。关停专用实例后，共享邮箱继续返回 `approved-2`。尝试传入执行器名、系统 ID 或任意地址会被拒绝。不同发布标识无法重开原目录。用相同策略重建后仍能查到已完成的专用订单，处理次数保持一次。 〔[T37-09.79](../../docs/progress/evidence/orchestration-scheme-managed-2b6d1ef8.json)〕

第一条命令覆盖拒绝新请求、宽限期内完成和超时 Unknown。第二条命令通过外部 Scheme 工程验证建图、停机和目录重建。

```sh
cargo test --locked -p parrot-orchestration-parrot-adapter --features remote --test thread managed::
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --lib scheme_binds_shared
```

外部工程提供 `agent` 和 `decision` 两个授权节点。下面的脚本创建新节点并声明条件边。

```scheme
(import (rnrs) (parrot actor) (parrot component))
(component-call "graph.deploy/v1"
  (list "checkout" 1 '(("extract" "agent") ("review" "decision"))
        '(("extract" "review" "exists"))))
```

```sh
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --lib scheme_composes_and_runs
```

输入 `paid` 后查询得到 `approved`。重复部署后仍能查询原运行，Agent 只执行一次。
非法环、未知节点、越权调用、跨租户查询和同版本替换被拒绝。

### 用同一个 Scheme 订单结构执行审批与决策

```sh
cargo test --locked --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --lib schemas::
```

订单定义为 `(record (prices (list integer)) (paid bool))`。整数价格通过，字符串价格被拒绝。
在决策表用例中，错误类型的缓存结果触发重新求值。策略发布与审计摘要应一致，退役后新绑定失败，
已部署快照仍能完成订单。

### 检查 Agent 外部调用预算

```sh
cargo test --locked -p parrot-agent-runtime --test runner provider_budget_stops_second_dispatch
cargo test --locked -p parrot-agent-mcp --test session mcp_retry_needs
cargo test --locked -p parrot-orchestration-agent-adapter --test application_stack agent_usage_is_scoped
```

普通和 Journal 执行时，限额一次的图只能向模拟 Provider 发送一次。MCP 首次断线后，只有还剩一次
额度才允许重试。父检查点测试用并发的两个不同限额验证余额隔离，成功分支计两次、16 字节和 100 微单位成本。

## 引擎压力测试合同

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/ENGINE_STRESS_CONTRACT.md)。

本页描述当前 Rust 双引擎测试的判据。`ENGINE_STRESS_REPORT.md` 是历史实验记录；其中旧吞吐、倍数、FIFO 与利用率结论不能作为当前版本的验收结果。

### 执行入口

日常功能回归（包括真实 handler 进入后的超时、报告失败传播和统计边界）：

```sh
cargo test --locked -p parrot-actor --test engine_stress_actix --test engine_stress_thread --test test_stress_measurement_contract
```

完整固定工作量实验（需要数分钟，具体取决于硬件；两个引擎顺序运行）：

```sh
cargo test --locked --release -p parrot-actor --test engine_stress_actix --test engine_stress_thread -- --ignored --nocapture --test-threads=1
```

两个 full suite 默认 ignored，因为包含 2 万 actor、50 万请求、8 个 57.2G 迭代任务、30G 迭代连续／分片计算、5 轮千 actor 创建关闭等实验。编译、日常回归或单独一个引擎通过均不等于完整压力实验通过。每个场景的 `correctness=false` 必须让最终测试失败，空报告也失败；异步任务错误、回复错误和系统关闭错误不能被打印后忽略。工作负载返回错误或断言 panic 后，套件仍先执行系统关闭。

### 测量口径

- `send` 和 `send_with_timeout` 是等待回复的请求；`None` 表示无显式期限的请求，并不表示纯投递；本次同时修复了 Actix 动态引用错误继承 context 默认 ask 超时的问题。原来的 `tell-echo-100k`、`flood-500k-tell` 和 `self-chain-ask-tell-20k` 已按真实请求语义更名。纯投递 FIFO／背压由专门的契约测试验证；本实验不能代替它们。
- 并发 producer 的启动顺序不能证明邮箱 FIFO。`mixed-same-actor-backlog-probe` 等长 handler 进入门闩后，用 `deliver` 的成功回执证明短探针已经入队，然后释放长计算。其往返包含真实等待长工作的时间；6 个中任务和 4000 个短任务在探针准入后启动，不能宣称它们全部排在探针之前。
- 真实 actor 内超时使用显式进入回执与释放门闩，收到超时后才释放阻塞 handler。硬件执行 50M 迭代的快慢不应决定超时测试是否成立。
- M1 中每个备用 actor 最多有一个未完成的中任务，两引擎采用同样的提交方式。业务返回值不得混入延迟样本。长工作负载使用显式 1800 秒请求期限（包含排队）；它是实验失败上限，不是性能目标。
- 连续与分片计算执行相同递推式和全局迭代序号，结果必须相等。两个短探针均在对应长 handler 确认进入、门闩仍关闭时通过 `deliver` 准入。释放后验证计算窗口起点不早于准入、探针 handler 执行时刻不早于长计算结束。取消未释放的工作只释放门闩并跳过计算，actor 仍可响应。`yield_now` 让出执行线程，不会让同一个 actor 重入；同 actor 的下一条消息仍需等待当前消息完成。
- 没有延迟采样的场景输出 `n/a` 和样本数 0；零时长的功能检查不输出虚构吞吐。吞吐分母包含所声称完成的工作，例如大量 actor 场景包含创建及回复验证，另外记录单独创建耗时。
- 移除以某台 Apple Silicon 的固定 `BURN_RATE` 推导 CPU 利用率的输出。迭代数与墙钟时间不是实际 CPU 时间；真实利用率需另行采集进程／线程资源数据。

当前实验仍是固定工作量的单次开发机实验。它没有隔离机器噪声，没有多轮置信区间，也没有重新验证 Akka、Erlang、Ray 或原生 Actix 的同等协议、调度、工作量和配置。不得由此发布跨语言排名或“世界级性能”的结论。

饥饿场景在真正执行重计算的 handler 内记录开始、结束时刻，探针则记录请求发出与返回时刻。先收到首个探针的真实回复，再采集 150ms 基线；不以固定 sleep 推断采样任务已经启动。CPU 区间中的吞吐只统计半开区间 `[start, end)` 内发生的完成事件，分母使用同一个 handler 实测区间。

延迟统计纳入与 CPU 区间具有正长度交集的完整请求往返，包括横跨整个 CPU 区间、结束后才返回的请求。它表示重叠请求的完整往返时间，不是只发生在 CPU 区间内的服务时间。基线收集完成时刻不晚于 CPU 开始的请求；边界时刻的完成事件可能同时属于基线及吞吐计数，但没有正长度交集的请求不会算入重叠延迟。

窗口内零完成是合法的性能结果；没有延迟样本时仍显示 n/a。实验应传播真实请求失败／超时、错误回复、任务失败和关闭失败，不使用“期间必须至少完成一条”作为正确性判据。重计算和探针均使用显式 1800 秒请求期限，不以 actor 默认 ask 超时截断慢探针。

### 精确结果、生命周期与报告（第232批）

CPU 的连续／分片／混合／慢消费者路径逐项核对数值和类型；预期值在创建 actor 系统、开始场景计时前由独立参考实现生成，并有字面向量验证。参考模块由根测试与原生 Actix 基准共享（`bench/actix-bench/src/oracle.rs`），不调用被测 `burn_cpu`。异步 IO 真实等待后返回请求值，日常测试使用 42 避免硬编码 1 被误判正确。回复收到立即记录完成时刻，随后验证数值。

每个阶段保存全部 actor 引用并显式 stop，随后验证 is_alive=false 及所有构造 owner 的真实 Drop；即使单个 stop 失败也继续处理其它成员。E4 的 5 轮各 1000 actor 清理不再用 sleep 代替析构证明；统计单位是 5050 个生命周期操作（5000 stop 调用和 50 echo），不冒充 5050 条业务消息。caller 地址仍存活时也必须完成 actor 退休。

两个完整套件各有 20 个场景，保持原固定工作量。报告仅在场景、生命周期和系统关闭成功后保存，写入错误使测试失败。`PARROT_STRESS_REPORT` 可设置单次报告路径；未设置时仍写 `/tmp/parrot_bench_actix.md` 或 `/tmp/parrot_bench_thread.md`。报告保留每行解释、统计单位和运行元数据；复现实验还应保存源码哈希、编译器与主机信息。短契约在 debug/release CI 运行；完整重负载是独立手动实验。每阶段 actor 清理不等同于每阶段重建整个系统／线程池，原生基准每阶段 join Arbiter 的成本边界不同，仍不能逐行相减计算封装开销。

## 性能样本与方法

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/A5_PERFORMANCE.md)。

2026-12-15 晚，R37 整仓 Release 程序在同一台 i9-14900KF 的两组四核上交替执行。性能核 6 次近期门槛全部通过，中位数为 75,999 次注册/秒，能效核 6 次全部失败，中位数 42,085 次/秒。独立执行 300,000 次门槛分别得到 75,732.714 和 41,917.708，两次均退出 101。每轮串行注册 20,000 个 actor，随后逐一核对 40,000 条回复、20,000 次退休和 facade 关闭。性能核原目标样本约为每次 13.20 微秒，需接近 3.96 倍吞吐才到原标准。既往分段测量中，提交到执行和回执恢复两段合计已用约 4.55 微秒，超过每次 3.33 微秒的总预算。**短期无法承诺原目标**。保持原独立门禁和近期参考机门槛。不能把并发或批量创建算作单调用串行注册的改善。[完整测量、失败记录及边界](../../docs/review/independent-2026-10-08/runtime-measures-20261215/README.md)

2026-12-15，在同一份 Linux Release 二进制上交替绑定四个性能核和四个能效核，每组各测 6 次。20,000 个根 actor 串行注册，性能核中位数为每秒 71,239 次，6 次都超过近期 50,000 次门槛。能效核中位数为每秒 41,040 次，6 次都未通过。原目标专项分别为 77,120 和 39,834 次，均退出 101。每轮验证 40,000 条回复、20,000 个 actor 退休和 facade 关闭。性能核专项仍需约 3.89 倍吞吐才达到每秒 300,000 次。短期无法承诺原目标，近期结论仅适用于参考性能核。详见[完整工作量复测](../../docs/review/independent-2026-10-08/host-gates-20261215/README.md)。

2026-12-09，20,000 个根 actor 注册后，四组分配器对照的配对中位数减少 60,010 个存活分配块及约 2.59 MiB 请求内存。性能核和能效核的峰值 RSS 中位数分别下降 3.11 和 3.09 MiB。 性能核候选八组注册速率中位数为每秒 79,532 次，能效核为 42,589 次。原目标专项最快为每秒 81,294 次。完整进程用时中位数在两组 CPU 均略有上升。[邮箱内存与生命周期](../../docs/review/independent-2026-10-08/a5-mailbox-lifecycle-20261209/README.md)

2026-12-09，按父级归属分配发布与终止通知通道。wc-pc 固定四个性能核，20,000 个根 actor 的八组对照中，峰值 RSS 中位数从 169.9 降至 156.1 MiB。配对吞吐比中位数提高 2.58%，候选八次均超过每秒 50,000 次。 原目标专项为每秒 79,924 次，退出 101。短期仍无法承诺每秒 300,000 次。[Linux 对照](../../docs/review/independent-2026-10-08/a5-root-parent-receipts-20261209/README.md)

2026-12-08，wc-pc 上同一二进制六组交替测量：四个独立性能核为 70,668–76,687 次/秒，六次通过近期 50,000 门槛；四个能效核为 36,090–39,784 次/秒，六次未通过。独立的原门槛分别测得 74,741 和 39,259 次/秒，均返回 101。另用此前相同的插桩程序验证，提交与回执恢复两个区间在性能核合计约 4.55 微秒，已经超过原目标的 3.33 微秒总预算。近期门槛可在参考性能核重现，短期没有足够证据承诺 300,000。[运行条件和全部日志](../../docs/review/independent-2026-10-08/placement-and-full-suites-20261208/README.md)

2026-12-08，在 Linux 参考机 `wc-pc` 的 CPU 24–27 上，Release 保留版本六次正式测得 40,923–41,644 次注册/秒，近期门槛 50,000 六次均失败。独立的 300,000 门槛实测为 40,731.997，进程以 101 退出。每次均核对 40,000 条回复、20,000 个 actor 退役以及 facade 退役。候选改动复用创建输入，并在无需配置时直接提交。六组交替对照仅四组更快，组内吞吐比中位数为 1.01023，低于事先约定的五组更快且中位数至少 1.02，因此已撤下。按本次最快样本，近期目标需再提高约 20%，原目标需约 7.2 倍。此前不同 CPU 布局出现过超过 50,000 的样本，当前的测量不足以将跨批次差异归因于代码，也不足以承诺短期达到 300,000。[测量方案与运行日志](../../docs/review/independent-2026-10-08/creation-notification-20261208/README.md)

2026-12-05，`wc-pc` 以相同的 13 次方案复测 Release 默认配置。两 P 核 SMT 的四个正式样本为 61,874–65,062 次注册/秒，四独立 P 核为 71,883–75,864 次注册/秒。未绑核诊断为 58,843 次/秒。八个正式样本都超过近期门槛 50,000。两次 300,000 门槛实测分别为 64,310 和 69,511 次/秒，均以 101 退出。每次执行完 20,000 个 actor 的注册与退休，并核对 40,000 条回复。

最快正式样本约为每次串行注册 13.2 微秒，原目标要求低于 3.34 微秒。当前仍需约 3.95 倍吞吐，现有测量不足以承诺短期达成。维持近期参考机门槛及独立的原目标失败记录。机器继续运行其他服务，CPU 亲和性和每次宿主负载均随原始日志记录。[全部样本与执行条件](../../docs/review/independent-2026-10-08/matrix-a5-20261205/README.md)

2026-11-27，主仓 `1817336` 在原 Linux 参考机的 Release 默认构建完成了预定的 13 次调用。两 P 核 SMT 的四次正式样本为 64155.925–65908.510 次注册/秒，四独立 P 核为 73713.944–76934.067。八次都超过近期参考机门槛 50000。未绑核单次为 43890.860，低于该门槛。两次原目标样本分别为 66296.743、73490.789，断言均如实失败。每次串行注册 20000 个 actor，计时后逐个验证共 40000 条回复及全部退休。该指标衡量注册吞吐，消息吞吐需要另测。

即使以最快正式样本计算，达到 300000 仍需约 3.9 倍吞吐。当前数据不足以承诺短期达成。下一步在相同 CPU 布局和负载下分解注册路径的耗时，并配对复测；旧批次较高的数值也需要同机交错对照后才能归因。[固定方案](../../docs/review/independent-2026-10-08/core-after-handoff-20261126/A5.md) · [13 次原始结果](../../docs/review/independent-2026-10-08/core-after-handoff-20261126/a5-results/measurement.json)

2026-11-15 当前固定源码补测：2585 项选中输入、2921 项 Linux 就绪输入，默认
feature Release。两 P 核 SMT 正式四次为 85043.277–86912.975/s，四独立 P 核
正式四次为 100080.546–101492.760/s；未绑核诊断为 78744.795/s。近期 50000/s
门槛均通过，原 300000/s stretch 两次仍真实失败，M4 七次配对比中位数为
1.186–1.263，全部未达到 <=1.15。全部调用保留原工作量、精确回复和真实退休，
没有修改生产代码、门槛或增加试跑挑选结果。首轮清点器漏算模块测试的失败记录及
原六阶段复用接续均保留。共享宿主及不同亲和性单列，不作优化收益、长期或跨平台
认证。固定方案、全部样本和独立审计见[PERF02](../../docs/review/independent-2026-10-08/current-performance-20261115/README.md)。
本段在测量完成后补入；实测清单绑定补入之前的文档字节，生产与测试字节相同。

2026-11-10 当前2071输入重测：默认特性release，CPU4-7正式四次为85329.055、82635.710、82455.146、82475.354/s；四独立P核CPU2,10,12,14为89071.342、104369.037、95481.999、88400.854/s。两组近期门槛均通过，原stretch分别89243.070及89880.829/s、退出101；未绑核49018.664/s、退出101，不能省略失败。每次均完整验证20000串行注册、40000精确回复和实际退休。CPU4-7是两个物理P核的SMT线程，不是四个独立核；`taskset`只约束调度亲和性，不提供硬件隔离。宿主共享其他服务，本任务未停止无关服务，构建与测量分离。M4全部未通过；小范围通知优化候选也因未达到预先声明的收益条件被拒绝，生产源码已恢复。方案、完整样本和边界见[本轮记录](../../docs/review/independent-2026-10-08/runtime-perf-20261110/README.md)。近期门槛、30万长期目标与世界级发布验收仍分别判断。

上述原生测量属于保留六项测试之前的冻结源码及原二进制。最终仅增加生命周期测试，生产字节保持，但两个重建二进制SHA不同；最终普通功能已另验，没有再次原生性能测量，不能冒称最终制品的新性能认证。

2026-10-21 起，A5 的近期参考机门槛为 **严格超过 50000 次注册/秒**；历史的 **严格超过 300000 次/秒**保留为长期目标。该调整根据项目所有者的明确要求，在测量与分析后进行。通过近期门槛不能表述为达到原来的 30 万目标，更不代表完整项目达到世界级水平。

2026-11-06 Linux 受控复核补充：当时源码在服务器未绑核、后台运行 Docker/K3s/Flink 时的一次 release 样本为 **38010.187/s**，完整业务回复和退休仍通过，但近期门槛正确返回失败；同一源码和二进制固定到当时观察为空闲的 CPU 4-7 后，四次样本为 **89917.563、87872.677、90294.145、88882.220/s**，均完成 20000 actor、40000 条精确回复和完整退休并通过近期门槛。固定 CPU 的原始 300000/s stretch 样本为 **84505.081/s**，真实退出 101。该结果说明 A5 对宿主调度和后台负载敏感，不能把未绑核失败隐藏为通过，也不能把受控 Linux 样本扩展成跨平台或长期稳定性认证。复核应暂停本任务的并行构建/测试，经资源所有者协调后减少其他负载，记录实际核心/SMT拓扑及残余负载，再使用 `taskset -c <affinity-cpus>`；不得自行停止无关服务。亲和性不代表硬件隔离，仍须保留未绑核和绑核原始日志；当前门槛不因这组样本上调或下调。

Batch448（2026-10-22）在原 Apple M5 Pro 参考机上重新构建当前源码（Batch447 运行时），按运行前固定计划执行 2 次预热和 4 次正式近期门禁，六次均通过。正式结果为 60443.428、58635.551、59501.290、59307.056 次/秒；含预热范围为 55231.944–60443.428。每次均验证 20000 个 actor、40000 条精确回复及 actor/system/facade 实际退休。本轮固定样本通过不构成长期稳定性保证，也不抹掉此前失败。原 300000/s 长期目标单独执行，结果 59817.773/s、退出 101，仍未达到；本次没有再次调整标准。M4 原 1.15 门槛也仍未通过，一次性回复通道候选因未满足预声明采用条件而回退。详见 [Batch448 当前性能验证](../../docs/review/independent-2026-10-08/performance-acceptance-448/VERIFICATION.md)。

截至 Batch419，本轮固定计划中的 22 个近期门槛样本（修改前基线14个、候选8个）均超过 50000/s；这表明本轮参考机验收通过，不抹掉 Batch404 同工作量 44940.353/s 的历史失败，也不构成长期稳定性保证。原 300000/s 仍未达到。以下 Batch402 的改标依据保留为历史测量，后续结果应连同失败一起阅读。

Batch419 消除了注册引用构造后立即被替换的临时地址/停止状态，并避免 pending reference 的 Box→Arc 转换。固定 ABBA 配对中，六个正式候选为 56980.625–59901.417/s；注册耗时比中位数为 0.987164（约下降 1.3%），其中一组反而增加约 2.7%。样本少且后台负载未隔离，不能据此承诺稳定或因果收益。原串行注册、观察分配、40000 条精确回复及完整退休断言均未修改，阻塞发布和失败析构隔离仍保留。完成正确性验证后，候选原目标单次验收为55934.655/s，真实退出101。完整数据见 [Batch419 记录](../../docs/review/independent-2026-10-08/registration-margin-419/VERIFICATION.md)。

推荐使用有用例存在性检查的统一入口：

```sh
CARGO_BUILD_JOBS=2 make check-a5-perf
CARGO_BUILD_JOBS=2 make check-a5-stretch
CARGO_BUILD_JOBS=2 make check-thread-perf
```

前两项分别执行近期门槛和原始长期目标；第三项运行 Thread 验收集合，包括 A1 隔离门槛及近期 A5，只排除 A5 stretch。CI 与 `MODE=full` 共用第三项；`MODE=stress` 同样把 stretch 留给显式入口。三个入口都会先确认必需测试存在，空选择会失败。原 300000 断言保留，未达到时独立入口继续返回非零；近期集合通过不等于原目标达标。

release 验收/压力用例默认串行执行，避免在同一测试进程中并发测量不同工作量；`N` 仍可显式覆盖，性能测量应保持 `N=1`。`MODE=full` 的通用 release 阶段也透传 `CRATE` 和 `FEATURE`；独立参考机性能入口使用默认 feature。M4、Ray 和其他性能门槛不会随本次接线调整而改变。

两个测试仍共用同一个工作量入口，下面是直接 Cargo 调用：

```sh
CARGO_BUILD_JOBS=2 cargo test --locked --release -p parrot-actor --test test_thread_advantages a5_herd_spawn_throughput_thread -- --ignored --exact --nocapture
CARGO_BUILD_JOBS=2 cargo test --locked --release -p parrot-actor --test test_thread_advantages a5_herd_spawn_throughput_thread_stretch -- --ignored --exact --nocapture
```

第一项执行近期 50000 门槛，第二项执行原 300000 目标；输出包含 `target`、`limit_exclusive`、`original_limit_exclusive` 和 `original_target_met`。两个测试保持显式 ignored，要求 release 构建。执行时应将编译与测量分开，并暂停同机的其他项目测试；保留全部样本及失败退出码。

计时仍覆盖默认 Thread 引擎下的 20000 次串行 `spawn_at(...).await` 和原有逐 actor 观察对象分配，Tokio runtime 固定 4 workers。随后必须验证所有 returned/resolved 引用、40000 条精确 identity/value 回复、每个 actor 初始化一次、处理两次、析构一次；逐个显式停止并检查结果，确认所有引用退休、registry 为空、system 与 facade 完成关闭。注册不改成并发或批量提交，初始化失败、错误回复、退休失败也不会被吞掉。完整契约见 [测试源码](../../crates/parrot/tests/test_thread_advantages.rs) 与 [工作量及反例](../../crates/parrot/tests/spawn_contracts/mod.rs)。

新门槛以 Apple M5 Pro、15 核、24 GiB、macOS 26.7.1、rustc 1.98.1 的当前完整工作量为依据。身份优化候选六次测量（含预热）为 52974–59406/s，四个正式样本为 57547–59406/s；50000 比正式最慢样本低约 13.1%，比含预热的最慢样本低约 5.6%。这些差额不是统计置信区间或长期稳定性保证。该宿主未认证硬件隔离，不能将这个数值作为任意硬件、任意负载上的通用承诺；其他平台需要独立建立并公开基线。

改标后的独立实测保留两次预热与四次正式运行，六次均超过 50000。正式结果为 57102、56800、57681、53813/s，波动也完整保留；单独执行原 300000 目标得到 59126/s，真实退出码为 101。每次均先完成 40000 条回复核对与全部退休，输出 `original_target_met=false`。近期门槛通过，原长期目标未达到。

短期不能承诺用局部修改达到 300000/s。它要求每次串行注册不足约 3.33 微秒；Batch402 保存的插桩诊断样本中，阻塞提交到首次执行约 3.4 微秒，成功回执发送到调用方恢复约 5.3 微秒，内部发布约 3.4 微秒。它们是阶段壁钟，并非纯 CPU 时间或不可突破的物理下界，但说明必须改变主要调用路径才能接近原预算。同步发布的失败分支可能执行任意 actor/parent/policy 析构，不能直接移入 async 线程来隐藏交接成本。进一步重构须保留容量、取消、截止期、调度失败回滚、唯一回执及实际退休语义。

Batch402 的实际优化是 `DeathWatch` 首次观察时才生成 UUID，并通过共享的 `OnceLock` 固定逻辑 owner 身份。保留原 UUID v4 随机源，不引入线程缓存随机数或改变跨进程随机策略。并发读取、clone、暂停/恢复、关闭和订阅清理保持原契约。四组配对的注册耗时降低约 6.3%–9.6%；完整进程耗时变化约 −2.0% 到 +3.6%。这不能说明所有生命周期阶段都更快，完整工作量也可能付出延迟初始化成本。

原始日志、测量前方案、失败门禁、新标准实测及验证范围见 [Batch402 记录](../../docs/review/independent-2026-10-08/registration-profile-402/VERIFICATION.md)。M4、Ray、分布式能力、资源上限与平台/发布验证不会因 A5 改标自动通过。

## 性能对比的前提

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/PERF_BASELINE.md)。

> **2026-10-22 复核：本文以下数字是 2026-10-03/04 的历史记录，不是当前版本验收。**
> M4 的旧计时用例未验证全部回复、两侧业务不同、TELL 未证明处理完成，且
> debug 中额外执行的 Get 在 release 消失，因此不能用旧比值认定性能收益或归因。
> 现已修正 `crates/parrot/tests/test_m4_typed.rs` 的逐条回复、同协议累加、最终状态
> 及退休检查；它的顺序计时仍仅为观察。独立 M4 门禁保持配对延迟比 ≤1.15。
> A5 当前门槛为严格 >50000/s，原 >300000/s 为独立 stretch；本轮实际 Linux
> 样本尚未证明 A5 稳定达标，M4 两次基线均失败。原始失败、候选比较与验证范围
> 见 [Batch442](../../docs/review/independent-2026-10-08/release-gates-442/VERIFICATION.md)。

> 数据源：`parrot/tests/stress_baseline.rs`（release 模式，`cargo test --release -p parrot --test stress_baseline -- --nocapture`）
> 机器：Apple M5 Pro（15 逻辑核，P 核 5）/ 2026-10-03
> 原用途：M2/M4/M5 改造的历史对照。环境、断言和实现此后已有变化，不将本表作为当前性能保证。

| 指标 | M0 基线 | M2 后 | 变化 |
|------|------|------|------|
| ask 往返 p50 | 24 µs | 24 µs | 持平 ✓ |
| ask 往返 p99 | 63 µs | 63 µs | 持平 ✓ |
| ask 吞吐 | ≈41,667 ask/s | ≈41,667 ask/s | 持平 ✓ |
| tell 入队吞吐 | 366,551 msg/s | 376,978 msg/s | +2.8% ✓ |

（ask 数字为 10,000 次串行 ask 的 BoxedMessage 擦除路径统计；tell 为 100k `send_msg` + ask 屏障 drain。）

**M2 落地说明**：双车道 `SchedulingQueue`（High 严格优先）、`MpscMailbox` 邮箱内 High 车道（pop 先排空）、worker re-queue/wake-hook 按邮箱内容分车道、reduction 预算（多 actor 竞争时让出并重置，单 actor 无自让churn）、死亡通知 High+Block 不可丢。公平性验证：慢 actor（2ms/条 × 500 积压）下快 actor ask p99 < 500ms（`test_m2_scheduling.rs`）。

### 历史问题记录（M0 分诊，不能外推到当前）

- 早期 a1/a5 按 release 标定，并曾记录一次 release 5/5 通过。该观察不能证明后续失败均由环境造成；当前必须分别检查正确性、实际工作量与性能门槛。
- 早期 workspace 记录为两个 ignored。当前测试集合及显式门禁已扩展，最新范围以对应批次的原始日志和目标汇总为准。

### 后续里程碑对照计划

| 里程碑 | 预期影响 |
|--------|---------|
| M2 调度（双车道+预算） | ✅ 已完成：ask/tell 持平或微升；公平性/插队指标新增（见 test_m2_scheduling） |
| M4 静态轨 | 类型化路径已实现；性能验收仍开放，不能由下方历史观察判定完成 |
| M5 单块信封 | 动态轨 ask 每消息分配 2→1 次，p50 预期小幅改善；tell 吞吐不倒退 |

### M5 单块信封实测（2026-10-03）

数据源：`parrot/tests/stress_baseline.rs`（release，同机）+ `test_m5_single_alloc.rs`。

| 指标 | M0 基线 | M2 后 | M5 后 | 变化 |
|------|------|------|------|------|
| ask 往返 p50 | 24 µs | 24 µs | 24 µs | 持平 ✓ |
| ask 往返 p99 | 63 µs | 63 µs | 61 µs | -3% ✓ |
| tell 入队吞吐 | 366,551 | 376,978 | 369,691 | 持平 ✓ |
| ask 信封分配（≤16B） | 3 | — | **1**（inline oneshot） | -67% |
| ask 信封分配（>16B） | 3 | — | **2**（payload Box + oneshot） | -33% |

**实现范围（2026-10-23 修正）**：当前 Thread 邮箱使用安全的 `AskEnvelope` /
`AskPayload`，按值入队可避免额外的信封装箱。`ask_inline` 仅支持显式实现
`InlineMsg` 的类型，并非任意不超过16字节的用户消息都会自动内联。
上表是历史构造/计时观察，不能把构造时分配数当成完整 actor ASK 的分配成本。

公开的独立工具 `SingleAllocEnvelope` 尚未接入该邮箱。其 `new` 将头和 payload
放入一个分配块；`new_ask` 另分配 oneshot 状态，共两次分配，块内只有 sender
句柄，并返回取消安全的 `ReplyReceiver`。原“inline oneshot 一次分配”的表述不正确，也没有证明此工具相对现有
邮箱减少 ASK 分配。`parrot_envelope_legacy` 兼容路径仍保留。

**验证入口**：`scripts/miri.sh` 通过独立 workspace 导入实际生产源码，运行
原有6项单元测试及与主库共享的7项分配/unwind契约，默认启用 strict provenance
和 Miri 默认泄漏检查；空匹配过滤器明确失败。主库入口为
`test_single_alloc_unwind.rs`，覆盖 payload 析构与 reply waker panic 后的释放、
所有权转移、错误 downcast、过对齐零大小载荷及构造分配数。
`test_m5_single_alloc.rs` 另验证实际邮箱路径；两组不能互相冒充。
历史“miri 6/6”不代表这些新契约或完整性能验收已通过，实际范围以批次回执为准。

### M4 静态类型轨实测（2026-10-03）

历史数据源：`parrot/tests/test_m4_typed.rs::m4_static_vs_dynamic_throughput`（release，同机）。以下数值保留供追溯；旧测试的业务与断言缺陷使其不足以证明同等工作量下的收益。

| 指标 | 静态轨 | 动态轨 | 比值 |
|------|--------|--------|------|
| 串行 ask 往返（N=5k） | 12.2 µs/次 | 11.8 µs/次 | 0.97x（持平） |
| tell 入队吞吐（N=50k） | **8,538,555 msg/s** | 837,360 msg/s | **10.2x** |

**复核后的解释范围**：旧静态 actor 累加，动态 actor 仅 echo；Add 回复未核对，
动态 TELL 错误被忽略，两个计时都没有最终业务状态屏障。因此旧表不能证明
“同语义 ASK 持平”或“完整 TELL 处理快 10.2 倍”，也不能把差异直接归因于分配。
修正版保留每侧 200 次预热、5000 次 ASK、50000 次 TELL，检查每个回复及最终
55200 状态，完成 stop/shutdown；原五秒检查保留。固定先后顺序和共享宿主仍
不支持稳定收益结论。分配、调度或跨线程等待的贡献需要独立测量。

### Ray 对等基线（降级版，2026-10-04）

数据源：`bench/ray-bench/ray_bench.py`（Ray 2.51.2，同机 Apple M5 Pro）。
运行约束：**15 核 / 10GB 内存预算 / 全套 ≤5 分钟**（实测 181.7s，20/20
场景完成，`slow-consumer` 1 项 drain 超时）。Python burn 速率 ~10.2M
iters/s（约为 Rust 的 1/86），CPU 场景迭代数按 86× 缩减保持标称计算
时长对等。Ray actor=OS 进程（~25MB/个）：herd 降至 150 个、spawn-storm
降至 3×100（内存预算内），两处降载在 note 中标注。

**关键数字（vs 双引擎，2026-10-04 空闲机器复测）**：

| 指标 | thread 引擎 | actix 引擎 | Ray（降级版） | Ray 差距 |
|------|------------|-----------|--------------|---------|
| 串行 ask 吞吐 | 81,125/s | 128,272/s | 273/s | **297x / 470x** |
| 串行 ask p50 | ~24µs | ~8µs | 3.6ms | 150x / 450x |
| 并发 ask（8 路） | 505,849/s | 551,512/s | 301/s | **1680x / 1833x** |
| tell 排空（100k） | 82,444/s | 162,336/s | 287/s（5k） | **287x / 565x** |
| CPU 并行（8 actor） | 49,552/s | 49,807/s | 776/s（4 actor） | ~64x |
| 洪泛 tell（500k） | 330,514/s | 369,000/s | 267/s（4k 已积压） | **1238x / 1382x** |
| pingpong RTT | 74,348/s | 146,340/s | 242/s | 307x / 605x |
| actor 创建 | 518,131/s | 305,323/s | 10,384/s（150 个上限） | ~50x（内存受限） |
| 2G 迭代长任务 | ~2.3s | ~2.3s | 1.92s | 持平（纯计算） |
| 饥饿隔离（长任务期间 echo p99） | 0.1ms | 0.1ms | 3.5ms | 35x |
| slow-consumer 40k/5k | 8.2s 排空 | 8.0s 排空 | **90s 未排空 5k** | 固有限制 |

**复核后的解释范围**：这些行混合了不同进程模型、消息量、actor 数量、语言和
计算工作量；缩减迭代以近似运行时间也不证明工作等价。不能据此认证固定倍数优势、
普遍吞吐上限或硬隔离能力。一次 slow-consumer 超时不足以证明 Ray 的固有限制。
原文“每条消息由 GCS 中转”及其瓶颈归因没有该实验的证据支持，撤回该解释。
当前 Ray 对等验收应使用独立固定工作量、结果校验、实际退休及隔离运行的门禁；
本轮未重新执行该验收，以上历史值不能代替它。

## 覆盖率复核

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/COVERAGE.md)。

DEV_09 的三个新增 crate（`parrot-app`、`parrot-abi`、`parrot-wasm`）仍要求各自 **100% 行覆盖率、至少 95% 分支覆盖率**。没有自动采用历史豁免。测试通过、报告生成成功及数字门槛通过是三个不同结果。

`coverage/dev09.txt` 保留早期原始报告；它没有当前源码和命令回执，而且分支总数为 0，不能证明当前覆盖率或分支门槛。旧 `cargo llvm-cov ... --summary` 在当前工具中也无效。历史 HTML 和旧测试数量同样不能代替重新测量。

### 可复现的专项入口

需要固定工具链、对应 LLVM tools 和 `cargo-llvm-cov`。本次实测使用 cargo-llvm-cov 0.9.1、nightly-2026-10-21（rustc 1.101.0-nightly）及其配套 LLVM tools。分支插桩仍为不稳定功能，不能将 stable 的零分支报告当作通过。工具安装示例：

```bash
CARGO_BUILD_JOBS=2 rustup toolchain install nightly-2026-10-21 --profile minimal --component llvm-tools-preview
CARGO_BUILD_JOBS=2 cargo install cargo-llvm-cov --version 0.9.1 --locked
```

以下命令在仓库根目录执行，使用新的独立目录。不要复用变异测试、其它源码工作区或先前运行的原始采样。需要项目测试使用的依赖缓存、原生编译器、JDK、Maven、Erlang/OTP、Python 和 Ray。新签出的源码必须先构建 JVM 网关、Erlang 网关、crawler 的 BEAM 和 JAR。Cargo 的 `--offline` 只限制 Cargo，Maven 仍需要预置依赖或访问其仓库。缺少制品时，部署回滚测试也可能在更早的加载阶段失败。

```bash
set -eu
coverage_run="$(mktemp -d "${TMPDIR:-/tmp}/parrot-coverage.XXXXXXXX")"
make build-crawler-components
export CARGO_BUILD_JOBS=4 CARGO_INCREMENTAL=0 RUST_MIN_STACK=33554432
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
CARGO_LLVM_COV_TARGET_DIR="$coverage_run/target" \
  cargo +nightly-2026-10-21 llvm-cov --locked --offline --no-clean \
  --branch --no-cfg-coverage --no-cfg-coverage-nightly \
  -p parrot-app -p parrot-abi -p parrot-wasm \
  --features parrot-app/wasm,parrot-app/dylib,parrot-app/postgres \
  --lib --bins --tests --no-fail-fast \
  --ignore-filename-regex '/(tests|benches)/' \
  --json --output-path "$coverage_run/report.json" -- --test-threads=2
python3 scripts/check_dev09_coverage.py --report "$coverage_run/report.json"
```

必须先确认采集命令退出 0，再执行数值检查；脚本不认证报告来源。归档实际源码清单/内容摘要（包含未提交和未追踪输入）、Cargo.lock、工具链和工具版本、命令及环境、完整测试日志、二进制、原始 profraw 与报告摘要。Git 提交号和 diff 本身不足以覆盖未追踪源码。分析远端报告时在其冻结源码根目录运行检查，不可把另一个目录的当前源码冒充原测量输入。

检查器固定原始门槛，退出 0 表示**这份报告的数值与源码清单检查通过**，退出 1 表示未达标或缺测，退出 2 表示报告无效或无法读取输入。它按每个 crate 的整数计数计算比例，拒绝重复 JSON 键、非有限数、越界计数与解析到同一文件的重复记录。不得自行挑选一条或相加两份命中数。

每个必测文件至少要有一行计数。单个文件可以没有分支，整个 crate 的分支分母必须大于零。`missing_files` 列出缺失记录，`unmeasured_files` 列出零行记录，`file_gaps` 列出未覆盖的行数和分支数。文件缺失或零行时，该 crate 的两项指标都不能通过，即使已采集的部分显示 100%。

三个只含模块声明和导出的文件、五个 `cfg(test)` 专属模块在 [源码分类清单](../../scripts/dev09_coverage_scope.json) 中明确列出，并绑定文件及必要父模块的 SHA-256。摘要不符时列入 `stale_classifications`，仍在源码树中的文件重新要求测量。调整清单前须复核文件和父模块。含可执行逻辑的 `test_support.rs` 仍在测量范围。单个平台或功能组合不能证明所有条件编译路径。内联在生产文件中的单元测试仍可能计入分母，因此应同时检查具体未覆盖代码。

测试失败、损坏采样或 LLVM 合并失败时，这轮采集不能作为验收报告。可以保留全部输入后用 `--failure-mode all` 单独导出**部分诊断数据**，但不能覆盖原失败、称其完整，或交给数值检查器冒充已成功采集。测试中的文件上限、信号等故障必须在作用域结束时恢复，既保留真实故障断言，也允许退出诊断正常写入。

### 年 12 月 15 日复测

Linux 的 98 个测试程序合计 1,620 项通过，33 项忽略。92 个 Rust 源文件中 8 个有有效分类，84 个必测文件均有行记录。三个包均未达标，数值检查退出 1。

| crate | 必测文件 | 行覆盖 | 分支覆盖 | 未覆盖行 | 未覆盖分支 |
|---|---:|---:|---:|---:|---:|
| parrot-app | 72 | 17,432 / 22,032（79.12%） | 2,125 / 3,485（60.98%） | 4,600 | 1,360 |
| parrot-abi | 4 | 1,193 / 1,257（94.91%） | 151 / 172（87.79%） | 64 | 21 |
| parrot-wasm | 8 | 2,391 / 2,503（95.53%） | 216 / 246（87.80%） | 112 | 30 |

[复核记录](../../docs/review/independent-2026-10-08/coverage-20261215/README.md)包含三轮结果和逐文件缺口。第一轮的同一源文件被 CLI 和库分别编译，重复记录无效。第二轮缺少预构建的网关业务制品，三个测试失败。第三轮才具备数值评估条件。历史版源码、功能组合和分母均不同，不能将百分比差直接归因于测试退化。

### 同日 ABI 单包复测

修复元数据诊断并加入 C 插件回归后，[Linux 单包复测](../../docs/review/independent-2026-10-08/abi-meta-20261215/README.md)得到 1,205 / 1,260 行（95.63%）和 154 / 174 个分支（88.51%）。两项仍未达标。应用包和 Wasm 未随本次变更重跑。

### 历史测量

Batch452 在独立 Linux 容器中执行三个 crate 的分支插桩专项，当时未显式启用 postgres。修复了短写测试未恢复 64 字节 `RLIMIT_FSIZE` 导致退出采样截断的问题，原始失败和损坏采样保留。当时已报告源码的结果如下。

- `parrot-app`：行 8369/9201（90.9575%），分支 885/1120（79.0179%）。
- `parrot-abi`：行 672/725（92.6897%），分支 90/108（83.3333%）。
- `parrot-wasm`：行 926/994（93.1590%），分支 61/74（82.4324%）。

三者均未达到原门槛。该专项不包含 doctest、显式 ignored 门禁、所有功能组合或所有平台；不代表全部工作区、外部语言进程或 Wasm 客体代码的覆盖率。完整工作区测量及逐项缺口修复仍需继续，不能以本专项代替。详见 [Batch452 验证记录](../../docs/review/independent-2026-10-08/coverage-provenance-452/VERIFICATION.md)。

CI 的 `coverage-report-contracts` 只验证检查器能拒绝伪通过数据，名称明确标注不是项目覆盖率验收；当前没有据此宣称覆盖率已成为通过的发布门禁。

## 发布检查

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/R5-RELEASE-GATES.md)。

在 Parrot 根目录运行 `python3 -B scripts/check_r5_release_gates.py --root .`。默认写标准输出。指定 `--output` 时必须是双仓外的新文件。退出 2 表示材料无效或仍有缺口。退出 0 仅代表已登记的验收与裁定通过结构及一致性检查。独立复核人仍需核对日志原件、真实平台、首用者资格和签核身份。工具不会改任务状态或执行发布。

### 输入与顺序

在冻结提交上完成各项验收。按 TASKS 的小步登记独立批次，`current.json` 固定报告 SHA-256。先由复核人作出逐项裁定并登记，再用此命令复查。未签核时可以运行，预期返回 2。报告顶层提供 `id`、`verified_steps` 数组、`passed` 和相同的 `candidate` 对象。任务级验收另需 `verified_task_ids` 与 tracker 中的裁定一致。

| 小步 | 检查 |
|---|---|
| T33-04.01 | 固定 `parrot`、`docs`、`scheme` 完整提交，源码树的 docs 子模块须指向同一文档提交。固定 `workspace_lock`、`bridge_lock`、`vm_lock`、`release_lock` 四个 SHA-256 和 `archives` 的 12 个归档文件名与摘要。复核冻结后源码和文档差异，仅允许进度、任务和执行计划变化 |
| T29-04.03 | 见 [首用实验](../../docs/FIRST-USE.md)。计时起止含时区，按整秒记录。不得重复编号或复用日志。所有人独立完成，至少四人在 600 秒内完成 |
| T33-02.01 | 见 [平台复核](../../docs/MACOS-ACCEPTANCE.md)。两平台的独立消费与适配器各有 8 份原始结果，分别放在 `api`、`scheme` 数组 |
| T35-06.03 | `platforms` 逐平台提供锁、源码、业务结果与场景证据。新宏与旧派生需同时可用 |
| T33-04.03 | 复核 29 项、87 步以及所有递归依赖，含 T25-02、T26-03、T27-03。签核人与责任人分别登记，逐条核对复现命令和报告摘要 |

### 报告字段

每项执行记录均提供 `command`、`exit_code`、`log_sha256` 和 `passed`。保留原始参数数组或完整命令，成功退出码为整数 0。反例记录验证脚本的退出码，原始拒绝码和原因保存在日志内。不得将未执行的组合填成零。平台名使用 `Linux` 或 `Darwin`。

- 冻结报告把上述提交、锁及归档放在 `candidate` 中。另列 `reviewer`、空的 `critical_defects`、`supported_platforms` 数组（Darwin、Linux）及 `protocol_vectors` 执行记录，后者附 `vectors_sha256`。
- 首用报告逐人填写 `participants`。字段为 `id`、`first_use`、`independent`、`language`（zh 或 en）、`started_at`、`ended_at`、`download_seconds`、`compile_seconds`、`net_seconds`、`completed`、`output`、`exit_code`、`blocking_reason` 和 `log_sha256`。无阻塞也要注明。净耗时加下载和初编时间等于总耗时。
- 消费矩阵保留脚本输出的记录和每个测试名，另附执行记录。交叉比对同一消费者的清单、源码和测试集合。回退要恢复原始锁及原始归档。
- R5 包外消费按 12 个发行包的名称、版本与摘要逐一比对。每条记录保留原始 Cargo 参数、Tokio 版本、清单与源文件摘要。Actor 使用固定的 18 个名称，Wire 各组分别执行 1、2、3 项。新宏、旧派生和并用时都应与升级后使用相同的锁和归档。Wire 的特性切换也不能改变锁。版本变动时需同步复核发行清单和 R5 基线。
- 每份回退结果含 `platform`、`candidate`、`old_lock`、`current_lock`、`restored_lock`、`consumer_before`、`consumer_after`、`results`（770、771、770）和 `checks`。锁和消费者均用 SHA-256。每项检查都要有执行记录，键名为 `old_read`、`current_read`、`old_lock_new_package_rejected`、`new_lock_old_package_rejected`、`macro_and_derive_coexist`、`module_upgrade`、`module_rollback`、`old_consumer_unchanged`、`without_vm`、`restored_business`、`retired_grants_rejected` 和 `resources_released`。
- 最终报告列 `owner`、`reviewer` 与以小步编号为键的 `decisions`。每步含 `approved`、`basis`、`reproduce` 和对应报告 `sha256`。签核本身由 tracker 锁定报告摘要，避免自引用。

测试入口为 `python3 -B scripts/tests/test_r5_release_gates.py`。未完成的项目和依赖查看输出中的 `incomplete_steps` 和 `pending_tasks`。拒绝正确仅证明门禁生效。
