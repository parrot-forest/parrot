# API 稳定性与应用迁移

判断应用是否要跟着改，先找跨边界传递的东西。业务代码可能只调用一个稳定门面，却把检查点序列化后存进了自己的表。这类应用升级时最难迁移的是历史数据。相反，应用在独立模块里实现一个实验性后端，只要保持自有接口不变，后续改动往往可以限制在该模块。

## 依赖分级与责任人

|级别|推荐依赖面|升级负责人|最小复验|
|---|---|---|---|
|稳定入口|明确列入 stable 门面的常用类型和调用|业务开发|真实消费者编译、正常返回和关闭|
|锁版可用|Core 图、Runtime 节点与存储契约、Provider API、v2 帧和规则定义|组件维护者|固定依赖、特性开关、错误分支、旧样本|
|实验或慎用|具体执行器装配、远端派发、数据库、原生宿主和概率后端|平台开发|故障恢复、容量、混合版本和撤回演练|
|不要新用|弃用入口、测试工具、旧 Scheme 表示、内部存储布局|存量系统维护者|找到所有旧读取者，先兼容读，再切写，最后移除|

细项用[手册库存](../api/README.md)检索完整路径。同一个名称出现在两个库里时，先比较所属包和接收者类型。路径存在只能证明本次特性组合可见。是否能用于默认安装、是否进入了发行包、是否能用旧版客户端访问，是三个独立的检查项。

## 做一次可撤回的升级

把真实应用锁文件复制到临时消费者工程，先只升级目标包，保存依赖树和编译错误。检查公开结构体字面量、穷举匹配、新增 trait 必需方法和所有权变化。运行一条旧图和一条新图。旧图要带上真实的旧版本标识、旧 Schema 和未确认的等待点。若旧图只能从头启动，说明只验证了新建路径。

随后测试双版本共存。旧工作者读新任务，新工作者恢复旧任务，分别验证无法识别版本时是否在副作用之前拒绝。写入新格式后，尝试用旧版只读打开。如果旧版会覆盖陌生字段，回撤前必须暂停旧写者并执行反向迁移，单纯替换二进制会损坏数据。业务层应保留自己的命令和结果类型，把库的详细错误转成业务可理解的拒绝、等待、需要核查和可终结失败。

## 源码定位与公开成员

按全特性库存列出，成员按名称排序，枚举顺序不代表协议编码。源码行对应 `2a107d01`。表内只列直接公开成员，完整泛型、实现和特性条件以源文件为准。

|定义与位置|字段或枚举分支|固有方法或契约方法|
|---|---|---|
|[`parrot_orchestration_runtime::RunRequest`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L3653) struct L3653|`application_id`、`budget`、`capabilities`、`deadline_unix_ms`、`flow_id`、`flow_version`、`idempotency_key`、`input`、`metadata`、`priority`、`request_id`、`run_id`、`runtime_id`、`tenant_id`、`trace`|—|
|[`parrot_orchestration_runtime::RunCommand`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L3698) enum L3698|`AcceptExternalEvent`、`Cancel`、`CompleteHumanTask`、`CompleteHumanTaskAtVersion`、`Pause`、`Resolve`、`ResolveStep`、`Resume`、`Start`|—|
|[`parrot_orchestration_runtime::CommandEnvelope`](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs#L3741) struct L3741|`actor_id`、`command`、`command_id`、`deadline_unix_ms`、`tenant_id`、`trace`|—|
|[`parrot_orchestration_core::SchemaRef`](../../crates/parrot-orchestration/parrot-orchestration-core/src/schema_registry.rs#L19) struct L19|`digest`、`id`、`version`|—|
|[`parrot_decision_runtime::postgres_policy::VersionBinding`](../../crates/parrot-decision/parrot-decision-runtime/src/postgres_policy.rs#L128) struct L128|`package_sha256`、`status`|—|
|[`parrot_workflow_runtime::MigrationPlan`](../../crates/parrot-workflow/parrot-workflow-runtime/src/migration.rs#L13) struct L13|`digest`、`state_schema_versions`、`versions`、`workflow_id`|—|
|[`parrot_workflow_runtime::WorkflowCheckpointMigration`](../../crates/parrot-workflow/parrot-workflow-runtime/src/lib.rs#L1494) trait L1494|—|`artifact_digest`、`migrate`、`node_mapping`、`source_version`、`target_version`|

## 公开路径与防回归

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/API-SURFACE.md)。

[机器清单](../../docs/progress/evidence/public-api-22de44df.json) · [制品、源码与预期结果](../../docs/progress/evidence/release-consumer-22de44df.json) · [单包迁移](../../docs/API-CONSUMER-DEBUG.md)

### 四层分类复核

[20 个配置的原始导出](../../docs/progress/evidence/public-api-f7dcd392.json) · [复核命令与证据](../../docs/progress/evidence/api-baseline-e21df41a.json)

取 f7dcd392 的五个目标包，按 828bcd05 的规则复算。e21df41a 的 `python3 -B scripts/check_api_baseline.py` 同时复核冻结文件、签名与分类摘要和 26 个包外用例。依赖已缓存后可独立离线执行。重新生成分类使用 `python3 -B scripts/public_api_inventory.py --classify docs/progress/evidence/public-api-f7dcd392.json --output ../classified.json`，输出文件须不存在。冻结对照只验证基线。验证后续改动时仍要用本页末尾命令刷新全套 rustdoc 数据。

公开路径、种类及实现共 44634 项，全部登记责任层、特性和稳定级别。应用 17645，Actor 9175，引擎 SPI 657，远程 17157。统计包含 3067 个显式、28375 个 blanket、4969 个自动和 526 个否定自动实现，按每条可达公开路径计。trait 实现指向引擎契约时归入引擎层。模块别名与外部重导出以绑定记录，被引包内部按其自身清单查找。发布包通配导出的四个派生已展开。声明式宏另标记定义包的展开依赖。用户宏展开后的自定义类型由包外编译断言核验。

旧版与候选版最小消费者分别为 9759、9761 项。新增 api 和 wait_started，未移除，唯一变更 consume_one 见下方。新增配置覆盖 actor-macros 及 legacy 叠加、派生宏开启、远端关闭默认与单独 mem、应用层三种双插件组合。平台条件中 Linux 的备用恢复、进程组和 Unix 文件状态在本机型启用。其他平台的 spawn_admitted 桩签名相同，返回不支持。该源码核对不替代非 Linux 实机验收。重跑使用两个线程，早期默认并发失败仍待解决。

### 首轮读取规则

2026-12-17 在 Linux x86_64，Rust 1.98.1 上采集。开发版本 22de44df。正式发行包取自 crates.io 的 0.1.0 版本。主包源码为 65ec4d1a，API、过程宏、配置与 parrot-flume 源码为 1c1f8215。下载的五个 .crate 的 SHA-256 均与发布消费者的 Cargo.lock 相符。旧包与路径消费者的 main.rs 和 contracts.rs 逐文件摘要相同。每个工程均用自己的锁文件独立构建。

两个消费者都输出 first=2, second=5，通过创建早于初始化、接纳早于处理完成、桥接后的等待差异、旧引用退役、未声明生命周期标记等四个测试。原命令与结果按工程独立存档。

| 层次 | 责任角色 | 路径与种类组合数 | 代表入口 |
|---|---|---:|---|
| 应用 | app-runtime | 1587 | parrot_app 的装配、服务、生命周期与平台特性 |
| Actor | actor-api | 2797 | parrot、parrot_api、派生宏及本地协议 |
| 远程 | remote-protocol | 3132 | parrot_remote 和远端协议 |
| 引擎扩展 | engine-spi | 176 | 引擎注册、运行时和擦除接口 |

键由公开路径和条目种类构成，允许同名宏与 trait。profiles 存储各签名摘要出现的构建配置，public 与 hidden 分开。published-compat 表示最小消费者中已有该公开路径，hidden-compat 表示文档隐藏且仍要维护，candidate 表示本轮候选或尚未做旧包对比。不能据此宣称已有 API 弃用。宏扩展优先使用显式 API 依赖，缺省使用主包的 api 重导出，依赖改名按下游 Cargo 清单解析。

采集包含 12 个配置。独立消费者只比较 parrot-actor、parrot-api 和过程宏。应用含默认、host、postgres、wasm、dylib、全开，远端含默认和叠加 mem，API 含 remote 和 remote-protobuf，主包另跑 parrot_envelope_legacy。没有用这些样本推断未跑过的特性组合。第三方通配符按声明记录，不把第三方内部的所有类型算作自有导出。生成器没有独立枚举所有 trait 实现、平台专属符号或宏生成的用户类型，因此 T29-01 全覆盖裁定继续开放。

### 首轮差异

最小消费工程旧版 2957 项，候选 2959 项，新增 2 项，移除 0 项，签名摘要变化 5 项。

| 条目 | 初次复核 |
|---|---|
| parrot::api | 新增主库重导出，主包单独使用时可解析派生 |
| InboundRoots::wait_started | 新增等待入口，需核对面向用户的可见性 |
| MpscMailbox::sender、ReplyRx、ReplyTx、TypedActorRef::new | 路径首段从 parrot_flume 变为 flume。需要用下游类型断言确认同一来源，不能把路径变化当作已证明兼容 |
| consume_one | 从 async fn 变成返回 impl Future 的函数，保留 .await 形态。还要复核取消前析构、Send、借用与旧调用方源码 |

### 兼容修复复核

`22cb3de6` 同一份包外直接依赖源码在发行版通过，在路径版 `use parrot_flume` 处报 E0432。仓内显式别名 flume 掩盖了默认库名变化。4c4dc58b 恢复 Cargo 默认库名，保留显式别名，子包 298 项测试含文档用例通过。两版都能编译 MailboxItem 发送端、回复收发端与 TypedActorRef 构造器的具体类型断言。首次 poll 前取消、挂起后取消与完整等待均仅析构一次。`cf9ff817` 重采 12 个配置，通道四处差异消失。剩余 consume_one 显式返回借用 Future，Send 和 .await 通过。wait_started 是入站根启动状态的增量接口。

[回归明细](../../docs/progress/evidence/published-channel-cf9ff817.json) · [旧包锁文件](../../docs/progress/evidence/release-consumer-22de44df-published.lock) · [候选锁文件](../../docs/progress/evidence/release-consumer-22de44df-candidate.lock)

复验使用 `python3 -B scripts/check_published_channels.py`。独立工程只生成于仓外，须先缓存发布依赖。单项通过不替代完整公开清单或 T33 发布门禁。

### 远端复验

在受控验证容器的 Parrot 工作区根执行，两个消费者工程放在仓外。脚本只对 rustdoc 子进程启用不稳定的 JSON 输出选项，校验 schema 60 与预期库名。常规产品构建和运行测试使用原工具链。新输出使用新的文件名。

```sh
python3 -B scripts/public_api_inventory.py --extended \
  --published /work/releases/published/Cargo.toml \
  --candidate /work/releases/candidate/Cargo.toml \
  --output /work/releases/inventory-next.json
```

## 选择依赖入口

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/API-STANDARD.md)。

新建本地业务 Actor 时，中英文快速入门首先展示方法式 API。开发者可以逐个 Actor 选择写法，在同一进程中混用。已有入口继续提供文档、示例、测试和兼容维护。本次不弃用任何写法，也不要求迁移、修改默认特性或增加旧应用的直接依赖。

| 入口 | 推荐场景 | 兼容要求 |
|---|---|---|
| 方法式 `#[actor]`、`#[tell]`、`#[ask]` | 新用户、本地业务逻辑和常规请求回复 | 主包提供可选入口，首版针对托管 Thread 和 Actix。用户显式选择宏，旧项目不必开启 |
| `ParrotTypedActor` 与 `TypedReceive` | 已有强类型协议、消息复用 | 派生、别名、生命周期标记、`ref_for` 与原有返回类型不变 |
| 手写 `ParrotTypedDispatch` 与单协议适配器 | 自定义分派、已有单协议 Actor | 继续支持手写 trait 和原有创建入口，不强制增加方法或生命周期钩子 |
| 动态 Actor、`ParrotActor`、`ActorRef` | 动态路由和既有应用 | 继续支持原引用与桥接行为，保留历史超时和返回时机 |
| 既有 Local、远端与引擎 SPI | 非 Send 状态、跨节点、扩展引擎 | 维持原有支持范围和验证要求。方法宏的额外能力按独立证据开放 |
| 可选 Scheme 适配包 | Scheme 编排原生服务、Rust 嵌入脚本与多层回调 | 无默认 VM 依赖。原生函数、异步服务和 Actor 按类型及授权明确注册，原有 Rust 入口独立可用 |

### 方法式目标示例

以下为 debug 的可选入口，需开启 actor-macros 并导入 actor、TypedContext 和 ActorResult。正式制品仍需完成升级与发布验收。

```rust
enum CounterMessage { Add(u64), Read }
struct Counter;

#[actor(message = CounterMessage, state = u64)]
impl Counter {
    async fn pre_start(&self, ctx: &TypedContext) -> ActorResult<u64> {
        let _ = ctx.path();
        Ok(0)
    }

    #[tell(CounterMessage::Add(amount))]
    fn add(&self, amount: u64, state: &mut u64) { *state += amount; }

    #[ask(CounterMessage::Read)]
    fn read(&self, state: &u64) -> u64 { *state }
}
```

方法参数来自枚举模式。行为对象保留配置和依赖，state 保存当前代次的业务状态，ctx 按需借用。宏负责在托管生命周期内注入上下文，不能把旧代次的上下文当作新实例的权限。生成的客户端把 `#[tell]` 标记的 add 映射到 tell，成功表示接纳，不保证执行完成。`#[ask]` 标记的 read 映射到 ask，等待强类型回复，超时后操作仍可能生效。同步和异步方法都要验证。两种标记只表达消息交互方式，不决定传输位置。类型上的 `#[remote(key = "...")]` 仍由 `RemoteMessage` 处理，专门声明远程消息协议键。显式延迟回复、回复权转交和新增远程宏语法另行评估，现有远程能力按原计划交付。

### 共存的发布条件

1. 先将旧消费者源码、依赖配置、调用结果及失败断言固定为基线。新版本只更换被测依赖版本，不能要求改导入、派生、trait、消息定义、超时、监督或关闭流程。
2. 单独构建旧项目、新项目和混合项目。分别验证默认配置、关闭与开启方法宏、依赖别名、legacy 及受支持的组合。覆盖 Cargo 特性统一后，另一个依赖开启宏的情形。
3. Thread 和 Actix 分别在同一系统中启动方法式、既有强类型和动态 Actor。按各自已有协议能力验证双向调用、共享消息、停止和恢复。不同写法可以组合，不承诺任意协议自动互转。
4. 旧接口回归、命名冲突、默认行为变化、隐式迁移、样本漏跑任一出现即阻止候选发布。移除新入口进行回退演练时，旧应用必须仍可独立运行。关闭特性不能代替本轮必需项验收。

## 引擎迁移与所有权

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/ENGINE_MIGRATION_GUIDE.md)。

> 适用版本：M6 之后的 workspace。本文描述 **behaviour / runtime 二分原则**、
> 引擎扩展 trait 模式，以及用户代码从旧 API（`receive_message_with_engine`
> 挂在规范 `Actor` trait）到新 API 的迁移路径。批次编号保留历史修复背景；
> 后文新增接口可能补齐早期批次记载的限制，当前能力须结合具体入口及其测试核对。

### Static Protocols Through The Facade

`ParrotActorSystem` exposes `spawn_typed::<A, M>` and
`spawn_typed_factory::<A, M, F>` for registered native Thread and Actix engines.
They return the same concrete `TypedActorRef<A, M>` as native creation, with
native context, child ownership, actor identity, queue and lifecycle semantics.
Factory reconstruction preserves the original reference; an instance supplies
no reconstruction factory. No dynamic `Any` message bridge is inserted.

Use `spawn_typed_on` / `spawn_typed_factory_on` to select a registration by name.
`spawn_typed_with_strategy` / `spawn_typed_with_strategy_on` accept an instance
supervisor policy. `spawn_typed_factory_with_strategy` and
`spawn_typed_factory_with_strategy_on` accept a bounded `OneForOneStrategy`.
Without an explicit policy, the native engine's default applies.

Selection captures the actual leaf engine at method call time, including nested
facades. Replacing a registration or changing an inner default before polling
does not redirect pending creation. An engine removed from the facade remains
the remover's shutdown responsibility, including creation already captured on it.
Creation first polled after the outer facade closes is rejected. Native shutdown
also enforces its own admission rules. Paths retain native opaque-key semantics;
the facade does not impose a different path parser.

Inputs acquire protected cleanup ownership immediately. Dropping an unpolled
future retires actor, factory and policy inputs without invoking construction;
this retirement is asynchronous and an unadmitted input is not an engine actor.
Awaited rejection waits for input disposal and reports disposal errors. Once
admitted, native stop/shutdown own actual actor, constructor output and child
retirement even if a stop waiter is cancelled.

These generic methods require a native static bridge. A custom
`AsyncEngineRuntime` that exposes only dynamic creation is rejected explicitly;
it is not silently adapted to a dynamic mailbox. They do not add a generic
static capability method to the object-safe external runtime trait, or a facade
Local static instance API. Existing dynamic and Local factory APIs remain valid.

The eight matching `spawn_typed_single*` methods accept `TypedReceive<M>`
implementations through the existing native `SingleDispatch` adapter. Returned
`SingleActorRef<A, M>` references take `SingleVariant::wrap(message)` and preserve
`M::Result`. As in the native convenience API, this adapter forwards contextual
message handling and does not opt a receiver into derived lifecycle hooks.

For a mixed-protocol group, call `native_root_cohort(strategy)` or
`native_root_cohort_on(name, strategy)`. Its `Arc<FacadeRootCohort>` accepts
`spawn_typed`, `spawn_typed_factory`, `spawn_typed_single` and
`spawn_typed_single_factory`. It also implements the existing `AsyncRootCohort`
for dynamic instances/factories and Actix's optional Local capability. All of
these methods enroll into the same physical native group; they do not create
an additional policy, restart budget or synthetic parent. The object-safe
external-runtime cohort API remains available unchanged.

The group retains its captured native engine after registration removal or
default replacement. Stop joins actual members and policy retirement even
after the facade's original host exits. If a caller-owned Thread scheduler
executor is destroyed, its cancelled workers remain a real shutdown error;
successful member retirement does not turn that error into a successful system
shutdown. Keep a borrowed execution runtime alive for continued service.

### 外部创建 future 的清理边界

通过 facade 创建实例、动态工厂、Local 工厂或动态恢复组时，外部 runtime 返回的
借用 future 与它的返回值分别清理。成功结果在 future 析构前取得有界撤销保护；
future 析构失败时不交付结果，而是请求原引用或原组的 `stop` 并等待其实际退休。
取消这个等待不会取消已经转交的清理。直接使用
`ActorSystemImpl::Runtime(...).spawn_root_boxed(...)` 也使用这条结果保护路径。

如果创建已返回业务错误，future 的析构错误不会替换它；poll 抛出的原始 panic
身份也保留。正常成功交付的引用仍由调用方使用和停止。lookup 获取的是已有
actor，不取得新建结果的撤销权；lookup future 清理失败只释放结果引用。

这依赖外部 runtime 正确实现自身的 `stop` 合同，不会强制终止不合作的同步回调、
阻塞析构或 `panic=abort`。清理额度在实际清理完成前保留。公开回归目标为
`test_facade_creation_future`，验证范围与未完成项见对应专项记录。

facade的默认/具名I/O入口另外保留委托future返回的原`ActorError`：清理future或
最后engine快照失败不会替换已返回的业务错误，也不格式化自定义错误或重建其具体
对象。成功回复遇future清理失败时独立退休，再返回首个清理错误；正常交付的回复
仍归调用方。原poll panic身份和取消时输入清理保持。对应标准回归为
`test_facade_io_result`，同版本双平台验证边界见I/O结果专项。

### Shared CPU Execution Budget

The shared Thread scheduler runs each synchronous poll of an actor future on
Tokio's blocking pool. A future returning Pending releases its poll permit;
awaiting another actor does not retain a blocking thread. Core and burst workers
share the caller runtime, and their number bounds simultaneous shared polls.
These worker counts are task/poll budgets, not reserved OS threads or CPU cores.

If every core and burst permit is occupied by a synchronous noncooperative poll,
another shared actor waits for a permit. The asynchronous Tokio driver can still
run timers and unrelated tasks, provided the host runtime and blocking pool have
capacity. Increasing burst capacity does not provide preemption or a latency
guarantee. The host's max_blocking_threads limit and other blocking-pool users can
also reduce actual concurrency below the configured poll budget.

Use SchedulingMode::DedicatedThread for actors requiring their own execution
thread instead of competing for shared poll permits. This separates execution
queues and thread ownership; CPU quota, memory and process failure are still
shared, so it is not hard real-time or process isolation. A shared actor also
cannot process its own next message while its current handler is running.

The executable contract `test_shared_poll_budget` fills one core and one burst
poll slot using acknowledged synchronous gates. It checks host timer progress,
dedicated actor progress, queuing at the shared budget limit, recovery when one
permit becomes available, and actual destruction of every actor. Its short
watchdogs are test failure bounds, not performance service-level guarantees.

### 服务订阅迁移

服务订阅兼容变化（2026-11-06）：`ReceptionistStream` 不再是裸mpsc Receiver别名，
自定义网关用 `Ok(receiver.into())` 返回，读取、关闭、容量查询接口保留，并可直接
使用 `futures::StreamExt`，不再调用只接收裸Receiver的适配器。关闭或排空不释放
系统订阅额度；不再使用的旧流须drop后再订阅。默认数量1024、队列声明预留256MiB，
可在 `[remote.receptionist]` 配置 `max_subscriptions` / `max_subscription_bytes`，
零禁止新订阅。`RemoteConfig`、`ReceptionistSection`、`ReceptionistResolved` 直接
结构体构造者须补充对应字段；构造器提供默认值。独立网关支持显式预算构造器。
发布的enum大小加key/path字节不得超过16KiB，网络快照逐项检查后原子提交。
低层直接调用的有界订阅入口为 `try_subscribe`。完整限制见
[运行时契约](../../docs/RECEPTIONIST_RUNTIME.md#订阅与生命周期)。

### 规范面的 5 个擦除符号（引擎中立核心）

`parrot-api::engine` 定义了供自定义 runtime 实现的同步擦除接口。当前生产 actix/thread
通过各自 ActorSystem 接入 ParrotActorSystem，不实现此同步 EngineRuntime。生产异步接入现使用下文的 AsyncEngineRuntime。它与
生产 Actor 的异步、生命周期及 typed 接口不是无损互换关系；实现以下接口不能自动获得
这些能力。独立 core-lab 的同步接口也不是此生产接口的同一类型：

| 符号 | 位置 | 职责 |
|------|------|------|
| `ErasedActor` | `parrot_api::engine` | 引擎看到的最小 actor 接口（`receive(BoxedMessage) -> BoxedResult`） |
| `ActorRefErased` | `parrot_api::engine` | 用户侧最小 ref 接口（tell / ask / path） |
| `EngineRuntime` | `parrot_api::engine` | 引擎运行时接口（`spawn_erased`），每引擎一个实现 |
| `BoxedMessage` | `parrot_api::types` | 类型擦除消息（复用 `types::BoxedMessage`） |
| `BoxedResult` | `parrot_api::engine` | 类型擦除结果（`Result<BoxedMessage, String>`） |

### behaviour / runtime 二分原则

- **behaviour**（用户写什么）：`Actor` trait + `TypedReceive<M>`。
  用户只实现 `receive_message` / `init` / 生命周期回调，**不含任何引擎细节**。
- **runtime**（引擎怎么跑）：生产异步接入使用 `AsyncEngineRuntime` 与原生生命周期。
  `EngineRuntime` / `ErasedActor` 是另一组同步擦除接口，不能无损代替异步 behaviour。

引擎侧扩展（如 actix 的同步快路径）归属**引擎 crate 的扩展 trait**，
不进入规范 trait。这是 M6 语义变更 #5 的核心（见 `SEMANTIC_CHANGES.md`）。

### 引擎扩展 trait 模式（以 actix 为例）

### 为什么是独立 trait 而非规范 trait 方法

`receive_message_with_engine` 是 actix 的同步 dispatch 快路径，
thread 引擎完全不需要。放进规范 `Actor` trait 会让所有引擎背负
actix 语义（M6 之前的债务）。

### `ActixEngineExt` 的定义与实现

```rust
// parrot-api/src/actor.rs（规范面只定义 trait，不给 blanket impl）
pub trait ActixEngineExt: Actor {
    fn receive_message_with_engine<'a>(
        &'a mut self,
        msg: BoxedMessage,
        engine_ctx: EngineContextHandle<'a>,
    ) -> Option<ActorResult<BoxedMessage>> {
        None // 同步路径未处理，适配器返回明确错误
    }
}
```

实现方式有三种：

**a) derive 自动生成**（`engine = "actix"` 时）：

```rust
#[derive(ParrotActor)]
#[ParrotActor(engine = "actix")]
struct MyActor { /* ... */ }
// 宏自动生成 impl ActixEngineExt for MyActor（转发 handle_message_engine）
```

**b) 手工实现**（需要自定义快路径时）：

```rust
impl ActixEngineExt for MyActor {
    fn receive_message_with_engine<'a>(
        &'a mut self,
        msg: BoxedMessage,
        engine_ctx: EngineContextHandle<'a>,
    ) -> Option<ActorResult<BoxedMessage>> {
        // 自定义同步快路径；返回 None 表示未处理，不重试已移交的消息
    }
}
```

**c) 不实现**（thread 引擎用户）：完全不感知该 trait。Actix 在移交消息前通过
`Actor::use_async_handler()` 选择入口；同步入口返回 `None` 会产生未处理消息错误，
不会把同一个消息再次送到 `receive_message`。需要异步处理时预先返回 `true`，
derive 用户使用 `#[ParrotActor(engine = "actix", async_handler = true)]`。

> ⚠️ 由于稳定版 Rust 无特化（specialization），**不存在**
> `impl<T: Actor> ActixEngineExt for T` 的 blanket impl——它将与
> derive 生成的专属 impl 冲突（E0119）。actix 适配器通过类型约束
> `A: ActixEngineExt` 消费该扩展。

### actix 适配器的约束链

`parrot::actix` 中的适配器类型要求：

```rust
impl<A> ActixActor<A>
where
    A: ParrotActor<Context = ActixContext<ActixActor<A>>>
        + ActixEngineExt<Context = ActixContext<ActixActor<A>>>
        + Unpin + 'static,
```

`ActixActorRef<A>` / `spawn_root_typed` 等入口同款约束。

### 迁移清单（旧 → 新）

| 旧写法（M6 前） | 新写法（M6 后） |
|------|------|
| `impl Actor for A { fn receive_message_with_engine(...) }` | `impl ActixEngineExt for A { fn receive_message_with_engine(...) }`（独立 impl 块） |
| 测试直接调 `actor.receive_message_with_engine(...)` | UFCS：`parrot_api::actor::ActixEngineExt::receive_message_with_engine(&mut actor, ...)` |
| thread 引擎 actor 被迫写 no-op 的 `receive_message_with_engine` | 删除（thread 引擎不感知该 trait） |
| derive 默认生成 `parrot::actix::*` 引用 | derive 通过 `__parrot_engine::EngineContext<Self>` 别名面（M1），输出零引擎符号（`scripts/macro_lint.sh` 门禁） |

### 验证门禁

- `scripts/macro_lint.sh`：derive 宏展开输出零引擎符号引用。
- `cargo clippy --workspace --all-targets -- -D warnings`：0 警告。
- `cargo test --locked --workspace`：执行当前 workspace 回归；历史507项计数不代表当前结果。忽略项必须单独报告，不计入通过。
- `scripts/miri.sh`：unsafe 密集模块的专项检查入口；是否通过以对应工具链的实际运行回执为准，不能由普通测试推断。

### 静态类型轨（M4）双引擎支持

静态类型轨（`TypedActorRef` / `spawn_typed`）的通道机制在规范面
`parrot_api::typed_channel`（flume 类型化信封 + 消费循环体 + ref 面），
双引擎共享通道与协议适配，但生命周期消费循环分别实现在各自引擎中；
跨引擎一致性仍须通过实际执行验证，不能仅从共享代码推断：

| 引擎 | spawn 入口 | 消费循环执行器 |
|------|-----------|---------------|
| thread | `ThreadActorSystem::spawn_typed` | 创建该系统时捕获的 tokio runtime |
| actix | `ActixActorSystem::spawn_typed` | 与动态轨共用 arbiter 池，按配置选择 RoundRobin、LeastLoaded 或 ConsistentHash |

历史单轮 echo ask 数字不能证明静态轨普遍更快；旧版“0.57x、快1.8倍、目标超额达成”
结论撤回。比较必须固定相同业务、正确性判据、工作量、硬件、并发、生命周期及计时范围，
多轮报告分布。最新压力测试和基准验收见review逐批证据，不以正确性通过代替性能认证。

### 新引擎接入速览

生产引擎扩展应以实际的 ActorSystem/ActorRef、初始化、停止、监督、路径身份与
异步回复契约为准。实现 `EngineRuntime::spawn_erased` 只接入这里的同步擦除接口；
不能直接把 async `Actor::receive_message` 包装成同步 `ErasedActor::receive` 并声称
生命周期和执行语义不变。typed消费循环同样必须接通完整生命周期和错误传播，不能仅
复制一个短循环作为完整引擎。actix/thread已有实现可供检查，但不是通用的20行适配器。

### 引擎目录与注册所有权（第244批）

`EngineCatalog::new()` 创建隔离目录；clone共享目录。`insert(runtime)`持久注册并返回
旧runtime，`register(runtime)`拒绝重复名称并返回必须持有的 `EngineRegistration`。
`lookup`捕获Arc，`list`按名称排序，`remove`移除并返回runtime。token的unregister/Drop
只移除自己的注册身份；同名或同一个runtime Arc重新登记后，旧token不能误删新登记。
token使用Weak，不延长目录或runtime寿命。

`spawn(engine_name, actor, path)`先捕获runtime再释放目录锁，调用其spawn_erased。
已经捕获的调用可以在注销后完成；注销只撤销发现，不停止引擎或既有actor，也不取消
在途调用。应用负责调用实际引擎的shutdown并处理其生命周期。

全局 `register_engine` 兼容原有同名覆盖行为，`register_engine_scoped`与
`unregister_engine`提供显式所有权管理。持久注册允许包括空串在内的既有名称，避免
暗改旧接口。两个注册入口都在锁外调用name；覆盖/撤销在锁外释放runtime。普通name/
显式旧runtime析构panic可以传播，但不毒化目录；覆盖的旧析构panic时，新注册已经生效。
token Drop隔离用户析构panic，以免在外层unwind期间造成二次展开；显式unregister返回
Arc，由调用者选择释放位置。用户析构内部的双panic、abort或不返回不在恢复保证内。

同步目录不会自动注册生产后端，不会将core-lab类型变为生产类型；生产异步目录见下文。通用factory/子创建见第252批；!Send接入使用可选 `AsyncLocalRuntime` / `AsyncLocalActorSpawner`，不是本同步目录提供的能力。core-lab生产接线仍须独立核销。回归见 `crates/parrot-api/tests/engine_catalog.rs`。

### 生产facade的网关和前缀替换（第245批）

此处指实际ParrotActorSystem，与上一节同步EngineCatalog是不同接口。remote网关lookup、
prefix处理器clone_boxed及prefix输入转换都在锁外调用；替换旧网关/引擎/处理器也在锁外
析构。回调可重入注册或查询。已捕获旧对象的调用允许完成，替换不取消既有引用的业务。

facade receptionist及remote消息网关更新与新Thread/Actix引擎注册先取得生命周期准入，
再按systems、facade网关、引擎网关的固定锁顺序提交。在这个提交过程里仅交换Arc，
之后才释放旧对象。因此旧对象析构中发起的新注册不会被原操作后续传播覆盖。

`register_remote_gateway`、`register_receptionist_gateway`、`register_thread_system`
及`register_actix_system`现在返回`BoxedFuture<'_, Result<(), SystemError>>`。
常规`.await`调用方式保持；实现从`async fn`改为在调用时保护输入的普通函数，
每次注册增加一个future装箱。发布仍始于poll；在创建future之后、首次poll之前
开始的facade关闭也会拒绝该发布。丢弃未poll的future隔离输入及panic载荷的析构
异常；拒绝时在全部锁外退休输入，清理失败通过ActorError返回，不伪造成功回执。
这不调用异步engine shutdown，也不隔离阻塞、abort或一个析构内部的多重panic。
同步`register_runtime`共享相同准入／发布边界，成功替换仍返回旧引擎给调用方，
不自动停止旧引擎。facade关闭后同样拒绝新receptionist及prefix注册；精确prefix
注销仍可用于清理，已有lookup和捕获引用的行为保持。

facade、Thread及Actix的网关槽、前缀目录和runtime目录现在在容器的最后一个
强引用释放时逐项退休注册；Mirror copier目录及每个copier的两个捕获也分别
建立清理边界。正常Drop遇清理失败会在兄弟项清理完后抛出安全字符串panic；
已有异常展开时不新增panic，保留原始载荷。锁曾中毒不妨碍最终清理。
这不执行异步shutdown，不回滚注册，也不提前回收外部克隆；保留的Mirror handle
可能晚于facade释放copier目录。调用方需要可等待的关闭回执时仍应显式shutdown。

成功返回时，已注册Thread/Actix引擎和facade使用同一版本；直接
调用某个引擎的setter仍可单独覆盖该引擎，读取各引擎不构成跨对象事务快照。

remote消息网关由facade强持有，原生引擎只持有弱转发器；网关反向拥有引擎时不会
因自动下发形成循环。后注册的原生引擎和经`register_runtime`归一化的实例同样继承。
保留引擎不保活facade网关，已捕获引用仍按自身生命周期完成；外部runtime不被改写。
facade关闭后拒绝新remote网关。动态Thread/Actix context的`resolve_actor`委托所属
引擎，普通本地路径保留精确身份，显式`parrot://`只交网关，不回落到本地或前缀。
typed/Local通过`TypedContext::resolve_actor`获得同样的原生引擎解析能力；该入口在
物理代退休后拒绝解析，包括目标仍存活的情况。外部TypedContextServices默认返回
None。动态引用是显式桥接，不改变typed主通道。typed/Local的三个receptionist方法
也在调用时捕获当前网关；内置网关写入绑定实际物理代，停止/重建等待撤回回执，
新代有独立发布门，Resume保留原绑定。默认外部TypedContextServices返回未启用，
自定义网关的默认scoped实现仍保留手动清理兼容性。guest context尚未接线。
Actix旧`get_actor(&String)`仍允许观察关闭
清理中尚存的本地注册；新的`resolve_actor`、context和中立lookup在关闭后返回None。

托管Actix context通过弱系统句柄读取网关，context clone不会延长网关或系统寿命。
`register_actix_system`和通用`register_runtime`注册原生Actix系统均继承当前网关，
并在注册可见、所有锁释放后退休旧网关；外部自定义runtime仍负责自己的context接线。
注册、注销、订阅在方法调用时捕获网关；替换后才poll的既有future仍调用原网关。
注册/注销使用actor实际注册路径，既有stream不迁移到新网关。未绑定或未配置的context
返回原有InternalError。context转发本身不提供网络能力；需注入远程系统拥有的网关、
配置默认拒绝的key ACL，并建立获授权直连。该网关已有周期完整快照、物理身份绑定及
membership Dead/移除清理；独立本地网关没有这些行为。真实两端引擎测试和仍开放的
稀疏拓扑、actor死亡联动及应用装配范围见[Receptionist运行时契约](../../docs/RECEPTIONIST_RUNTIME.md)。

小帧连接需要双方升级并声明bit19，才能分段同步超过协商帧上限的完整服务快照。
原单帧格式保持可用；旧节点不接收分段，超出其上限的视图仍无法到达。发送游标
在有进展时保留到该快照完成；连续10秒不能向写队列放入分段的快照，在下一同步
周期回收预留，之后使用新ID从零发送最新视图。失败重试不续期，持续推进的慢快照
不按总年龄过期，业务连接保持开放。撤回可能等待在途快照完成或过期；接收不暴露
部分视图。快照16MiB、接收1024连接身份、双向各64MiB待处理及10秒接收/发送
无进展上限均须纳入部署容量规划；检查周期不提供精确的实时回收保证。
能力位不替代认证和key授权；超过16MiB的快照继续开放。
服务表新增节点总注册准入，默认65536个不同(node,key,path)和256MiB声明预留，
覆盖全部网关/key及本地、远端条目。配置max_registrations/max_registration_bytes独立
继承，零禁止增长；满额重复发布和代际所有权转移不重复计费。容量不足的完整快照
原子拒绝并保留旧视图和业务连接，后续周期重试；非法身份/路径/ACL仍关闭连接。
旧低层register/merge_sync保持无容量检查，需有界调用时改用try_register/try_merge_sync。
RemoteConfig结构体字面量须补receptionist_registrations，解析后配置新增registrations；
常规构造器和TOML保留默认值。声明公式、历史超额收缩及清理边界见运行时契约。
关闭现在在同步屏障取出全部接收组装状态，并于连接锁外销毁缓冲、预留及连接身份。
保留系统或网关句柄也不会保留已关闭系统的组装内存；重复关闭及无Tokio runtime
析构均适用，不需要等待10秒期限或后台周期任务。

post-commit清理panic会返回包含registration committed的SystemError；变更已经生效，
不能把该错误解释为回滚。其它待退休对象仍逐个清理。公开Thread/Actix setter返回()，
析构panic可传播但不毒化网关锁。用户内部双panic、abort及永不返回不在可恢复承诺内。

同prefix再次register_prefix_handler会替换旧处理器，避免相同键无限积累且永远使用第一项。
unregister_prefix_handler只移除完全相同的prefix；后续lookup回退到剩余最长prefix或
本地actor，已捕获引用保持原身份。prefix仍必须以/或-结尾；显式parrot://优先，其次
具体本地actor，最后本地最长前缀。镜像shadow查询采用相同的锁外clone规则。

### 系统状态与资源计数（第247批）

ParrotActorSystem::status捕获当前注册引擎快照，在facade锁外读取引擎状态；同一个
Thread系统的多个名称、同一Actix registry的多个clone只计一次，不按actor路径去重。
替换最后一个注册名会从后续快照排除旧引擎，但不会停止外部仍持有的旧引擎。
快照不是跨引擎原子事务；uptime属于facade构造时刻，不取某个引擎的uptime。

空目录报告Running（仍接受注册）；非空目录只要有Running引擎就报告Running，
否则按Starting、ShuttingDown、Stopped汇总。这不表示所有引擎均健康，应用需要
分别检查各引擎的可用性；默认名称不影响合计。Stopped表示采样到的全部引擎已停止。

Thread只有在actor资源实际退休、共享worker任务和专用／分片OS线程完成join后
才报告Stopped。公开shutdown可能先返回期限错误，清理仍由原操作拥有；稍后完成
可以更新状态，但不会改写原错误回执。停止钩子报错也可能同时有Stopped状态，
因为业务清理结果与资源是否仍在运行是不同信息。调用方取消等待不取消清理。

Thread 的 `AsyncEngineRuntime::shutdown(&self)` 与消费自身的
`ActorSystem::shutdown(self)` 保留原有公开 `SystemError::Other` 外层，但其原因链
现在保留原始原生错误及具体业务错误对象，不再通过字符串重建错误。框架转换不调用
业务 `Display`、`Debug` 或 `Error::source`，错误最后所有者的析构也受隔离；重复关闭
仍共享同一次操作及原始原因。显式格式化或遍历原因链属于调用方行为，可能执行业务
错误的自定义代码。业务钩子返回的 `TimeoutDetail` 与实际等待期限错误仍须分别判断。
保留外部错误可使它活到引擎及宿主 runtime 释放之后；最终错误析构不改写已完成的
资源退休回执。这一保证不包含业务代码主动 abort 或一个析构内部自身的双重展开。

`ActorSystemImpl::Thread` 的公开关闭入口现在采用同一受保护转换。
`ParrotActorSystem::shutdown_runtime` 的失败仍是 `SystemError::Other`，可从其
`anyhow::Error` 调用 `downcast_ref::<parrot::system::ShutdownErrors>()`，再通过
`failures()` 检查本次回执收集的失败。每项提供 `engine_name()`、`operation()`、`summary()`
与原始公开 `error()`；集合及条目的 Display/Debug 使用安全诊断，不执行未知业务
格式化代码。标准来源链提供首个失败，其他失败必须逐项检查。显式遍历原始原因
或格式化原始错误仍可能调用业务代码，`anyhow::Error` 自身的 Debug 也会遍历原因链。

关闭按排序后的引擎名称报告，同一物理引擎的别名只关闭一次；每个引擎的首个错误
与独立 future 析构错误都保留。facade 分别隔离外部 runtime 关闭 future 的构造、
poll 和析构；一个引擎的 panic 不阻止其他引擎正常关闭。业务错误在 future 析构前
取得受保护所有权。等待者取消、未观察结果或已发布期限错误之后的晚到失败也保持
清理责任。正期限仍只限制回执，不能强制中断同步用户代码，超时不会在晚到成功后
变成成功；拥有该操作的独立生命周期执行器须继续运行以完成异步清理。
已发布超时的回执只保留该超时，晚到实际失败会安全清理，不追加到这个持久回执中。
已知原生 Thread 错误的安全摘要保留 `Internal system error: ` 包装前缀；
未知业务错误使用不调用用户代码的占位摘要，其具体对象仍可从非超时回执检查。

这是 facade 聚合路径的边界保证，不替外部 runtime 实现其原生 shutdown 合同；
直接调用自定义 runtime（包括 `ActorSystemImpl::Runtime` 的透明委托）仍由实现方
负责重复关闭、取消和 future 所有权。保留错误会延长其资源生命周期；递归 panic
载荷使用已有保护策略，无法再次安全析构的最终载荷会泄漏。主动 abort、析构内部
本身的双重展开和永不返回的用户代码不在可恢复范围内。

SystemResources.thread_count现在指引擎拥有的OS worker（含退休中尚未join的worker）。
共享调度器使用调用方Tokio runtime，它的core／burst worker是任务，不能作为独占
OS线程计数；共享配置大小仍可从scheduler_metrics().pool_size读取，burst见
burst_workers_alive。Thread计入dedicated和shard worker；Actix仍计入自己的arbiter。
不把Tokio全局blocking线程或宿主runtime线程重复归到每个引擎。当前CPU／内存字段
未实现引擎级测量，0表示未提供该测量，不能解释为无CPU使用或无内存占用。

### 生产异步运行时（第251批）

`parrot_api::engine::AsyncEngineRuntime` 是 object-safe 的生产接口，ThreadActorSystem 与
ActixActorSystem 都实现它。`spawn(RuntimeActor, InstanceConfig, SpawnOptions)` 返回现有
真实 `ActorRef`；`get_actor` 查询实际注册表；`status` 返回原生状态；`shutdown(&self)`
加入原生拥有的关停操作。既有同步 EngineRuntime 保留兼容，不在内部 block_on 异步 actor。

`AsyncEngineCatalog` 接收显式名称和 `Arc<dyn AsyncEngineRuntime>`，允许外部引擎实现。
register拒绝同名、返回拥有token；insert持久替换并返回旧runtime；lookup返回捕获的Arc；
remove只撤销发现。过期token不能删除替换注册，名称转换及runtime析构均在目录锁外。
注销不停止运行时或已经捕获的调用；应用必须保留runtime并等待shutdown。目录不提供隐式
全局默认、自动后端注册或批量shutdown；ParrotActorSystem在第253批增加独立的开放注册和共享关停入口（见下文）。

`SpawnOptions::at(path)` 在底层注册表占用精确路径，与原生dynamic/static入口共享准入；
不是外层别名。待创建实例也占用路径；重复创建拒绝且退休输入。显式路径非空、最多4096个
UTF-8字节、不含控制字符；它是本地身份，不触发远程路由。None保留引擎生成路径的行为。

创建入口在返回future之前保护actor/config，未poll或取消等待不丢失输入清理；准入后
取消撤销发布并停止该代实例。配置是实例创建输入，先退休再激活；Actor::init本身没有
config参数，需要配置构造业务状态时，应在提交实例之前完成或使用下述中立factory。
spawn成功确认准入，异步init可以尚未结束，消息等待init；非恢复性init/handler失败
退休实例，不运行正常before_stop。shutdown开始后取消等待不取消清理；重复调用共享
原生结果，失败/超时不会伪装成成功。内置引擎的清理由独立生命周期执行器拥有；
借用原宿主的业务任务与第三方runtime仍受各自执行器生命周期约束。

完整可执行示例：`cargo run --locked -p parrot-actor --example neutral_runtime`。业务函数仅依赖
parrot-api目录／actor／ref，后端构造在main中；Thread和Actix执行同一异步echo、精确路径
查询及真实停止。测试见 `crates/parrot/tests/test_async_engine_runtime.rs`。第251批提供Send根实例；第252批补充factory及子创建，见下文。

### 生产中立工厂与子创建（第252批）

先通过 `runtime.factory_runtime()` 查询可选 `AsyncFactoryRuntime` 能力，再构造
`RuntimeFactory = Box<dyn Fn() -> RuntimeActor + Send + Sync>`。默认 accessor 返回None，
既有第三方运行时不必立即实现扩展，也不会因“不支持”而提前消费用户捕获对象。
`FactoryOptions` 指定路径和one-for-one滚动重启预算（默认3次/60秒，0次允许，窗口必须为正）。
捕获配置实际构造每一代业务状态；返回的是底层逻辑ActorRef，重建后旧引用、lookup及watch身份
保持不变，预算耗尽则终止。命名工厂与原生实例及static入口共享注册表，pending构造也保留路径。

业务actor可通过 `ctx.async_spawner()` 获取 `AsyncActorSpawner`，创建实例子或factory子。
两者都进入真实父scope，路径生成在父路径之下，parent/children可见；父停止等待子退休。
显式子策略覆盖父策略，None继承父策略。只有constructor子可以创建新代次；预构造实例不能
凭空恢复。该入口不会用root spawn伪装父子关系。实例config仍遵循先退休的契约，不注入init。

工厂与子创建在接口返回future前保护输入。未poll、错误类型、未绑定上下文、路径冲突、停止系统
及取消等待均保留清理责任。工厂和监督策略分别退休；Actix实例actor/config/strategy也分别退休。
已绑定上下文使用系统有界清理池；未绑定Actix上下文使用当前executor和共享单槽清理池。
若连executor都没有，只能同步拒绝清理，并逐项隔离析构panic，不创建隐藏runtime或无界线程。
内置系统使用独立生命周期executor保留清理责任，未绑定上下文及第三方实现须另核对；用户代码中的abort、析构内部双panic及永不返回不属于
可恢复保证。构造器是同步函数，应自行保证终止；取消等待不能强行中断正在运行的用户代码。

`neutral_runtime` 示例在两个后端执行命名根工厂、实例子、工厂子、消息及父停止。
双引擎契约见 `test_neutral_factories.rs`，输入边界见 `test_child_factory_inputs.rs`。
第253批已接通旧facade开放注册及独立shutdown所有权；!Send owner-thread构造/轮询已另有Local接口与测试，见末节；core-lab生产接线仍须独立核销。

### 生产门面开放运行时与共享关停（第253批）

`ParrotActorSystem::register_runtime(name, Arc<dyn AsyncEngineRuntime>, default)`
接纳第三方生产异步引擎；门面自身实现 `AsyncEngineRuntime` 与可选工厂能力。
`spawn_on` / `spawn_factory_on` 选择具名引擎，默认 trait 入口使用当前默认引擎。
可执行示例：`cargo run --locked -p parrot-actor --example facade_runtime`。它在真实
Thread、Actix 和应用自定义委托实现上验证消息、原生 lookup、工厂及共享关停。

- 注册名称保留不透明键（包括空串）；实例/工厂路径遵循中立接口验证规则，非法
  路径与零重启窗口在进入外部创建回调前拒绝。用户输入在返回 future 前取得清理
  所有权，未 poll 丢弃、找不到引擎、缺失能力及关停拒绝分别清理 actor/config/capture。
- 引擎选择在创建方法调用时捕获，后续替换不重定向已经返回的 future；真正 poll
  时再次检查门面是否开始关停。注册替换与 `unregister_system` 返回旧引擎，**不自动
  停止旧引擎**。调用方负责其生命周期；移除默认名称会选择剩余字典序首项。
- `runtime(name)` 返回共享句柄，保留其原有 shutdown/准入契约。已知 Thread/Actix
  自动归一化，混合原生/开放注册别名使用相同底层 registry 身份。外部实现只保证
  同一个 Arc 的别名去重；不能发现任意 wrapper 是否隐藏相同底层资源。
- `AsyncEngineRuntime` 增加 `Any` 父 trait，用于归一化及识别门面嵌套；已有 `'static`
  实现不需要增加方法。已知门面组合拒绝自环和间接环，并串行化并发图变更；不反射
  自定义 wrapper 内部的依赖图，扩展实现仍须避免隐藏的循环委托。
- 中立 `get_actor(&str)` 委托实际引擎，默认优先、其余按名称排序且别名去重。
  原生 Thread/Actix 在注入消息网关后支持显式 `parrot://`；外部 runtime 保留其
  自身能力。旧 `ActorSystem::get_actor(&ActorPath)` 保留 facade remote/prefix/mirror
  路由；中立入口不额外套用 facade 的前缀处理器或镜像包装。
- 泛型原生 typed 创建只支持对应的内置引擎，第三方返回明确错误。可选工厂 accessor
  取决于当前默认引擎，可随替换改变。`AsyncEngineRuntime` 未声明广播能力，注册
  任意外部 runtime 时，门面广播在任何原生投递前拒绝；全原生目录按底层身份去重。
  Thread 泛型广播保留 `Clone + Send`，支持非 Sync 消息；已擦除的 `broadcast_message`
  仍要求该 payload 具备现有 CloneableMessage 适配，无法恢复被擦除的任意 Clone。

`shutdown_runtime(&self)` 在首次 poll 时关闭创建/引擎注册/移除/切默认准入，捕获
当前引擎并交给独立 Tokio task，同时启动各引擎和镜像清理。旧 consuming shutdown
也复用此入口。任何等待者取消都不放弃其它引擎；重复或并发调用取得相同的首次结果。
扩展 shutdown 入口和 future 的 panic 被隔离，其它引擎仍会得到关停机会。

正数 `config.timeouts.system_shutdown` 限制门面回执等待；超时保持错误且继续拥有后台
清理，清理晚完成不会把历史超时改写为成功。零表示不加门面期限，底层引擎仍执行自身
期限。状态保留当前引擎快照；owner 未结束或底层仍未 Stopped 时不虚报 Stopped。
门面使用独立生命周期执行器，原宿主退出或调用时没有当前Tokio handle不直接使关闭失败；
所借用的业务executor、第三方runtime及生命周期执行器本身的可用性仍各有边界。同步扩展回调必须及时返回，
框架不能抢占不合作用户代码、恢复 abort 或析构内部双 panic。

### 静态创建的取消边界

Thread/Actix 静态实例和工厂入口（包括 single-protocol 便捷方法）与 `TypedContextExt` 四个子创建方法，在返回创建 future 前就为输入建立清理所有权。因此可以直接取消一个从未被 poll 的创建 future：不会构造或注册 actor，活动运行时会清理实例／工厂捕获及策略。普通 `.await` 用法及类型化消息通道不变。

外部 typed context 没有静态创建桥时，轮询返回拒绝错误；输入析构失败则返回可观察的清理错误。存在当前运行时则独立清理；无运行时则同步隔离析构。此规则不能用于推断动态原生创建 wrapper 的取消语义。

### 动态原生工厂的取消与退休

`ThreadActorSystem::spawn_supervised[_with_config]` 与 `ActixActorSystem::spawn_root_factory[_with_strategy]` 和静态工厂一样，在方法调用时接管输入，未poll就取消也不会在调用者上运行用户捕获的析构。调用方式仍是 `.await`，正常构造、重启和路径准入规则不变。Thread引擎配置中的MessageAdmission与工厂捕获分别退休。

共享工厂的清理任务被其执行器取消后，责任会保留到最后一个实际构造／prepared output完成；完成回执不会因task退出而伪造。无可用执行器时收尾可能同步执行，阻塞用户代码仍须自行终止。直接丢弃所有工厂owner而不等待退休不会得到调用者可观察的成功回执；若还有prepared output，其discard仍会报告最后一次捕获清理失败。动态原生实例及门面wrapper的调用时输入保护见后文第260/263批；所有入口的统一有界接纳仍未交付，不能把输入保护等同容量有界。

### 生命周期 panic 的二次析构

动态引擎的初始化、消息／批处理、停止与资源退休，以及上下文任务，现在隔离 panic payload 自身的析构。正常字符串 panic 的诊断含义不变；非字符串 payload 和过长字符串使用统一的受限文字，二次析构 panic 会追加明确诊断。不要依赖完整任意长 panic 文本或未知 payload 的 Debug 输出作为业务协议。

上下文任务的关闭／容量拒绝仍不获得任务槽位；若被拒绝 future 的析构失败，调用返回 `ActorError::Panic`，不会让该析构 panic 直接逃出拒绝调用。已经准入的任务则在实际清理、释放槽位后让 join 返回稳定错误。修复不改变 Resume 策略的实例身份，也不把运行时异常当作成功消息回复。

上下文任务保留独立的用户 future 与取消监听，仍优先检查取消，但不把用户输入移入取消 select 的临时所有权。输入 future 的 poll 和 Drop 分别失败时，框架分别隔离并保留首个失败；这不提供用户 future 内部任意局部变量双重 unwind 的恢复保证。

### 定时任务异常退出和取消

一次性及周期定时任务被执行器放弃或发生投递异常后，不再残留失效的取消注册项。正常取消与容量设置的调用方式不变。投递 future 的独立 poll／Drop panic 由框架分别隔离；已准入任务的清理失败通过 generation join／首次 actor stop 报告，周期任务在投递存储析构失败后终止。周期仍为固定延迟，不补发，不提前克隆消息。

区分持有 generation 的重复 join 和重新查找路径的 stop：前者保留首个错误；Thread 路径引用在 actor 注册移除后再次 stop 会得到 ActorNotFound。不要把后者当作原任务清理失败被改写。

### 定时注册 future 的输入生命周期

`ActorContext::schedule_once`／`schedule_periodic` 与 `ActorContextScheduler::schedule` 的调用及await方式不变，注册仍惰性执行。输入在调用时已有独立清理所有者，未poll取消不会让两个输入的析构panic在调用者上合并成abort。拒绝调用保留普通拒绝原因；若输入清理失败，则返回清理错误，未准入任务不影响既有generation join。

系统时间溢出在任务启动前返回，失败注册不占用任务额度。已准入定时任务的clone／构造／析构异常仍需通过actor停止回执观察，首个执行异常不会被后续清理异常覆盖。普通任务业务错误的语义不变；其错误对象自身的Display／Drop panic现在按清理失败隔离和报告。

### Native instance creation and cancellation (Batch260)

Thread `spawn_root_typed_thread`, `spawn_typed_with_config`, `spawn_at`, and Actix
native root/strategy/boxed entries remain awaitable. They own independent inputs
before returning their future. Dropping an unpolled future starts isolated cleanup
without registering an actor; dropping a future alone is not a disposal receipt.

Thread `spawn_at` now shares managed instance cancellation and publication capacity.
It preserves explicit parent, path and scheduling configuration, without inventing
an `A::Config`. Match `InvalidConfig` for invalid batch size and `SystemShutdown`
for a closed system instead of the former `SchedulerError`. Disposal failure returns
`DisposalFailed`; an earlier creation-configuration failure retains precedence.
Timeout does not imply that background destructors have finished.

These creation contracts do not extend to unverified facade/erased outer wrappers.
Published Thread admission-policy ownership is specified separately below.

### Thread message admission lifetime (Batch261)

The logical actor now owns one managed admission policy across successful
supervised restarts. Final stop closes new callback admission, waits for callbacks
already executing, and joins disposal of the framework's original policy lease.
Ordinary and recursive policy destructor panics are reported as stop failures.
Cancellation or timeout of a stop waiter does not cancel that work or release the
actor path before actual retirement. User callbacks must still be short and must
not wait synchronously for their own actor's stop, which joins those callbacks.

This changes retained-handle behavior: keeping a mailbox, processor, or a clone of
its framework configuration no longer retains the raw policy after stop. The
policy in such a configuration is a logical-lifetime proxy; direct `prepare` calls
return `MailboxError::Closed` once it closes. Do not reuse a processor's config to
create an independently owned policy for another actor. Retain the original
application configuration or supply a fresh policy instead. Framework config Debug
does not invoke the raw policy's user-defined Debug implementation.

Original policy Arcs retained by the application remain application-owned. Stop
only releases the framework lease; it does not wait for those external Arcs or
claim to observe their eventual final destructor. Policies shared by several
logical actors are therefore destroyed only when their last original lease goes
away. The lifetime releasing that last lease observes any destructor failure.

Admission callback panics become message rejection for both ask and tell, including
panic payloads whose own destructor panics. Normal `MailboxError` variants remain
unchanged. This does not establish panic isolation for every user error formatter
or message destructor elsewhere in the runtime. Child factory APIs currently do
not accept a per-child `ThreadActorConfig` admission policy; this change does not
add that API or imply new group policy configuration support.

### 外层门面与 erased 创建输入的所有权（第263批）

旧门面 `ParrotActorSystem`、`ActorSystemImpl` 和 Thread 的内置 erased 创建入口，
现在在返回 future 前分别接管 actor、配置与适用的引擎配置。未poll取消会启动独立
清理，不会仅因创建 future 而初始化或注册 actor。丢弃 future 本身不构成清理完成
回执；内置门面使用独立生命周期执行器，不能仅因原宿主退出就推断转为同步清理。

缺少／关闭的门面、错误引擎、不支持的泛型入口、erased 配置类型不匹配等拒绝路径，
在注册锁外等待各输入实际退休。正常析构保留原拒绝错误；析构失败返回清理错误。
取消拒绝等待不会取消已开始的清理，阻塞的用户析构仍须实际完成。

旧门面的默认／命名引擎仍在首次 poll 时选择；engine-neutral 的 `spawn_on` 与
`spawn_factory_on` 保留原先调用时选择规则。`.await` 用法及结果类型不变，内部以
显式 `BoxedFuture` 建立调用时所有权，不承诺匿名 future 的具体类型稳定。普通
`async_trait` 自定义实现仍兼容。

内置 `TypedSpawnPayload` 的直接 trait 入口也受保护，显式路径保持准确。
自定义 `ErasedSpawnable::spawn_on_path` 默认实现拒绝显式路径请求并等待输入清理；
自定义payload必须覆盖该方法才能提供精确路径支持，详见后续第267批说明。
框架向外部 runtime／payload 转移输入后，外部实现负责其后续行为。
本项不涵盖全局业务错误身份与来源链，也不替代 context 消息／watch 入口审计。

### 停止错误回执的来源与所有权（第267批，整合264候选）

Thread／Actix 动态实例、动态工厂、静态实例及静态工厂的停止错误回执保留原始
业务错误。并发等待者共享同一错误对象；取消一个等待者不会使其他等待者丢失来源。
`ActorError::Other` 的标准 `Error::source()` 现在包含原始错误自身，根错误也不会
被跳过。共享回执引入内部包装层，请沿标准来源链或 `anyhow::Error::chain()` 查找
业务具体类型，不要假设它始终位于最外层。显式 Display 保留业务文本，包装前缀
可能改变。Thread 停止钩子的业务错误由原来的字符串 `ShutdownError` 改为携带
来源的 `Other`；系统超时／panic 类别及 Actix 停止超时的 `TimeoutDetail` 保持。

所修停止路径的框架监控对 Other 使用固定摘要，不调用任意业务 Display；调用者
仍可显式检查／格式化业务来源。最后一个框架共享错误所有者的析构受到保护，活动
运行时上的阻塞析构不阻塞错误接收者，析构 panic 被隔离。宿主退出后沿用同步保护
兜底，不承诺没有执行器时异步析构。调用者保留的错误不是 actor 必须等待的退休
任务，actor／系统可以先关闭，而来源引用在错误所有权存活期间保持有效。

后续资源清理失败时仍优先报告清理错误，被替代的业务错误也安全释放；未新增
公开复合错误类型。此项不涵盖初始化、消息回复和监督决策中其它错误转换路径，
不能视为整个错误子系统的全面保证。

### 自定义 erased 显式路径与静态 panic 隔离（第267批）

`ErasedSpawnable::spawn_on_path` 的默认实现不再忽略请求路径并自动创建 actor。
没有覆盖该方法的自定义 payload 仍可使用 `spawn_on` 自动创建；显式路径请求
会在独立清理 payload／engine config 后返回不支持的错误，不执行业务创建回调。
清理失败优先报告真实清理错误；取消等待不取消已开始的退休。自定义实现要提供
精确路径能力，必须覆盖 `spawn_on_path`；内置 `TypedSpawnPayload` 的精确注册及
冲突拒绝行为保持。此项修正早先第263批记载的默认 fallback，不替外部实现承诺
其路径语义。

静态 Thread／Actix 分派中的 panic 载荷现在使用与受保护输入相同的清理边界；
载荷析构再次 panic 不再破坏原始消息回复、Resume 或终止通知。静态邮箱退休
始终消耗每一个捕获到的 panic 载荷，即使已经存在更早的清理错误；仍保留第一项
清理失败，并继续释放后续消息和 actor。Thread 执行 panic 在后续清理覆盖结果
之前转换为稳定诊断，实际退休后的 watch 事件保留正确代次和终止原因。
非字符串 panic 不执行用户格式化，诊断有长度界限；极端递归析构 panic 仍沿用
现有保护机制泄漏最后一层 panic 载荷，避免二次展开导致进程 abort。

监督策略捕获的退休也使用相同的递归panic保护。取消一个等待者后仍保留实际
析构回执，排队中的退休任务被其执行器取消时仍报告真实析构结果；没有运行时
时释放最终策略所有者也不会向外泄漏panic载荷析构引发的二次panic。

这不是对所有任意用户析构或全部错误路径的全局保证。stream poll、shared worker
中的其它手工转换，以及监督决策／消息回复的错误来源链仍需独立审计；M4性能
门槛及其他原项目目标保持开放。

### Batch 271: executor and stream panic ownership

Shared workers convert batch-construction, isolated-poll and future-retirement
panics through the bounded payload helper. Callers no longer receive a raw Tokio
JoinError owning a hostile panic payload. Cancelled future disposal also isolates
recursive payload destruction. Stream poll payloads retire before awaiting error
callbacks, so callback rejection/cancellation cannot inherit their raw destructor.
Ordinary error text and stream callback ordering remain covered by contracts.

Dedicated workers catch both batch future construction and polling; initialization,
batch and cancelled-work disposal failures publish stage-specific diagnostics and
continue processor cancellation and retirement. New tests check retirement,
capacity release and subsequent executor progress. This does not certify every
custom Processor implementation or OS-thread join failure path.

Framework-owned ActorError/SystemError values retain concrete diagnostics across
private receipt wrappers. Summary traversal is iterative and bounded to64 known
wrappers, never calling an unknown business error's Display or source method.
This repairs the typed grandparent cleanup diagnostic regression found during267
full host/Linux validation; existing descendant diagnostic assertions remain.

Recovery requires panic=unwind. If payload destruction panics recursively, the
existing helper leaks only the secondary payload that cannot safely be destroyed
again. Non-returning synchronous user code remains non-preemptible.

## 类型接口、日志和退休

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/ENGINE_MIGRATION_GUIDE.md)。

TypedActorRef（包括 into_dyn 桥接后的交付）在受管容量等待、原始 flume
SendFut 等待以及 ASK 回复接收期间分别持有独立清理边界。未入队消息在取消、
超时、封口和断连时析构一次；取消和超时不能将该消息继续投递。已经决定的
Stopped／Timeout 错误保持原分类，不被后续消息析构 panic 替换。

取消 ASK 时，接收侧拥有但未交付的回复独立清理；正常返回的回复仍归调用方。
回复与封口同时就绪时维持既有 reply-first 选择顺序。适配层不使用 unsafe、
不额外装箱每条静态消息，也不把同步清理转交后台。此次不改变消息 metadata
读取时机、inject/extract 次数、公共 flume 类型或单个 deadline 覆盖准入与回复
的约定。同步析构不可抢占，panic=abort 与用户对象内部的双 panic 不可恢复；
直接操作公共原始通道的调用方仍负责其拥有对象的清理。

此批只认证上述传输所有权边界。任意用户 inject/extract 回调、任意 delegate
future、动态生命周期和原始 consume_one 的异常语义不由这些测试证明。没有
新增性能认证；既有性能门槛及生产接线、规模/WAN、发布认证等目标继续开放。

### Batch326：原生构造取消的观察与回归判据

本批保留324的typed传输修复，改进原生组件取消测试的观察方式。native destroy
事件发生在卸载hook内部，不能据此推断宿主清理回执和引擎注册表撤销已完成。
测试仍被动等待注册表撤销，保持原有5秒上限；轮询间隔改为2ms timer，使观察
任务真正挂起，而不持续读取注册表。超时报告原生事件、剩余路径和清理记录。
测试不主动stop被观察actor；同时检查未构造下一实例、construct/drain/destroy
各一次、无重复drain/未drain销毁及无遗留清理记录。

324的首次完整workspace有一项上述等待超时，保留为失败记录，未验收。20轮
预先限定的诊断未复现，不能证明原失败原因已经确定，更不能抹去首次失败。
本批没有修改原生生产生命周期实现，也没有放宽时限。最终新源码须经过完整
工作区及两平台真实native测试；跳过注册表撤销和取消后继续构造的生产变异
必须仍使强化后的测试失败。该测试同步改进不等于性能或全项目发布认证。

### Batch327：日志初始化、文件输出与并发契约

日志的console/file使用相同的格式、时间、位置、线程和target过滤配置；JSON
不含ANSI。RUST_LOG设置覆盖全局默认level，显式target_filters继续按目标追加。
开发、生产、测试文件入口分别使用对应profile，不再回退为默认profile。

init_with_file在返回成功前以append方式打开文件一次，打开失败返回真实I/O错误，
且仍可重试。已有外部全局subscriber时返回AlreadyExists。Parrot首次成功初始化
后所有后续入口均为无副作用的no-op，包括修改配置、文件路径和use_file选项。
并发初始化仅首个成功调用安装输出，其余不会创建未使用文件。并发记录由文件
writer串行写出，测试验证128条JSON记录完整、不重复、不丢失。

init_default(true)现在实际追加写当前目录的parrot.log；公开DEFAULT_LOG_FILE
描述该默认文件名。false只输出console。需要显式路径和可恢复启动错误时使用
init_with_file；带文件的便利入口在初始化失败时panic，init的既有stderr报告
行为保留。文件可能在subscriber安装失败前已经创建；无日志轮转、保留策略、
跨进程记录原子性或fsync耐久性保证。此次修复不将日志输出成功等同磁盘持久化。

新增18项隔离进程契约（全局subscriber不能在同进程重置），覆盖初始化失败、
重试、环境过滤、格式/profile、append、默认flag和并发组合。原326源码同一组
契约4通过14失败；候选18通过，10个编译成功行为变异被检出。日志模块示例
纳入rustdoc编译/执行，线程示例显式join。完整验收以327最终记录为准。

### Batch330：日志宏兼容性与消息转换回调边界

本批组合328和329已通过独立回归及变异验证的候选。公共日志宏通过$crate绑定
Parrot自己的tracing宏重导出，支持重命名Parrot依赖且无需额外直接依赖tracing，
调用方同名模块也不影响解析。新增info_span/debug_span重导出，8项字段契约
检查每个包装宏的两种形式；独立消费端覆盖全部16个宏分支的编译和实际运行。

TypedActorRef的inject/extract，以及ActorRefExt普通和重试ASK的extract_result，
现在使用已有的用户回调panic隔离边界。转换panic返回ActorError::Panic；普通
转换错误保持原值，不自动重试。inject失败发生在入队前，不投递消息；extract/
extract_result失败发生在收到回复后，不能据此推断业务没有执行或已经回滚。
重试ASK不将回复解码失败交给重试谓词，避免重复业务副作用。

调用转换函数一次；消息和回复按已取得的所有权清理。非字符串panic payload
及其析构异常按现有策略隔离并记录。此边界不能恢复panic=abort，也不能恢复
完全发生在用户回调内部的双重panic；任意delegate future、原始consume_one和
其他动态生命周期回调的异常语义不由本批证明。无新增unsafe、每条静态消息
装箱或公共参数的Send/Sync约束，原准入/等待期限和reply-first语义保持。

30项转换契约在原327为12通过18失败，修复后30通过；5个编译成功的边界移除
变异被检出。宏候选另有8个字段丢失行为变异。本批新增自动测试38项；16个
消费端宏分支和输出记录是测试内断言，不重复计数。完整验收以330记录为准，
328和329不单独宣称已完成主源码验收。性能及其余原始项目目标继续开放。

另外将两个MessageContainer忽略示例改为可执行的公开BoxedMessage/SharedMessage
示例。MessageContainer仍为私有适配器；示例不再使用外部不可访问类型、未定义
actor或未等待的send。共享示例验证Arc身份和原payload保持。没有改变转换实现。

327最终业务制品校验发现日志rustdoc示例在源码目录生成application.log，导致
源码输入清单变化。327保留为未验收快照。330将四个固定路径文件初始化示例
改为no_run编译；实际文件输出继续由临时目录中的18项契约验证，文档专项额外
比较完整业务源码输入清单不变。业务制品新鲜度校验保持严格，不忽略未知文件。

### 直接 ActorRef 委托 future 的错误与取消边界（Batch331）

ActorRef 默认 send_with_options/deliver_with_options，以及 ActorRefExt 的 ask、
tell、ask_retrying，现在分别隔离底层 future 的构造、每次 poll 与最终析构。
返回已有 boxed future 的自定义实现无需修改签名；新增保护复用该 allocation，
不新增每条消息的 future 装箱，也不增加公开 Send/Sync 约束或 unsafe。

普通传输错误与首个 poll panic 不被后续 future Drop panic 覆盖。成功结果只有
在 delegate 完成清理后才进入解码/交付；清理失败时回复被独立退休，返回
ActorError::Panic。无效 priority/retry 仍在投递前拒绝，原错误不被消息析构替换。
未 poll 取消及等待期间取消分别清理已经取得所有权的消息、future、克隆引用；
取消不撤销已执行的业务。默认 tell 的超时仍保留 Timeout 分类。

ask_retrying 仍需显式重试谓词同意；delegate 的构造、poll、清理错误都属于
该尝试的失败，可能已执行业务，谓词同意重试即可能重复副作用。回复解码错误
仍不进入重试谓词。不能仅依据 Panic 分类认定业务尚未发生。

这些边界适用于上述适配层，不能替代原始 send/deliver 或其它动态生命周期
实现的自身责任。panic=abort、用户函数或单个对象内部在展开期间的双重 panic、
同步回调永久阻塞仍无法恢复。未使用取消监督、降低门槛或省略 deadline 换性能；
本批功能验证不等于性能或整个项目认证。

### 所属线程的本地 typed 根 actor（Batch336）

`Arc<ActixActorSystem>::spawn_local_typed::<A, M, _>(constructor, path)`
将 `Send + 'static` 构造闭包送到一个 arbiter，在那里构造 `A: LocalTypedDispatch`。
actor 可包含 `Rc`、`RefCell`；`LocalBoxedFuture` 不要求 Send。构造、初始化、
handler 的构造/poll/析构、stop hook 和 actor 析构均留在所属 arbiter。消息和回复
仍要求 Send。构造闭包要求 `Fn() -> A + Send`，不要求 Sync，运行时最多调用一次。
必须在闭包内新建 Rc，不能把已经存在的非 Send actor 捕获并跨线程移动。

`LocalTypedActorRef<A, M>` 仍可跨线程使用，并复用 typed 通道的容量限制、单次
请求 deadline、动态桥接和死亡通知。`LocalProtocol<A>` 只是协议身份 marker，
不含 actor 实例。当前需手写 `ParrotMsgVariant<LocalProtocol<A>>`；已有
`ParrotTypedDispatch` 实现可通过 blanket impl 使用本地入口，但没有自动取消
已有 Send trait 的类型约束。完整可运行示例见 `crates/parrot/examples/local_runtime.rs`：

```sh
cargo run --locked -p parrot-actor --example local_runtime
```

spawn 返回成功表示路径及邮箱准入，不表示初始化成功。排队消息等待构造和初始化；
失败时真实注册表、死亡通知及停止回执反映生命周期。未 poll 就取消 spawn 不构造
actor，已取得所有权的构造捕获仍会清理。构造捕获的 Drop 失败会阻止初始化；
捕获仅要求 Send，其清理不承诺固定线程，actor 本身的析构则在所属线程。

stop/shutdown 保留实际清理责任。同步构造、handler 单次 poll、Drop 都无法强制
抢占；它们阻塞会占用所属 arbiter。停止超时不等于资源已销毁；超时之后仍要完成
实际退休，取消等待者也不撤销该责任。`panic=abort` 及用户单个函数/对象内部的
双重 panic 不在可恢复范围内。跨 await 不应持有会与其他任务冲突的 RefCell 借用。

上述 `spawn_local_typed` 仍是一次性根入口；当前另有 `spawn_local_typed_factory`
及其策略版本，`TypedContextExt` 提供Local子实例/工厂。中立目录通过可选
`AsyncLocalRuntime` 创建Local根工厂，context通过 `local_spawner()` 创建Local子工厂；
facade提供 `spawn_local_factory_on`。`ParrotTypedActor` 支持 `local, lifecycle` 派生。
对应入口和行为分别见 `test_local_factory`、`test_local_factory_children`、
`test_neutral_local`、`test_neutral_local_children`、`test_derived_local_runtime`。
这些接口的存在不能代替当前版本完整 !Send 矩阵验收；Thread或不支持Local的外部引擎
不会因此自动具备该可选能力。

### 未交付创建结果的真实退休

外部 runtime 的创建 future 返回 actor 后，如果 future 或最后一个 engine owner
清理失败，facade 会撤销该尚未交付的结果。对于支持 `retirement_status()` 的引用，
公开 `stop()` 超时不代表实际退休：框架继续持有原结果和有限清理预约，直到同一
逻辑 actor 的回执为 `Retired`。取消创建等待者不取消这项清理责任。清理等待不占
同步析构 worker；健康创建结果正常交付后，其停止权仍属于调用者。

公开方法签名、正常创建的准入含义以及原 `stop()` 超时回执保持原合同。清理失败
路径可能等待超过公开停止期限；永久阻塞的用户析构无法被强制完成。不支持独立
回执的外部引用按自身 stop 合同处理，适配器应转发原引用的退休能力，不能用
`is_alive=false`、路径复用或 `ActorNotFound` 冒充真实退休。状态回调应非阻塞；
已报告 Pending 后丢失回执或持续抛异常时，框架保留有限所有权并记录诊断。

## 复核基线

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/API-BASELINE.md)。

**R5 补充基线**　[订单互调记录](../../docs/SCHEME-EXAMPLE.md) 和 [原始报告](../../docs/progress/evidence/scheme-interop-b78cd72b-r5.json) 对应 b78cd72b 与 3a51e9f6。Thread 仓外八项测试通过，两个主控入口结果一致。仅验证 T35-01.01，通用服务注册和正式适配包仍待开发。此前各版分析与原型说明见[归档](../../docs/archive/api-20261217/README.md)。

2026-12-17 · macOS arm64 · rustc 1.98.1 (48a229cea 2026-09-01) · T29-01.01

整合源码 acc21345c363dd4bef33f1739a18363beaafdd73，文档输入 91b967478edb3c49752a8e769b166243e3195eff。分支 codex/api-integration-20261217 合并 master 429f2389 与 features/2026-12 b2f02b18。共同祖先 5d8e1802。首次采集以合并提交为准，后续计划与工具改动不回写测试报告。

### 重跑仓外消费者

在独立目录 api-repro 下保留 minimal 和 consumer 两个工程。将 parrot 链接到上述合并提交的源码根。两个工程都声明自己的 workspace，使用标准 Tokio 和相对路径，不继承主仓补丁。在同一工具链且本机有锁定依赖缓存时执行下表命令。

| 工程 | 命令 | 观测结果 |
|---|---|---|
| minimal | cargo check --offline --locked | 仅直接依赖 parrot-actor，预期 101，实测 101，派生报 E0433，找不到 parrot_api |
| consumer | cargo run --offline --locked | 直接依赖 parrot-actor、parrot-api 和 Tokio，退出 0，输出 first=2, second=5 |
| consumer | cargo test --test contracts --offline --locked | 退出 0，四项通过，无忽略、无筛除 |

1. init 受阻时引用已可见，tell 已获接纳，放行前业务执行次数为零。T30-01 增加独立的首次就绪结果。
2. 同实例静态 ask 使用配置的 80 ms 期限。超时后业务仍产生效果。转换成动态引用后，240 ms 观察窗结束时仍在等待，放行后成功。T31-01 需同时验证新策略和旧入口。
3. 退休后在同路径重新创建，旧引用提交失败，新实例没有接收旧消息。T30-03 保持这一隔离。
4. 只实现生命周期 trait 而未在派生中启用 lifecycle，钩子计数为零。T30-02 为新入口补编译期约束。

批次 api-baseline-acc21345-r1 对应 docs/progress/evidence/api-baseline-acc21345-r1.json，SHA-256 为 4742248c5a72b3af773f2b20d24bf58173c6bcacd12217f4e29eaa3a5fde5e79。报告记录两个清单、锁文件、源码和测试摘要，verified_task_ids 为空。单包编译问题仍存在，修复时必须另建批次并把目标退出码改为 0。尚无公开发行包、Linux、跨语言、真实用户计时或整仓通过结论。

### 独立的合并验证

合并时 14 个 master 测试别名与功能分支的 flume 库名冲突，独立工程编译报 E0463。合并提交采用功能分支的 Flume 测试文件，移除了过时别名。使用 cargo test --offline --locked --manifest-path vendor/flume/Cargo.toml --lib --tests，默认、全特性、禁用默认、仅 async、仅 select 和默认 Release 的通过数依次为 294、294、217、278、232、294。各组重叠，单独报告，不用于判定 API 主任务。

### 文档数据来源

原文档工作树停在 6772d720。master 引用 92f9a87a，功能分支的 91b96747 在该版本上追加 46 次提交。整合前保存点 20261217T064744Z-2653dd81 含 R126 的 55 个任务与 1,657 个批次。合并版保留原任务状态、失败记录和历史限制，补齐四个未入库的文件。前三项与索引中预先固定的哈希完全一致，未用于主任务裁定。第四项是任务链接，原先未固定摘要，仅为本次补全记录哈希。来源为本地功能分支文档目录，路径相对 docs/review/independent-2026-10-08。

| 文件 | SHA-256 |
|---|---|
| crawler-native-runtime-20261208/result.json | 23e3dfcee38d8ffde2e0f2595ebfabf5c1e7ab332620119c005314df44186bc8 |
| mac-historical-build-space-20261208/result.json | c25425b68ff84bc517d3c09644fb46c62e1bf59cc117ce04a433ac330b574b06 |
| outbox-admission-limits-20261208/result.json | 3035b78ac8750ce5b379ffcf09f6aa4650ec4e0a2cb9859cc780e13527d5326b |
| runtime-measures-20261215/measured.json | afabd9c7ad8f9ddbe9704b42fd2d8a532563a33a314dfe7d9e9db0a71a6549c0 |

### 当前方法式原型验证

在 b78cd72b 上复测 `#[tell(CounterMessage::Add(amount))]` 与 `#[ask(CounterMessage::Read)]`。执行 cargo test --locked --offline --lib，Thread 和 Actix 两项通过。追加 --features wire-check 后三项通过，类型上的 RemoteMessage 协议键不变。仅验证仓外原型与本地回复，正式 API 尚未验收。

Parrot-Actor方法宏原型-现行.zip 的本次 SHA-256 为 d47444bed7759037d64495d24cf96af00b3e82c9bfe381c071ac0f07a25436e8。下列 R3 与 R2 实验保留历史名称，开发以 API-STANDARD.md 为准。

### R3 方法标记与协议键共存（历史）

在 b78cd72b 的独立原型中，方法标记改为 `#[remote(CounterMessage::Read)]`。执行 `cargo test --locked --offline --lib`，Thread 和 Actix 两项通过。增加 `--features wire-check` 后三项通过，同模块中 RemoteMessage 的 `#[remote(key = "bin:demo.CounterSnapshot#v1")]` 保留原键。只验证方法请求回复与消息键可以并存，未验证跨节点传输。此命名调整不改变主任务状态。

原型包 Parrot-Actor方法宏原型-R3.zip 的 SHA-256 为 9a6b87423fbe11847436cbdd20790b752c6b48082e9a2987105c06067d642134。

### R2 方法式 Actor 仓外实验

T34-01.01 在 b35cb8196df072a41f0d89f1eb01fa198aebca1f 对独立宏工程执行 cargo test --locked --offline --lib。Thread 和 Actix 分别验证初始状态、两次累加读取 2 和 5、异步路径查询、正常停止钩子和停后拒绝。另在独立副本追加 Reset 及将 Add(u64) 改为 Add(String)，使用同命令追加 --no-run，均按预期退出 101，分别命中 E0004 与 E0308。

原型包 Parrot-Actor方法宏原型.zip 的 SHA-256 为 a3717368ba480b7b9f8968b121034c813c363d76be650e9b846194dcacffe63c。报告 docs/progress/evidence/actor-methods-b35cb819-r2.json 的 SHA-256 为 a97bf14754faca9b56cf84a9ef461af9fe313cace7beb23ad1e10301a35d55b8，内含源码及锁文件摘要、变更内容和实测退出码。verified_task_ids 为空。实验需要独立宏包及直接依赖 parrot-api，尚未验收正式单包入口、旧项目升级、同进程混用、远程或 Local 方法宏。
