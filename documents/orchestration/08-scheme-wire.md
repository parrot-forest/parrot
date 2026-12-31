# Scheme v2 与常驻运行时

把一个精确分数从 Scheme 送入节点、暂停、恢复，再返回 Scheme。只比较打印出来的十进制文本很容易漏掉精度损失。要同时核对值的类别、分子分母、原操作和恢复后的权限。再加入一个名称相同的符号和字符串，确认它们在一次往返后仍可区分。

## 三层接口的职责

原生值在 `parrot_scheme::Datum` 表达。宿主引用应由宿主掌握生命周期和访问权限，跨进程不能把内存地址解释为可用引用。编排 API 处理协议头和有界字节帧。适配器负责节点与宿主互调、值投影和继续执行。需要 JSON 的消费端显式选择投影，遇到无法无损表达的精确数或特殊类型时，应定义拒绝或带类型的应用表示。新的持久协议不要依赖旧版 `InlineSchemeHost`。

[协议源码](../../crates/parrot-orchestration/parrot-orchestration-scheme-api/src/wire.rs)规定版本二，编码名为 `parrot-sexpr-1.0+datum`。头部上限为六十四千字节即 65536 字节，载荷上限为 1048548 字节。两者分别受限。调用 `wire::SchemeWireEnvelope::decode(frame, expected_flow)` 时，期望的流程版本从部署配置取得。载荷摘要只能检测损坏。身份、权限、预算和绝对期限必须与已认证的宿主策略核对。

## 常驻宿主如何恢复

启动时准备模板和允许调用的能力。将同步执行与异步等待分开，建立每个请求的操作身份。原生挂起返回的 `PendingToken` 由对应宿主管理，业务持久化需要的是可恢复记录。进程重启后，不应把旧 VM 中的指针或临时令牌当成新 VM 的有效继续点。将已领取但尚无终态的操作先交给只读查证入口。对账期间发生撤权，也要重新校验访问资格。

用三个负例检验这一边界。第一，帧能正常解码但属于另一流程版本，拒绝进入业务过程。第二，帧摘要正确但租户与调用方不符，拒绝读取其他租户的续跑记录。第三，原过程已经提交业务写入，回调到达前常驻宿主关闭。重启后只能确认原结果，不能再执行一次原写入。对每项分别观察拒绝时机、业务调用数和遗留令牌数量。

## 源码定位与公开成员

按全特性库存列出，成员按名称排序，枚举顺序不代表协议编码。源码行对应 `2a107d01`。表内只列直接公开成员，完整泛型、实现和特性条件以源文件为准。

|定义与位置|字段或枚举分支|固有方法或契约方法|
|---|---|---|
|[`parrot_orchestration_scheme_api::wire::SchemeHeader`](../../crates/parrot-orchestration/parrot-orchestration-scheme-api/src/wire.rs#L30) struct L30|`application_id`、`budget`、`capabilities`、`deadline_unix_ms`、`encoding`、`flow_version`、`message_type`、`node_id`、`request_id`、`run_id`、`tenant_id`、`trace`|—|
|[`parrot_orchestration_scheme_api::wire::SchemeWireEnvelope`](../../crates/parrot-orchestration/parrot-orchestration-scheme-api/src/wire.rs#L46) struct L46|`header`、`payload`、`payload_digest`、`protocol_version`|`decode`、`encode`、`new`|
|[`parrot_orchestration_scheme_api::wire::SchemeMessageKind`](../../crates/parrot-orchestration/parrot-orchestration-scheme-api/src/wire.rs#L16) enum L16|`Cancel`、`Event`、`Invoke`、`Observe`、`OutcomeUnknown`、`Pause`、`Reply`、`Resolve`、`Resume`、`Run`|—|
|[`parrot_orchestration_scheme_api::wire::WireError`](../../crates/parrot-orchestration/parrot-orchestration-scheme-api/src/wire.rs#L54) enum L54|`Budget`、`Digest`、`Encoding`、`FlowVersion`、`Header`、`Identity`、`PayloadSize`、`ProtocolVersion`|—|
|[`parrot_orchestration_scheme_adapter::SchemeProjection`](../../crates/parrot-orchestration/parrot-orchestration-scheme-adapter/src/lib.rs#L95) enum L95|`Native`、`PortableDatum`|—|
|[`parrot_orchestration_scheme_adapter::SchemeNode`](../../crates/parrot-orchestration/parrot-orchestration-scheme-adapter/src/lib.rs#L119) struct L119|—|`context`、`new`、`source_sha256`、`with_projection`、`with_receipts`、`with_shared_receipts`|
|[`parrot_orchestration_scheme_adapter::ResidentSchemeNode`](../../crates/parrot-orchestration/parrot-orchestration-scheme-adapter/src/lib.rs#L251) struct L251|—|`actor`、`from_shared_actor`、`new`、`with_projection`、`with_receipts`、`with_shared_receipts`|
|[`parrot_orchestration_scheme_adapter::RestartableSchemeNode`](../../crates/parrot-orchestration/parrot-orchestration-scheme-adapter/src/lib.rs#L266) struct L266|—|`is_running`、`restart`、`start`、`stop`、`with_projection`、`with_receipts`、`with_shared_receipts`|
|[`parrot_orchestration_scheme_adapter::SchemeGraphHost`](../../crates/parrot-orchestration/parrot-orchestration-scheme-adapter/src/graph.rs#L57) struct L57|—|`bind_deploy`、`bind_operation`、`bind_register`、`new`、`with_durable_catalog`、`with_idempotency_lease_ttl_ms`、`with_memory_procedure`|
|[`parrot_orchestration_scheme_adapter::SchemeContinuationService`](../../crates/parrot-orchestration/parrot-orchestration-scheme-adapter/src/durable_continuation/service.rs#L37) struct L37|—|`dispatch_once`、`new`、`provision`、`reconcile_dispatch`、`restore`、`with_live_authority`|
|[`parrot_orchestration_scheme_adapter::SchemeAdapterError`](../../crates/parrot-orchestration/parrot-orchestration-scheme-adapter/src/lib.rs#L56) enum L56|`Cancelled`、`Conversion`、`Deadline`、`Execution`、`Unknown`、`WrongCapability`|—|

## 宿主值与调用边界

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/SCHEME-CONTRACT.md)。

2026-12-17 初次冻结。依据 [架构](../../docs/TECH_DESIGN_10_Scheme与Rust原生组件双向互操作.md)、[实施合同](../../docs/DEV_10_Scheme与Rust原生组件接入与验收.md)、[锁定版本](../../docs/SCHEME-DEBUG.md) 和 [10 项接口测试](../../docs/progress/evidence/scheme-grants-0b63af8d.json)。本页记录 T35-01 的设计裁定，后续实现按 T35-02 至 T35-06 分批验收。验收预算在性能测量前确定，不表示已经达到。

### 操作和授权

一个 Host 代表单个信任域的一代注册表。不同租户用独立 Host 及各自的原生资源，不允许跨租户共享带可变状态的处理闭包。应用仅把授权后的 Context 交给调用者。受信应用先登记依赖，再登记使用依赖的组件。命名采用命名空间、操作和非零十进制主版本，不得注册同键不同含义的操作。

| 登记 | 模式与回执 | 下游权限 | 失败与清理责任 |
|---|---|---|---|
| function | 短同步函数，返回有界 Datum | 无 | 转换失败拒绝。耗时或阻塞逻辑交给隔离工作池 |
| service | Rust 异步叶服务，返回有界 Datum | 无 | 等待可取消，提交后由服务按业务键查结果 |
| service_with | Rust 异步编排服务，可调用 Scheme | 登记时声明的集合与调用方集合的交集 | 子调用继承绝对期限与路径，缩权不能反向恢复 |
| ask | TypedActorRef 请求，输入解码为消息，业务结果再编码 | 不传递宿主 Context | 超时、消息故障与业务拒绝分别核对。旧实例迟到回复不得进入新一代 |
| tell | TypedActorRef 按邮箱策略接纳，返回 #t | 无 | 不宣称已提交。审核日志等需要处理回执时使用带确认的业务协议 |
| scheme | 绑定可信源与版本，返回单个值 | 与 service_with 相同 | 编译失败、异常、越界按求值阶段记录。清理完成单独观察 |

Rust 通过 `Context::invoke` 调用已登记的 service、function 或 scheme。脚本通过 `component-call` 使用同类操作，Actor 专用 `actor-ask` 与 `actor-tell`。低层 `run` 只允许可信宿主使用。宿主生成或验证模块摘要并登记，未授权请求不得把消息正文作为源码。函数式业务与状态组件共享接口。Agent、状态机、规则求值均不需要额外的运行时依赖。

```rust
registry.function("text.len/v1", length)?;
registry.scheme(
    "text.size/v1",
    &["text.len/v1"],
    r#"(import (rnrs) (parrot actor) (parrot component))
        (component-call "text.len/v1" (request))"#,
)?;
let host = registry.build();
let ctx = host.scope(&["text.size/v1", "text.len/v1"], deadline)?;
let size = ctx.invoke("text.size/v1", input).await?;
```

示意片段中的 length 为调用方定义的 Rust 转换函数。对应完整正反例见 `interop/scheme/tests/capabilities.rs`。原实验分支 c9cf94c7 的 service 允许手工缩权。自 c91d50cb 起它只适用于无下游调用的叶服务，原实验嵌套调用需迁移到 service_with。此项变化限于尚未发布的独立适配包。

### 数据、失败与生命周期

先验权限、模式、版本、深度和参数，再启动工作。输入、输出均限精确 i64、布尔、UTF-8 文本、字节向量、有限真列表及后续经版本定义的记录。目标默认上限为 4096 个数据节点、32 层、载荷 65536 字节。单次求值最大 64 KiB 代码、32 MiB VM 堆、90000 个堆对象、500000 条指令、4096 字节输出、256 位数值。最多 8 层调用。根请求采用调用方显式的单调时钟截止时间，派生调用只能缩短。共享总量、扇出准入和阻塞工作池仍须实现并测量。

装配失败不改变既有注册。未派发错误保留阶段与原因。派发后出现超时、撤权或回执丢失，顶层写入按结果未知处理，查询原业务键而不自动重投。业务拒绝作为领域值返回。归还资源前不得把停止接纳当成关闭成功。重复完成、跨代写入、授权绕过及跨租户串值均为零容忍。当前只验证了同一上下文内的循环、宿主级撤权和两个注册表之间的独立性，未验证原生服务自行持有的引用或跨系统回调。

### 绑定与授权

[验证记录](../../docs/progress/evidence/scheme-bindings-80083626.json) 对应 Rust 适配器的 16 项测试。任一注册函数可用 Binding::new(key, contract) 代替字符串。Contract 指定 Schema、Access、每次请求和响应各自的最大字节数、节点数和该操作的并发上限。旧字符串形式保留可移植输入输出，按可能写入处理，默认 256 个并发。超额立即返回 Busy。只读操作不能登记写依赖。应用对闭包是否确实无副作用负责。

Schema::Record 用按声明顺序排列的二元素列表编码，每对为字段名字符串和字段值。未知、缺失、重复和错序均拒绝。版本取自操作键。类型检查在业务派发前和业务返回后各执行一次。写入后响应不合约不能作为重试依据。

宿主用 Registry::for_tenant 创建独立实例。可信宿主鉴别租户后调用 Host::issue 选择别名、真实操作和绝对期限，再用 Host::authorize 得到受限 Context。令牌只在签发实例内有效，即使新实例复用租户名也无效。Context::restrict 仅接受已授权的别名，Context::until 只能缩短期限。脚本不接收凭证，子调用按实际操作与调用方别名求交。Host::scope 是可信宿主按原名授权的便捷形式，不能把 Host 交给不可信扩展。

未完成项包括共享调用总量、跨 Actor 等待链、可观测的排空和阻塞工作隔离。T29-01 仍是主任务验收前置。

### 性能验收

Linux x86_64、Intel Core i9-14900KF、Rust 1.98.1 为本轮适配器参考环境。固定 release、4 个可用物理性能核心、相同 CPU 集、Tokio 4 个工作线程、并发度 4、相同输入及编译配置。先核实实际拓扑和 cgroup 限额，不能满足则记录环境偏差并保留未验状态。该环境不替代项目原有独立硬件门槛。

| 场景 | 输入和计时边界 | 目标 |
|---|---|---|
| 无 VM 的纯 Rust 消费者 | 同负载比较基线与候选 | 默认依赖无 VM。吞吐中位数下降 ≤5%，P99 增幅 ≤10% |
| 单层脚本 | 每次新建 VM，输入 250，调用 Rust 换算，返回 770，含完整清理 | P99 ≤20 ms，吞吐 ≥250 次每秒 |
| 嵌套脚本 | Scheme → Rust → Scheme → Rust，输入 A中，结果 5，含两次 VM 清理 | P99 ≤40 ms，吞吐 ≥125 次每秒 |
| 取消与代次 | 100000 次真实挂起后取消，10000 次创建与停止 | 在途任务、等待槽、VM 根、未归还许可相对初值增量均为零 |

每种工作负载预热后五轮，每轮至少 100000 次有效往返，按轮报告中位数。原生前后版本交替。保留冷启动、排队、求值、下游时延、端到端 P50 和 P99、峰值 RSS、错误及清理后资源差。不可丢弃失败样本，正常负载零非预期失败。计时包括提交前输入转换和最终清理。禁止仅以 send 接纳、空过程或跳过嵌套来代替整链路。任何预算变更都要记录原因并重新评审，不能依据跑分结果放宽同一批次门槛。

## 宿主启动

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/SCHEME-ENTRY.md)。

### 生命周期与调度

需要控制实际 Actor 时，每个所有者代次独立构造 [ActorControls](../../interop/scheme/src/controls.rs)。用 `new(owner_path, max_timers)` 限制定时器数，`set_watcher` 指定接收原生终止通知的 Actor，`grant` 逐个授予目标引用及 WATCH、SPAWN_STOP、SCHEDULE 权限。只接受有邮箱身份的引用。用 `backend.set_control_host(Some(controls.clone()))` 将该实例绑定到对应的独立后端。宿主必须保证所有者路径取自已验证配置。

一次和周期投递使用原生 Datum 信封。周期按上次投递结束后再等待间隔，投递失败终止任务。取消等待任务结束，已进入接收方邮箱的消息仍归接收方。所有者退役时先解除绑定，再调用 `controls.shutdown().await`，确保定时器被取消且名额归还。实例不关闭借用的 Actor Runtime。该控制宿主拒绝从任意源码创建 Actor。使用受信创建策略的宿主可通过控制后端单独实现 Spawn。

[真实线程 Actor 和常驻 VM 证据](../../docs/progress/evidence/distributed-controls-eb756f6d.json)验证 Scheme 一次投递、周期投递、取消、限额、停止、监听、同名替换隔离与关闭。

使用 `ParrotSystemBackend` 时，Spawn、Stop、Watch、ScheduleOnce、SchedulePeriodic 和 ScheduleCancel 需要显式绑定控制宿主。没有绑定时返回可恢复的 `Error::Unsupported`。旧版本可能将这些操作交给本地模拟器，迁移时应检查依赖回显和立即回调的示例。

每个信任域建立独立后端，在 Rust 侧调用 `backend.set_control_host(Some(host))`。控制宿主实现 `ActorHostBackend`，负责按调用方、目标和权限检查操作。传入 `None` 撤销后续调用。已接收的操作仍需按原回执和实际宿主状态处理。测试可显式选择 `LocalActorBackend`。它的 Spawn、Watch 和调度行为仅适用于模拟。

[默认拒绝与撤销测试](../../docs/progress/evidence/distributed-scheme-control-d52ac5ea.json)覆盖六种命令和原有消息调用。真正的计时器、托管子 Actor、阻塞隔离及租户边界需要对具体宿主另验。

T35-03 · R5 · [验证报告](../../docs/progress/evidence/scheme-entry-532b1f4f.json) · [绑定契约](../../docs/SCHEME-CONTRACT.md) · [Rust 调 Scheme](../../docs/SCHEME-MODULES.md)

### 主控程序

宿主通过 Entry::admit 校验受信部署清单中的 SHA-256。调用 launch 时传入所有权、装配 Registry 的 future、租户、授权别名、输入和单调时钟截止时间。脚本只能使用此代授予的别名。输入始终为受限数据。生产清单摘要应独立签发，测试用例用仓内固定样例计算摘要。

```scheme
(import (rnrs) (parrot actor) (parrot component))
(let* ((f (component-call "to-f" (request)))
       (second (component-call "async" (request)))
       (admitted (actor-tell "add" f))
       (sum (actor-ask "read" 0)))
  (list f second admitted sum))
```

Thread 与 Actix 使用同一脚本。宿主把四个名字绑定到 units.to-f/v1、units.async/v1、sum.add/v1 和 sum.read/v1。输入 250，两个换算均返回 770，单向投递成功后再查询得到 770。完整 Rust 装配见 interop/scheme/tests/hosts.rs。温度和计数器只存在于测试层。

| 操作 | 成功 | 失败和资源语义 |
|---|---|---|
| Registry::function | 立即返回可转换的数据 | 仅用于短计算，转换前后检查契约 |
| service 与 service_with | 等待受控异步结果 | 等待时 VM 让出执行权，子调用权限取交集 |
| blocking_function | 隔离工作线程返回结果 | 并发已满返回 Busy。取消后保留配额及排空票据到实际退出，panic 返回未知 |
| tell、dynamic_tell | #t 只表示接纳 | 满载及已关闭按原通道错误返回。淘汰按物理邮箱计数观察 |
| ask | 业务返回值，可显式表达拒绝 | 沿用调用方绝对期限，Request 保留阶段和原错误。写入后超时按未知结果处置 |

### 资源生命周期

Ownership::borrowed 不触发外部系统关闭。Ownership::owned 接收启动方负责的异步关闭操作，在成功或失败时等待其完成。两个阶段同时失败时 Error::Cleanup 保存原始和清理失败。未轮询或中途取消时向仍在运行的 Tokio 运行时提交清理，必须保留运行时并等待最终回执后才能宣称资源释放。不要用 Drop 代替正常关闭。阻塞代码不可强制抢占，应提供底层退出机制。宿主需另行设置自己的关闭期限。

### 复核

532b1f4f 与 Scheme b71848a2 通过 29 项适配器测试、格式和适配器严格 Clippy。上游依赖有 10 条警告。验证自建和借入、摘要错误、过期与取消、双故障保留、异步让行、阻塞任务隔离、双引擎授权和容量 1 的淘汰。拒绝写入为零次，超时写入为一次且无重投。多层并发故障与长稳另验。

## 原生调用示例

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/SCHEME-EXAMPLE.md)。

> **仓外验证 · 2026-12-17**　[通用架构](../../docs/TECH_DESIGN_10_Scheme与Rust原生组件双向互操作.md) · [普通组件接入与验收](../../docs/DEV_10_Scheme与Rust原生组件接入与验收.md) · [实测记录](../../docs/progress/evidence/scheme-interop-b78cd72b-r5.json)。文中的文件路径和命令均相对仓外工程 `parrot-scheme-interop/`。Agent、状态机和决策引擎用于展示扩展点，适配层不依赖这些业务。这里的测试结果只覆盖 T35-01.01。

这个仓外工程把 `parrot-actor` 与 `parrot-scheme-rust` 链接在一个 Rust 进程内。可以从 Scheme 脚本编排，也可以由 Rust 发起相同流程。六个真实 Parrot Thread Actor 负责消息收发与状态。报价、Agent 工具、决策规则、FSM 守卫和动作均由真实的 Scheme VM 执行。

建议从 复核脚本（`scheme/review.scm`） 开始读。它跑一笔金卡订单，模拟复核，重复发一次确认，再核对最终状态和审计条数。Agent 的两步规划器由本地代码实现，不需要模型凭据。这个工程没有调用 LLM、JVM、Merak、远程节点或真实支付服务。

### 运行

在示例根目录运行以下任一命令。源码工程需有 Rust 和两个本地仓库，已编译的本机版可直接用 `./bin/parrot-scheme-interop` 代替 `./run.sh` 运行示例。

```sh
./run.sh scheme ORD-42 12000 gold
./run.sh rust ORD-42 12000 gold
./run.sh --entry scheme/review.scm ORD-42 12000 gold
./run.sh test --offline
```

下载源码压缩包时，把工程解压在 parrot 和 parrot-scheme-rust 旁边，或者首次运行时用下面两个变量指向仓库根目录。

```sh
export PARROT_DIR=/path/to/parrot
export SCHEME_DIR=/path/to/parrot-scheme-rust
./run.sh --entry scheme/host.scm ORD-42 12000 gold
```

启动器创建本工程的 .deps 软链接，使用 Cargo.lock。已有链接优先。同一目录首次运行需有依赖缓存或能访问 crates.io。所有金额是整数分，订单号限 1 至 40 位 ASCII 字母、数字和短横线。每次启动建立全新的系统，订单、状态与去重历史只在该进程内有效。

| 命令参数 | 扣折后金额 | 初始结果 | 下一步 |
|---|---:|---|---|
| scheme ORD-7 4300 standard | 4300 | approved | reserve |
| rust ORD-42 12000 gold | 10800 | review | open-case |
| scheme ORD-9 22000 standard | 22000 | rejected | decline |

金卡打九折，折后向下取整数分，限额 10,000 分。普通客户无折扣，限额 5,000 分。金额不超过限额自动通过，高于限额且不超过两倍限额进入复核，高于两倍限额拒绝。复核脚本的实测返回值如下。

```scheme
(("ORD-42" 10800 "review" "over-limit")
 ("ORD-42-submit" "ORD-42" "review" "open-case")
 ("ORD-42-confirm" "ORD-42" "approved" "reserve")
 #t "approved" 2)
```

`#t` 表示第二次确认返回原回执。三次审计投递只产生两条不同事件。reserve 是待执行动作的名称，示例没有扣减外部库存。复核脚本用受信任代码模拟审批人，生产系统需另行授权。

### 实际调用关系

```mermaid
sequenceDiagram
    participant H as Scheme 或 Rust 主控
    participant A as Rust Agent
    participant T as Scheme 工具
    participant Q as 报价 Actor 与 Scheme
    participant F as Rust 客户资料
    participant D as 决策 Actor 与 Scheme
    participant M as 状态机 Actor 与 Scheme
    participant L as Rust 审计
    H->>A: ask 订单
    A->>T: execute-tool quote
    T->>Q: actor-ask quote
    Q->>F: actor-ask facts
    F-->>Q: 折扣与限额
    Q-->>T: 10800
    T-->>A: 工具观察值
    A->>T: execute-tool decision
    T->>D: actor-ask decision
    D->>Q: 复用已核对的报价
    D->>F: 查询限额
    D-->>T: review 与理由
    T-->>A: 结构化决策
    A-->>H: 决策回执
    H->>M: ask submit
    M->>D: 守卫按订单号查原决策
    M-->>H: 动作 open-case
    H-)L: tell 审计事件
    H->>L: ask count
    L-->>H: 已处理的不同事件数
```

### 两种主控

- scheme/host.scm（`scheme/host.scm`） 拿到 `(request)` 后自主决定下一步调用。Rust 启动器提供进程、服务能力与关停。传入 `--entry FILE` 可在每次启动时读取任意受信任的入口脚本，修改脚本无需重编译。参数 `scheme` 使用编译时内置副本。
- src/main.rs（`src/main.rs`） 的 rust_host 直接向同一组 Actor 发送相同消息。两个入口的输出由同进程对照测试核验。内置业务脚本用 include_str! 编译进二进制，修改后用 run.sh 构建。

### 四种 Scheme 扩展

| Rust 所有者 | Scheme 入口 | Rust 保留的职责 |
|---|---|---|
| quote | handle-message（`scheme/quote.scm`） | 校验订单、调用客户资料 Actor、缓存报价、防止同 ID 异参覆盖 |
| agent | execute-tool（`scheme/tool.scm`） | 选工具、限制每轮可用能力、最多两轮、核对观察值 |
| decision | decide（`scheme/decision.scm`） | 保存同一订单的决策及理由，按 ID 查询 |
| fsm | evaluate-condition 和 execute-action（`scheme/fsm.scm`） | 控制合法状态边，审核动作类型，在同一轮内提交状态和去重记录 |

### 从 Scheme 写一个新入口

本示例注册了 `(parrot actor)` 的三个操作。它们是示例绑定，未纳入 Parrot 或 Scheme 的公开 API。名字与 JVM 指南对齐，参数采用本地 Datum 协议，不直接兼容 JVM Wire。以下程序可以作为 `--entry` 输入。

```scheme
(import (rnrs) (parrot actor))
(let* ((order (request))
       (summary (actor-ask "agent" order)))
  (list "preview" summary))
```

| 操作 | 参数与结果 |
|---|---|
| (request) | 宿主传入的不可共享堆身份的数据副本。订单为 (id gross tier) |
| (actor-ask "agent" order) | 返回 (id net verdict reason) |
| (actor-ask "fsm" event) | event 为 (event-id order-id operation)，支持 submit、confirm 和 status。前两者返回 (event-id order-id state action)，status 返回状态字符串 |
| (actor-tell "audit" receipt) | 返回 #t 表示已接纳。审计按事件 ID 去重，成功接纳不保证处理成功 |
| (actor-ask "audit" "count") | 查询当前系统已记入的不同事件数量 |

服务名是本示例的授权别名。主控只持有 agent、fsm、audit。每次工具执行只拿到被选择的目标。报价只能访问 facts，决策只能访问 quote 和 facts，FSM 只能访问 decision。业务代码不能根据字符串访问任意路径，消息也不携带可以执行的源码。

### 宿主与运行时之间的约定

bridge.rs（`src/bridge.rs`） 负责 VM 所有权与异步恢复。bus.rs（`src/bus.rs`） 负责真实 Actor 的创建、引用授权、消息投递和逆序关闭。business.rs（`src/business.rs`） 只负责各组件的业务协议与状态。

1. 入口创建一次调用的绝对截止时间，所有下游共享十秒总预算。NativeLibrary 注册三个函数，脚本经 import 获取。业务输入通过 NativeContext 的 import 和 export 传递，避免把字符串拼成源码。
2. 原生回调取得 PendingToken，把调用放入容量为一的通道，返回 Pending。只有 VM 的驱动者在 Waiting 时取出请求并等待 Parrot；没有调用 block_on 或持锁重入解释器。完成结果交给原 token，下一次 run_slice 继续原来的 Scheme 表达式。
3. 每 512 个派发单位交还执行权。每次请求创建独立 VM，撤销文件系统权限，限制代码长度、堆和指令数。跨 Actor 的是拥有所有权的 Datum，Root 和过程对象保留在 VM 内。任意脚本依然应视为受信任输入，资源配额不构成完整沙箱。初始化、编译、原生函数与垃圾收集均没有硬实时保证。
4. 业务拒绝使用结果返回，Actor 不因订单错误退出。下游调用出错时桥会终止这次求值并向调用者传播错误。等待超时可能伴随业务已生效。示例没有自动重投。进程仍在时可按订单查询状态，或以相同事件 ID 和原参数重读回执。相同 ID 携带不同参数会被拒绝。
5. 同一 Actor 串行处理订单。授权关系无环，避免 A 等 B、B 等 A。当前挂起会让出工作线程，仍占着该 Actor 的本轮处理权。跨组件回调需要返回原 Actor 时，建议改用关联 ID 与后续消息，或者显式分代的 Execute、Resume、Cancel 协议。

普通组件接入请看 [完整代码](../../docs/DEV_10_Scheme与Rust原生组件接入与验收.md)。后续已交付的授权、配额、续接与排空见 [调用链与资源](../../docs/SCHEME-CALL-CHAINS.md)。以下保留原型阶段的建议。

### 作为后续工程的参考

| 组件 | 建议进入正式接口的部分 | 正式接入还要解决 |
|---|---|---|
| Rust 与 Scheme 适配 | 在独立适配包中提供两个宿主共用的 capability、Datum 和挂起恢复机制 | VM 可重用策略、按代次隔离、强制撤权、失效回执、取消和故障监控 |
| Agent | 将 plan 的输入改为目标、允许的工具、历史观察和剩余预算，输出仍只能是受检工具选择 | 模型输出当作不可信数据，校验参数、配额、调用人和审批。模型不持有 ActorRef，也不生成可执行脚本 |
| FSM | Rust 持有状态、合法边和版本号，Scheme 扩展 guard 与 action，动作只返回命令 | 以同一事务落库事件、状态和待执行动作。由独立执行器消费命令并幂等对账 |
| 决策 | Rust 负责事实校验和决策记录，Scheme 负责策略；把规则版本、输入摘要和理由一并返回 | 签名发布、冻结事实、历史回放、灰度、回退 |
| 网络 | 以版本化消息暴露服务，保持 tell 为接纳、ask 为请求回复 | 协议键、编解码、身份认证、限流与追踪。当前工程没有开启分布式通信 |

本例仅做内存去重。订单表没有持久化或淘汰，审计和状态更新不是同一个事务。生产中不能仅凭 tell 成功宣称外部业务完成。当前通过全新 VM 隔离每次请求，吞吐与大规模部署能力未作评估。

### 实测与版本

使用 macOS arm64、Rust 1.98.1、标准 Tokio 和 Scheme 仓库内提供的 num-bigint 补丁。已测 Parrot 源码 b78cd72bdc5d09d4e59632a3e6c3764b55f9c33b，parrot-scheme-rust 源码 3a51e9f6868adaa798cf1025701a9d749f0b71b5。两个路径依赖需自行准备，源码包不包含它们。Parrot 的既有 ParrotTypedActor 和 TypedReceive 承载调用，未依赖设计中的方法宏。

八项测试（`src/tests.rs`） 覆盖双宿主对照、四个决策边界、复核与非法迁移、同 ID 冲突、调用权限、无效数据与恢复、过期入口与无限循环预算、并发订单隔离。桥的网络分区、进程崩溃恢复、真实身份认证与外部 LLM 均未测试。

本地参考了 Merak 的 ECOSYSTEM-INTEROP-GUIDE 和 PARROT-POLYGLOT-INTEGRATION-DESIGN，以及 parrot-scheme-jvm 的 actor-guide 第 03、04、07 章。Rust 侧依据 parrot-scheme-rust 的 docs/HOST-API-CONTRACT.md 和 adapters/parrot/tests/framework_pending.rs。现有 adapters/parrot 固定在 cd964df8，面向分片命令。本例在独立工程中使用当前 Parrot 接口实现桥接，没有改写那个适配器或替代它的验收。

## 编排桥接的协议与恢复设计

> 设计选读，文中的类型草图、目标和预算示例仅供设计评审，调用请以本篇源码表及公开签名为准。参见[原始资料](../../docs/PARROT_ORCHESTRATION_PRODUCTION_HARDENING_DESIGN.md)。

### Scheme 续跑的在线授权

**固定制品的终态复核** 〔[T37-09.33](../../docs/progress/evidence/orchestration-linux-soak-final-4d70c0c2-20261229.json)〕

3b169ec7 和 4acf90c5 的常驻进程 RSS 分别为 3244 和 3124 KiB。数据库延迟期间每轮至少完成 1300 和 1400 次运行。范围为驻留进程与独立故障任务，未测量整个集群的内存。 〔[T37-09.160](../../docs/progress/evidence/orchestration-linux-soak-pair-20261230.json)〕

旧脚本固定期待 Scheme 四项通过，现按清单校验至少 60 个常规场景，保留四个原始恢复场景与取消、授权延迟断言。仅接受最后一行完整汇总，无失败和忽略。测试程序及脚本进入制品摘要。 〔[T37-09.161](../../docs/progress/evidence/orchestration-linux-soak-start-d6b60963.json)〕

原生 Windows 需同时核对源码提交、作业结论和关键步骤的成功状态。编排及业务套件、五类独立消费者、Actor WAL 和 Scheme DLL 均有独立核验项。 〔[T37-09.162](../../docs/progress/evidence/orchestration-windows-cross-d6b60963.json)〕

检查实际 VM 包来源与锁定版本、桥接层清单路径、Actor 的 parrot_envelope_legacy 特性及测试二进制配置。对比 Cargo 枚举与执行的用例和数量，沿用发布场景清单。空跑、过滤、必需场景缺失或重复、跳过其他测试均失败。唯一的 promotion::worker 交给独立控制器验收。 〔[T37-09.163](../../docs/progress/evidence/orchestration-scheme-isolation-76b3c933.json)〕

切片前后复核期限。派发取 VM 令牌与父预算的最小值，零时禁止轮询宿主。短子期限仍可由 guard 处理，父期限不接受迟到成功。同步宿主需独立限制阻塞。 〔[T37-09.164](../../docs/progress/evidence/orchestration-resident-time-e7fe8f86.json)〕

把启动收据、仅含 `Id`、`RestartCount` 和 `State` 的容器状态与原始 NDJSON 一起归档。校验实例标识、开始时间、制品摘要和首样本。要求 86,400 秒以上、退出码为零、无重启或 OOM。按周期重算已提交事务数、两个窗口内的进度和首尾四分位样本 RSS 中位数之差，差值不得超过 16,384 KiB。逐字段比较尾行。`4d70c0c2` 实测增长 0 KiB，`production_gate` 仍为 `false`。

对已持久登记的路由，核对等待记录、策略版本、权限快照和期限。独占键为 `scheme-dispatch:v1:` 加上完整 DurableNamespace 与 operation_id 元组的 SHA-256。使用随机事件号及预期序号 0 追加 `CommandClaimed`。仅收到成功确认的写者可以继续。再次检查在线权限、等待状态和期限后，将原记录与剩余时间传入回调。返回后复验并提交终态 CAS，写后检查权限。回调不得代替取消方提交 Cancelled。 〔[T37-09.87](../../docs/progress/evidence/orchestration-scheme-dispatch-c7c244ee.json)〕

领取前同步两名工作者。自由竞争后，分别指定两端优先，让另一端在观察到已提交领取后再提交旧 CAS。领取回执丢失时保留原等待和领取记录，禁止回调。业务回执落盘后进程退出时，核验操作号、绑定、版本和唯一业务结果，使用持久化的原始 Pending 记录提交终态。终态回执丢失时只读回已提交结果。独立账本使用不同工作者事件号，确保重复调用可被发现。 〔[T37-09.88](../../docs/progress/evidence/orchestration-scheme-dispatch-handoff-7972de14.json)〕

旧包通过 metadata 检查却无法构建。清单校验显式目标的 path 或默认文件布局，发布前还需在干净目录编译下载包。 〔[T37-09.99](../../docs/progress/evidence/orchestration-workspace-source-8e524b68.json)〕

从实际客体编译器读取 sysroot 和 commit-hash，将 lib/rustlib/src/rust 映射为 /rustc/提交号。只修改客体的路径映射。 〔[T37-09.100](../../docs/progress/evidence/orchestration-gateway-wasm-4657e65e.json)〕

探针保持原调度、500 次预热、2000 个测量样本和 p50 小于 300 微秒的要求。慢响应反例必须失败并回收进程。Linux 非 UTF-8 目录测试保持不变。 〔[T37-09.111](../../docs/progress/evidence/orchestration-matrix-path-b43b3d32.json)〕

组件构建显式指定 `maven-jar-plugin 3.5.0`，离线复验使用无旧组件输出的独立目录。Maven 缓存现有依赖，Linux 全量跨语言作业单独验收。 〔[T37-09.110](../../docs/progress/evidence/orchestration-jvm-jar-5ec23837.json)〕

未读错误用例先限制桥接返回，再轮询创建到 Pending，放行后等待完成通知、核对已进入桥接，再丢弃 Future。保留原错误及递归析构次数检查。 〔[T37-09.109](../../docs/progress/evidence/orchestration-child-error-e64ce3de.json)〕

回归检查沿普通、构建及目标平台路径依赖寻找反向测试依赖，验证不会要求先发布下游包。仅检查自引用不足以覆盖派生宏与 API 的循环。 〔[T37-09.108](../../docs/progress/evidence/orchestration-offline-macros-61129358.json)〕

外部故障注入分别在计算前和提交后退出。客户端首次租约为 5 秒，重启后使用存储默认值。等待覆盖首次租约后普通重试仍须保持 Unknown，双客户端查账不得再次派发。 〔[T37-09.107](../../docs/progress/evidence/orchestration-process-receipt-e772694d.json)〕

定时器 ack/nack 和幂等 put_lease 的替换窗口为 `[0, expires)`，续租取旧、新到期时间的较早者。Windows 每次重试都复核，Unix 的复核与 rename 位于同一阻塞任务。检查不能撤回已经发出的文件系统调用。 〔[T37-09.106](../../docs/progress/evidence/orchestration-file-write-fencing-38e542b5.json)〕

首次初始化失败测试每代 1 秒，初代初始化与下一代构造各 600 毫秒。要求初代确实返回一次初始化错误、下一代可响应且累计耗时超过一代预算。等待构造时短暂休眠。共享预算、晚到结果和停止场景的时限未变。 〔[T37-09.105](../../docs/progress/evidence/orchestration-actor-init-960aec71.json)〕

服务端独立检查事件、订阅记录和游标。提交前必须观察到实际锁等待，提交后必须先确认已提交行可见。客户端核对原请求号和服务端提供的授权变化原因，并拒绝旧授权继续读。 〔[T37-09.104](../../docs/progress/evidence/orchestration-scheme-expiry-client-886da0e3.json)〕

事务写入在订阅游标等锁后按数据库时钟复核权限。过期时事件、订阅记录及游标一并回滚。路由 CAS 成功后复核失权或读取失败均返回带原登记请求号的 Unknown。 〔[T37-09.103](../../docs/progress/evidence/orchestration-scheme-pg-expiry-6f4b549d.json)〕

对每次检查只取一次最新策略和同一时钟值，逐项检查授权。提交前不满足则 Fenced，提交后不满足则 Unknown。支持事务的存储仍需在写入点复核，回环内存测试未覆盖数据库等锁。 〔[T37-09.102](../../docs/progress/evidence/orchestration-scheme-read-expiry-ead4f788.json)〕

原浮动 nightly 在 asn1-rs 0.7.2 出现 E0308。固定解释器及 sysroot，保留严格来源检查、泄漏检查及原用例筛选。 〔[T37-09.101](../../docs/progress/evidence/orchestration-miri-toolchain-bd754033.json)〕

共享工作线程栈设为 4 MiB。VM 初始化与图执行不借用 C 调用者的栈执行大任务，传入工作线程的数据均由 Rust 持有。 〔[T37-09.97](../../docs/progress/evidence/orchestration-native-stack-21301f16.json)〕

打包检查禁止发布清单内的本地自身开发依赖附带版本。隔离索引不含 parrot-abi 时也要能构建全部归档。 〔[T37-09.98](../../docs/progress/evidence/orchestration-cold-packages-21301f16.json)〕

Windows 仅在错误码 5、32、33 时退避 2、4、8、16、32、64 毫秒。每次替换前检查取消与有效区间，失败时只尝试清理本次临时文件。已进入系统调用的提交无法撤回。 〔[T37-05.73](../../docs/progress/evidence/orchestration-durable-replace-e47a63f0.json)〕

两个节点执行端的测试定义保持一致。流式持久化用例 15 秒，原 Tell 用例 2 秒。生产 deadline 保持不变。 〔[T37-04.22](../../docs/progress/evidence/orchestration-actor-stream-e36e662f.json)〕

测试使用独立的就绪事件和授权中事件。就绪等待限时 15 秒，业务授权仍限时 5 秒。另一端只对版本 1 的挂起记录提交决议。断言原操作号不变、终态版本为 2、旧回调次数为零。重启后重新设定权限，验证拒绝重复提交、查账只读回终态，或撤权时拒绝恢复。该测试未覆盖最后一次读取至业务写入之间的授权变化。 〔[T37-09.96](../../docs/progress/evidence/orchestration-scheme-grant-6202635d.json)〕

对同一组挂起、完成、撤权、换版记录，分别在控制器和 Linux 恢复服务。比较策略版本、事件数、旧身份拒绝结果，并核对精确分数 `2/3`。 〔[T37-09.95](../../docs/progress/evidence/orchestration-scheme-recheck-584f5e2d.json)〕

授权源和续跑日志可以位于不同服务。权限查询后重读原记录并验证绑定。若出现终态则停止回调，查账一方须重新授权。仍为同一挂起记录时，以当前时间复核权限有效期，重新计算父截止时间余量。末次读取后仍可能有并发取消或撤权，业务端须在写入点核验授权并按原操作号去重。终态提交保留版本 CAS 和支持事务时的同库授权校验。 〔[T37-09.94](../../docs/progress/evidence/orchestration-scheme-callback-452db98f.json)〕

实时授权以同一个单调时钟截止点约束 timeout_at 和应答检查。单次轮询阻塞超过五秒后即使返回匹配版本，也必须拒绝。已领取的派发返回原操作的 OutcomeUnknown，查账在回调前拒绝并返回 Fenced。均不释放领取，不写终态。重启后按原路由授权和对账。 〔[T37-09.159](../../docs/progress/evidence/orchestration-scheme-grant-timeout-92a6122a.json)〕

独立集群测试在目标表插入业务事件或版本 2 终态前用事务锁阻塞写入。用 pg_locks 定位写入进程，保存另一集群的完整事件快照。断开复制，或暂停备库回放并等待 WAL 刷盘。释放事务锁后，要求同一进程、预期 application_name 和 COMMIT 进入 SyncRep。确认备库尚未出现目标事件，再立即停止主库。消费端须收到 PostgreSQL Unknown，检查应用、运行时、租户、操作、流和序号。恢复回放并核对所有既有事件及预期增量后，确认旧主退出再提升。另一集群的快照在此期间必须不变。最后恢复 VM 并只读核账，已存在的终态不能追加第二次。 〔[T37-09.93](../../docs/progress/evidence/orchestration-scheme-commit-88348316.json)〕

并发回归先占用同一运行的事务级 advisory lock，通过 pg_locks 确认两个追加者都已阻塞，再释放锁。要求两次普通追加都成功，重复内容不增加事件，过期序号的新写入和相同标识的不同内容均冲突。主备回归在 remote_apply 下比较完整事件快照，再断开复制，要求探针进入 SyncRep，旧主停机后探针未获确认。确认旧主退出后才提升备库。逐流检查序号从零连续、命名空间正确、事件标识无重复、原有内容全部保留。仅业务落盘后进程退出场景允许补一条终态事件。 〔[T37-09.92](../../docs/progress/evidence/orchestration-scheme-replica-564e19e4.json)〕

在领取方到单个服务的路径放置隔离 TCP 转发器。写入前断开时不向服务转发目标帧，写入后断开时核对协议版本、请求号和成功响应再丢弃回包。持续拒绝后续请求，直至接管方通过独立路径完成核账。恢复时用新的请求号和事件号模拟持有旧版本的写者，要求存储返回 Conflict。原工作者重连后再次校验回执数量、版本和 Scheme 精确值。任一服务进程退出、未发生实际拒绝或未恢复通信均判定失败。 〔[T37-09.91](../../docs/progress/evidence/orchestration-scheme-partition-4e1e737e.json)〕

独立测试进程只在 effect 业务流追加或 scheme-continuation:v1 版本 1 的终态 CAS 触发退出。写入前退出码为 87，写入成功且尚未回包时为 88。Journal 故障前先等竞争方明确输掉领取。账本离线时连续查账两次，必须保持相同的 Pending 与原操作号。Journal 离线时恢复必须返回带请求号的 Unknown。两套服务重新打开各自的持久文件后，先拒绝重复派发，再校验业务记录数量并用新 VM 恢复。 〔[T37-09.90](../../docs/progress/evidence/orchestration-scheme-service-crash-9e4fbce4.json)〕

恢复者复核已登记路由的策略版本及快照，读取独占领取流，要求只有一条匹配的 CommandClaimed，校验事件号、节点、步骤和等待路由。原始 `read`、`resolve`、`reconcile` 权限缺一不可。已有终态原样返回。Pending 的剩余期限约束只读账本查询。无唯一回执、超时和不确定结果返回携带原操作号的 OutcomeUnknown。错租户、错运行时、错代际和篡改记录返回 Fenced。仅接受完整作用域、逐字段相同的原始 Pending（含时间戳）与 Completed 或 Failed。写前复读、复权，再直接按版本 1 追加。取消或其他写者可先提交。提交回包丢失、竞争失败和提交期间撤权均保守返回 OutcomeUnknown，后续须授权读回。回执真实性和唯一性由宿主的账本连接器负责。 〔[T37-09.89](../../docs/progress/evidence/orchestration-scheme-reconcile-f30656a5.json)〕

领取永不按超时回收。进程退出可能发生在领取后、业务开始前，也可能发生在业务完成后。只有外部业务凭证可以消除这种不确定性。下游须按同一操作号去重。接入前停用其他直连派发者，并保留领取流，禁止独立裁剪。

**Windows 原生消费门禁** 〔[T37-09.86](../../docs/progress/evidence/orchestration-windows-consumers-2bc5a5a2.json)〕

1. 在 Windows 2025 运行时分别执行核心与存储、Workflow 与 Decision、独立 Durable 服务。Actor、FSM、FSM 进程、MCP 与 Agent、Scheme 另设五组并保留各自结果。一组失败时其余组继续执行。任一失败仍阻断验收。
2. C 消费者先核对 FFI 的直接依赖，再构建动态库。使用 x64 MSVC 的 Clang 及当前 DLL 导入库，测试程序与本次 DLL 位于同一临时目录。断言关闭时编译失败。线程通过 `_beginthreadex` 创建，等待最多 15 秒，检查退出码后关闭句柄。
3. 交叉检查、Windows 原生链接、原生程序退出和完整 CI 分别取证。Windows 原生验收要求本版 Rust 测试及 C 回调、精确分数、跨运行错误令牌、取消、观察回放、超时和重复释放均通过。不得以交叉编译或其他操作系统的执行替代。

受信控制面可用 `provision` 持久化修订号。先退出能直接写原始事件流的旧进程。登记使用单独的 `scheme-route:v1` 流，按应用、Runtime、租户、运行和续跑号定位，序号 0 条件写入一条记录。记录含协议版本、范围、原始等待请求、授权修订和能力快照。内容摘要用于校验记录一致性，访问控制由受信存储和 RPC 层承担。 〔[T37-09.85](../../docs/progress/evidence/orchestration-scheme-route-b9d4ccad.json)〕

1. 写入前检查 read、create、能力摘要和父期限。并发者已创建等待时重新读取登记，只有完整相同的路由才能接续。无登记的旧等待必须由原宿主核对，禁止按当前策略补写。
2. 写入后复核 create。回包丢失或写后权限变化返回 Unknown，保留请求标识。登记只配置入口，不创建等待、不执行过程。重新查询时拒绝换代、重复记录、作用域不符和修订不符。
3. `restore` 由受信宿主提供定位信息及实时授权源。读取等待日志前后复核 read。已有等待和终态必须匹配原请求，尚未创建等待时重新检查期限。终态竞争仍由等待日志 CAS 决定。两个流各自原子，禁止绕过受限服务并行写入。

`durable-service` 路由由受信检查点重建。宿主传入固定修订、作用域策略和当前授权源。数值修订号与挂起记录的绑定由宿主在受信业务存储中保留，现有记录格式只固定权限摘要。构造时拒绝零修订、仅名称授权、重复设置或能力摘要不匹配。兼容入口 `new` 仍依赖宿主完成授权，在线检查必须显式启用。 〔[T37-09.84](../../docs/progress/evidence/orchestration-scheme-live-1794ee7a.json)〕

1. 按应用、Runtime 和租户查询当前策略，超时五秒。拒绝未部署、撤销、修订变化、权限扩大、委托超限和到期授权。资源为受信记录的过程名，能力为 `scheme.continuation`，拒绝规则优先。
2. 读日志前查 `read`，返回结果前复查。创建、终态和取消写入先要求读取权限，再分别检查 `create`、`resolve` 和 `cancel`。写入前仍需验证可信绑定、结果投影和期限。
3. 同一操作的完成和取消按事件序号 CAS 竞争。授权源与事件存储没有跨系统事务，写后复查失败返回带原 RPC 请求号的 Unknown。已提交记录不能撤回。独立管理员按原操作核对日志，禁止据此重发副作用或向失权 VM 发布结果。
4. 调用者身份和允许访问的路由由宿主认证。须隔离未受限的事件存储和旧兼容入口。线上复核无法撤回已被其他进程取得的值。生产跨主机身份恢复和真实密钥轮换独立验收。

### Scheme 运行事件订阅

订阅使用 `OrchestrationControlPlane::events` 的运行恢复日志。§6.1 的 PostgreSQL 业务事件有自己的序号，两个游标不可混用。宿主传入同时实现 `AtomicDurableStore` 和 `CheckpointStore` 的可信后端，指定消费者和 1 至 64 的批量。绑定 `Poll` 与 `Ack` 两个独立服务。消费者名非空，最多 128 字节。图入口先核对租户、图名和版本。物理运行号已包含租户、应用、Runtime、流程版本和逻辑运行号。对长度前缀、物理运行号和消费者标识一起取 SHA-256，避免文件名在十六进制编码和追加临时后缀后过长。 〔[T37-09.83](../../docs/progress/evidence/orchestration-scheme-subscription-887060d3.json)〕

1. 读取时检查 Context 有效期和运行权限。等待 0 至 30000 毫秒，每次轮询间隔最多 50 毫秒。超出脚本期限时按宿主超时处理。空页到期返回 `#f`，不写游标。
2. 从已确认位置读取，并复核前一条事件的摘要。首次有数据时产生随机批次凭证，按预期修订号原子保存数量、批次摘要和凭证，再返回事件编号与种类。内部检查点用 JSON 字节编码，消息继续使用原生 Datum。重读只返回相同批次，新到事件留给下一批。每个订阅只保留一批待确认事件。
3. 确认前按原位置重读，截断、替换或凭证不符时拒绝推进。成功后原子记录位置、最后一条事件摘要和最近确认凭证。最近一次确认允许重试。过旧凭证被拒绝。修订冲突时重新加载已提交的游标，最多八次冲突后返回 Busy。提交回复丢失按 Unknown 处理，可按原身份重读或重试确认。
4. 同一消费者的多个读取者可能拿到相同批次。业务处理以事件号去重。下调批量前优先确认在途批次。下调后仍可凭原收据确认旧批次，但不能通过新上限读取过大的旧批次。源历史必须能重读至上一条已确认事件，缺失时停止推进并恢复原历史。T37-09.127 已验证历史完整时停主后提升备库和跨主机订阅接管。T37-09.128 已验证本地过期归档续读和提交时变更策略。真实保留期、生产对象存储、自动切换及身份服务轮换另验。
5. 新领取提交后按已登记数量重新读取批次和锚点，确认提交后只检查新的锚点。两者均通过受权控制面读取，返回前复核剩余时间。读失败、内容不符或上下文在提交后失效均返回 `OutcomeUnknown`，保留原修订和操作凭证供核对。两次授权检查与回包没有跨系统原子性。

### Scheme 内存过程注册

宿主在打开持久目录之前用 `with_memory_procedure(spec, node)` 提供原生 `SchemeNode` 和 `NodeSpec`。要求租户一致、Context 有效、执行方式为 Inline、所需能力包含在已授予的集合内。版本是正整数的规范十进制字符串。不同版本的执行器 kind 必须各自唯一。名称不得覆盖模板别名。向通用 Runtime 追加执行器沿用 NodeRegistry 的写时复制语义。冻结的部署目录不得通过该入口追加。 〔[T37-09.82](../../docs/progress/evidence/orchestration-scheme-register-6f4bf14d.json)〕

`bind_register` 绑定独立的写服务，接收三元素 Datum 列表。按名称和版本查找已批准的过程，再核对完整 UTF-8 源码的 SHA-256 小写十六进制摘要。摘要只用于核对，实际授权来自宿主。部署服务仅接受四元素列表。注册时发布单节点图，消耗一个目录名额。普通图不得占用过程名称。引用采用二元素列表，必须指向先前已注册的版本。模板、授权、预算和 Schema 仍由原部署步骤核验。

持久目录继续使用 GraphDeployed、版本 CAS 和前序摘要。启用过程时将节点规范、源名称、源码摘要、输入输出投影纳入目录策略。未启用的目录保持原摘要算法。重建时在同一页内仅能引用较早的记录，过程源码和 Context 从可信宿主重新取得。注册及新引用均复验 Context 有效期。宿主需按最小权限签发节点 Context，变更授权时更新发布标识。已部署实例由宿主关闭或撤权，跨主机授权传播须另验。

### 进程内建图服务

[真实 Thread Actor 验收](../../docs/progress/evidence/orchestration-scheme-mailbox-c52bad60.json)在同一系统内启动一个邮箱。
宿主注册 `billing`，脚本分别创建 `checkout` 与 `renewal` 两张图。两图使用相同逻辑运行号，
分别产生独立调用，返回连续的审批序号。直接以内部执行器名替代目录条目时拒绝部署。

部署接收原生 Datum 列表 `(flow version ((id binding) ...) ((from to [condition]) ...))`。
版本必须为正的精确整数，节点引用已授权的模板名称，仅重命名节点。条件可省略或写成
`"exists"`、`"equals" value`。节点最多 1024 个且受剩余步数限制，边最多 4096 条。
宿主固定应用、租户、执行环境及能力，不能在消息里提交执行器、原始 Actor 地址或权限。

`deploy_flow` 复核图、执行器、能力、策略和 Schema。同一宿主在锁内按流程号和版本发布。
同定义重试保留控制面，冲突拒绝。部署、启动和查询分别授权，控制请求在原参数前加流程号和版本。
脚本选择的拓扑仅受通用图校验约束。生产仍需业务顺序约束、版本退出和在途控制权接管。

[持久部署协议](../../docs/progress/evidence/orchestration-scheme-catalog-a524217f.json) 以租户、应用、Runtime 的长度前缀编码派生目录流。
`GraphDeployed` 只保存可逆的原生 Scheme 表达式字节。事件号覆盖前一条事件身份、原始字节及
受信策略摘要，策略包含模板、宿主版本、主体、权限、预算和目录限额。此摘要用于一致性检查，
不能防止有存储改写权限者重写整条历史，后端仍需独立鉴权、备份及防回滚控制。
宿主以本机已知记录数做条件追加，竞争失败时分页追赶并复核剩余名额。写入结果不明时仅回读；
找不到一致记录则保留 Unknown。按当前绑定重新编译和准入，拒绝损坏、重复身份及策略漂移。
保存业务检查点与写入成功幂等回执仍是两个步骤。[退出测试](../../docs/progress/evidence/orchestration-start-repair-34f7b49a.json) 在两步之间终止写进程，
重启后在文件租约过期时补写成功回执。多副本存储故障切换仍待验证。

### API 与 canonical host 的职责拆分

`parrot-orchestration-scheme-api` 是编排协议 crate，不是 Scheme runtime crate。它的稳定 API
只描述 `RunRequest`、`NodeContext`、`SchemeProcedure`、编排事件、取消、错误、budget、
capability 和 Unknown outcome。它不拥有 Scheme datum 的语义，也不负责执行 Scheme 代码。

`parrot-orchestration-scheme-adapter` 是编排域内唯一允许连接 Scheme VM 的 crate。仓库其他
领域的 `interop/fsm-scheme` 仍可直接构建 FSM Scheme library，但编排节点和 Run 生命周期
不得绕过这个 adapter。其依赖和职责如下：

```text
parrot-orchestration-core/runtime
              ^
parrot-orchestration-scheme-api
              ^
parrot-orchestration-scheme-adapter
              ^
interop/scheme::parrot_scheme + parrot-scheme-rust
```

adapter 的执行流程必须是：

1. 认证上下文先确定 tenant、application、capability、budget 和 flow/procedure version。
2. adapter 从 canonical `CapabilityRegistry` 取得 scoped `HostReference`，不能从 Scheme datum 读取裸指针或可猜测 id。
3. `OrchestrationValue` 通过显式 tagged projection 转为 `parrot_scheme::Datum`。精确整数、rational、symbol、bytes、media 和 reference 必须可逆，不能先转 JSON 再恢复。
4. Procedure 调用使用 `VmTemplate`/`SharedTemplate` 与 resident `SchemeActor`。异步结果用 `PendingToken` 进入 bounded continuation queue，并注册 Durable continuation record。
本地 VM 进程重启由 `RestartableSchemeNode` 提供显式边界。它保存 canonical actor config、
backend 和脚本来源，停止后只能由宿主显式 `restart` 建立新 VM。旧 generation 不会自动
重放。投递在互斥区内观察到 VM 缺失或已停止时返回 Unknown，重启成功后才拿到锁的调用
重新检查取消和期限。业务对账键固定为 `run_id:step_id`，不能包含 attempt 或 VM generation。
这只证明单进程 VM 重建 API，不替代跨进程 continuation store、PendingToken 恢复、远端
SchemeActor federation 或精确数值 wire 验收。
5. 返回值、错误、取消和 deadline 由 adapter 映射回 `SchemeProcedureResult` 和编排事件。调用已被外部系统接受但没有确认时，结果必须是 `OutcomeUnknown`。canonical `parrot_scheme::Error::OutcomeUnknown`、`Error::Deadline`、`Error::Revoked` 和 VM `ErrorKind` 必须使用类型匹配。`OutcomeUnknown` 和 `HostTimeout` 进入 `NodeOutcome::Unknown`，`Cancelled`/`Interrupted` 进入 `NodeError::Cancelled`，revoked、权限、转换、编译和其它错误进入 `NodeError::NonRetryable`。operation id 固定为 `run_id:step_id`，不能因为重试或错误文本改变。
6. VM 重启、generation 变化、scope revoke 或 procedure digest/version 不匹配时，旧 `HostReference` 和 continuation 一律失效。

常驻节点的取消与恢复须遵守以下时序。

| 中断位置 | 结果 | 宿主约束 |
| --- | --- | --- |
| 入队前或等锁时 | 显式取消为 Cancelled，父期限到达为 Unknown | 丢弃锁等待，不重新获取锁，不分配代次或影响当前调用 |
| 获锁后、投递前 | 再查取消、deadline 和 VM，代次溢出为不可重试 | 持锁按 `max(next_generation, actor.generation() + 1)` 分配并检查加法，禁止回绕 |
| VM 正在让出执行权或等待宿主 | 显式取消为 Cancelled，期限到达为 Unknown，调用方丢弃 future 时无返回 | `ResidentInvocation` 在锁释放前取消并移除 VM、撤销借出的能力，不能复用半执行实例 |
| 重启后 | 新实例只接收新投递 | 先用持久化的 operation id 对账，禁止推断取消已回滚外部副作用 |

该时序依赖 VM slice 和异步宿主能够让出执行权。同步阻塞的 native callback 无法由
Tokio 的 deadline 抢占。已完成的投递不会因随后取消排队请求而被撤销。

以下行为属于架构违规：

- 在 orchestration API 中新增第二种 Datum、JSON-only authoritative payload 或字符串化 reference。
- 在 `InlineSchemeHost` 或 integration fixture 中为每个调用创建新的 OS thread/Tokio runtime。
- 在 adapter 外部维护一张绕过 `CapabilityRegistry` 的 active call/handle 表。
- 用无界 channel、固定全局 timeout 或 `serde_json::Value` 替代 canonical Scheme value。

### 逻辑 ABI

`parrot-orchestration-scheme-api` 继续作为逻辑 ABI。每个 envelope 必须包含：

```text
pub struct SchemeWireEnvelope {
    pub protocol_version: u16,
    pub header: SchemeHeader,
    pub payload_digest: [u8; 32],
    pub payload: Vec<u8>,
}

pub struct SchemeHeader {
    pub encoding: String,
    pub request_id: String,
    pub message_type: SchemeMessageKind,
    pub application_id: String,
    pub tenant_id: String,
    pub run_id: Option<String>,
    pub node_id: Option<String>,
    pub flow_version: u64,
    pub trace: TraceContext,
    pub deadline_unix_ms: Option<u64>,
    pub capabilities: CapabilitySet,
    pub budget: BudgetSnapshot,
}
```

默认入口为 `parrot_orchestration_scheme_api::wire`。v2 使用大端 u16 协议号、大端 u32 头长度、
最多 64 KiB 的标准 bincode 头、32 字节 SHA-256 载荷摘要和单个非空载荷。外层传输须提供帧边界。
载荷上限为 1 MiB 减 28 字节，且不得超过声明的剩余字节预算。接收端传入本地部署的流程版本。
编码固定为 `parrot-sexpr-1.0+datum`。adapter 的 `encode_wire_datum` 和 `decode_wire_datum`
调用 canonical reader 和 writer 并检查往返。旧 v1 JSON 和宿主仅由 `compatibility` 提供。
摘要只检查载荷损坏。宿主仍须认证头部、复核权限与期限，并核算实际消耗。
[外部工程与依赖检查](../../docs/progress/evidence/orchestration-scheme-wire-9998cd1e.json)覆盖精确数、媒体引用和损坏帧。

### Native FFI ABI

原生 ABI 由 `parrot-orchestration-scheme-ffi` 提供。完整声明见包内 `include/parrot_orch.h`。[T37-09.78](../../docs/progress/evidence/orchestration-scheme-native-a0fde8af.json) 固定本机进程内验证结果。

配置和运行均用原生 Datum。配置为 `(2 tenant timeout-ms lookup? source)`，租户和源码为字符串，时限为 1 至 60000 毫秒，源码上限 64 KiB。运行只接受 `(2 input)`。进程最多保留 256 个宿主和 1024 个运行。每次调用共享同一 Tokio Runtime，每个宿主复用 canonical 模板和编译缓存，每个运行有独立的取消句柄、内存检查点和 65 个 VM 调用单位，含首次求值。

仅授权的 `ffi.lookup/v1` 可请求只读回调。返回 0 回送原 Datum，返回 1 由其他线程用同一运行和一次性令牌完成，负值拒绝。VM PendingToken 在 interop/scheme 内。FFI 令牌只关联本进程的等待通道。禁止把它当作 §14.3 的持久凭证。运行结束后按序号观察事件及结果。句柄并发释放使新请求失效，已进入的调用持有强引用。释放不会等待回调线程，调用者必须等待该线程退出再回收上下文。禁止卸载工作中的动态库。

```c
uint32_t parrot_orch_abi_version(void);
int32_t parrot_orch_host_create(const uint8_t* config, size_t config_len,
                                parrot_orch_host_t** out);
int32_t parrot_orch_run_create(parrot_orch_host_t*, const uint8_t*, size_t,
                               parrot_orch_run_t** out);
int32_t parrot_orch_run_start(parrot_orch_run_t*, parrot_orch_callback_t, void*);
int32_t parrot_orch_run_cancel(parrot_orch_run_t*, const uint8_t*, size_t);
int32_t parrot_orch_run_observe(parrot_orch_run_t*, uint64_t after_sequence,
                                parrot_orch_callback_t, void*);
int32_t parrot_orch_run_complete(parrot_orch_run_t*, uint64_t, const uint8_t*, size_t);
int32_t parrot_orch_last_error(uint8_t**, size_t*);
void parrot_orch_buffer_free(uint8_t*, size_t);
void parrot_orch_run_free(parrot_orch_run_t*);
void parrot_orch_host_free(parrot_orch_host_t*);
```

FFI 规则：

- 输入和回调字节仅在调用期间借用。last_error 的 UTF-8 缓冲区由 Parrot 分配，按原指针和长度释放一次。句柄仅供同一进程和库实例使用。
- callback 不在 Actor mailbox 中同步执行阻塞逻辑。
- callback 返回 pending 时，host 保留 continuation token。
- cancellation 和 deadline 通过 token 传播。
- handle 不能跨 host 或跨 ABI major 使用。
- 每个 FFI 函数返回稳定 numeric error code，详细错误通过 `last_error` 查询。

### 异步 continuation

```text
pub struct ContinuationToken {
    pub run_id: String,
    pub call_id: String,
    pub sequence: u64,
    pub expires_unix_ms: u64,
}
```

pending continuation 必须写入 Durable continuation store，包含输入 digest、预算、capability digest、flow version 和 procedure version。恢复时验证所有 digest，禁止旧版本 continuation 继续调用新 procedure。

当前 canonical adapter 的具体合同是 `SchemeContinuationRecord` 与
`SchemeContinuationStore`。record 还包含 application、tenant、run/node/step、generation、
operation id、deadline 和单调 version。`SchemeContinuationState` 只允许 `Pending`、
`Completed`、`Failed`、`Cancelled` 和 `Unknown`，其中 Completed 结果是显式
`OrchestrationValue` projection。`InMemorySchemeContinuationStore` 用于单进程测试，
`FileSchemeContinuationStore` 使用 namespace 哈希、带 owner pid/token 的 create-new stale lock、
fsync+rename 和父目录同步，适用于单机跨进程恢复。Unix 上 stale lock 只有在 owner 进程不存在
且超过 stale 阈值时才会回收，lock 析构会校验 token，避免旧 owner 删除新 owner 的 lock。
`resolve` 必须以 expected version 做 CAS，并拒绝终态再次
转换。完成顺序固定为先持久化终态，再调用 `complete_pending` 或 `fail_pending`。如果旧 VM
已经拒绝迟到 token completion，持久 record 仍可由新 VM 通过 `replay_continuation` 重放。
因此 token identity 仍完全由 canonical VM 持有，编排层没有复制 token 或 continuation
scheduler。跨主机生产实现必须把同一接口映射到 Durable Service，并把 procedure/flow digest
和 capability/budget 校验放入服务端 admission。

#### Durable Service 续执行记录

`DurableSchemeContinuationStore::new` 要求完整 `DurableNamespace`。对命名空间和
continuation id 的结构化元组做 SHA-256，使用 `scheme-continuation:v1:` 前缀的独立流。
服务端使用同一 application/runtime/tenant，允许该租户的独立流。宿主必须认证、限制访问范围，
不能以不可猜测的流名替代授权。实现 `StoreBackedDurableService` 的后端必须显式实现
`AtomicEventStore`，确保原子条件追加。第三方后端迁移时先覆盖 `append_batch_if`
并验证并发，再声明该约束。远端实现也须遵守该原子性。

1. `create` 只接收版本 1 的 Pending，用预期序号 0 追加 NodeSuspended。
2. 回调先比对完整的原始 Pending 记录，使用预期序号 1 写入版本 2 的 ExternalEventAccepted。
   每次写入使用独立 UUID，避免相同内容的并发回调被误识别为同一次幂等重放。
3. 恢复时读取至多两条，拒绝多余页、错误顺序、错误作用域、代次、过程、摘要或操作身份漂移。
   JSON 只承载记录和显式投影。不能往返的数值在写前拒绝。VM token 始终留在进程内。
4. 存储传输返回 Unknown 时保留 continuation id 和本次请求 ID，不唤醒旧 VM。
   重连后核对记录，仍为 Pending 时先向业务系统对账。只有确认终态后才允许新 token 重放。
   记录中的 Unknown 是已持久化的业务终态，和写操作回执未知分别处理。

证据 `orchestration-scheme-durable-f0a52d16` 覆盖本机独立 TCP 服务进程、两个客户端和 VM 重建。
[双机实测](../../docs/progress/evidence/orchestration-scheme-handoff-b5038b8f.json)证明不同主机的新 VM 可消费受限服务保存的完成值或取消终态。测试强制结束服务并在原机重启，拒绝错误绑定、陈旧写入和同 token 的第二次发布。生产认证、服务主机失效、跨机并发恢复者的业务副作用隔离和网络分区仍须单独验收。

#### 跨进程绑定、服务端准入与恢复

版本 1 的 `pending` 和 `replay_continuation` 继续使用 Native。字节串即使可解析为
Scheme 数值，也按字节向量处理。已有序列化数据不需要迁移。使用 Rust 结构体字面量的调用方
需补 `admission: None`，推荐迁移到构造函数。新增错误分支需同步更新穷举匹配。
版本 2 必须同时提供 admission 与 deadline，缺失或将版本降为 1 且保留 admission 均拒绝。
部署时先升级所有读取端，再打开 v2 写入。回滚前要排空 v2 等待操作，禁止现场改写版本。

| 阶段 | 数据及约束 | 拒绝或恢复处理 |
|---|---|---|
| 受信宿主 | 固定流程版本和 UTF-8 定义、过程版本和源码。输入按 canonical S-expression 编码。分别用 SHA-256，小写 hex 带 `sha256:` 前缀。权限来自父子交集，按排序后的名称集合生成 JSON 数组并计算摘要 | 摘要只供比较。鉴权、检查点和预期部署由可信宿主提供，不能从回调重建信任 |
| 挂起 | 记录父调用计费后的 BudgetSnapshot。步骤、费用、并发、外部调用和字节消耗不能超过上限，墙钟有剩余。绝对截止时间不得超过剩余时长 | 宿主取父 deadline 和本次限时的较早值。存储只接收版本 1 的 Pending。此处的记录修订号独立于协议版本 |
| 交接 | 根据可信输入重建期望 Pending。调用 `authorize_dispatch` 校验操作、代次、权限、版本、输入及预算，使用返回的剩余时长约束 VM。不得重新分配父预算 | 只允许发起尚未超时的 Pending。外部副作用仍需幂等 claim 和 fencing，授权检查本身不占用执行权 |
| 写入 | 远端 worker 传入加载到的原始 Pending，调用 `commit_continuation`。服务端先读至多两条，再用同一解码器检查待写历史，最后由原子条件追加裁定胜者 | 时间戳不能代替服务端本地时钟。过期后不准成功提交，仍可取消或记录不确定性。已提交的成功结果允许过期后读取 |
| 投影 | Completed 必须通过 ValueLimits 与预算剩余字节上限，按投影编码后的 OrchestrationValue 大小计算。PortableDatum 另用 canonical reader 解析并重编码逐字节比较 | 非有限数、非法字节、复合多值及非规范文本在 CAS 前拒绝。Native 保持字节向量语义 |
| 重放 | 重新建立 VM 等待点。比对受信 Pending 与当前记录，只有修订号、状态、最后更新时间允许变化。修订号只能从 1 到 2 | Pending 不发布，Completed 按绑定的投影唤醒，Cancelled 使用 VM 的 Cancelled，Failed 发布宿主错误。每个 token 只接受一次 |

`SchemeContinuationService` 的路由键是完整业务作用域和 continuation id 派生的独立流。
RPC 的请求命名空间要求相同 application/runtime/tenant，run 为空。只接受该流的
`EventReadFrom(None, 2)` 和带单事件的 `EventAppendBatchIf(0 或 1)`。
普通追加、其它流、租户漂移、协议不符和绑定不符均拒绝。服务重启时也要从独立的可信来源重建
期望记录。不得向同一凭据开放绕过此入口的通用写接口。该路由只校验一项已授权操作，
不提供凭据签发、节点选举、多机租约和密钥轮换。

| 错误 | 下一步 |
|---|---|
| `Fenced` | 停止提交，核对应用、租户、部署、授权与时限 |
| `Conflict` | 读取胜出的终态，禁止覆盖 |
| `Unknown` | 传输回执丢失。用 continuation id、请求 id 对账，禁止自动重发业务请求 |
| `OutcomeUnknown` | v2 业务结果仍未知。保留操作 id 和原因，不消费 token。宿主必须独立对账和处理等待超时，禁止将 Unknown 终态原地改回 Pending |

[三存储验证](../../docs/progress/evidence/orchestration-scheme-admission-1ca65c89.json) 和
[进程验证](../../docs/progress/evidence/orchestration-scheme-handoff-9d174e0f.json)
覆盖同一台 macOS 主机。认证跨机故障、密钥轮换、远端权限重授和多副本 fencing 继续单独验收。

### Scheme 权限和预算

`SchemeControl` 复用 `Registry::service`。Inspect 和 Events 使用只读合同，其余操作使用写合同。
服务权限、已部署图和操作者由宿主指定，租户由 `Context::tenant` 提供。脚本不能选择更大的预算或
额外能力。节点能力必须是部署授权的子集；部署方须为每个授权范围配置最小权限。
逻辑运行号和租户、应用、运行时、流程标识按字节长度分段，并加入版本计算物理运行号。
命令号在物理运行号下隔离。父 deadline 由 Context 的剩余时间收窄，操作请求不接受自报的 deadline。
取消回执与已核实的业务终态分开，已派发但未确认的操作保留 Unknown，由单独授权的 Resolve 处理。
持久目录恢复部署并接回命令日志。服务端必须从受信配置重建权限和执行器，默认内存入口不跨重启保存。

组件输入和输出沿用宿主协议配置。默认 PortableV1 维持原有值限制，PortableSExpr1 复用 VM 纯数据检查、
合同深度、节点和字节限制及 canonical renderer。I64 仅接收可无损转换的整数，F64 仅接收有限浮点数，
Rational 接收精确数。[四项真实脚本和协议回归](../../docs/progress/evidence/orchestration-scheme-control-cf33aab2.json)已在本机通过。

Scheme 子调用只接收父调用 capability 的交集。Scheme VM 产生的 capability 只能是宿主显式授予的 subset。budget 采用单调递减计量，子调用返回后将实际消耗量累加到父调用，不允许重置。

### 迁移实施和发布门禁

迁移分四步完成，每步都必须保留可回滚的兼容窗口：

1. **并行接线**。新增 `parrot-orchestration-scheme-adapter`，实现 canonical `Datum`、`HostReference`、`PendingToken` 和 `SharedTemplate` 路径，先以 feature flag 运行，不改变现有 API。
2. **真实节点迁移**。让 `SchemeNode`、Workflow Activity、Decision evaluator、FSM action 和 Agent callback 全部由 adapter 执行，增加 Rust -> Scheme Procedure -> orchestration -> Scheme -> Rust 的端到端测试。
3. **fixture/CI 迁移**。外部 integration fixture 改用 shared runtime 和 canonical host，去除个人绝对路径，CI 直接运行 manifest 并保存依赖版本、原始日志和 VM policy digest。
4. **删除重复实现**。双读单写窗口结束后，删除 orchestration API 的 JSON decode/encode、active-call 自管表和 per-call runtime。`InlineSchemeHost` 仅在明确的 compatibility feature 下编译。

Scheme 发布门禁必须同时证明：

- canonical Datum 的 exact rational、bytes、symbol、media、reference round-trip 无损，无法转换时显式失败。
- HostReference 在 scope revoke、VM 重启和 generation 变化后不可用，不能被猜测或跨 host 使用。
- PendingToken 受 bounded queue 限制，取消、deadline、预算耗尽和恢复都能得到确定错误。
- 一个共享 resident runtime 能承载并发 run，禁止每次调用新建 Tokio runtime 或 OS thread。
- integration fixture 在干净 checkout 中可执行，不依赖开发者本机绝对路径。
- 失败路径和外部写入无确认路径分别产生 `Failed`、`Cancelled`、`Timeout` 或 `OutcomeUnknown`，不会把 Unknown 静默当成失败重试。

## 定位脚本运行故障

> 专题资料，历史数据及兼容范围按原文版本解读。参见[原始资料](../../docs/SCHEME-DEBUG.md)。

[设计](../../docs/TECH_DESIGN_10_Scheme与Rust原生组件双向互操作.md) · [执行计划](../../docs/EXECUTION-PLAN.md#t35-scheme-与-rust-原生组件双向互操作) · [验证记录](../../docs/progress/evidence/scheme-debug-c9cf94c7.json)

2026-12-17，debug 分支代码 c9cf94c7。适配包位于 `interop/scheme`，独立 Cargo 工作区，使用相邻目录 parrot-scheme-rust 的 VM 和 num-bigint 补丁。没有给原生主包增加默认依赖。面向可信脚本的实验接口，未发布。

2026-12-18，候选 `7897d15a` 在指定 Linux 主机的 Rust 1.98 验证容器中完成格式检查、`clippy --locked --all-targets --no-deps -- -D warnings` 和全量 42 项适配器测试，结果固定在 [R5 同版复验](../../docs/progress/evidence/scheme-r5-interop-7897d15a.json)。本批只证明实现回归，不能代替 T29-04.03 的五位首次使用者独立计时、macOS、T35-06 完整矩阵或 T33-04 发布签核。

本页保留首批实现时的边界。后续版本以 [双向接入](../../docs/DEV_10_Scheme与Rust原生组件接入与验收.md)、[多层互调](../../docs/SCHEME-CALL-CHAINS.md) 和 [安装与回退](../../docs/SCHEME-RELEASE.md) 为准。

### 两仓兼容基线

[锁文件摘要与完整依赖树检查结果](../../docs/progress/evidence/scheme-boundary-3072b964.json)对应 Parrot 3072b964 与 Scheme b71848a2。后者只修复旧适配器的两处测试错误。3a51e9f6 的 actor_protocol.rs 第 90 行在返回 () 的测试中使用 ?，第 129 行传入未解包的 HostReference，分别报 E0277、E0308。新版本保留原来的资源释放与错误传播断言。

| 构建根 | 协议版本 | 正常与构建依赖 | 本次结果 |
|---|---|---:|---|
| 默认 parrot-actor | 当前 Parrot | 95 | 无 Scheme 包 |
| interop/scheme | 当前 Parrot | 83 | 6 项通过 |
| Scheme 仓 adapters/parrot | 旧 Parrot cd964df8 | 114 | 13 项通过 |

三者使用独立 Cargo 根，两个适配器分别只解析一份 parrot-api。普通用户无需安装 VM。旧协议对象、VM 根与回调句柄不得在两个适配器之间互传。需要迁移时先把业务数据转换为双方均校验通过的拥有型值，再切换应用所登记的服务绑定。本次未证明两个版本的 Parrot 可在同一进程交换引用。

远端复验时将 parrot-scheme-rust 与 Parrot 并列，并按旧适配器清单将对应提交检出到 Scheme 仓的 `.runtime/parrot/<完整提交号>`。在 Parrot 根运行 `python3 -B scripts/check_scheme_boundary.py`，它检查锁定依赖、协议来源、用例数量与退出状态。仓外脚本证据与当前交付分开计数。

### 调用顺序

0b63af8d 更新见[操作契约与验收预算](../../docs/SCHEME-CONTRACT.md)。service 默认为叶服务。嵌套调用使用 service_with 显式声明允许的下游。可用 scheme 登记可信入口，通过 Context::invoke 按版本调用。以下记录保留 c9cf94c7 的实验语义。

1. 构造 `Registry::new()`，以 `text.len/v1` 形式的完整键注册。短同步函数用 `function`，异步服务用 `service`。Actor 分别通过 `ask`、`tell` 登记引用与类型转换器。每个键只绑定一种模式。
2. `Registry::build()` 创建宿主。保持宿主存活，用 `Host::scope(&keys, deadline)` 颁发本次调用的权限，`Context::restrict` 只能缩减允许集合。
3. Rust 使用 `ctx.run(name, trusted_source, input).await` 执行入口。Scheme 从 `(parrot actor)` 导入 `request`、`actor-ask` 和 `actor-tell`，从 `(parrot component)` 导入 `component-call`。异步服务可继续使用收到的上下文执行下一段脚本。
4. `Host::close()` 使已有上下文失效，唤醒等待中的调用。对已派发但结果未知的写入先查询。宿主保留底层系统的关停责任。

```scheme
(import (rnrs) (parrot actor) (parrot component))
(+ 1 (component-call "text.double/v1" (request)))
```

实测输入为字符串 A中。外层进入异步 Rust 服务，服务缩减权限后执行内层 Scheme，再调用 Rust 的 Unicode 长度函数。内层结果为 4，外层结果为 5。另有真实 Thread Actor 先 tell 加 2 再 ask 加 3，确认回复 5。见 `interop/scheme/tests/contracts.rs`。

### 复验与进度

只在指定远端的 debug 检出目录运行，使用双线程及锁文件。每次同步验证后更新任务、证据和保存点。在线页处于前台时每 30 秒重读状态。脚本只对已登记证据做校验，任何自动刷新都不改变验收裁定。

```sh
cargo fmt --manifest-path interop/scheme/Cargo.toml --check
cargo clippy --manifest-path interop/scheme/Cargo.toml --locked --all-targets --no-deps -- -D warnings
RUST_TEST_THREADS=2 cargo test --offline --locked --manifest-path interop/scheme/Cargo.toml --test contracts
python3 -B tools/progress_tracker.py --root . check
```

支持布尔、精确 i64、字符串、字节向量和真列表。单值上限为 4096 个节点、32 层、65536 字节载荷。循环检测仅覆盖同一上下文内重复的操作键。当前依赖宿主提供可信源码，回调必须主动限制子权限。跨别名 Actor 等待环、独立租户与代次授权、受控模块导出、完整故障与压力矩阵仍待验证。
