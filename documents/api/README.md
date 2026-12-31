# API 使用与稳定性

从应用需要的最小契约开始。Actor 应用先看 `parrot::stable` 与 `parrot_api::stable`，纯内存图直接依赖 Core 和 Runtime。涉及持久化、跨进程或 VM 时，在应用的装配入口注入具体实现。

完整的 crate 分级和推荐依赖路线见[API 稳定性与使用分级](stability.md)。需要判断一个接口现在能否用于业务依赖时，再看[API 兼容性评估](compatibility.md)。本页解释共同规则，后续章节按能力给出具体入口和限制。

平台级完成条件和仍开放的生产门禁见[全局目标索引](../../docs/PARROT_PLATFORM_GOAL_INDEX.md)。本页只裁定当前源码中接口的使用等级，不把“有公开符号”解释成“所有部署形态都已验收”。

<!-- inventory -->

## 分级规则

| 级别 | 判断依据 | 采用方式 |
|---|---|---|
| 稳定入口 | 源码明确收敛的应用门面，且用法属于其支持范围 | 优先导入 stable 下的类型、调用方法和启动函数。不要直接创建底层邮箱 |
| 锁版可用 | 有公开契约与对应消费者、示例或测试 | 固定依赖与锁文件。升级时验证枚举、字段、错误和旧数据 |
| 实验 / 慎用 | 扩展、具体后端、特性组合，或缺少独立兼容承诺 | 包在应用边界内，先在目标环境测试故障和回退 |
| 不要新用 | 已弃用、迁移兼容、测试专用，或不适合作业务依赖的内部表示 | 按替代表迁移。只有 rustdoc 标记的弃用项属于源码正式弃用 |

当前页面的库存提交由构建脚本写入，并与生成库存时的源码提交绑定。这里的稳定入口指当前版本的兼容导向门面。Cargo 的 `0.1.3` 要求通常允许后续 0.1 补丁，精确锁定可用 `=0.1.3`。0.2 可能破坏兼容。版本号不能证明功能已发布到注册表，也无法代替同版跨平台验证。源码基线、发布件、特性开关与消费者锁文件需要分别核对。

## 怎么判断一个具体接口

先确认依赖的完整路径。相同名称在旧模块和新门面中可能承担不同的兼容责任。源码标记的弃用、测试专用和迁移接口优先归入“不要新用”。

| 需要的能力 | 推荐入口 | 适用边界 |
|---|---|---|
| 创建 Actor 和传播等待期限 | [`parrot::stable`](../../crates/parrot/src/stable.rs) 与 [`parrot_api::stable::RequestDeadline`](../../crates/parrot-api/src/stable.rs) | 门面中的公开类型与常规调用属于稳定入口。依赖引擎内部的安装方法仍需单独评估 |
| 在业务库定义图和数据 | [`FlowDefinition`、`NodeSpec`、`OrchestrationValue`、`SchemaDescriptor`](../../crates/parrot-orchestration/parrot-orchestration-core/src/lib.rs) | 中立值和图契约是稳定入口。执行器、事件总线和检查点存储 trait 采用锁版策略 |
| 实现模型供应商或公司网关 | [`Provider`、`ModelRequest`、`ModelResponse`、`ProviderEvent`](../../crates/parrot-agent/parrot-agent-provider-api/src/lib.rs) | 接口和消息契约是稳定入口。用量计量锁版使用，实际网络连接与扣费恢复需独立验收 |
| 传输 Scheme 消息 | [`parrot_orchestration_scheme_api::wire`](../../crates/parrot-orchestration/parrot-orchestration-scheme-api/src/lib.rs) | v2 帧和头字段是稳定入口。宿主能力和 VM 生命周期由适配层实现。禁止用旧 `SchemeDatum` 代替原生 Datum |
| 接入远程 Actor | [`ActorNodeAdapter`](adapters.md) 与 [`RemoteActorRef`](remote.md) | 适配契约锁版使用。逐跳期限和跨机接管属于实验能力，部署前核对每一跳和失败路径 |

稳定入口只涵盖列出的接口职责。新版本仍可能增加枚举分支、收紧校验或增加可选字段。升级时用固定的请求、错误与恢复样本重跑目标特性组合。

## 依赖路线

| 应用 | 可以直接使用的契约 | 需要隔离的部分 |
|---|---|---|
| [Actor](actor.md) · [生命周期](lifecycle.md) | 两个 stable 门面、类型化消息与请求 | 引擎 SPI、动态擦除、运行线程 |
| [宿主](host.md) · [互操作](interop.md) | 配置对象与显式清单校验 | 装配环境、动态库、Wasm 和网关 |
| [远程](remote.md) · [分片](sharding.md) | 版本化协议和安装校验 | 连接、轮换、接管、目录写权 |
| [图执行](graph.md) · [节点适配](adapters.md) | FlowDefinition、NodeExecutor、MemoryNode | Actor、AgentActivity 与跨机执行 |
| [持久化](durable.md) · [流程](workflow.md) | 存储 trait、领域定义和等待条件 | 存储格式、恢复处理器与流程展开 |
| [决策](decision.md) · [状态](fsm.md) | 确定性规则、可验证的状态定义 | 概率、跨机定时器与持久后端 |
| [Agent](agent.md) · [Scheme](scheme.md) | Provider 抽象、Scheme v2 帧 | 具体供应商、真实工具、VM 和跨语言授权 |

## 应该替换的入口

| 旧用法 | 新代码选择 | 原因 |
|---|---|---|
| `TimerStore::due` | `claim_due` 后按领取凭据 `ack` 或 `nack` | 避免读取即消费，后端须支持领取协议 |
| `Frame::route_hint` | `Frame::try_route_hint` | 返回长度错误，防止截断 |
| `InlineSchemeHost`、`SchemeDatum`、compatibility 重导出 | `parrot_scheme::Datum`、`scheme_api::wire` 和真实适配器 | 迁移兼容，不能把 JSON 当成原生值 |
| 将 `RunCheckpoint` 的字段、文件锁、SQL 表、审计文件或 Agent Journal 当作业务协议 | 存储 trait、版本化 DTO 与操作回执 | 这些存储布局可能迁移，禁止手改生产状态 |
| 把传输成功或取消送达记为外部动作完成 | 查业务回执和原操作号 | 消除重复写入与误报成功 |

## 索引范围

页面按 rustdoc 的公开路径收录库入口、重导出、公开字段、枚举分支、trait 成员与固有方法。别名可能重复。跨库通配重导出在定义库检索。未展开所有 trait 实现、宏调用生成的业务类型与隐藏项。特性列表表示该包提供的开关，具体路径按全特性构建可见性记录。签名摘录用于定位，完整约束见对应源码。未逐项验证的接口默认慎用。

[稳定门面源码](../../crates/parrot/src/stable.rs) · [协议门面源码](../../crates/parrot-api/src/stable.rs) · [测试与验收](testing.md) · [发布要求](release.md)

## 从业务问题选择 API

不要从 crate 名称开始选 API，先写清业务问题。需要一个短小纯函数时只用 Core 和 Runtime。需要在重启后继续等待时加入 Durable。需要消息顺序和生命周期时加入 Actor adapter。需要模型和工具时加入 Provider、Session 与 MCP。需要业务规则时加入 Decision。需要状态转移时加入 FSM。需要脚本宿主时最后加入 Scheme adapter。

这种选择方式可以控制依赖范围，也能让测试从最小层开始。应用不应为了使用一个 MemoryNode 而安装 Actor、数据库和 VM。

## 稳定性判断的四个维度

接口是否公开只是第一步。还要看类型是否出现在 stable 门面、是否有独立消费者、是否有持久数据兼容要求、是否依赖具体后端。一个公开的 PostgreSQL helper 仍可能比一个 trait 契约更容易变化。

升级前固定 Cargo.lock、feature、目标平台和样例请求。对枚举增加分支、结构体增加字段、错误分类变化和默认实现变化分别做复验。版本号不能代替行为测试。

## API 使用的共同规则

所有外部调用都保留 tenant、run、step、attempt 和 operation_id。所有等待都保存 waiting key、deadline 和恢复入口。所有 Unknown 都先查证，不直接重试。所有媒体、工具、Actor 和 Scheme 引用都在实际消费时重新做权限检查。

这些规则贯穿所有页面。后面的章节会给出各个组件的具体写法。
