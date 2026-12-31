# 架构总览

从一个有状态的计数器出发。单机版让 Actor 串行修改状态，跨机版增加路由和写权；只有在需要让多个步骤共同等待、恢复时，才让编排运行时参与。

完整的 crate 职责、依赖方向和数据拥有者见[组件地图与职责边界](components.md)。

<!-- layers -->

## 三条运行路径

| 路径 | 创建者负责 | 运行时负责 | 保留在业务侧 |
|---|---|---|---|
| 本地 Actor | 选择 Thread、Actix 或门面，注册协议与监督关系 | 邮箱、生命周期、等待与退出通知 | 消息类型、状态转换、幂等要求 |
| 分布式 Actor | 安装 Node、Remote、Directory 和可选写入围栏 | 连接、寻址、分片宿主、所有权检查 | 稳定资源键、事务、外部效果凭证 |
| 受管内存实体 | 选择 `MemoryEntityFactory` 和分区布局 | 有界任务、同键串行、代次退役和写权检查 | 业务状态持久化、外部效果对账 |
| 编排 | 定义图和 Schema，注册执行器与持久化实现 | 准入、预算、转换、暂停与恢复 | 授权策略、补偿规则、未知结果裁定 |

`parrot-api` 提供协议，`parrot-actor` 提供引擎。`parrot-config` 依赖协议，上层将配置解析为引擎和远程选项。普通 Actor 无需加载模型、图、数据库或 Scheme VM。多语言系统通过 Wire、宿主或 ABI 接入，各自声明支持范围。

## 编排的依赖方向

`parrot-orchestration-runtime` 依赖 `core` 的中立契约。应用先选择内存执行器，只有处理 Actor 节点时才装配 `parrot-adapter`。Workflow、Decision 和 Agent 拥有各自定义与状态。FSM 可以独立部署，也能向 Decision 提供历史相关转移。

共享 Actor Runtime 的使用者只释放自己的任务，创建专用实例的应用负责排空与关闭。存储由宿主注入。把编排持久化库放进 Actor 底层会让普通应用无条件承担上层依赖。

## 进一步阅读

- [平台全局目标索引](../../docs/PARROT_PLATFORM_GOAL_INDEX.md) 记录 Orchestration 与分布式 Actor 两条建设主线及其验收边界。
- [请求如何执行](execution.md) 覆盖入口、排队、执行、回执和关闭。
- [故障与恢复](recovery.md) 说明分片、写权和持久执行。
- [扩展与部署](extensions.md) 说明组件、互操作和新应用如何接入。
- [部署拓扑与容量](deployment.md) 说明 Local、Connected 和 Durable 的选择以及共享运行时边界。
- [分层边界](boundaries.md) 说明 Core、Runtime、应用和适配器的依赖方向。
- [分层检查脚本](../../tools/orchestration_layer_dependencies.sh) · [工作区清单](../../Cargo.toml)。

## 架构总览的阅读方式

把 Parrot 看成四个层次，而不是一堆 crate。第一层是基础 Actor 能力，负责消息、邮箱、监督和远程传输。第二层是 Orchestration Core 与 Runtime，负责把多个步骤组织成可恢复的执行图。第三层是应用层，包括 Workflow、Decision、Agent 和 FSM。第四层是适配层，包括 Durable、Actor、Provider、MCP 和 Scheme。

每一层都有自己的问题。Actor 关心消息是否进入邮箱。Runtime 关心节点是否按图推进。Durable 关心状态是否可以在进程退出后恢复。应用关心业务规则和外部效果。Scheme 关心原生值与宿主能力。把这些问题放在一个模块里，代码会很快变成无法替换的巨型运行时。

## 一次请求的全链路

用户请求先进入应用门面。门面完成认证、租户选择和业务输入校验，然后创建 RunRequest。Runtime 校验流程版本、Schema、能力和预算，写入接纳记录，再选择执行 profile。

纯内存节点可以直接在 Runtime 中执行。Actor 节点交给 Actor adapter。模型节点交给 Agent Provider。Timer、WaitEvent 和 HumanTask 进入各自的等待存储。Decision 和 FSM 以节点形式参与图执行，但它们的专用状态和解释记录仍归各自应用管理。

节点完成后，Runtime 校验输出、结算预算、追加事件并以 CAS 提交检查点。外部通知通过 Outbox 发送。调用方拿到的 Completed 只代表本层合同满足，外部业务是否完成要看对应 receipt。

## 为什么必须有 Core

Core 里放的是所有应用都能理解的最小语义：值、媒体、Schema、图、边、事件、能力、预算、重试策略和结果。Core 不知道 Actor mailbox、Provider HTTP、MCP session、数据库表或 Scheme VM。

这个约束带来三个收益。纯图可以在极小依赖下测试。应用可以共享同一套结果和预算语义。底层适配器可以替换，而不用改变业务图。代价是某些高级功能必须通过 adapter 表达，不能直接把特殊字段塞进通用图模型。

## 共享与独立 Runtime

共享 Runtime 适合统一限流、连接复用和资源管理。独立 Runtime 适合严格隔离、独立发布、独立停机和不同资源预算。两种模式都要保留 tenant_id、application_id 和 runtime_id，不能把共享实例当成全局业务容器。

共享 Actor Runtime 只共享基础资源，不共享业务停止权限。一个应用可以取消自己的运行，但不能关闭另一个应用的 runtime。独立 Runtime 关闭时需要自己执行停止接纳、排空、保存未决操作和释放资源。

## 版本是架构的一部分

流程版本、节点版本、策略版本、Provider 绑定、FSM definition_version 和 Scheme template version 都进入部署清单。运行启动时固定这些版本，恢复时按固定版本查找实现。

版本固定让灰度和回滚成为可控操作。新运行可以进入新版本，旧运行继续使用旧版本。没有版本绑定的恢复，实际上是在用今天的代码解释昨天的业务。

## 观测模型

指标回答系统是否繁忙，Trace 回答一次请求经过了哪些模块，EventStore 回答运行经历了什么，Audit 回答谁以哪个策略做了决定，业务账本回答外部动作是否真的发生。五者不能互相替代。

推荐的关联字段是 tenant、application、runtime、flow、run、step、attempt、operation、request 和 trace。日志保留摘要与身份，不保存媒体、密钥或完整模型提示词。
