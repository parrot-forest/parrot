# 编排平台架构：一张图，多个应用，清楚的依赖方向

这篇把 Core、Runtime、Durable、Actor、Agent、Workflow、Decision、FSM 和 Scheme 放在同一张架构图里。你会看到哪些东西可以共享，哪些必须隔离，以及如何为新应用组件留出位置。

## 依赖方向

```text
parrot-orchestration-core
          |
parrot-orchestration-runtime
          |
+---------+----------+-------------+----------------+
|         |          |             |
Workflow Decision   Agent       FSM
|         |          |             |
+---------+----------+-------------+
          |
Durable / Actor adapter / Scheme adapter
```

Core 不依赖 Actor、Provider、MCP 或 Scheme VM。它定义 OrchestrationValue、MediaValue、SchemaDescriptor、FlowDefinition、NodeSpec、TransitionSpec、NodeOutcome、BudgetSnapshot、CapabilitySet、事件和错误。

Runtime 负责图校验、准入、节点调度、并发、预算、取消、deadline、重试、Join、checkpoint 和恢复。Runtime 通过 trait 使用存储和执行器，不知道 PostgreSQL 表，也不知道 Actor 消息长什么样。

Workflow、Decision、Agent 和 FSM 是平级应用。它们都可以提供节点执行器，但彼此不应成为必选依赖。FSM 可以独立运行，也可以通过 adapter 成为 Decision 的状态组件。

## 共享 Runtime 和专用 Runtime

多个应用共享一个 Parrot Actor Runtime 时，连接、线程池和监督体系可以复用。每个应用仍然需要自己的 registry、预算、capability policy、租户 namespace 和版本 binding。

专用 Runtime 适合：

- 需要独立关停。
- 需要不同并发上限。
- 需要不同安全策略。
- 需要不同 Actor 版本。
- 需要隔离模型或媒体资源。

共享 Runtime 的边界不是一个全局 singleton，而是一个明确的装配对象。应用通过 handle 使用它，不能修改其他应用的 registry。

## 节点的两种形态

内存节点用于纯函数、轻量决策和测试。它不需要 Actor，不需要 durable worker。内存节点必须短小、无阻塞、无不可逆副作用。

Actor 节点用于有生命周期、邮箱顺序、监督和跨节点通信的业务。Actor adapter 把 ask、tell、stream 转换成 NodeExecutor。Actor 运行时负责消息处理，编排 Runtime 负责流程推进和恢复。

以后增加 HTTP、GPU、批处理或脚本节点时，继续实现 NodeExecutor 和能力声明，不要把新类型塞进 Core 的枚举。真正需要通用的语义才进入 Core。

## Durable 设计

Durable 不是一个数据库类型，而是一组一致性合同。CheckpointStore 保护流程状态，LeaseStore 保护写权，TimerStore 保护到期工作，OutboxStore 保护外发消息，EventStore 保护事件历史，IdempotencyStore 保护操作身份。

这些接口可以由内存、文件、PostgreSQL 或公司级 Durable Service 实现。每个实现都要说明 CAS、fencing、fsync、claim、ack、cursor、幂等和 Unknown 的保证。Runtime 不根据后端名字猜能力。

## Workflow、Decision、Agent 的边界

Workflow 负责可恢复的步骤、等待和补偿。Decision 负责规则、策略、事实、解释和审计。Agent 负责 Provider、MCP、Session、流式输出、多媒体和模型预算。

Workflow 可以调用 Decision 节点，Decision 可以读取 FSM 状态，Agent 可以作为 Workflow Activity。它们之间通过 OrchestrationValue、Schema、NodeOutcome 和 operation receipt 交互。这样每个应用可以单独演进，恢复时也能分别查证。

## FSM 的位置

FSM Core 维护状态、事件、转移、guard 和 action。概率 FSM 负责分布、belief 或 simulation。Decision adapter 只做请求映射、预算传递、结果校验、replay identity 和审计绑定。

FSM 不需要 Decision 才能工作。设备生命周期、连接状态和订单状态可以直接使用 FSM。Decision 使用 FSM 时，不应获得修改状态的隐式权限。状态写入必须通过明确的 transition operation。

## Scheme 的位置

Scheme adapter 是语言边界，不是第二个编排引擎。scheme-api 提供 VM-neutral wire 和编排消息。真实值来自 parrot_scheme::Datum。resident runtime 复用已有 VM template、HostReference、CapabilityRegistry、PendingToken 和 SchemeActor。

JSON 只能是 projection。InlineSchemeHost 只为迁移兼容保留，不作为新应用入口。所有 Scheme 调用都必须绑定租户、运行、节点、flow version、deadline、budget 和 capability generation。

## 观测

每次运行至少能查到 run_id、flow_id、flow_version、tenant、state、active steps、last event、last checkpoint、budget、capabilities、external operations 和 trace_id。

日志和指标不能代替事件历史。指标适合看吞吐和积压，事件适合重放和排障，审计适合回答谁以什么策略做了什么决定。媒体和模型日志应脱敏，operation_id 可以用于关联但不应包含秘密。

## 新应用组件的接入步骤

1. 在独立 crate 定义应用模型。
2. 只依赖 Core 和需要的应用合同。
3. 实现 NodeExecutor 或应用专属 runtime。
4. 声明 Schema、能力、预算和副作用。
5. 接入 Durable 或 Actor adapter。
6. 给正常、取消、恢复和 Unknown 写测试。
7. 在独立手册中说明稳定性等级。
8. 通过独立消费者验证后再进入共享装配。

这套步骤让新增应用不需要修改通用 Runtime，也不会把特定后端泄漏到 Core。

+
## 一次请求的完整路径

以一个 Actor Ask 节点为例：

1. API 接收 run request。
2. Runtime 校验 flow、Schema、capability、budget 和 deadline。
3. CheckpointStore 写入接纳记录。
4. ExecutionDispatcher 选择 Actor runtime。
5. Actor adapter 生成 request_id 和 operation_id。
6. Actor 返回 delivery receipt。
7. Runtime 等待 reply 或 cancellation。
8. 适配器校验回复。
9. CheckpointStore 以 CAS 和 fencing 提交 NodeCompleted。
10. EventStore 追加事件，Outbox 写入后续通知。
11. Runtime 选择后继节点。

任何一步中断，都必须知道下一次恢复从哪一步开始。接纳记录、delivery receipt 和业务完成回执分别覆盖不同阶段。

## 能力和权限的流向

部署时给应用一个 capability policy。RunRequest 可以减少能力，不能增加超出部署策略的能力。节点的 required_capabilities 是最低要求。Provider、Actor、MCP 和 Scheme adapter 在调用前再次核对。

预算从父运行传给节点，可以细分成模型、工具、媒体、Actor 和 FSM 的额度。子组件使用自己的局部计量，回到 Runtime 时汇总到父预算。任何组件不能通过返回更大的快照恢复已经消费的额度。

## 多租户的命名空间

所有持久接口使用同一套 namespace 结构。文件路径、数据库 key、事件流、缓存、Actor receipt、Session、MCP Fact 和 Scheme continuation 都不能省略 tenant。业务展示的订单号不是隔离主键。

查询 API 默认只接受来自受信宿主的 tenant 和 application。不要允许普通请求自由选择 namespace。管理员跨租户查询也要生成审计。

## 性能边界

Core 图校验适合启动期或部署期，不能在每个节点执行时重复编译。Runtime 保存不可变图和 Schema snapshot，节点只处理本次 input。大媒体放在引用中，流使用有界缓冲，Outbox 使用批量读取但按单条操作确认。

并发上限至少分为运行级、节点级、供应商级、工具级和租户级。一个全局 semaphore 不能表达这些边界。

## 扩展新应用

新应用组件应提供自己的 Core model、Runtime adapter、Durable binding、错误类型和测试。只把跨应用共享的东西放进 orchestration-core。新应用如果需要特殊节点属性，就在自己的 crate 定义，不修改 NodeSpec 直到确实是所有应用都需要的通用能力。

+
## 运行时的职责边界

Runtime 负责执行顺序和恢复，不负责业务补偿、模型提示词、Actor 邮箱协议、数据库 SQL 或 Scheme 语法。应用层把业务差异转换成节点执行器、Schema、能力和 operation receipt。

Durable 负责保存和保护进度。Actor adapter 负责消息和回执。Provider adapter 负责模型协议和用量。Scheme adapter 负责语言值和 VM 生命周期。每一层都能独立测试。

## 生产部署拓扑

小型应用可以把 Runtime、Worker 和 Durable 放在同一进程。中型应用把 API、Worker、Outbox drainer 和事件消费者分开。大型应用按租户、应用类型或资源特征使用专用 Runtime。

无论拓扑怎样，控制面和数据面都要分开。控制面发布图、策略、能力和版本，数据面执行节点和保存运行。业务请求不能绕过控制面直接修改部署清单。

## 观测字段

所有日志和事件都统一包含 tenant、application、runtime、flow、version、run、step、attempt、operation 和 trace。高基数字段可以只在日志中保留，指标使用受控标签。


+
## 依赖的反向检查

编排 Core 不应出现 Actor、Provider、MCP、Scheme 或数据库类型。Runtime 不应出现供应商 HTTP 客户端或 VM 生命周期。Workflow、Decision、Agent 和 FSM 不应互相通过内部结构体通信。

发现反向依赖时，先在应用适配器加一个转换层。只有多个应用都需要的语义才提升到 Core。过早提升会让 Core 变成所有实现的垃圾场。

## 运行时的关闭和恢复

关闭分为停止接纳、停止派发、等待已派发、保存未决、关闭连接五步。恢复分为读取租约、扫描未完成、查证操作、提交结果、恢复等待和开放接纳六步。两组顺序不能交换。

## 安全评审

审查租户边界、能力授权、媒体引用、工具参数、Actor 目标、Scheme token、策略事实和审计脱敏。每一个外部入口都要有拒绝测试。安全不是只在 HTTP 层做一次认证。

+
## 设计一条新的应用接入路径

假设新增一个批处理应用。它需要批次节点、分片节点、汇总节点和自己的重试属性。批处理应用在自己的 crate 定义这些类型，再把每个实际执行动作转换成 NodeExecutor。批次状态和分片状态放在应用专用 store，Runtime 只看到节点结果和等待。

如果发现每个应用都需要同一个“外部操作身份”和“预算预留”，把这两个概念提升到 Core 或 Runtime。不要因为一个应用需要分片策略，就把分片字段加入所有 NodeSpec。

## 控制面和数据面

控制面负责发布图、Schema、策略、Provider、工具、Actor 和 Scheme template。数据面执行运行。控制面变更必须带版本和审计，数据面读取固定版本。这样灰度和回滚才有清晰边界。

## 观测的分工

Metrics 看数量和延迟，Trace 看一次请求的调用链，EventStore 看状态历史，Audit 看策略和权限决定，业务账本看外部事实。任何一个都不能替代其他几个。

+
## 业务应用的推荐装配

API 层接收请求并完成认证，控制面选择 flow、policy、provider、actor 和 scheme template。Runtime 层执行节点，Durable 层保存运行，应用适配器连接外部系统。业务代码只调用自己的 service facade。

这样做能让业务团队不需要理解 lease、fencing 和 VM pool 的内部细节。平台团队可以替换数据库、Actor 传输或 Scheme template，应用只感受到错误分类和状态合同。

## 数据流和控制流

数据流是输入、节点输出、状态补丁和最终结果。控制流是 pause、resume、cancel、resolve、retry 和 migration。两者都要有身份和审计，但不应混在同一个业务 Map 里。

## 可扩展性检查

新增应用时检查它是否能在没有修改 Core 的情况下实现。不能实现通常意味着需要补一个真正通用的合同，例如外部操作身份或预算维度，而不是把应用专属字段塞入 NodeSpec。
