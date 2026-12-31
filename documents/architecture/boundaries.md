# 分层边界与扩展规则

Parrot 的基础 Actor 和通用 Runtime 是独立产品边界。上层应用通过 trait、协议和适配器接入，不能反向把应用依赖塞进基础层。

## 依赖图

```text
parrot-api / parrot-actor / parrot-remote / parrot-node
                 ↑ 可选适配器
parrot-orchestration-core → parrot-orchestration-runtime
       ↑             ↑              ↑
   Workflow       Decision        Agent / FSM
       ↑             ↑              ↑
Actor、Durable、Scheme、MCP 等应用适配器
```

Core 不依赖 Actor、Provider、MCP、数据库或 Scheme VM。Runtime 只执行 `NodeExecutor` 和存储 trait。应用负责把业务能力、授权、外部效果和专用状态接到节点。普通 Actor 应用无需引入编排 crate。

## 新增应用的规则

1. 在 Core 中只增加应用无关的值、事件、Schema 或预算语义。
2. 在应用 crate 中定义特殊节点、状态、策略和恢复逻辑。
3. 通过适配器实现 `NodeExecutor`、存储或 Actor 调用，不读取另一个应用的私有状态。
4. 共享 Runtime 时使用租户、应用和运行时身份隔离，独立 Runtime 时定义自己的生命周期。
5. Scheme 接入复用 `parrot_scheme::Datum`、能力注册和异步令牌，JSON 仅作投影。
6. 每个外部效果提供稳定操作号、幂等查询和 Unknown 处理，否则在生产图准入时拒绝。

依赖变化用 [分层检查脚本](../../tools/orchestration_layer_dependencies.sh) 审核。接口尚未有同版跨平台和恢复证据时，文档必须标为实验或待验证。

[Core 源码](../../crates/parrot-orchestration/parrot-orchestration-core/src/lib.rs) · [适配器目录](../../crates/parrot-orchestration)

## 每层允许知道什么

Core 可以知道值、Schema、图、事件、预算和能力。Runtime 可以知道执行器、dispatcher、checkpoint、timer、outbox、lease 和 event store。Workflow 可以知道 Activity、Timer、WaitEvent、HumanTask、Subflow 和 Compensation。Decision 可以知道 RuleSet、Fact、Temporal、Policy 和 Audit。Agent 可以知道 Provider、Session、MCP、媒体和模型预算。FSM 可以知道状态、事件、转移、概率和 replay。

Core 不可以知道 Actor、Provider、MCP、Scheme VM 或具体数据库。Workflow 不应把 HumanTask 存储字段加入 Core。Decision 不应把 FSM 的内部快照当成自己的公共类型。Agent 不应把供应商 HTTP 错误泄漏到 Runtime。

## 依赖检查方法

新增依赖后运行分层脚本，再查看 Cargo tree。检查是否有“方便重导出”导致的反向依赖。业务应用可以依赖多个适配器，但通用层不应依赖业务 crate。

发现反向依赖时，先判断它是共享语义还是实现细节。共享语义提升到合同，实施细节留在 adapter。不要用 feature flag 把违反分层的依赖隐藏起来。

## 数据和控制的边界

数据值通过 OrchestrationValue 和 Schema 传递。控制意图通过 RunCommand、Cancel、Resolve、Pause 和 Resume 传递。权限通过 CapabilitySet 和宿主策略传递。三类信息不要混在一个业务 Map 中。

## 新组件的验收问题

新组件是否可以在没有 Actor 的情况下单测？是否能在 Runtime 中表达等待和 Unknown？是否有稳定操作号？是否可以由专用 Runtime 承载？是否能被 Scheme host 以受控 capability 调用？这些问题都回答清楚，才适合进入平台层。
