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

[平台架构决策](../../docs/PARROT_PLATFORM_DECISIONS.md) · [Core 源码](../../crates/parrot-orchestration/parrot-orchestration-core/src/lib.rs) · [适配器目录](../../crates/parrot-orchestration)
