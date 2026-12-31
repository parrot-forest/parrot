# 开发者手册：从第一个节点到可恢复应用

这篇适合第一次接触 Parrot Orchestration 的开发者。建议按顺序动手，不要一开始就接模型、数据库和跨主机 Actor。先用一个纯内存节点建立正确的思维，再逐步增加等待和外部副作用。

## 第一步：跑现成示例

```sh
cargo run --locked -p parrot-orchestration-runtime --example normalize
cargo run --locked -p parrot-orchestration-runtime --example orchestration_showcase
```

第一个示例告诉你最小图怎么创建。第二个示例展示媒体值、并行分支、事件存储和共享 Runtime。运行成功后，再复制示例到自己的 crate，不要从空目录凭印象猜 API。

## 第二步：定义流程

给流程一个稳定 id 和整数版本。为 input、state 和 output 分别定义 Schema。节点 id 只在当前图内唯一，kind 和 version 用来选择执行器。每条边的 from 和 to 必须指向已存在的节点。

流程构建阶段检查：

- 节点 id 非空且不重复。
- kind 和 version 非空。
- 输入输出 Schema 可解析。
- 边的起点和终点存在。
- 没有未声明的循环。
- Join 的前驱数量和策略一致。
- 必需能力已经登记。
- 起点和终点可达。

把这些检查放在部署前。不要让第一笔生产请求才发现图里有孤立节点。

## 第三步：实现 MemoryNode

纯文本清理、字段补全、简单判断、格式转换都可以用 MemoryNode。闭包里不要读全局配置，不要发网络请求，不要写数据库。

```rust
let normalize = MemoryNode::new(|ctx| {
    let value = ctx.input.clone();
    Ok(value)
});
```

如果闭包开始需要等待、取消或查回执，就应该变成一个实现 NodeExecutor 的结构体。把业务状态放在结构体里也要谨慎。共享注册表中的执行器通常被多个运行使用，运行状态应放到 context 或持久化存储。

## 第四步：实现 NodeExecutor

实现时先写输入检查，再写业务调用，最后把结果转成 NodeOutcome。给每个外部操作生成 operation_id。将 operation_id 放进输出、日志或可查询的记录，不要只存在栈变量。

需要支持恢复时，实现：

- interrupted_operation_id。
- resolution_proof。
- recover_attempt。
- confirm_resolution。
- confirm_stop。

这些方法默认实现不代表业务安全。默认的 resolution_proof 不能证明远端真的完成。真正接外部系统时必须实现自己的查证逻辑。

## 第五步：接入 Schema

先为节点输入和输出定义小而明确的 Schema。错误消息要告诉调用方哪个字段不符合要求。生产中把 Schema 注册成版本化定义，流程和检查点保存 Schema snapshot 或 digest。

修改 Schema 时，判断是兼容增加还是破坏性修改。增加可选字段通常可以兼容，改变字段类型或语义通常需要新版本。已在运行中的流程继续使用旧 snapshot，不能直接套新规则。

## 第六步：加预算和能力

在 NodeSpec 中声明 required_capabilities。Runtime 在派发前检查 CapabilitySet。执行器消费预算时用单调方法，成功后结算实际用量，Unknown 保留预留。

预算要给业务用户能理解的错误。比如“本工单最多调用 3 次外部服务”，而不是只显示 ResourceCost。技术日志可以记录 bytes、calls 和 cost_micros，产品界面显示已用和剩余。

## 第七步：加等待

等待外部事件用 WaitEventNode，等待时间用 TimerNode，等待人用 HumanTaskNode。每个等待都要有稳定 waiting key 或 task id。流程进入 Waiting 后，Runtime 不能反复执行前一个节点。

测试等待要销毁进程再恢复。只在同一个进程里再次调用 run，无法证明 Durable 真正有效。

## 第八步：加入 Workflow

使用 WorkflowRuntime 注册 Activity、Timer、WaitEvent、HumanTask、Subflow 和 Compensation。先让每个节点单独通过测试，再组合成订单流程。对父子流程保存关系记录，补偿保存原操作号。

## 第九步：加入 Decision 和 FSM

把固定 if/else 替换成 RuleSet 时，先保留旧路径，比较解释和结果。FSM 先做确定性状态，再接概率或 Decision。策略版本、机器版本和事实摘要都写进运行记录。

## 第十步：加入 Agent 和 MCP

Provider 先做能力检查。媒体引用先授权再读取。MCP 工具调用生成 operation_id，模型二次请求相同工具时先查已有回执。流式 Provider 使用有界 channel，接收端关闭时停止生产者。

## 第十一步：加入 Actor 和 Scheme

Actor 先从 Ask 开始，明确回执后再接 Tell 和 Stream。Scheme 先跑 wire round-trip，再接 resident runtime。所有跨边界请求都带 deadline、budget、tenant、run 和 flow version。

## 代码评审清单

提交前逐项检查：

- Core 是否意外依赖具体运行时。
- 节点是否在没有外部证明时重试。
- Unknown 是否被当成 Failed。
- 取消是否停止等待但没有误报外部撤回。
- 存储写入是否带 expected revision 和 fencing token。
- 媒体、工具、Actor、Scheme 是否重新检查权限。
- 结构化输出是否经过 Schema。
- 事件和 Outbox 是否能重放。
- 测试是否销毁进程并重开存储。
- 示例是否可以从干净工作区运行。

+
## 项目目录和依赖

推荐把业务图和执行器放在应用 crate，基础合同放在 Parrot crate：

repair/
  src/flow.rs
  src/nodes/
  src/adapters/
  tests/
  Cargo.toml

Cargo.toml 先加入 core 和 runtime。等确实使用 Workflow、Decision、Agent、FSM、Actor 或 Scheme，再加入对应 crate。依赖越少，编译越快，边界越清楚。

## 第一个真实节点

假设节点要调用库存服务。结构体持有一个库存客户端和一个时钟。execute 中从 NodeContext 取得租户、订单和 deadline，构造稳定 operation_id，调用客户端，再把回复转成 OrchestrationValue。

客户端超时后不直接返回 retryable。先看客户端是否提供 accepted receipt。如果已经接收，返回 Unknown 或实现 resolution_proof。只有确认没有派发时，才返回可以重试的错误。

## 写节点测试

节点测试至少有：

- 正常响应。
- 输入 Schema 不匹配。
- capability 缺失。
- 父 deadline 已过。
- 客户端明确拒绝。
- 客户端已接收但回复丢失。
- 重复恢复。
- 两个 Worker 同时提交。
- 输出 Schema 不匹配。
- 取消后外部调用仍完成。

测试中使用内存账本记录外部副作用。每次断言都检查 operation_id 和调用次数。

## 部署清单

部署清单包括流程版本、节点版本、Schema digest、Provider、MCP 工具版本、Actor binding、FSM definition、Scheme template 和 capability policy。Runtime 启动时校验清单，运行检查点保存清单摘要。

不同应用可以共享一部分节点，但每个部署仍要明确版本和权限。共享执行器不等于共享业务数据。

## 发布一个新节点版本

先发布新执行器，不把旧版本覆盖。部署测试同时注册旧、新两个版本。旧流程调用旧执行器，新流程调用新执行器。等所有旧运行结束，再退休旧版本。

如果新版本改变了输出 Schema、operation 语义或补偿行为，必须提升节点版本和流程版本。

+
## 设计一个可恢复的外部节点

先写外部服务的业务合同，再写 NodeExecutor。合同要说明接受、完成、拒绝和未知。为请求计算 operation_id，保存请求摘要，提供只读查询接口。

执行器不要直接返回供应商的 JSON。把成功结果映射成领域值，把供应商错误映射成结构化 NodeError，把需要查证的情况映射成 Unknown。这样 Workflow、Decision 和 Agent 都能使用一致的 Runtime 语义。

## 本地调试

给节点加入可控的故障注入选项，只在测试配置启用。能暂停在发送前、发送后和提交前。日志打印安全摘要。调试结束后销毁测试 namespace，避免开发数据进入下一轮恢复测试。

## 交付前清单

确认所有示例从干净 checkout 编译。确认没有个人路径、测试 token、真实地址和内部数据库表。确认每一个外部操作有查证入口。确认回滚时旧版本能读存量运行。

+
## 从测试替身切到真实后端

替换 Fake 时先保留 Fake 测试，再加入真实后端测试。比较输入摘要、operation_id、deadline、错误类别和回执。真实后端的成功不能改变节点对 Unknown 的处理原则。

## 交付节点的文档

每个业务节点附一段说明：输入 Schema、输出 Schema、能力、预算、外部副作用、operation_id 规则、取消、恢复和补偿。新开发者看到这段说明，就知道能不能重试和如何排障。

## 代码所有权

图定义由流程团队维护，节点执行器由应用团队维护，Durable 和 adapter 由平台团队维护。跨团队变更要先更新合同和测试，再改实现。不要让一个业务节点直接修改 Runtime 的公共状态机。

+
## 交付一个节点所需的文件

一个外部节点至少有 executor、client trait、fake client、schema、operation receipt 类型、错误映射、恢复测试和示例。把这些文件一起提交，后来的开发者才能理解节点不仅是一次函数调用。

## 节点的生命周期

构造阶段加载不可变配置。接纳阶段检查输入、能力、预算和 deadline。执行阶段调用外部服务。提交阶段写检查点和事件。恢复阶段查回执。关闭阶段停止新调用并等待已有任务。每一段都有自己的日志和错误。

## 从错误开始设计

先写四个错误：InvalidInput、NotDispatched、OutcomeUnknown 和 BusinessRejected。再写正常路径。这样重试、人工路径和用户提示不会在最后才临时拼出来。

+
## 开发者的日常循环

先改节点或图，再运行最小示例。然后运行该节点的单测、恢复测试和一个端到端场景。查看事件和业务账本，确认没有重复副作用。最后运行文档构建和独立消费者。

提交前删除临时日志和测试媒体。检查 Cargo.lock、feature 和工作区状态。把新错误加入 API 和运维手册。

## 从纯内存到生产

第一个版本只做 MemoryNode。第二个版本接入 FileStore 验证重启。第三个版本接入 PostgreSQL 或公司 Durable Service。第四个版本接入 Actor、Provider、MCP 或 Scheme。每一步都保留前一步的测试，不能跨步。

## 业务节点的反模式

在节点里启动全局 Tokio runtime、把数据库连接放进静态变量、在超时后重新生成 operation_id、用日志判断外部成功、把模型输出直接写入账单、把 Scheme JSON 当成 canonical value，都是应在代码评审中拒绝的反模式。
