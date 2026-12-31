# Workflow 与等待恢复

**锁版可用** 的是领域定义和基础进程内执行。跨机调度、迁移和外部补偿按实验路径管理。以申请审批为例，申请受理后等待审核，通过后触发子流程，拒绝或失败时释放已占资源。

## 从定义到运行

```rust
use parrot_workflow_runtime::WorkflowRuntime;
let flow = definition.lower()?;
let runtime = WorkflowRuntime::new(definition, registry)?;
let result = runtime.run("request-017", input).await?;
```

`definition` 是 WorkflowDefinition。`lower` 可单独检查生成图，构造运行时时由实现处理展开。`registry` 要有活动执行器以及相应的计时、事件、人工任务和子流程支持。按场景选择 `workflow_registry_with_timer_store`、`workflow_registry_with_durable_stores` 等入口。

| 定义 | 实现责任 | 恢复要点 |
|---|---|---|
| ActivitySpec | 调用注册的工作处理器 | 持久保存操作号，重试前核对幂等性 |
| TimerSpec | 交 TimerStore 调度 | 绑定原运行与步骤，重复到期只推进一次 |
| WaitEventSpec | ExternalEventInbox 按租户、类型和关联键领取 | 保存消费结果后确认，失败释放或对账 |
| HumanTaskSpec | HumanTaskStore 保存任务与决定 | 核对审批者、任务版本与最终状态 |
| SubflowSpec | SubflowStore 关联父子运行 | 检查完成命令所属运行，防止重复启动 |
| CompensationRegistration | 为成功动作登记逆操作 | 正向结果未知先查账，记录补偿失败和重试进度 |

## 持久运行

```rust
let result = runtime.run_durable(key, run_id, input, checkpoints, idempotency).await?;
```

相同业务请求复用 key 和 run_id。出现待确认结果后，由可信来源核实真实输出，再调用 `resolve_durable(key, run_id, operation_id, output, checkpoints, idempotency)`。不同部署版本之间先检查 WorkflowVersionRegistry 与 MigrationPlan。不要直接修改 ActivityNode、TimerNode 或 WaitEventNode 的内部状态来跳过等待。

[领域定义](../../crates/parrot-workflow/parrot-workflow-core/src/lib.rs) · [执行入口](../../crates/parrot-workflow/parrot-workflow-runtime/src/lib.rs) · [Workflow 教程](../orchestration/05-workflow-nodes.md)

## Workflow 的六类节点

Activity 执行业务工作。Timer 等待时间。WaitEvent 等待外部事件。HumanTask 等待人。Subflow 等待子流程。Compensation 撤销已经生效的动作。每类节点都有自己的存储和恢复凭据，不要用一个 sleep 节点代替全部等待。

## lower 与 runtime

WorkflowDefinition.lower 负责把领域定义变成图并进行静态检查。WorkflowRuntime 负责执行、等待和恢复。registry 要注册活动执行器以及 Timer、事件、人工任务和子流程支持。

## 版本和补偿

旧运行固定流程版本。迁移需要显式 MigrationPlan。Activity 已产生外部效果后马上登记补偿。Unknown 先查账，不能直接进入补偿。父子流程保存关系、版本、输入摘要和取消策略。
