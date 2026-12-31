# 图定义与内存执行

**锁版可用** 的核心是 `parrot-orchestration-core` 的图和值模型，以及 `parrot-orchestration-runtime` 的节点契约。只运行这个例子无需安装分布式宿主。

## 完整示例

```sh
cargo run --locked -p parrot-orchestration-runtime --example normalize
```

该例直接取自 [normalize.rs](../../crates/parrot-orchestration/parrot-orchestration-runtime/examples/normalize.rs)。`tokio_orchestration` 是工作区为 Tokio 配置的依赖别名。外部工程使用自己的 Tokio 依赖名。程序用断言检查结果，无标准输出也可成功。

```rust
use parrot_orchestration_core::{
    ExecutionPolicies, ExecutionProfile, FlowDefinition, NodeSpec, OrchestrationValue,
    SchemaDescriptor,
};
use parrot_orchestration_runtime::{InlineRuntime, MemoryNode, NodeRegistry};
use std::collections::BTreeMap;
use std::sync::Arc;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tokio_orchestration::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?
        .block_on(normalize())
}

async fn normalize() -> Result<(), Box<dyn std::error::Error>> {
    let flow = FlowDefinition {
        id: "normalize".into(),
        version: 1,
        input_schema: SchemaDescriptor::any("input")?,
        state_schema: SchemaDescriptor::any("state")?,
        output_schema: SchemaDescriptor::any("output")?,
        nodes: vec![NodeSpec {
            id: "normalize".into(),
            kind: "memory.normalize".into(),
            version: "1".into(),
            input_schema: SchemaDescriptor::any("node-input")?,
            output_schema: SchemaDescriptor::any("node-output")?,
            config: OrchestrationValue::Null,
            execution: ExecutionProfile::Inline,
            timeout_ms: None,
            max_attempts: 1,
            required_capabilities: Default::default(),
            metadata: BTreeMap::new(),
        }],
        transitions: vec![],
        policies: ExecutionPolicies::default(),
    };

    let registry = NodeRegistry::default().with_executor(
        "memory.normalize",
        Arc::new(MemoryNode::new(|context| match context.input {
            OrchestrationValue::Text(value) => Ok(OrchestrationValue::text(value.trim())),
            value => Ok(value),
        })),
    );
    let runtime = InlineRuntime::new("demo", "inline", flow, registry)?;
    let result = runtime
        .run("normalize-1", OrchestrationValue::text(" hello "))
        .await?;
    assert_eq!(result.output, OrchestrationValue::text("hello"));
    Ok(())
}

```

## 设计输入输出

给 FlowDefinition 固定 id 和版本。流程输入、状态、输出分别使用独立 Schema。示例用 `SchemaDescriptor::any` 接受任意值，生产时应通过 `SchemaRegistry` 注册带版本的定义。原生 Scheme Schema 走[宿主编译入口](scheme.md)，JSON Schema 仅使用已支持子集。校验器不认识的关键字应在注册时处理。

`OrchestrationValue` 能表达文本、二进制、列表、映射与媒体。媒体声明类型，选择一种数据来源。大对象用 `MediaReference`，消费端重新检查授权。`validate` 检查深度、节点数、编码大小和数值有效性。不要把非有限浮点数投影成空值。

## 注册与执行

`NodeSpec.id` 标识图中的位置，`kind` 对应注册表键，`version` 固定该节点定义。轻量同步转换使用 MemoryNode。异步服务实现 NodeExecutor，读取 NodeContext 中的租户、应用、输入、预算和追踪信息。只返回必要的状态增量。网络写入要提供稳定操作号和恢复方案。

`TransitionSpec` 和 `TransitionCondition` 描述边。并行合并使用 JoinPolicy，循环显式限制次数。声明 SideEffectClass 和 NodeRetryPolicy，避免把非幂等写入交给通用重试。ExecutionProfile 指定执行位置，ExecutionDispatcher 负责分派。条件分支、Join、暂停和恢复的组合见 [showcase](../../crates/parrot-orchestration/parrot-orchestration-runtime/examples/orchestration_showcase.rs)。

## 状态与事件

`RunRequest` 发起运行，`RunCommand` 控制生命周期。读取 `RunResult` 的状态后再使用输出。区分取消、可恢复等待和需要对账的未知结果。EventBus 面向订阅，持久回放应使用有游标的 EventStore。不要把运行时内部检查点当业务 DTO。

## 最小图与生产图

最小图使用 SchemaDescriptor::any、MemoryNode 和 InlineRuntime，适合学习和单元测试。生产图使用版本化 Schema、明确能力、预算、timeout、重试和存储。两者的 API 一样，但生产配置不能继续依赖 any schema。

## FlowDefinition

FlowDefinition 的 id 和 version 固定流程身份。input_schema、state_schema 和 output_schema 分别描述入口、内部状态和最终结果。nodes 描述位置，transitions 描述路由，policies 描述执行限制。

## NodeSpec

NodeSpec 的 kind 和 version 选择执行器。execution 选择 dispatcher profile。required_capabilities 控制准入。max_attempts 只说明允许尝试次数，不代表外部副作用可以安全重试，副作用分类仍要单独声明。

## 条件、Join 和循环

TransitionCondition 应引用结构化输出、状态路径或事件类型。JoinPolicy 明确等待哪些前驱。循环必须有 LoopPolicy、计数键和上限。构建时做静态校验，恢复时再次校验版本摘要。

## 运行结果

RunResult 先看 status，再看 output。Waiting 和 Unknown 都需要下一步动作。Completed 才能把 output 交给业务 API。失败结果保留节点、错误 code 和 operation_id，便于排障。
