# Orchestration Core 与 Runtime：先跑通一张图

这篇带你完成一件具体的事：创建一张只依赖内存节点的流程图，让它在本地运行、并行、汇合、暂停和返回结果。你会看到哪些类型属于 Core，哪些类型属于 Runtime，为什么这个边界能让同一张图既能在单元测试里跑，也能在后面接入 Actor、数据库或 Scheme。

读完以后，你应该能回答三个问题。第一，业务值、Schema、边和事件为什么不能依赖 Actor。第二，NodeExecutor 为什么放在 Runtime。第三，流程返回 Waiting、Unknown 或 Failed 时，调用方应该做什么。

## 先准备一个可以运行的工程

在 Parrot 根目录执行：

```sh
cargo run --locked -p parrot-orchestration-runtime --example normalize
```

这个例子只用了 `parrot-orchestration-core` 和 `parrot-orchestration-runtime`。它创建一张只有一个节点的图，输入是带空格的文本，节点返回去掉空格的文本。先把它跑通，再改成自己的业务。

Core 的入口在 [parrot-orchestration-core](../../crates/parrot-orchestration/parrot-orchestration-core/src/lib.rs)。Runtime 的入口在 [parrot-orchestration-runtime](../../crates/parrot-orchestration/parrot-orchestration-runtime/src/lib.rs)。你可以把这两个 crate 当作一条清晰的分界线。Core 只描述“图是什么”和“值是什么”，Runtime 才决定“什么时候调用执行器”。

## 一张图由什么组成

`FlowDefinition` 是流程的静态定义。它有 id、version、input_schema、state_schema、output_schema、nodes、transitions 和 policies。id 用来区分业务流程，version 用来区分同一个流程的不同版本。版本一旦有运行实例使用，就不要原地改写。

`NodeSpec` 描述一个节点位置。kind 是注册表里的执行器类型，version 是执行器版本，input_schema 和 output_schema 描述这个节点接收和产生的值，execution 指出执行位置。timeout_ms、max_attempts、required_capabilities 和 metadata 是运行期准入需要的配置。

`TransitionSpec` 描述从一个节点到另一个节点的边。最开始可以只用 `TransitionCondition::Always`。做完最小流程后，再使用输出值、状态或事件作为条件。条件应该是数据，而不是在图里塞一段无法检查的闭包。这样流程可以被校验、存储、重放和迁移。

## Core 里的值和 Schema

`OrchestrationValue` 是编排层使用的值。它能表示 Null、Bool、整数、浮点、Text、Bytes、List、Map 和 Media。媒体值携带媒体类型和来源。大文件通常只保存 `MediaReference`，执行器在真正读取时再次检查权限，不要把大文件复制进每一个检查点。

`SchemaDescriptor` 描述一个值的形状。演示时可以用 `SchemaDescriptor::any`，生产流程应注册明确版本的 Schema。输入 Schema、状态 Schema、节点输入 Schema、节点输出 Schema、流程输出 Schema 是五个不同的位置。不要因为它们都能装 JSON 就把它们合并成一个“万能 Schema”。

Schema 校验要在三个地方做。流程接纳时检查入口输入。节点派发前检查节点输入。节点完成时检查节点输出和最终流程输出。只在节点内部做校验，错误会太晚，而且恢复时无法判断到底是图错了还是执行器错了。

## 第一个执行器

下面的执行器没有外部副作用。它收到上下文中的输入，返回一个新值。

```rust
use parrot_orchestration_core::{NodeOutcome, OrchestrationValue};
use parrot_orchestration_runtime::{MemoryNode, NodeRegistry};
use std::sync::Arc;

let registry = NodeRegistry::default().with_executor(
    "text.trim",
    Arc::new(MemoryNode::new(|ctx| match ctx.input {
        OrchestrationValue::Text(value) => {
            Ok(OrchestrationValue::text(value.trim()))
        }
        other => Ok(other),
    })),
);
```

`MemoryNode` 适合纯函数和小型业务判断。它不需要 Actor，也不需要单独的 Worker。它的好处是测试快，坏处是不能自己跨进程恢复。需要网络、文件、模型或数据库时，实现 `NodeExecutor`，不要把阻塞操作塞进 `MemoryNode`。

`NodeContext` 带着 run_id、application_id、tenant_id、flow_version、attempt、input、state、metadata、deadline、budget、capabilities 和 trace。执行器应该使用上下文里的身份和期限。不要从全局变量读取当前租户，也不要在执行器里重新生成一个更长的 deadline。

## Runtime 如何调用节点

Runtime 会先验证图，找到可运行节点，检查能力和预算，再把节点交给执行器。执行器返回 `NodeOutcome`。常见结果是 Completed、Waiting、Suspended、Failed、Cancelled 和 Unknown。

Completed 代表结果已经得到并可以推进后继节点。Waiting 代表需要一个外部条件，比如 Timer 或事件。Suspended 代表应用主动暂停。Failed 代表明确失败。Cancelled 代表取消已经成为流程结果。Unknown 代表调用是否发生或外部结果是什么无法确认。

Unknown 不是 Failed 的别名。比如银行卡请求已经发出，客户端在提交检查点前断开。此时把它改成 Failed 并重试，可能造成重复扣款。正确做法是保存原操作号，查询外部回执，确认后再结算。

## 做一张并行图

可以先照着 [orchestration_showcase.rs](../../crates/parrot-orchestration/parrot-orchestration-runtime/examples/orchestration_showcase.rs) 跑一遍。示例中 start 同时连接 left 和 right，两个分支再连接 join。为了让行为可预测，给 join 配置明确的 JoinPolicy。

`All` 等待所有前驱完成。`Any` 在任意一个前驱可用时满足条件。`Quorum` 等待指定数量。`FirstSuccessful` 忽略失败分支，直到找到第一个成功分支。`Custom` 把选择交给注册过的归约器。

这几个策略的差异要用故障测试验证。让 left 先失败、right 后成功，观察 All、Any、FirstSuccessful 的结果。再把完成顺序反过来，确认归约器按声明的输入顺序工作，而不是按线程完成顺序工作。

## 条件边和循环

条件边应依赖明确的值。一个常见做法是让节点输出 Map，然后用路径读取器比较 `/approved`。路径格式遵循 RFC 6901 的转义规则。空键、斜杠和波浪号都要有测试。不要让条件边去读取任意历史事件或执行器的日志文本。

循环不是“让边连回去”这么简单。必须显式启用循环策略，设置最大迭代次数和稳定的计数键。每次恢复都要检查计数是否来自同一个节点和同一张图。没有上限的循环会让预算失效，也会让排障变成猜测。

## 预算和能力

`BudgetSnapshot` 记录步骤、墙钟时间、并发数、字节、外部调用和费用。预算的关键规则是单调递减。执行器不能通过返回一个新的 BudgetSnapshot 把已经消费的额度变回来。成功节点可以结算实际用量，失败、取消和 Unknown 在没有证明之前要保留预留。

`CapabilitySet` 是当前调用可用的能力集合。节点声明 `required_capabilities`，Runtime 在派发前检查。能力撤销不会撤回已经发出的外部请求，所以取消和回执查询仍然需要原操作的恢复路径。

## 取消、期限和重试

实现 `execute` 时，最简单的默认取消边界会直接调用它。真正等待远端响应的执行器应该实现 `execute_with_cancel`，把取消句柄传给底层客户端。超过父 deadline 后，子节点不能自行延长时间。

只有明确知道“没有派发”时才允许普通重试。一个安全的执行器还应实现 `interrupted_operation_id`，让 Runtime 在 future 被取消后记录稳定的操作号。恢复时通过 `resolution_proof` 查询原操作。查询函数必须是只读的，不能在查询未知结果时又发一遍业务请求。

## 运行时共享和隔离

`RuntimeRegistry` 可以注册共享 Runtime。共享的好处是少建线程池、少开连接、统一限流。共享不代表业务数据混在一起。每个运行仍然要带 tenant_id、application_id 和 run_id，事件、检查点、预算和取消边界都按这些身份隔离。

需要独立资源、独立关停或独立版本时，创建专用 Runtime。常见做法是把模型节点放在一个有较低并发上限的 Runtime，把纯规则节点放在另一个低延迟 Runtime。两个 Runtime 可以使用同一个 Core 图，但不应共享可变的执行器注册表。

## 动手练习

1. 把 normalize 节点改成 Map 输入，只修改 `message` 字段，其他字段原样保留。
2. 增加一个拒绝空文本的节点，观察 Failed 和普通 Rust 错误的区别。
3. 把一个节点拆成 left、right 两个分支，分别等待不同的延迟。
4. 让其中一个分支在写入测试账本后返回 Unknown，确认流程不会自动重试。
5. 让 Runtime 重启，从检查点恢复，检查已完成分支没有重新调用。

完成这五个练习后，你已经有了一张可迁移的图。下一篇会在这张图上加入持久化、CAS、fencing、outbox、Timer 和 Unknown 的完整恢复路径。

## 实验室：把输入、状态和输出分开

先把流程输入改成一个 Map，包含 `order_id`、`message` 和 `tags`。节点只修改 `message`，状态保存 `attempts`，最终输出只暴露 `message` 和 `normalized_at`。然后故意把 `attempts` 放进输入 Schema，把 `message` 放进状态 Schema。流程应该在接纳或派发前拒绝，而不是等到最后才出现一个模糊的类型错误。

这个练习的重点是位置。输入是调用方交给流程的事实，状态是流程在执行中维护的事实，输出是流程承诺给调用方的结果。三者可以有相同的底层类型，但语义不同。把状态当输入会让恢复时失去来源，把输出当状态会让内部字段意外暴露给业务调用方。

## 实验室：并行完成顺序不应改变结果

创建 `left` 和 `right` 两个节点。一个节点延迟十毫秒，另一个延迟一百毫秒。两者都返回 Map，包含 `source` 和 `value`。Join 使用 `All`，归约结果按节点声明顺序生成列表。把两个延迟交换，再把 Runtime 的并发任务调度顺序打乱，最终列表仍应相同。

如果结果随着完成顺序变化，说明归约器直接使用了接收顺序。修复方法不是在测试里加 sleep，而是让 Join 记录来源边，按图中稳定的节点顺序整理输入。日志里同时打印 `source_node` 和 `arrival_index`，这样排查时可以看到“谁先到”和“谁应该排在前面”不是一回事。

## 实验室：让节点主动放弃

写一个会等待 `CancellationHandle` 的执行器。启动运行后立即发送取消命令，检查执行器是否停止等待，检查 Runtime 是否发布 Cancelled，检查已经派发的外部操作是否仍然保留查询身份。再把取消发送延迟到外部测试服务已经记录请求之后，比较两次业务调用次数。

取消是一种控制意图，不是外部世界的回滚。节点停止等待以后，外部操作可能仍然完成。对付款、发货、发送短信一类动作，取消测试必须同时查看业务账本和流程检查点。只看到 Future 返回 `Cancelled`，不能说明短信没有发出。

## 实验室：检查版本准入

注册 `text.normalize` 的版本 `1`，部署一张引用版本 `1` 的图。然后只把执行器替换成版本 `2`，不要改变图版本。新 Worker 不应悄悄执行旧图的新逻辑。接着发布图版本 `2`，让新运行使用它，旧运行继续使用版本 `1`。

这个练习能发现一个常见问题：把 `kind` 当成唯一身份，却忽略了 `version`。运行恢复时必须按照检查点中保存的流程版本和节点版本查找执行器。否则升级只是换了一个二进制，历史运行的含义已经被改变。

## 什么时候使用 Core，什么时候使用 Runtime

需要判断一个新类型放在哪里时，问它三个问题。它是否能在没有线程、网络和存储的情况下表达？它是否会被 Workflow、Decision、Agent 和 FSM 共同使用？它是否描述的是值或图，而不是执行方式？三个问题都回答“是”，它更适合 Core。

如果类型需要调度 future、获取 Actor handle、读取数据库、管理 VM 或查询供应商，就应留在 Runtime 或适配器。把具体实现放进 Core 看似方便，最终会让最小图也必须安装整个系统，测试和升级都会变慢。

## 代码审查时看哪五个地方

第一看执行器是否使用了 context 的 deadline。第二看外部操作是否有稳定 operation_id。第三看 Unknown 是否进入了恢复分支。第四看预算是否在成功、失败和取消三条路径都结算。第五看输出是否经过 Schema 校验。

这五项比代码行数更能说明节点是否可维护。一个只有二十行的 HTTP 节点，如果没有 operation_id 和恢复方法，生产风险仍然很高。一个一百行的纯函数节点，只要没有外部副作用，反而容易测试。

+
## 一个完整的构建函数

把流程创建集中到一个函数，而不是散落在 main、HTTP handler 和测试里。构建函数接收一个不可变的 NodeRegistry，返回已经通过校验的 FlowDefinition。这样生产启动、单元测试和迁移工具使用的是同一份图。

```rust
fn build_flow() -> Result<FlowDefinition, FlowError> {
    let input = SchemaDescriptor::any("repair-input")?;
    let state = SchemaDescriptor::any("repair-state")?;
    let output = SchemaDescriptor::any("repair-output")?;

    Ok(FlowDefinition {
        id: "repair".into(),
        version: 1,
        input_schema: input,
        state_schema: state,
        output_schema: output,
        nodes: vec![],
        transitions: vec![],
        policies: ExecutionPolicies::default(),
    })
}
```

实际图还要加入节点和边。重要的是函数返回 Result。不要先创建一个部分有效的图，再在运行时猜哪些字段缺失。

## 结构化输入的传递

节点收到的 input 是这一节点的输入，不一定等于整个流程输入。运行时会根据边和前一个节点的输出构造它。若需要访问整个流程的原始请求，放到明确的 metadata 或持久化上下文，不要偷偷把所有字段复制到每个节点。

状态补丁也要小。节点只返回自己负责的字段，Runtime 合并补丁并验证 state_schema。两个并行分支同时修改同一个字段时，必须定义冲突策略。默认拒绝比“后写覆盖先写”更容易排查。

## 事件驱动的边

事件条件通常有三种来源：节点输出、状态路径和已接纳的事件类型。节点输出适合“查询结果为 paid”，状态路径适合“重试次数达到上限”，事件类型适合“收到 order.paid”。

事件条件不能直接读取数据库表，也不能读取日志。把外部事实先转换成一个受 Schema 约束的节点输出，图才知道它基于什么版本和什么操作。

## 失败边的设计

普通失败应该停在 Failed 或走明确的 OnFailure 边。错误边的目标节点输入应该有一个固定结构，包括 source_node、step_id、error_code、safe_message 和 operation_id。这样恢复和人工处理都能知道错误来自哪里。

Unknown 不应该走普通失败边。Unknown 需要先查证，查到明确失败后才能进入失败边，查到成功后进入成功边。把 Unknown 直接路由到补偿节点，会把尚未确认的动作误认为已经失败。

## 运行控制命令

RunCommand 适合 pause、resume、cancel、resolve 和 retry 等控制意图。命令本身也有 command_id、expected_revision、tenant、run 和 deadline。控制服务返回 Accepted 时，调用方继续查询 RunInspection。

命令与业务输入分开。用户点击取消产生一条控制命令，不能直接修改业务输出。人工 resolve 也不能绕过 operation receipt 和权限检查。

## 代码组织建议

```text
repair-app/
  flow.rs              图和版本
  nodes/
    normalize.rs       纯内存节点
    warranty.rs        外部查询节点
    approval.rs        人工任务适配
  adapters/
    durable.rs         存储装配
    actor.rs           Actor 装配
  main.rs              启动和关停
  tests/
    flow_contract.rs
    recovery.rs
```

节点代码不应该知道 HTTP 路由、数据库连接池或 CLI 参数。装配层把这些依赖放进执行器。测试可以注入假的服务，验证节点的操作号和错误分类。

## 小结

Core 让图和值可以在任何宿主中表达。Runtime 让节点在预算、能力、取消和恢复约束下执行。两者分开以后，单元测试可以保持轻，生产适配可以保持强。下一步增加 Durable 时，不需要改 Core 的值和图模型。

+
## 从请求到终态的一次完整走读

调用方提交 run request 后，Runtime 先把输入绑定到流程版本，再选择起点。起点执行成功，Runtime 记录 NodeCompleted 并根据边条件选择下一批节点。若有两个可执行节点，Runtime 会先检查并发和预算，再交给 dispatcher。每一个节点都有自己的 step 和 attempt，不能用节点 id 代替它们。

节点返回 Completed 时，Runtime 先验证输出，再更新状态补丁、预算和事件。只有检查点提交成功，后继节点才会被派发。节点已经返回成功但检查点冲突时，不要直接重跑。先读取当前检查点，判断同一 step 是否已经由另一个 Worker 完成。

## 图的静态检查清单

部署前检查图中是否有入口、终点、不可达节点、重复节点 id、未知节点 kind、重复边、反向环路、未声明循环、Join 前驱不匹配和 Schema 引用缺失。检查结果应该成为部署失败的原因，而不是启动后的日志警告。

把静态检查输出成一份人能读的表。每一行写节点、输入 Schema、输出 Schema、执行 profile、超时、最大尝试数和必需能力。这样评审时不用打开 Rust 代码就能发现一个付款节点被错误配置成可重试。

## Runtime 中的并发

Runtime 的并发不是简单地给每个节点 spawn 一个 task。先按流程预算、租户配额、节点资源和外部服务限制计算可派发集合。派发后保存预留，完成后结算。某个分支失败时，其他分支是否继续由 JoinPolicy 和业务策略决定。

并发测试要包含一个节点很快完成、一个节点很慢、一个节点等待、一个节点被取消的组合。观察 active_concurrency 是否在所有路径释放。Unknown 不能提前释放需要保留的外部调用额度，除非有准确的结算证明。

## 让图对用户可解释

图执行结果给 UI 时不要只返回最后一个值。返回当前状态、完成节点、等待节点、需要人工处理的原因、最近事件时间和下一步可能动作。内部 trace 和 operation_id 可以放在排障详情，不要默认展示给普通用户。

这会让“订单处理中”和“订单未知”有不同的界面。前者可能只是等待银行回执，后者需要用户或客服确认。图的状态设计越清楚，业务 API 越简单。

+
## 练习：从纯函数走到可恢复节点

先用 MemoryNode 完成字段清理，再把同样的逻辑改成一个实现 NodeExecutor 的结构体。为结构体加一个配置字段，检查它不会把运行状态放在全局变量。给节点设置 timeout，模拟执行超过期限。再加入 cancellation，比较“节点停止等待”和“外部调用停止”两个结果。

最后把执行器注册到两个不同版本的图。旧图和新图同时运行，日志里打印 flow_version、node version 和 operation_id。检查恢复时每个运行仍然找到正确的执行器。

+
## 练习：检查点前后的行为

给一个节点加入三个可控停顿点：开始执行前、返回结果后、检查点提交前。开始前停顿并取消，业务副作用应为零。返回结果后停顿并取消，节点可能已经产生结果，但 Runtime 不能把结果写成 Completed。提交前停顿后恢复，检查点可能已经成功，也可能还没有，恢复器必须读取 revision 再决定。

把这三个场景放到同一个测试中很容易混淆。每个场景都创建新的 run_id、新的账本和新的 EventStore。测试结束后打印副作用次数、状态和最后 revision。看到“同样都是取消”时，回到故障窗口，而不是让错误类型替代事实。
