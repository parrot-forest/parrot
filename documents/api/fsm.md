# FSM 独立状态机

**锁版可用** 的起点是 `parrot-fsm` 的确定性状态定义。单机状态机可以独立于 Decision 和编排使用。每个实例保留当前状态、时间和上下文，事件决定下一次转移。

## 限制 Scheme 嵌套执行

**实验慎用**。在第一次调用 L1 DSL 或 SPI 前设置进程级策略，重复安装会返回错误。以下示例使用默认线程数，把排队上限调为 8 个任务。

```rust
use parrot_fsm_scheme::SchemeExecutionPolicy;

SchemeExecutionPolicy { queue_capacity: 8, ..Default::default() }.install()?;
assert_eq!(SchemeExecutionPolicy::current().queue_capacity, 8);
```

普通 Rust 调用直接执行。来自同步 `(parrot fsm)` 回调的嵌套求值使用工作池，默认 2 个线程、32 个队列名额、5 秒期限。队列满立即拒绝，排队到期跳过，工作线程不能同步等待同一池。已经启动的纯计算仍受 VM 指令限制，调用方超时不能强制中止它。

进程内纯 DSL 和 SPI 按模板与源码复用编译结果，每次重新创建 VM 并传入当次上下文。默认最多保留 256 项、16 MiB 源码。按 `SchemeExecutionPolicy::cache_usage()` 查看命中、淘汰和源码字节。把 `cache_capacity` 或 `cache_source_bytes` 设为零可以禁止缓存。见[预算回归测试](../../interop/fsm-scheme/tests/cache_policy.rs)。

## 异步调用和取消

**实验慎用**。`SchemeFsmHost::new` 默认允许 32 个并发异步求值。使用 `SchemeFsmHost::with_async_capacity(context, 8)` 可改为 8 个，每个挂起的 VM 只有一个待处理命令槽。旧入口 `eval_program_async` 使用 30 秒总期限。新代码用 `eval_program_until` 并传入调用链已有的绝对期限。每次原生操作还受令牌自身 30 秒的上限约束。

| 返回值 | 处理方式 |
|---|---|
| `Busy` | 本次未获得宿主额度。向上游传递背压。 |
| `Deadline` | 期限耗尽，仍在排队的异步操作不再开始。此前同步定义和注册操作不回滚。 |
| `OutcomeUnknown` | 操作可能已提交。按实例号或事件号查询结果，禁止盲目重放写入。 |
| `Evaluation` | 检查解析、VM 或处理器错误，单独核对之前已完成的动作。 |

丢弃 future 会取消排队工作。已经开始的阻塞操作继续占用宿主额度，直到工作线程退出。使用低层 `build_parrot_fsm_async_library` 自行驱动消息的宿主仍需自行限制队列、检查令牌和处理迟到结果。参见[排队取消和延迟回执测试](../../interop/fsm-scheme/tests/async_deadline.rs)。

## 运行订单示例

```sh
cargo run --locked -p parrot-fsm --example deterministic_order
cargo run --locked -p parrot-fsm --example probabilistic_multi_rv_risk
```

从 [确定性订单源码](../../crates/parrot-fsm/parrot-fsm/examples/deterministic_order.rs) 提取的构建片段如下。`OrderState`、动作处理器和收尾构建见完整示例。

```rust
let builder = StateMachine::builder::<OrderState>("order-flow")
    .initial_state(OrderState::Created)
    .state(OrderState::Created)
    .timeout(Duration::from_secs(1800))
    .done()
    .state(OrderState::Paid)
    .done()
    .transition(OrderState::Created, OrderState::Paid)
    .id("pay-order")
    .on("pay")
    .guard(Guard::ctx_gt("amount", 0))
    .action("charge_payment")
    .done();
```

先为动作名绑定真实处理器。验证金额为零不会扣费，再验证合法支付、重复事件和超时。测试用 ManualClock 固定时间。概率模型另保存随机变量、抽样与定义版本，用[多变量示例](../../crates/parrot-fsm/parrot-fsm/examples/probabilistic_multi_rv_risk.rs)核对。

## 按需接入

Actor 投影由 parrot-fsm-actor 负责。图节点用 `FsmNode::new(backend)` 注入 `Arc<dyn FsmBackend>`。实现 execute、按需提供 reconcile 和时态查询。持久化场景需核对状态版本、转移回执与外部效果。对账前不要重放不可逆动作。`FsmRequest`、`DynEngineBackend`、文件布局和跨进程投影宜留在适配边界。

Scheme 入口复用 `parrot-fsm-scheme` 的 SchemeFsmLoader、SchemeFsmHost 与处理器绑定。[进程内消费者](../../integration/parrot-fsm-orchestration/README.md) · [跨进程消费者](../../integration/parrot-fsm-process-orchestration/README.md)

## 先决定 FSM 是否独立

如果业务只需要验证状态转移，直接使用 FSM。若业务需要把状态、概率或时序作为规则输入，再通过 Decision adapter 接入。不要为了使用 Decision 的解释能力而把所有状态机强制放进决策引擎。

## 定义状态和事件

状态集合、事件集合、guard、action、默认事件策略和 definition_version 组成机器定义。实例保存 machine_id、definition_version、instance_id、current_state 和最后事件序号。非法事件要明确拒绝、保持状态或进入错误状态。

## 确定性与概率

确定性 transition 不调用随机源。Distribution、Belief 和 Simulate 显式使用 seed、samples 和预算。概率结果是估计，不是已经发生的业务事实。Decision 使用概率时保存 replay_digest。

## Action 与恢复

状态写入和外部 action 最好分成 intent、dispatch、receipt、settlement 四步。Action 未知时进入等待查证，不重新计算另一条 transition。Actor、Scheme 和 Workflow 都应沿用相同 operation_id。
