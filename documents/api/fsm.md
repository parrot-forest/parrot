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
