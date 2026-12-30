# FSM 独立状态机

**锁版可用** 的起点是 `parrot-fsm` 的确定性状态定义。单机状态机可以独立于 Decision 和编排使用。每个实例保留当前状态、时间和上下文，事件决定下一次转移。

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
