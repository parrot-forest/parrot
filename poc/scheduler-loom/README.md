# Thread 邮箱调度交接

在项目根目录运行 `cargo test --locked --release --manifest-path poc/scheduler-loom/Cargo.toml --test ownership`。七个测试直接编译 Thread 邮箱的 schedule_state.rs，使用 Loom 的原子类型探索生产者和工作线程的交错执行。

模型从空槽、已占用槽或已有待处理唤醒开始，检查新入队与保留执行权的互斥、两个生产者的唤醒合并、消息发布的可见性、注册交接，以及终止释放后新任务能否获得槽。模型的外部观测是调用返回值、待交付消息和下一次入队结果。实际队列、工作线程及分片注册的集成回归位于 parrot 包。

两个生产者各自发布消息后，可以将唤醒合并到同一执行权上。退役线程在释放执行权后立即读取两份消息，再等待生产者结束。测试用每个生产者的返回值判定哪些消息在退役时必须可见，包括第二个生产者发现唤醒位已经置位的情况。

## 类型化邮箱容量交接

在项目根目录运行下列命令，第二项使用尚未创建的输出目录。

```sh
cargo test --locked --release --manifest-path poc/scheduler-loom/Cargo.toml --test capacity
python3 poc/scheduler-loom/check_controls.py --suite capacity --output /tmp/parrot-capacity-controls
```

五个模型直接编译 `parrot-api` 的 `typed_channel/capacity.rs` 和 `owned_input.rs`，由 Loom 提供锁、原子操作和线程身份。模型观察首次登记、替换唤醒器、取消转交、关闭广播以及两个并发出队的回调次数和轮询结果。最后一个模型在回调内让出执行权，在等待另一线程结束前检查进展。

脚本分别移除登记时的第二次代次检查、保留过期唤醒器、跳过取消转交、缩短广播，以及让线程共用待处理计数。各变体必须在指定断言处失败，恢复后再次核对全部模型的探索次数。模型回调不会抛错。真实消息提交、回调异常、执行器和关闭时序另由 `parrot-api` 的 `typed_channel::wake_contracts` 与引擎集成用例验证。

## 反例检查

从仓库根目录执行以下命令，输出目录须尚未创建。

```sh
python3 poc/scheduler-loom/check_controls.py --output /tmp/parrot-scheduler-controls
```

脚本在临时副本中运行完整模型，再分别替换终止释放、合并唤醒、积压保留、注册交接和第二次消息发布操作。每个变体都必须在预定测试的指定断言处失败。最后用原始源码重跑全部模型，核对前后探索次数。脚本保留每次运行的日志和退出码，全部匹配后才写入 `results.json`。本机已有依赖时可设置 `CARGO_NET_OFFLINE=true`。
