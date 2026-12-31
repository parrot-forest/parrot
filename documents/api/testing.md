# 测试、故障注入与验收

**稳定做法** 是分层验证，并把每次结果绑定到源码提交。单元测试通过只能证明局部算法，不能证明跨进程回执、恢复或发布制品。

## 推荐顺序

```sh
cargo fmt --all -- --check
cargo test --locked -p parrot-orchestration-core --all-targets
cargo test --locked -p parrot-orchestration-runtime --all-targets
cargo test --locked -p parrot-agent --all-targets
cargo test --locked --manifest-path interop/scheme/Cargo.toml --tests
cargo test --locked --workspace --all-targets --no-fail-fast
cargo clippy --locked --workspace --all-targets -- -D warnings
```

先执行 Core 和 Runtime 的确定性测试，再执行 Actor、Durable、Agent、MCP、FSM、Scheme 以及外部 consumer。整仓 all-targets 需要独立机器资源和磁盘预算。若构建因磁盘、平台工具链或外部服务失败，记录为环境失败，不能改写成源码通过。

## 必须覆盖的场景

| 类别 | 最低场景 |
|---|---|
| 正常路径 | 单节点、并行 Join、定时器、人工任务、MCP 工具和多媒体值 |
| 边界 | 空输入、超深值、超长帧、预算为零、队列满、重复操作号和版本冲突 |
| 故障 | 进程退出、连接断开、确认丢失、旧租约迟到、存储提交前后失败 |
| 恢复 | 从检查点恢复 Waiting、Unknown、Timer、Outbox、游标和子流程 |
| 兼容 | Scheme、JVM、Python、BEAM、C++、Wasm 的固定向量和错误映射 |
| 质量 | 格式、严格 Clippy、文档构建、页面导航、发布归档和独立安装 |

故障注入必须保存原始日志、退出码、平台、候选提交和报告摘要。修复后生成新的报告，不覆盖失败原件。长稳、真实 PostgreSQL、真实企业 RPC、原生 Windows 和公开 registry 是额外门禁，当前手册不会把本地替身测试标成它们的通过证据。

[外部消费者](../../integration/parrot-actor-orchestration/README.md) · [发布说明](release.md) · [生命周期诊断](lifecycle.md)

## 测试层次

Core 测试值、Schema 和图。Runtime 测试调度、预算、取消、Join 和恢复。Durable 测试 CAS、fencing、Timer、Outbox、游标和幂等。Actor、Provider、MCP、Workflow、Decision、FSM 和 Scheme 各自测试适配器，再用场景测试组合。

## 故障窗口

明确测试派发前、接收后、业务完成后、检查点提交前和提交后回复丢失。sleep 不能证明命中了窗口，应使用测试 hook、网络代理或数据库锁。

## 验收结果

通过、失败、环境阻塞和已实现待验证分别记录。跨平台、真实 PostgreSQL、企业 RPC、原生 Windows 和 registry 发布不能用本地内存替代。
