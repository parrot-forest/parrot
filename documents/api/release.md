# 版本、特性与发布

**锁版可用** 的判断必须同时看源码提交、Cargo.lock、归档内容、特性组合和 consumer。当前多个包仍是 `0.1.x`，兼容导向门面适合开发，不能把版本号解释成完整的 SemVer 稳定承诺。

## 依赖策略

应用优先依赖稳定门面和 trait。发布应用应锁定直接依赖版本并保留 `Cargo.lock`。升级前检查公开路径、错误枚举、序列化字段、默认特性、Schema 版本和持久数据迁移。不要依赖私有模块、文件锁、SQL 表布局、测试 helper 或 compatibility 重导出。

## 归档门禁

```sh
cargo package --workspace --locked --no-verify
python3 scripts/check_r5_release_gates.py --root .
```

归档检查源码清单、锁文件来源、许可证、文档和依赖图。独立 consumer 必须从冻结归档安装并执行最小场景。`cargo package` 成功只说明归档可生成，不能证明 registry 已发布。公开发布还需要受控凭据、精确版本、注册表校验和安装回归。

## 当前分级

| 级别 | 可采用范围 | 发布前仍需 |
|---|---|---|
| 稳定入口 | `parrot::stable`、`parrot_api::stable`、Core 中立值与 Provider API | 同版跨平台回归 |
| 锁版可用 | Runtime trait、Workflow/Decision/FSM 定义、Scheme Wire v2 | 绑定适配器和故障场景 |
| 实验 / 慎用 | 远程、生产 Durable、真实 Provider、MCP 跨机、动态组件 | 目标平台和服务的独立证据 |
| 不要新用 | deprecated、compatibility、测试专用和内部存储布局 | 使用替代门面迁移 |

[API 分级](README.md) · [测试与验收](testing.md) · [发布脚本](../../scripts/release_orchestration.py)

## 发布前的消费者

从归档制品创建最小消费者，验证公开路径、feature、许可证、锁文件和运行结果。不能只在 workspace 内编译，因为 workspace 可能提供额外路径依赖和 feature。

## 版本策略

补丁版本仍要复验错误、枚举和默认行为。次版本升级检查结构体字段、序列化和存量数据。涉及 wire、检查点、operation_id 或 Scheme Datum 的变化要有迁移和回滚方案。

## 发布与回滚

先发布可读旧数据的新版本，再切换新写入。灰度观察 Unknown、Fenced、Conflict、预算拒绝和延迟。回滚前停止新版本领取，清点未决操作，确认旧程序不会重复派发。
