# Schema、媒体与值

**锁版可用** 的基础是 `parrot-orchestration-core` 的 `OrchestrationValue`、`MediaValue` 和 `SchemaDescriptor`。Schema 的第一性表示由宿主语言定义。JSON Schema 只作为受支持子集的显式投影，不能替代原生 Scheme Datum 或 Rust 类型检查。

## 值的选择

| 业务数据 | 首选表示 | 约束 |
|---|---|---|
| 短文本 | `OrchestrationValue::Text` | 受值深度和编码字节上限约束 |
| 二进制 | `OrchestrationValue::Bytes` | 需要声明大小预算和内容类型 |
| 结构化记录 | `Map`、`List`、数字、布尔和空值 | 键排序与类型由 Schema 固定 |
| 图片、音频、视频、文件 | `MediaValue` | 选择一个来源，并在消费时重新授权 |
| 大对象 | `MediaReference` | 传 URI、摘要、版本和有效期，不把大字节塞进控制面 |

`MediaValue` 只能使用 `media_type`、`uri`、`bytes` 或 `reference` 中约定的来源组合。应用边界应先限制类型、字节数、来源域和租户，再把引用交给节点。节点不能因为 URI 看起来可信就跳过授权、大小和有效期检查。

## 注册 Schema

```rust
use parrot_orchestration_core::{CompatibilityMode, SchemaDescriptor, SchemaKind, SchemaRegistry};

let descriptor = SchemaDescriptor::json_projection(
    "invoice.input",
    3,
    serde_json::json!({
        "type": "object",
        "properties": { "invoice_id": { "type": "string" } },
        "required": ["invoice_id"],
        "additionalProperties": false
    }),
    SchemaKind::Map,
)?;
let mut registry = SchemaRegistry::default();
registry.register(descriptor.clone(), CompatibilityMode::Exact, vec![])?;
registry.validate(&descriptor, &value)?;
```

注册时锁定 id、版本、来源和支持的关键字。输入、状态、节点输出分别绑定 Schema。校验失败应在准入或节点边界返回 `InvalidInput` 或 `InvalidOutput`，不能用空值代替不支持的类型。升级 Schema 时增加版本并提供迁移，不要改变已经持久化检查点的含义。

## Scheme 互操作

Scheme 执行使用 `parrot_scheme::Datum` 作为原生值，`parrot-orchestration-scheme-adapter` 负责把它投影成编排值。投影过程必须拒绝重复字段、非法媒体来源、超深结构、超限字节和非有限数字。JSON 适合 HTTP、日志或配置边界，不能被当成 VM 的权威值。

## 证据和限制

纯内存值、Schema 注册和媒体引用的边界测试属于 Core 的可验证契约。实际对象存储、转码、病毒扫描和跨租户媒体授权不由 Core 自动提供。需要这些能力时注入 `MediaStore` 或应用服务，并把读取回执和失败原因记录到业务审计中。

[值模型源码](../../crates/parrot-orchestration/parrot-orchestration-core/src/value.rs) · [Schema 源码](../../crates/parrot-orchestration/parrot-orchestration-core/src/schema.rs) · [Schema 注册表](../../crates/parrot-orchestration/parrot-orchestration-core/src/schema_registry.rs) · [Scheme 投影](../../crates/parrot-orchestration/parrot-orchestration-scheme-adapter/src/native.rs)

## 媒体值的选择

小文本和小字节可以内嵌。图片、音频、视频和大文件应使用 MediaReference。引用包含媒体类型、资源身份、大小摘要和有效期。真正读取时重新校验租户、能力、格式和字节预算。

## Schema 和媒体

Schema 不仅检查字段，还应检查媒体类型、最大字节、尺寸、时长和来源。ProviderCapabilities 决定供应商能否接收某种媒体，不代表它能输出同类媒体。

## 恢复

媒体引用在等待和恢复期间可能过期。过期应进入补件或人工路径，不把媒体替换为空值。转码、抽帧和 OCR 作为独立节点，保存源媒体摘要和处理参数。
