# Scheme、Datum 与 Wire v2

以原生 Scheme 表达值和 Schema。`parrot-orchestration-scheme-api::wire` 提供 VM 无关帧，宿主和节点使用 `parrot-orchestration-scheme-adapter`。Wire v2 和 Actor 网络层 Wire 1.0 分别版本化。

## 编解码

```rust
use parrot_orchestration_scheme_api::wire::{
    SchemeHeader, SchemeWireEnvelope, WireError,
};
fn frame(header: SchemeHeader, payload: Vec<u8>, version: u64)
    -> Result<SchemeWireEnvelope, WireError>
{
    let bytes = SchemeWireEnvelope::new(header, payload)?.encode()?;
    SchemeWireEnvelope::decode(&bytes, version)
}
```

encoding 使用 ENCODING。设置 request_id、租户、应用、消息类型、flow_version、追踪、能力和预算。对已有运行的控制消息提供 run_id。版本必须匹配且非零。MAX_HEADER 为 64 KiB，MAX_PAYLOAD 为 1 MiB 减 28 字节。摘要用于完整性检查，宿主仍要从认证上下文核对权限。头里没有独立 operation_id 和 event_id 字段，应用需在相应消息契约中保存这些标识。

## 双向接入

- Rust 主控使用 `SchemeSchema::compile(id, version, source)` 编译定义，`SchemeNode::new(context, source_name, source)` 建立节点。长期驻留的执行器按租户复用模板，限制排队与执行时间。
- Scheme 主控通过 SchemeGraphHost 和 SchemeControl 暴露受权图操作。复用 `parrot_scheme` 的 Datum、HostReference、CapabilityRegistry 与 PendingToken。异步恢复要同时核对运行身份、令牌代次和宿主能力。
- C 调用者先核对 `parrot_orch_abi_version`，建立 host 和 run，按 create、start、observe、complete 或 cancel 操作。返回缓冲用 `parrot_orch_buffer_free`，先释放 run 再释放 host。具体指针与所有权按 [FFI 实现](../../crates/parrot-orchestration/parrot-orchestration-scheme-ffi/src/lib.rs) 核对。

**不要新用** compatibility 下的 SchemeDatum 和 InlineSchemeHost。JSON 只作显式投影。不要按请求创建 OS 线程与 Tokio Runtime。同步阻塞宿主需要隔离，协作式切片无法抢占任意阻塞操作。

生产宿主通过 `ActorControls::grant_spawn` 预先绑定脚本、路径、能力和父级权限，调用时必须匹配已批准的脚本字节。每个授权只允许一次活动实例，重复创建和并发竞争返回明确错误，owner 撤销时会停止受管子 actor。没有显式 control host、脚本不匹配或目标不属于当前 owner 时，控制命令保持拒绝。

## 限制宿主资源

**实验慎用**。每个租户的每代授权单独构建 Host。以下配置最多保留 32 个编译结果，所代表的源码合计不超过 1 MiB。

```rust
use parrot_scheme::{HostOptions, Registry};

let options = HostOptions { cache_capacity: 32, ..Default::default() };
let host = Registry::new().for_tenant_with_cache_budget("tenant-a", options, 1 << 20)?;
let usage = host.compiled_cache_usage();
assert_eq!(usage.max_source_bytes, 1 << 20);
```

默认共享模板模式每个宿主保留至多 256 项、16 MiB。按程序名、源码、附加库名和库源码的 UTF-8 字节计量。条目数或字节预算为零时禁用保留。超过缓存预算的合法程序可执行但不留存。单次编译还受 `limits.source_bytes` 限制，超限直接拒绝。观察 `usage.stats.evictions` 和 `usage.source_bytes` 调整配额。原生编译对象的实际堆占用需要独立测量。

远程求值用 `ParrotEvalService::with_cache_budget(config, bytes)`，从请求进入开始计时。同步阻塞操作用 `Registry::blocking_function`，等待工作线程期间到期的回调不会启动。已经运行的回调占用配额直到退出，不能强制中止。收到 `OutcomeUnknown` 要先查账。撤权并等待本代任务退出用 `Host::cancel_and_wait`。本机验证见[资源边界测试](../../interop/scheme/tests/resource_limits.rs)，跨主机撤权仍待验证。

[独立消费者](../../integration/parrot-scheme-rust-orchestration/README.md) · [原生示例](../../interop/scheme/examples/README.md) · [帧实现](../../crates/parrot-orchestration/parrot-orchestration-scheme-api/src/wire.rs)

## Scheme v2 的三层关系

parrot_scheme::Datum 是原生值。scheme-api::wire 是 VM-neutral 的编排帧。scheme-adapter 连接真实 VM、HostReference、CapabilityRegistry、PendingToken 和 resident runtime。不要在编排 API 再造第二套 Datum。

## 编解码检查

先检查帧长度、协议版本、encoding、digest、flow_version、租户、能力和预算，再交给 VM。digest 只检测损坏，不能替代认证。超过 header 或 payload 限制在进入 VM 前拒绝。

## PendingToken

token 绑定 run、node、operation、flow version、VM template version、capability generation 和 deadline。恢复时逐项核对。token 可解析不代表有权限继续。Resume 成功后 token 只能消费一次。

## JSON projection

JSON 只用于 UI、HTTP 或简单日志。符号、精确数、字节、宿主引用和 continuation 使用原生 Datum 或受保护记录。projection 带版本，不能把 JSON 字符串当作 authoritative value。
