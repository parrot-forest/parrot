# Agent、Provider 与 MCP

**锁版可用** 的核心是 `parrot-agent-provider-api`。上层使用 Provider，注入原生供应商或企业网关。模型凭据、HTTP 客户端、供应商错误码与账务表留在具体实现中。

## 模型请求

先通过 `id` 和 `capabilities` 判断路由。ModelRequest 使用稳定 RequestId，文本、图像、语音、视频与文件按能力和大小准入。结构化输出和工具调用也须分别检查。单次应答走 `complete`，检查 ModelResponse、FinishReason 和 RunUsage。

```rust
use parrot_agent_provider_api::{ModelRequest, ModelResponse, Provider, ProviderError};

async fn invoke(p: &dyn Provider, input: ModelRequest)
    -> Result<ModelResponse, ProviderError>
{
    p.complete(input).await
}
```

## 增量输出与费用

`stream` 的返回类型是 `Result<Vec<ProviderEvent>, ProviderError>`，拿到向量时这一批已经完成。逐块输出使用 `stream_into(request, tx)`。同时启动接收循环并限制 channel 容量，避免先等待生产者返回而无人排空。测试首帧早于最后一帧且消费者提前退出能被观察到。对端声明支持 streaming 仍须验实际实现。

ProviderRouter 负责具体选择与用量。会话按 Session 与 Turn 隔离。GraphRunner 通过 `with_executor`、`with_events` 和 `with_journal` 装配，运行使用 `run`、`run_with_cancel` 或 `run_journal`。模型已接收请求但响应丢失时先核对 Provider 回执，保留费用预留。禁止直接将供应商原始响应或内部 Journal 作为业务存档格式。

## MCP 工具

1. 选择 MemoryTransport 做协议测试，再按部署选择 JsonRpcStdioTransport、StreamableHttpTransport 或 ActorMcpTransport。
2. 创建 McpSession，调用 `initialize`，核对 `capabilities` 后使用 `list_tools` 或 `discover_tools`。资源、提示分别通过 `list_resources`、`read_resource` 和 `get_prompt` 读取。
3. 完整收集工具参数、校验 Schema，检查审批和剩余预算。ToolRegistry 只暴露允许的工具。调用 `call_tool` 后持久记录结果和操作标识。
4. 长任务用 `get_task` 查询，`cancel_task` 后核实实际终态。重连重新检查能力。结束时 `close`，未确认的非幂等工具不能自动重试。

**实验 / 慎用** 包括真实供应商限额、跨机接管、并行工具、媒体读取和账务对账。MCP 提供工具与上下文，模型路由由 Provider 负责。

[场景矩阵](../../crates/parrot-agent/parrot-agent/examples/scenario_matrix.rs) · [MCP 消费者](../../integration/parrot-mcp-orchestration/README.md) · [CLI](../../crates/parrot-agent/parrot-agent-cli/Cargo.toml) · [Agent 手册](../../docs/PARROT_AGENT_GUIDE.md)
