use crate::{
    core::{AgentValue, ContentPart, ToolCall, ToolDefinition, ToolError},
    mcp::{McpError, McpResponse, McpSession, McpTransport},
    runtime::{ToolExecutor, ToolRegistry},
};
use std::sync::Arc;

struct McpTool<T> {
    session: Arc<McpSession<T>>,
    remote: ToolDefinition,
}

/// Register only a host-approved server and definition. The caller supplies
/// an initialized session bound to the authenticated server and tenant.
pub async fn register_mcp_tool<T: McpTransport + 'static>(
    registry: &ToolRegistry,
    server: &str,
    session: Arc<McpSession<T>>,
    remote: ToolDefinition,
) -> Result<ToolDefinition, McpError> {
    if server.is_empty()
        || server.len() > 128
        || !server
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        || remote.version.trim().is_empty()
        || remote.name.len() + server.len() + 1 > 1024
        || !session.discover_tools().await?.contains(&remote)
    {
        return Err(McpError::Protocol("unapproved MCP binding".into()));
    }
    let mut local = remote.clone();
    local.name = format!("{server}.{}", remote.name);
    registry
        .register(local.clone(), Arc::new(McpTool { session, remote }))
        .map_err(|_| McpError::Protocol("invalid MCP registration".into()))?;
    Ok(local)
}

#[async_trait::async_trait]
impl<T: McpTransport> ToolExecutor for McpTool<T> {
    async fn execute(&self, call: ToolCall) -> Result<AgentValue, ToolError> {
        let failed = || ToolError::InvalidOutput("MCP tool requires reconciliation".into());
        if !self
            .session
            .discover_tools()
            .await
            .map_err(|_| ToolError::PermissionDenied)?
            .contains(&self.remote)
        {
            return Err(ToolError::PermissionDenied);
        }
        let response = self
            .session
            .call_tool(&self.remote.name, call.input)
            .await
            .map_err(|_| failed())?;
        let McpResponse::ToolResult {
            structured,
            content,
            is_error: false,
        } = response
        else {
            return Err(failed());
        };
        if let Some(value) = structured {
            value.validate(Default::default()).map_err(|_| failed())?;
            return Ok(value);
        }
        let mut parts = Vec::new();
        for part in content {
            part.validate(Default::default()).map_err(|_| failed())?;
            parts.push(match part {
                ContentPart::Text { text } => AgentValue::Text(text),
                ContentPart::Data { value, .. } => value,
                ContentPart::Image { media, .. }
                | ContentPart::Audio { media, .. }
                | ContentPart::File { media, .. }
                | ContentPart::Video { media, .. } => AgentValue::Media(media),
            });
        }
        Ok(if parts.len() == 1 {
            parts.remove(0)
        } else {
            AgentValue::List(parts)
        })
    }
}
