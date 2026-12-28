//! Model Context Protocol contracts. Network transports are adapters over this
//! session boundary and never become part of the Agent graph state.

use async_trait::async_trait;
use parrot_agent_core::{AgentValue, ContentPart, ToolDefinition};
use parrot_api::types::BoxedActorRef;
use parrot_api::{
    actor::{Actor, ActorState, EmptyConfig},
    context::ActorContext,
    errors::ActorError,
    types::{ActorResult, BoxedFuture, BoxedMessage},
};
use serde::{Deserialize, Serialize};
use std::process::Stdio;
use std::sync::Arc;
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::{sleep, Duration};

mod streamable;
pub use streamable::{JsonRpcStdioTransport, McpPeerHandler, StreamableHttpTransport};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpCapabilities {
    pub tools: bool,
    pub resources: bool,
    pub prompts: bool,
    pub sampling: bool,
    pub elicitation: bool,
    pub tasks: bool,
}
impl Default for McpCapabilities {
    fn default() -> Self {
        Self {
            tools: true,
            resources: true,
            prompts: true,
            sampling: false,
            elicitation: false,
            tasks: false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum McpRequest {
    Initialize {
        protocol_version: String,
        capabilities: McpCapabilities,
    },
    ToolsList {
        cursor: Option<String>,
    },
    ToolsCall {
        name: String,
        arguments: AgentValue,
    },
    ResourcesList {
        cursor: Option<String>,
    },
    ResourcesRead {
        uri: String,
    },
    PromptsList {
        cursor: Option<String>,
    },
    PromptsGet {
        name: String,
        arguments: AgentValue,
    },
    CompletionComplete {
        reference: String,
        argument: String,
    },
    SamplingCreate {
        messages: Vec<ContentPart>,
        model_preferences: Option<AgentValue>,
    },
    ElicitationCreate {
        message: String,
    },
    TasksGet {
        task_id: String,
    },
    TasksCancel {
        task_id: String,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum McpResponse {
    Initialized {
        protocol_version: String,
        capabilities: McpCapabilities,
    },
    Tools {
        tools: Vec<ToolDefinition>,
        next_cursor: Option<String>,
    },
    ToolResult {
        content: Vec<ContentPart>,
        structured: Option<AgentValue>,
        is_error: bool,
    },
    Resources {
        resources: Vec<McpResource>,
        next_cursor: Option<String>,
    },
    Resource {
        contents: Vec<ContentPart>,
    },
    Prompts {
        prompts: Vec<McpPrompt>,
        next_cursor: Option<String>,
    },
    Prompt {
        messages: Vec<ContentPart>,
    },
    Completion {
        values: Vec<String>,
        total: Option<u32>,
    },
    SamplingResult {
        content: Vec<ContentPart>,
    },
    ElicitationResult {
        action: String,
        content: Option<AgentValue>,
    },
    Task {
        task_id: String,
        status: TaskStatus,
        result: Option<AgentValue>,
    },
    Empty,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpResource {
    pub uri: String,
    pub name: String,
    pub description: Option<String>,
    pub mime_type: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpPrompt {
    pub name: String,
    pub description: Option<String>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TaskStatus {
    Working,
    InputRequired,
    Completed,
    Failed,
    Cancelled,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum McpNotification {
    Progress {
        token: String,
        completed: u64,
        total: Option<u64>,
    },
    Cancelled {
        request_id: String,
    },
    ResourceUpdated {
        uri: String,
    },
    Elicitation {
        request_id: String,
        message: String,
    },
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum McpError {
    #[error("MCP session is not initialized")]
    NotInitialized,
    #[error("MCP capability is unavailable: {0}")]
    Unsupported(String),
    #[error("MCP protocol error: {0}")]
    Protocol(String),
    #[error("MCP transport disconnected")]
    Disconnected,
    #[error("MCP reply lost after dispatch, reconcile before retrying")]
    OutcomeUnknown,
    #[error("MCP request cancelled")]
    Cancelled,
}

#[async_trait]
pub trait McpTransport: Send + Sync {
    async fn request(&self, request: McpRequest) -> Result<McpResponse, McpError>;
    async fn notify(&self, notification: McpNotification) -> Result<(), McpError>;
    /// Re-establish a disconnected transport before a bounded retry.
    /// Transports that do not need an explicit handshake can keep the default.
    async fn reconnect(&self) -> Result<(), McpError> {
        Ok(())
    }
    async fn close(&self) -> Result<(), McpError>;
}

/// Legacy Parrot enum lines. Use [`JsonRpcStdioTransport`] for MCP JSON-RPC.
pub struct StdioTransport {
    child: AsyncMutex<Child>,
    stdin: AsyncMutex<ChildStdin>,
    stdout: AsyncMutex<BufReader<ChildStdout>>,
}
impl StdioTransport {
    pub async fn spawn(
        program: impl AsRef<std::ffi::OsStr>,
        args: &[&str],
    ) -> Result<Self, McpError> {
        let mut child = Command::new(program)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| McpError::Protocol(e.to_string()))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| McpError::Protocol("stdio stdin unavailable".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| McpError::Protocol("stdio stdout unavailable".into()))?;
        Ok(Self {
            child: AsyncMutex::new(child),
            stdin: AsyncMutex::new(stdin),
            stdout: AsyncMutex::new(BufReader::new(stdout)),
        })
    }
    async fn line<T: serde::Serialize, U: for<'de> serde::Deserialize<'de>>(
        &self,
        value: &T,
    ) -> Result<U, McpError> {
        let bytes = serde_json::to_vec(value).map_err(|e| McpError::Protocol(e.to_string()))?;
        let mut stdin = self.stdin.lock().await;
        stdin
            .write_all(&bytes)
            .await
            .map_err(|_| McpError::Disconnected)?;
        stdin
            .write_all(b"\n")
            .await
            .map_err(|_| McpError::Disconnected)?;
        stdin.flush().await.map_err(|_| McpError::Disconnected)?;
        drop(stdin);
        let mut line = String::new();
        self.stdout
            .lock()
            .await
            .read_line(&mut line)
            .await
            .map_err(|_| McpError::Disconnected)?;
        if line.trim().is_empty() {
            return Err(McpError::Disconnected);
        }
        serde_json::from_str(line.trim()).map_err(|e| McpError::Protocol(e.to_string()))
    }

    async fn write<T: serde::Serialize>(&self, value: &T) -> Result<(), McpError> {
        let bytes = serde_json::to_vec(value).map_err(|e| McpError::Protocol(e.to_string()))?;
        let mut stdin = self.stdin.lock().await;
        stdin
            .write_all(&bytes)
            .await
            .map_err(|_| McpError::Disconnected)?;
        stdin
            .write_all(b"\n")
            .await
            .map_err(|_| McpError::Disconnected)?;
        stdin.flush().await.map_err(|_| McpError::Disconnected)
    }
}
#[async_trait]
impl McpTransport for StdioTransport {
    async fn request(&self, request: McpRequest) -> Result<McpResponse, McpError> {
        self.line(&request).await
    }
    async fn notify(&self, notification: McpNotification) -> Result<(), McpError> {
        self.write(&notification).await
    }
    async fn close(&self) -> Result<(), McpError> {
        self.child
            .lock()
            .await
            .kill()
            .await
            .map_err(|e| McpError::Protocol(e.to_string()))
    }
}

/// Legacy typed Parrot HTTP wire format. Use [`StreamableHttpTransport`] for JSON-RPC.
pub struct HttpTransport {
    client: reqwest::Client,
    endpoint: reqwest::Url,
    token: Option<String>,
}
impl HttpTransport {
    pub fn new(endpoint: &str, token: Option<String>) -> Result<Self, McpError> {
        let endpoint =
            reqwest::Url::parse(endpoint).map_err(|e| McpError::Protocol(e.to_string()))?;
        if !(endpoint.scheme() == "https"
            || (endpoint.scheme() == "http"
                && matches!(endpoint.host_str(), Some("127.0.0.1" | "[::1]"))))
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(McpError::Protocol("HTTPS required".into()));
        }
        let client = reqwest::Client::builder()
            .retry(reqwest::retry::never())
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| McpError::Protocol(e.to_string()))?;
        Ok(Self {
            client,
            endpoint,
            token,
        })
    }
    async fn send<T: serde::Serialize, U: for<'de> serde::Deserialize<'de>>(
        &self,
        value: &T,
    ) -> Result<U, McpError> {
        let mut request = self.client.post(self.endpoint.clone()).json(value);
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        let response = request.send().await.map_err(|_| McpError::Disconnected)?;
        if !response.status().is_success() {
            return Err(McpError::Protocol(format!("HTTP {}", response.status())));
        }
        let content_type = response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if content_type.contains("text/event-stream") {
            let text = response.text().await.map_err(|_| McpError::Disconnected)?;
            let data = text
                .lines()
                .find_map(|line| line.strip_prefix("data:"))
                .ok_or_else(|| McpError::Protocol("SSE data missing".into()))?;
            serde_json::from_str(data.trim()).map_err(|e| McpError::Protocol(e.to_string()))
        } else {
            response
                .json()
                .await
                .map_err(|e| McpError::Protocol(e.to_string()))
        }
    }

    async fn send_notification<T: serde::Serialize>(&self, value: &T) -> Result<(), McpError> {
        let mut request = self.client.post(self.endpoint.clone()).json(value);
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        let response = request.send().await.map_err(|_| McpError::Disconnected)?;
        if response.status().is_success() || response.status().as_u16() == 202 {
            Ok(())
        } else {
            Err(McpError::Protocol(format!("HTTP {}", response.status())))
        }
    }
}
#[async_trait]
impl McpTransport for HttpTransport {
    async fn request(&self, request: McpRequest) -> Result<McpResponse, McpError> {
        self.send(&request).await
    }
    async fn notify(&self, notification: McpNotification) -> Result<(), McpError> {
        self.send_notification(&notification).await
    }
    async fn close(&self) -> Result<(), McpError> {
        Ok(())
    }
}

/// Server-side boundary used by every transport adapter. The adapter owns
/// connection state, while the server owns protocol and business semantics.
#[async_trait]
pub trait McpServer: Send + Sync {
    async fn handle(&self, request: McpRequest) -> Result<McpResponse, McpError>;
    async fn notify(&self, notification: McpNotification) -> Result<(), McpError>;
}

/// In-process transport for tests, embedded hosts and deterministic fallback.
/// It has the same disconnect and notification semantics as network adapters.
pub struct MemoryTransport {
    server: Arc<dyn McpServer>,
    connected: Arc<std::sync::atomic::AtomicBool>,
}

impl MemoryTransport {
    pub fn new(server: Arc<dyn McpServer>) -> Self {
        Self {
            server,
            connected: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        }
    }
    pub fn disconnect(&self) {
        self.connected
            .store(false, std::sync::atomic::Ordering::Release);
    }
    pub fn reconnect(&self) {
        self.connected
            .store(true, std::sync::atomic::Ordering::Release);
    }
}

#[async_trait]
impl McpTransport for MemoryTransport {
    async fn request(&self, request: McpRequest) -> Result<McpResponse, McpError> {
        if !self.connected.load(std::sync::atomic::Ordering::Acquire) {
            return Err(McpError::Disconnected);
        }
        self.server.handle(request).await
    }
    async fn notify(&self, notification: McpNotification) -> Result<(), McpError> {
        if !self.connected.load(std::sync::atomic::Ordering::Acquire) {
            return Err(McpError::Disconnected);
        }
        self.server.notify(notification).await
    }
    async fn reconnect(&self) -> Result<(), McpError> {
        self.reconnect();
        Ok(())
    }
    async fn close(&self) -> Result<(), McpError> {
        self.disconnect();
        Ok(())
    }
}

/// Transport decorator for bounded reconnect attempts. It retries only a
/// transport disconnect, never a protocol or business error.
pub struct RetryingTransport<T> {
    inner: T,
    retries: usize,
    delay: Duration,
}

fn reserve_request() -> Result<(), McpError> {
    parrot_agent_provider_api::RunUsage::reserve_call()
        .map_err(|error| McpError::Protocol(error.to_string()))
}

impl<T> RetryingTransport<T> {
    pub fn new(inner: T, retries: usize, delay: Duration) -> Self {
        Self {
            inner,
            retries,
            delay,
        }
    }
}

#[async_trait]
impl<T: McpTransport> McpTransport for RetryingTransport<T> {
    async fn request(&self, request: McpRequest) -> Result<McpResponse, McpError> {
        let mut attempts = 0;
        loop {
            match self.inner.request(request.clone()).await {
                Err(McpError::Disconnected)
                    if matches!(
                        request,
                        McpRequest::ToolsCall { .. } | McpRequest::TasksCancel { .. }
                    ) =>
                {
                    return Err(McpError::OutcomeUnknown);
                }
                Err(McpError::Disconnected) if attempts < self.retries => {
                    reserve_request()?;
                    attempts += 1;
                    self.inner.reconnect().await?;
                    sleep(self.delay).await;
                }
                result => return result,
            }
        }
    }
    async fn notify(&self, notification: McpNotification) -> Result<(), McpError> {
        let mut attempts = 0;
        loop {
            match self.inner.notify(notification.clone()).await {
                Err(McpError::Disconnected) if attempts < self.retries => {
                    reserve_request()?;
                    attempts += 1;
                    self.inner.reconnect().await?;
                    sleep(self.delay).await;
                }
                result => return result,
            }
        }
    }
    async fn close(&self) -> Result<(), McpError> {
        self.inner.close().await
    }
}

#[async_trait]
impl<T: McpTransport + ?Sized> McpTransport for Box<T> {
    async fn request(&self, request: McpRequest) -> Result<McpResponse, McpError> {
        (**self).request(request).await
    }
    async fn notify(&self, notification: McpNotification) -> Result<(), McpError> {
        (**self).notify(notification).await
    }
    async fn reconnect(&self) -> Result<(), McpError> {
        (**self).reconnect().await
    }
    async fn close(&self) -> Result<(), McpError> {
        (**self).close().await
    }
}

#[async_trait]
impl<T: McpTransport + ?Sized> McpTransport for Arc<T> {
    async fn request(&self, request: McpRequest) -> Result<McpResponse, McpError> {
        (**self).request(request).await
    }
    async fn notify(&self, notification: McpNotification) -> Result<(), McpError> {
        (**self).notify(notification).await
    }
    async fn reconnect(&self) -> Result<(), McpError> {
        (**self).reconnect().await
    }
    async fn close(&self) -> Result<(), McpError> {
        (**self).close().await
    }
}

pub struct McpSession<T> {
    transport: T,
    capabilities: Option<McpCapabilities>,
}
impl<T> McpSession<T> {
    pub fn new(transport: T) -> Self {
        Self {
            transport,
            capabilities: None,
        }
    }
    pub fn capabilities(&self) -> Option<&McpCapabilities> {
        self.capabilities.as_ref()
    }
}
impl<T: McpTransport> McpSession<T> {
    pub async fn initialize(
        &mut self,
        protocol_version: impl Into<String>,
        capabilities: McpCapabilities,
    ) -> Result<McpCapabilities, McpError> {
        self.capabilities = None;
        let requested_version = protocol_version.into();
        if requested_version.trim().is_empty() {
            return Err(McpError::Protocol("empty protocol version".into()));
        }
        reserve_request()?;
        let response = self
            .transport
            .request(McpRequest::Initialize {
                protocol_version: requested_version.clone(),
                capabilities,
            })
            .await?;
        match response {
            McpResponse::Initialized {
                protocol_version: response_version,
                capabilities,
            } if response_version == requested_version => {
                self.capabilities = Some(capabilities.clone());
                Ok(capabilities)
            }
            McpResponse::Initialized { .. } => {
                Err(McpError::Protocol("MCP protocol version mismatch".into()))
            }
            _ => Err(McpError::Protocol("initialize response mismatch".into())),
        }
    }

    async fn checked(&self, request: McpRequest) -> Result<McpResponse, McpError> {
        use McpRequest as Q;
        use McpResponse as R;
        reserve_request()?;
        let response = match self.transport.request(request.clone()).await {
            Err(McpError::Disconnected)
                if matches!(request, Q::ToolsCall { .. } | Q::TasksCancel { .. }) =>
            {
                return Err(McpError::OutcomeUnknown)
            }
            other => other?,
        };
        let valid = match (&request, &response) {
            (Q::ToolsList { .. }, R::Tools { .. })
            | (Q::ToolsCall { .. }, R::ToolResult { .. })
            | (Q::ResourcesList { .. }, R::Resources { .. })
            | (Q::ResourcesRead { .. }, R::Resource { .. })
            | (Q::PromptsList { .. }, R::Prompts { .. })
            | (Q::PromptsGet { .. }, R::Prompt { .. })
            | (Q::CompletionComplete { .. }, R::Completion { .. })
            | (Q::SamplingCreate { .. }, R::SamplingResult { .. })
            | (Q::ElicitationCreate { .. }, R::ElicitationResult { .. }) => true,
            (Q::TasksGet { task_id } | Q::TasksCancel { task_id }, R::Task { task_id: id, .. }) => {
                id == task_id
            }
            _ => false,
        };
        if !valid {
            return Err(McpError::Protocol("response does not match request".into()));
        }
        Ok(response)
    }
    /// Re-negotiate before refreshing graph dependencies. A removed or changed tool blocks dispatch.
    pub async fn reconnect(
        &mut self,
        version: &str,
        wanted: McpCapabilities,
        required: &[ToolDefinition],
    ) -> Result<(), McpError> {
        self.capabilities = None;
        self.transport.reconnect().await?;
        self.initialize(version, wanted).await?;
        if !required.is_empty() {
            let available = match self.discover_tools().await {
                Ok(tools) => tools,
                Err(e) => {
                    self.capabilities = None;
                    return Err(e);
                }
            };
            if !required.iter().all(|d| available.contains(d)) {
                self.capabilities = None;
                return Err(McpError::Unsupported(
                    "graph tool dependency changed".into(),
                ));
            }
        }
        Ok(())
    }
    pub async fn discover_tools(&self) -> Result<Vec<ToolDefinition>, McpError> {
        let mut cursor = None;
        let mut seen = std::collections::BTreeSet::new();
        let mut names = std::collections::BTreeSet::new();
        let mut all = vec![];
        for _ in 0..256 {
            let McpResponse::Tools { tools, next_cursor } = self.list_tools(cursor).await? else {
                return Err(McpError::Protocol("tools/list".into()));
            };
            for tool in tools {
                if tool.name.trim().is_empty()
                    || !names.insert(tool.name.clone())
                    || names.len() > 10000
                {
                    return Err(McpError::Protocol("invalid tool catalogue".into()));
                }
                all.push(tool);
            }
            let Some(next) = next_cursor else {
                return Ok(all);
            };
            if next.is_empty() || !seen.insert(next.clone()) {
                return Err(McpError::Protocol("invalid pagination cursor".into()));
            }
            cursor = Some(next);
        }
        Err(McpError::Protocol("page limit exceeded".into()))
    }
    pub async fn call_tool(
        &self,
        name: impl Into<String>,
        arguments: AgentValue,
    ) -> Result<McpResponse, McpError> {
        if !self
            .capabilities
            .as_ref()
            .map(|value| value.tools)
            .unwrap_or(false)
        {
            return Err(McpError::NotInitialized);
        }
        self.checked(McpRequest::ToolsCall {
            name: name.into(),
            arguments,
        })
        .await
    }
    pub async fn list_tools(&self, cursor: Option<String>) -> Result<McpResponse, McpError> {
        if !self
            .capabilities
            .as_ref()
            .map(|value| value.tools)
            .unwrap_or(false)
        {
            return Err(McpError::NotInitialized);
        }
        self.checked(McpRequest::ToolsList { cursor }).await
    }
    pub async fn list_resources(&self, cursor: Option<String>) -> Result<McpResponse, McpError> {
        if !self
            .capabilities
            .as_ref()
            .map(|value| value.resources)
            .unwrap_or(false)
        {
            return Err(McpError::Unsupported("resources".into()));
        }
        self.checked(McpRequest::ResourcesList { cursor }).await
    }
    pub async fn read_resource(&self, uri: impl Into<String>) -> Result<McpResponse, McpError> {
        if !self
            .capabilities
            .as_ref()
            .map(|value| value.resources)
            .unwrap_or(false)
        {
            return Err(McpError::Unsupported("resources".into()));
        }
        self.checked(McpRequest::ResourcesRead { uri: uri.into() })
            .await
    }
    pub async fn list_prompts(&self, cursor: Option<String>) -> Result<McpResponse, McpError> {
        if !self
            .capabilities
            .as_ref()
            .map(|value| value.prompts)
            .unwrap_or(false)
        {
            return Err(McpError::Unsupported("prompts".into()));
        }
        self.checked(McpRequest::PromptsList { cursor }).await
    }
    pub async fn get_prompt(
        &self,
        name: impl Into<String>,
        arguments: AgentValue,
    ) -> Result<McpResponse, McpError> {
        if !self
            .capabilities
            .as_ref()
            .map(|value| value.prompts)
            .unwrap_or(false)
        {
            return Err(McpError::Unsupported("prompts".into()));
        }
        self.checked(McpRequest::PromptsGet {
            name: name.into(),
            arguments,
        })
        .await
    }
    pub async fn complete(
        &self,
        reference: impl Into<String>,
        argument: impl Into<String>,
    ) -> Result<McpResponse, McpError> {
        if self.capabilities.is_none() {
            return Err(McpError::NotInitialized);
        }
        self.checked(McpRequest::CompletionComplete {
            reference: reference.into(),
            argument: argument.into(),
        })
        .await
    }
    pub async fn sample(
        &self,
        messages: Vec<ContentPart>,
        model_preferences: Option<AgentValue>,
    ) -> Result<McpResponse, McpError> {
        if !self
            .capabilities
            .as_ref()
            .map(|value| value.sampling)
            .unwrap_or(false)
        {
            return Err(McpError::Unsupported("sampling".into()));
        }
        self.checked(McpRequest::SamplingCreate {
            messages,
            model_preferences,
        })
        .await
    }
    pub async fn elicit(&self, message: impl Into<String>) -> Result<McpResponse, McpError> {
        if !self
            .capabilities
            .as_ref()
            .map(|value| value.elicitation)
            .unwrap_or(false)
        {
            return Err(McpError::Unsupported("elicitation".into()));
        }
        self.checked(McpRequest::ElicitationCreate {
            message: message.into(),
        })
        .await
    }
    pub async fn cancel_task(&self, task_id: impl Into<String>) -> Result<McpResponse, McpError> {
        if !self
            .capabilities
            .as_ref()
            .map(|value| value.tasks)
            .unwrap_or(false)
        {
            return Err(McpError::Unsupported("tasks".into()));
        }
        self.checked(McpRequest::TasksCancel {
            task_id: task_id.into(),
        })
        .await
    }
    pub async fn get_task(&self, task_id: impl Into<String>) -> Result<McpResponse, McpError> {
        if !self
            .capabilities
            .as_ref()
            .map(|value| value.tasks)
            .unwrap_or(false)
        {
            return Err(McpError::Unsupported("tasks".into()));
        }
        self.checked(McpRequest::TasksGet {
            task_id: task_id.into(),
        })
        .await
    }
    pub async fn request(&self, request: McpRequest) -> Result<McpResponse, McpError> {
        match request {
            McpRequest::Initialize { .. } => Err(McpError::Protocol(
                "initialize must be sent through McpSession::initialize".into(),
            )),
            McpRequest::ToolsList { cursor } => self.list_tools(cursor).await,
            McpRequest::ToolsCall { name, arguments } => self.call_tool(name, arguments).await,
            McpRequest::ResourcesList { cursor } => self.list_resources(cursor).await,
            McpRequest::ResourcesRead { uri } => self.read_resource(uri).await,
            McpRequest::PromptsList { cursor } => self.list_prompts(cursor).await,
            McpRequest::PromptsGet { name, arguments } => self.get_prompt(name, arguments).await,
            McpRequest::CompletionComplete {
                reference,
                argument,
            } => self.complete(reference, argument).await,
            McpRequest::SamplingCreate {
                messages,
                model_preferences,
            } => self.sample(messages, model_preferences).await,
            McpRequest::ElicitationCreate { message } => self.elicit(message).await,
            McpRequest::TasksGet { task_id } => self.get_task(task_id).await,
            McpRequest::TasksCancel { task_id } => self.cancel_task(task_id).await,
        }
    }
    pub async fn notify(&self, notification: McpNotification) -> Result<(), McpError> {
        reserve_request()?;
        self.transport.notify(notification).await
    }
    pub async fn close(self) -> Result<(), McpError> {
        self.transport.close().await
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum McpTransportKind {
    Stdio,
    StreamableHttp,
    Sse,
    ParrotActor,
    CompanyGateway,
}

#[derive(Clone, Debug)]
pub struct McpActorRequest {
    pub request: McpRequest,
}
#[derive(Clone, Debug)]
pub struct McpActorResponse {
    pub response: McpResponse,
}

pub struct ActorMcpTransport {
    actor: BoxedActorRef,
}
impl ActorMcpTransport {
    pub fn new(actor: BoxedActorRef) -> Self {
        Self { actor }
    }
}

#[async_trait]
impl McpTransport for ActorMcpTransport {
    async fn request(&self, request: McpRequest) -> Result<McpResponse, McpError> {
        let reply = self
            .actor
            .send(Box::new(McpActorRequest { request }))
            .await
            .map_err(|error| McpError::Protocol(error.to_string()))?;
        reply
            .downcast::<McpActorResponse>()
            .map(|response| response.response)
            .map_err(|_| McpError::Protocol("MCP actor response type mismatch".into()))
    }
    async fn notify(&self, notification: McpNotification) -> Result<(), McpError> {
        self.actor
            .deliver(Box::new(notification))
            .await
            .map_err(|error| McpError::Protocol(error.to_string()))
    }
    async fn close(&self) -> Result<(), McpError> {
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub enum McpSessionCommand {
    Request(McpRequest),
    Notify(McpNotification),
}
#[derive(Clone, Debug)]
pub enum McpSessionReply {
    Response(Result<McpResponse, McpError>),
    Notified(Result<(), McpError>),
}

/// A supervised Parrot actor wrapper around one MCP session. Protocol errors
/// are returned as domain replies so they do not accidentally trigger actor
/// restart supervision.
pub struct McpSessionActor {
    session: std::sync::Arc<tokio::sync::Mutex<McpSession<Box<dyn McpTransport>>>>,
}
impl McpSessionActor {
    pub fn new(transport: Box<dyn McpTransport>) -> Self {
        Self {
            session: std::sync::Arc::new(tokio::sync::Mutex::new(McpSession::new(transport))),
        }
    }
}

impl Actor for McpSessionActor {
    type Config = EmptyConfig;
    type Context = dyn ActorContext;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn use_async_handler(&self) -> bool {
        true
    }
    fn receive_message<'a>(
        &'a mut self,
        message: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        let session = self.session.clone();
        Box::pin(async move {
            let command = message.downcast::<McpSessionCommand>().map_err(|_| {
                ActorError::MessageHandlingError("unknown MCP session command".into())
            })?;
            let mut session = session.lock().await;
            let reply = match *command {
                McpSessionCommand::Request(McpRequest::Initialize {
                    protocol_version,
                    capabilities,
                }) => {
                    let result = session
                        .initialize(protocol_version.clone(), capabilities)
                        .await
                        .map(|capabilities| McpResponse::Initialized {
                            protocol_version,
                            capabilities,
                        });
                    McpSessionReply::Response(result)
                }
                McpSessionCommand::Request(request) => {
                    McpSessionReply::Response(session.request(request).await)
                }
                McpSessionCommand::Notify(notification) => {
                    McpSessionReply::Notified(session.notify(notification).await)
                }
            };
            Ok(Box::new(reply) as BoxedMessage)
        })
    }
}
