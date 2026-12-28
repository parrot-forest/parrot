use super::{
    codec, protocol,
    rpc::{self, Frame, Peer},
    McpPeerHandler, MAX_BODY,
};
use crate::{
    charge_bytes, McpCapabilities, McpError, McpNotification, McpRequest, McpResponse, McpTransport,
};
use async_trait::async_trait;
use parrot_agent_provider_api::RunUsage;
use serde_json::json;
use std::{
    collections::HashMap,
    ffi::OsStr,
    process::Stdio,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{ChildStdin, ChildStdout, Command},
    sync::{mpsc, oneshot, Mutex as AsyncMutex},
    task::{JoinHandle, JoinSet},
    time::timeout,
};

const QUEUE: usize = 16;
const PENDING: usize = 64;
const LIMIT: Duration = Duration::from_secs(30);

struct InFlight {
    sent: bool,
    sender: oneshot::Sender<(Frame, usize)>,
    usage: Option<RunUsage>,
}

struct Callback {
    frame: Frame,
    caps: Option<McpCapabilities>,
    usage: Option<RunUsage>,
}
#[derive(Default)]
struct State {
    closed: bool,
    calls: HashMap<String, InFlight>,
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    session: OnceLock<(McpCapabilities, bool)>,
}

struct Registration<'a>(&'a Shared, &'a str);
impl Drop for Registration<'_> {
    fn drop(&mut self) {
        self.0.state.lock().unwrap().calls.remove(self.1);
    }
}

struct Write {
    bytes: Vec<u8>,
    id: Option<String>,
    ack: Option<oneshot::Sender<()>>,
}

async fn writer(mut input: ChildStdin, mut queue: mpsc::Receiver<Write>, shared: Arc<Shared>) {
    while let Some(write) = queue.recv().await {
        if let Some(id) = write.id {
            let mut state = shared.state.lock().unwrap();
            let Some(call) = state.calls.get_mut(&id) else {
                continue;
            };
            call.sent = true;
        }
        if input.write_all(&write.bytes).await.is_err()
            || input.write_all(b"\n").await.is_err()
            || input.flush().await.is_err()
        {
            return;
        }
        if let Some(ack) = write.ack {
            let _ = ack.send(());
        }
    }
}

async fn reader(output: ChildStdout, shared: Arc<Shared>, events: mpsc::Sender<Callback>) {
    let mut output = BufReader::new(output);
    let mut bytes = Vec::new();
    loop {
        bytes.clear();
        if (&mut output)
            .take(MAX_BODY as u64 + 1)
            .read_until(b'\n', &mut bytes)
            .await
            .is_err()
            || bytes.last() != Some(&b'\n')
        {
            return;
        }
        let Ok(frame) = rpc::parse(&bytes) else {
            return;
        };
        if let Frame::Reply { id, .. } = &frame {
            // A timed-out caller can leave a late response. Never assign it to another call.
            let Some(call) = shared.state.lock().unwrap().calls.remove(id) else {
                continue;
            };
            if !call.sent {
                return;
            }
            let _ = call.sender.send((frame, bytes.len()));
        } else if let Frame::Incoming { method, params, .. } = &frame {
            // The server's own request ID is not a client request ID.
            // Uncorrelated peer traffic belongs to the shared session.
            let related = match method.as_str() {
                "notifications/progress" => params["progressToken"].as_str(),
                "notifications/cancelled" => params["requestId"].as_str(),
                _ => None,
            };
            let usage = related.and_then(|id| {
                shared
                    .state
                    .lock()
                    .unwrap()
                    .calls
                    .get(id)
                    .filter(|call| call.sent)
                    .and_then(|call| call.usage.clone())
            });
            if let Some(meter) = &usage {
                if meter
                    .scope(async { charge_bytes(bytes.len()) })
                    .await
                    .is_err()
                {
                    continue;
                }
            }
            let caps = shared.session.get().map(|s| s.0.clone());
            if events.try_send(Callback { frame, caps, usage }).is_err() {
                return;
            }
        }
    }
}

async fn callbacks(
    peer: Arc<Peer>,
    mut events: mpsc::Receiver<Callback>,
    queue: mpsc::Sender<Write>,
) {
    while let Some(Callback { frame, caps, usage }) = events.recv().await {
        let incoming = async {
            match usage {
                Some(meter) => meter.scope(peer.incoming(frame, caps.as_ref())).await,
                None => peer.incoming(frame, caps.as_ref()).await,
            }
        };
        let Ok(Ok(reply)) = timeout(LIMIT, incoming).await else {
            return;
        };
        if let Some(reply) = reply {
            let Ok(bytes) = rpc::encode(&reply) else {
                return;
            };
            if queue
                .send(Write {
                    bytes,
                    id: None,
                    ack: None,
                })
                .await
                .is_err()
            {
                return;
            }
        }
    }
}

/// One initialized JSON-RPC session per child. Responses may arrive out of order.
/// Dropping a caller releases its slot. Closing the transport stops the child
/// and wakes all outstanding calls, including callers waiting for a writer.
pub struct JsonRpcStdioTransport {
    shared: Arc<Shared>,
    peer: Arc<Peer>,
    queue: mpsc::Sender<Write>,
    init: AsyncMutex<()>,
    stop: Mutex<Option<oneshot::Sender<()>>>,
    supervisor: AsyncMutex<Option<JoinHandle<()>>>,
    limit: Duration,
}

impl JsonRpcStdioTransport {
    pub async fn spawn(program: impl AsRef<OsStr>, args: &[&str]) -> Result<Self, McpError> {
        Self::spawn_with_handler(program, args, None).await
    }

    pub async fn spawn_with_handler(
        program: impl AsRef<OsStr>,
        args: &[&str],
        handler: Option<Arc<dyn McpPeerHandler>>,
    ) -> Result<Self, McpError> {
        let mut child = Command::new(program)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| protocol("cannot start MCP child"))?;
        let input = child
            .stdin
            .take()
            .ok_or_else(|| protocol("missing stdin"))?;
        let output = child
            .stdout
            .take()
            .ok_or_else(|| protocol("missing stdout"))?;
        let (queue, writes) = mpsc::channel(QUEUE);
        let (incoming, events) = mpsc::channel(QUEUE);
        let (stop, stopped) = oneshot::channel();
        let shared = Arc::new(Shared::default());
        let mut peer = Peer::default();
        peer.handler = handler;
        let peer = Arc::new(peer);
        let mut tasks = JoinSet::new();
        tasks.spawn(writer(input, writes, shared.clone()));
        tasks.spawn(reader(output, shared.clone(), incoming));
        tasks.spawn(callbacks(peer.clone(), events, queue.clone()));
        let monitor = shared.clone();
        let supervisor = tokio::spawn(async move {
            tokio::select! {
                _=stopped=>{},
                _=tasks.join_next()=>{},
            }
            {
                let mut state = monitor.state.lock().unwrap();
                state.closed = true;
                state.calls.clear();
            }
            tasks.shutdown().await;
            let _ = child.kill().await;
            let _ = child.wait().await;
        });
        Ok(Self {
            shared,
            peer,
            queue,
            init: AsyncMutex::new(()),
            stop: Mutex::new(Some(stop)),
            supervisor: AsyncMutex::new(Some(supervisor)),
            limit: LIMIT,
        })
    }

    pub fn with_timeout(mut self, limit: Duration) -> Self {
        self.limit = limit;
        self
    }

    async fn write(&self, bytes: Vec<u8>) -> Result<(), McpError> {
        charge_bytes(bytes.len() + 1)?;
        let (ack, done) = oneshot::channel();
        self.queue
            .send(Write {
                bytes,
                id: None,
                ack: Some(ack),
            })
            .await
            .map_err(|_| McpError::Disconnected)?;
        done.await.map_err(|_| McpError::Disconnected)
    }

    async fn dispatch(&self, request: McpRequest) -> Result<McpResponse, McpError> {
        let _init = if let McpRequest::Initialize {
            protocol_version, ..
        } = &request
        {
            let lock = self.init.lock().await;
            if !super::visible(protocol_version) || self.shared.session.get().is_some() {
                return Err(protocol("invalid or repeated initialize"));
            }
            Some(lock)
        } else {
            let (caps, completions) = self.shared.session.get().ok_or(McpError::NotInitialized)?;
            rpc::admit(&request, Some(caps), *completions)?;
            None
        };
        let mut call = self.peer.prepare(&request)?;
        let (sender, response) = oneshot::channel();
        {
            let mut state = self.shared.state.lock().unwrap();
            if state.closed {
                return Err(McpError::Disconnected);
            }
            if state.calls.len() >= PENDING {
                return Err(protocol("too many outstanding MCP requests"));
            }
            charge_bytes(call.body.len() + 1)?;
            state.calls.insert(
                call.id.clone(),
                InFlight {
                    sent: false,
                    sender,
                    usage: RunUsage::current(),
                },
            );
        }
        let _registration = Registration(&self.shared, &call.id);
        let write = Write {
            bytes: std::mem::take(&mut call.body),
            id: Some(call.id.clone()),
            ack: None,
        };
        self.queue
            .send(write)
            .await
            .map_err(|_| McpError::Disconnected)?;
        self.peer.started(&call);
        let (frame, size) = response
            .await
            .map_err(|_| call.lost(McpError::Disconnected))?;
        charge_bytes(size).map_err(|e| call.lost(e))?;
        let completions = matches!(&frame,Frame::Reply{result:Ok(v),..} if v["capabilities"]["completions"].is_object());
        let result = call.finish(&request, frame)?;
        if let McpResponse::Initialized { capabilities, .. } = &result {
            self.write(rpc::encode(
                &json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
            )?)
            .await?;
            self.shared
                .session
                .set((capabilities.clone(), completions))
                .map_err(|_| protocol("repeated initialize"))?;
        }
        Ok(result)
    }
}

#[async_trait]
impl McpTransport for JsonRpcStdioTransport {
    async fn request(&self, request: McpRequest) -> Result<McpResponse, McpError> {
        let effect = matches!(
            request,
            McpRequest::ToolsCall { .. } | McpRequest::TasksCancel { .. }
        );
        timeout(self.limit, self.dispatch(request))
            .await
            .unwrap_or(Err(if effect {
                McpError::OutcomeUnknown
            } else {
                McpError::Disconnected
            }))
    }

    async fn notify(&self, n: McpNotification) -> Result<(), McpError> {
        if self.shared.session.get().is_none() {
            return Err(McpError::NotInitialized);
        }
        timeout(
            self.limit,
            self.write(rpc::encode(&codec::notification(n)?)?),
        )
        .await
        .map_err(|_| McpError::Disconnected)?
    }

    async fn close(&self) -> Result<(), McpError> {
        self.stop.lock().unwrap().take();
        let mut task = self.supervisor.lock().await;
        if let Some(join) = task.as_mut() {
            join.await.map_err(|_| McpError::Disconnected)?;
        }
        *task = None;
        Ok(())
    }
}
