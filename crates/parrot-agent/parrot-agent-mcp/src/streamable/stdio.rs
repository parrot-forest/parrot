use super::{
    codec, protocol,
    rpc::{self, Frame, Peer},
    McpPeerHandler, McpSessionGuard,
};
use crate::{
    metering::Owner, McpCapabilities, McpError, McpNotification, McpRequest, McpResponse,
    McpSessionMeter, McpTransport,
};
use async_trait::async_trait;
use serde_json::json;
use std::{
    collections::HashMap,
    ffi::OsStr,
    process::Stdio,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tokio::{
    io::{AsyncWriteExt, BufReader},
    process::{ChildStdin, Command},
    sync::{mpsc, oneshot, Mutex as AsyncMutex},
    task::{JoinHandle, JoinSet},
    time::timeout,
};

const QUEUE: usize = 16;
const PENDING: usize = 64;
const LIMIT: Duration = Duration::from_secs(30);

struct InFlight {
    sent: bool,
    sender: oneshot::Sender<Delivery>,
    owner: Owner,
}

enum Delivery {
    Rejected(McpError),
    Reply(Result<Frame, McpError>),
}

struct Callback {
    frame: Frame,
    caps: Option<McpCapabilities>,
    owner: Owner,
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
    meter: Option<McpSessionMeter>,
    progress: bool,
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
    ack: Option<oneshot::Sender<Result<(), McpError>>>,
    owner: Owner,
}

async fn writer(
    mut input: ChildStdin,
    mut queue: mpsc::Receiver<Write>,
    shared: Arc<Shared>,
    peer: Arc<Peer>,
) {
    while let Some(write) = queue.recv().await {
        // A queued frame may have outlived its reservation. Check after
        // dequeue and before touching the registration or child stdin.
        if !matches!(timeout(LIMIT, peer.check()).await, Ok(Ok(()))) {
            return;
        }
        if write.ack.as_ref().is_some_and(oneshot::Sender::is_closed) {
            continue;
        }
        if let Err(error) = write.owner.check_active(&shared.meter) {
            if let Some(id) = write.id {
                if let Some(call) = shared.state.lock().unwrap().calls.remove(&id) {
                    let _ = call.sender.send(Delivery::Rejected(error));
                }
            } else if let Some(ack) = write.ack {
                let _ = ack.send(Err(error));
            } else {
                // A mandatory reply to the peer cannot be delivered.
                return;
            }
            continue;
        }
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
            let _ = ack.send(Ok(()));
        }
    }
}

async fn reader(
    output: impl tokio::io::AsyncRead + Unpin,
    shared: Arc<Shared>,
    events: mpsc::Sender<Callback>,
) {
    let mut output = BufReader::new(output);
    let mut bytes = Vec::new();
    loop {
        let shared_owner = Owner::session(&shared.meter);
        if crate::read_stdio_frame(&mut output, &mut bytes, &shared_owner)
            .await
            .is_err()
        {
            return;
        }
        let Ok(frame) = rpc::parse(&bytes) else {
            let _ = shared_owner.charge(bytes.len(), false);
            return;
        };
        if let Frame::Reply { id, .. } = &frame {
            // A timed-out caller can leave a late response. Never assign it to another call.
            let Some(call) = shared.state.lock().unwrap().calls.remove(id) else {
                if shared_owner.charge(bytes.len(), false).is_err() {
                    return;
                }
                continue;
            };
            if !call.sent {
                let _ = shared_owner.charge(bytes.len(), false);
                return;
            }
            let result = call.owner.charge(bytes.len(), false).map(|_| frame);
            let _ = call.sender.send(Delivery::Reply(result));
        } else {
            let related = frame
                .notification_owner(shared.progress && shared.session.get().is_some())
                .and_then(|id| {
                    shared
                        .state
                        .lock()
                        .unwrap()
                        .calls
                        .get(id)
                        .filter(|call| call.sent)
                        .map(|call| call.owner.clone())
                });
            let owner = if let Some(owner) = related {
                if owner.charge(bytes.len(), false).is_err() {
                    continue;
                }
                owner
            } else {
                if shared_owner.charge(bytes.len(), true).is_err() {
                    return;
                }
                shared_owner
            };
            let caps = shared.session.get().map(|s| s.0.clone());
            if events.try_send(Callback { frame, caps, owner }).is_err() {
                return;
            }
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn settlement_stdio_partial_frame_is_charged_when_reader_is_dropped() {
    let meter = McpSessionMeter::new(Default::default(), Default::default());
    let shared = Arc::new(Shared {
        meter: Some(meter.clone()),
        ..Default::default()
    });
    let (tx, _rx) = mpsc::channel(1);
    let (mut peer, output) = tokio::io::duplex(64);
    let fragment = b"{\"jsonrpc\":\"2.0\",\"id\":";
    peer.write_all(fragment).await.unwrap();
    tokio::select! {
        biased;
        _ = reader(output, shared, tx) => panic!("unexpected EOF"),
        _ = std::future::ready(()) => (),
    }
    assert_eq!(meter.totals().bytes, fragment.len() as u64);
    assert_eq!(meter.totals().calls, 0);
}

async fn callbacks(
    peer: Arc<Peer>,
    mut events: mpsc::Receiver<Callback>,
    queue: mpsc::Sender<Write>,
    meter: Option<McpSessionMeter>,
) {
    while let Some(Callback { frame, caps, owner }) = events.recv().await {
        if !matches!(timeout(LIMIT, peer.check()).await, Ok(Ok(()))) {
            return;
        }
        if owner.check_active(&meter).is_err() {
            if matches!(owner, Owner::Run(_)) {
                continue;
            }
            return;
        }
        let incoming = owner.scope(peer.incoming(frame, caps.as_ref()));
        let Ok(Ok(reply)) = timeout(LIMIT, incoming).await else {
            return;
        };
        if let Some(reply) = reply {
            let Ok(bytes) = rpc::encode(&reply) else {
                return;
            };
            if owner.charge(bytes.len() + 1, false).is_err() {
                return;
            }
            if queue
                .send(Write {
                    bytes,
                    id: None,
                    ack: None,
                    owner,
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
        Self::spawn_configured(program, args, handler, None, None).await
    }

    /// Attach the shared budget before the child can send its first message.
    pub async fn spawn_metered(
        program: impl AsRef<OsStr>,
        args: &[&str],
        handler: Option<Arc<dyn McpPeerHandler>>,
        meter: McpSessionMeter,
    ) -> Result<Self, McpError> {
        Self::spawn_configured(program, args, handler, Some(meter), None).await
    }

    /// Install authority checks before starting the subprocess and its workers.
    pub async fn spawn_guarded(
        program: impl AsRef<OsStr>,
        args: &[&str],
        handler: Option<Arc<dyn McpPeerHandler>>,
        meter: McpSessionMeter,
        guard: Arc<dyn McpSessionGuard>,
    ) -> Result<Self, McpError> {
        Self::spawn_configured(program, args, handler, Some(meter), Some(guard)).await
    }

    async fn spawn_configured(
        program: impl AsRef<OsStr>,
        args: &[&str],
        handler: Option<Arc<dyn McpPeerHandler>>,
        meter: Option<McpSessionMeter>,
        guard: Option<Arc<dyn McpSessionGuard>>,
    ) -> Result<Self, McpError> {
        Owner::session(&meter).charge(0, false)?;
        let mut peer = Peer::default();
        peer.handler = handler;
        peer.guard = guard;
        peer.check().await?;
        let peer = Arc::new(peer);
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
        let shared = Arc::new(Shared {
            meter,
            progress: peer.handler.is_some(),
            ..Default::default()
        });
        let mut tasks = JoinSet::new();
        tasks.spawn(writer(input, writes, shared.clone(), peer.clone()));
        tasks.spawn(reader(output, shared.clone(), incoming));
        tasks.spawn(callbacks(
            peer.clone(),
            events,
            queue.clone(),
            shared.meter.clone(),
        ));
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

    async fn write(&self, bytes: Vec<u8>, first: bool) -> Result<(), McpError> {
        Owner::session(&self.shared.meter).charge(0, false)?;
        let owner = Owner::current(&self.shared.meter);
        owner.charge(bytes.len() + 1, first)?;
        let (ack, done) = oneshot::channel();
        self.queue
            .send(Write {
                bytes,
                id: None,
                ack: Some(ack),
                owner,
            })
            .await
            .map_err(|_| McpError::Disconnected)?;
        done.await.map_err(|_| McpError::Disconnected)?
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
        let owner = Owner::current(&self.shared.meter);
        {
            let mut state = self.shared.state.lock().unwrap();
            if state.closed {
                return Err(McpError::Disconnected);
            }
            if state.calls.len() >= PENDING {
                return Err(protocol("too many outstanding MCP requests"));
            }
            Owner::session(&self.shared.meter).charge(0, false)?;
            owner.charge(call.body.len() + 1, true)?;
            state.calls.insert(
                call.id.clone(),
                InFlight {
                    sent: false,
                    sender,
                    owner: owner.clone(),
                },
            );
        }
        let _registration = Registration(&self.shared, &call.id);
        let write = Write {
            bytes: std::mem::take(&mut call.body),
            id: Some(call.id.clone()),
            ack: None,
            owner,
        };
        self.queue
            .send(write)
            .await
            .map_err(|_| McpError::Disconnected)?;
        self.peer.started(&call);
        let frame = match response
            .await
            .map_err(|_| call.lost(McpError::Disconnected))?
        {
            Delivery::Rejected(error) => return Err(error),
            Delivery::Reply(result) => result.map_err(|e| call.lost(e))?,
        };
        let completions = matches!(&frame,Frame::Reply{result:Ok(v),..} if v["capabilities"]["completions"].is_object());
        let result = call.finish(&request, frame)?;
        if let McpResponse::Initialized { capabilities, .. } = &result {
            self.write(
                rpc::encode(&json!({"jsonrpc":"2.0","method":"notifications/initialized"}))?,
                false,
            )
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
        let effect = request.has_effect();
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
            self.write(rpc::encode(&codec::notification(n)?)?, true),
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
