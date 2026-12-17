// SPDX-License-Identifier: AGPL-3.0-only
//! Cross-host execution barrier for direct and relayed completion receipts.
use super::*;
use parrot_remote::{tls::TlsConfig, topology::TopologyMode, PeerAuthentication, TopologyRole};
use std::{env, net::SocketAddr, path::Path};
use tokio::sync::{oneshot, Semaphore};

const SOURCE: &str = "flow-source";
const TARGET: &str = "flow-target";
const HUB: &str = "flow-hub";
const LIMIT: Duration = Duration::from_secs(10);

#[derive(Debug)]
struct Business {
    admitted: AtomicUsize,
    started: AtomicUsize,
    completed: AtomicUsize,
    released: AtomicUsize,
    gate: Semaphore,
}

#[derive(serde::Serialize, serde::Deserialize, parrot_api_derive::RemoteMessage)]
struct Barrier {
    id: usize,
    release: bool,
}
impl parrot_api::Message for Barrier {
    type Result = Work;
}

#[derive(Clone, Debug)]
struct Service(Arc<Business>);

#[async_trait::async_trait]
impl LocalLookup for Service {
    async fn lookup(&self, path: &str) -> Option<BoxedActorRef> {
        (path == "/target").then(|| self.clone_boxed())
    }
}

impl ActorRef for Service {
    fn send<'a>(&'a self, message: BoxedMessage) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let state = &self.0;
            if let Some(control) = message.downcast_ref::<Barrier>() {
                let id = control.id;
                wait_count(&state.started, id).await;
                assert_eq!(state.released.load(Ordering::SeqCst), id - 1);
                assert_eq!(state.completed.load(Ordering::SeqCst), usize::from(id > 1));
                if control.release {
                    assert_eq!(state.released.fetch_add(1, Ordering::SeqCst), id - 1);
                    state.gate.add_permits(1);
                }
                return Ok(Box::new(Work(id as u64)) as BoxedMessage);
            }
            let id = message.downcast_ref::<Work>().unwrap().0;
            assert_eq!(state.started.fetch_add(1, Ordering::SeqCst) as u64 + 1, id);
            state.gate.acquire().await.unwrap().forget();
            assert_eq!(state.released.load(Ordering::SeqCst) as u64, id);
            if id == 2 {
                return Err(parrot_api::errors::ActorError::MessageHandlingError(
                    "rejected work 2".into(),
                ));
            }
            state.completed.fetch_add(1, Ordering::SeqCst);
            // No business response codec is required for a completion receipt.
            Ok(Box::new(()) as BoxedMessage)
        })
    }
    fn send_with_timeout<'a>(
        &'a self,
        message: BoxedMessage,
        _: Option<Duration>,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        self.send(message)
    }
    fn deliver<'a>(&'a self, msg: BoxedMessage) -> BoxedFuture<'a, ActorResult<()>> {
        Box::pin(async move {
            assert_eq!(
                msg.downcast_ref::<Work>().unwrap().0,
                0,
                "completion degraded to admission"
            );
            self.0.admitted.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }
    fn stop<'a>(&'a self) -> BoxedFuture<'a, ActorResult<()>> {
        Box::pin(async { Ok(()) })
    }
    fn path(&self) -> String {
        "/target".into()
    }
    fn is_alive<'a>(&'a self) -> BoxedFuture<'a, bool> {
        Box::pin(async { true })
    }
    fn clone_boxed(&self) -> BoxedActorRef {
        Box::new(self.clone())
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

fn address(quic: bool, name: &str, address: SocketAddr) -> NodeAddr {
    if quic {
        NodeAddr::quic(name, address)
    } else {
        NodeAddr::tcp(name, address)
    }
}

fn config(quic: bool, dir: &Path, name: &str, bind: Option<SocketAddr>) -> RemoteConfig {
    let tls = TlsConfig::from_file_paths(
        &dir.join(format!("{name}.pem")),
        &dir.join(format!("{name}.key")),
        &dir.join("ca.pem"),
    )
    .unwrap();
    let cfg = if quic {
        RemoteConfig::quic(name, bind)
    } else {
        RemoteConfig::tcp(name, bind)
    };
    cfg.with_mtls(tls, [])
}

async fn start(config: RemoteConfig) -> (Arc<RemoteActorSystem>, Arc<Business>) {
    let state = Arc::new(Business {
        gate: Semaphore::new(0),
        admitted: 0.into(),
        started: 0.into(),
        completed: 0.into(),
        released: 0.into(),
    });
    let system = RemoteActorSystem::new(config, Arc::new(Service(state.clone()))).unwrap();
    system.start().await.unwrap();
    (system, state)
}

async fn receiver(
    quic: bool,
    dir: &Path,
    hub: bool,
    bind: SocketAddr,
    ready: Option<oneshot::Sender<SocketAddr>>,
) {
    let router = if hub {
        Some(start(config(quic, dir, HUB, Some(bind)).with_role(TopologyRole::Hub)).await)
    } else {
        None
    };
    let (target, state) = start(config(quic, dir, TARGET, (!hub).then_some(bind))).await;
    let entry = if let Some((router, _)) = &router {
        target
            .connect(&address(quic, HUB, router.local_addr().unwrap()))
            .await
            .unwrap();
        router
    } else {
        &target
    };
    let addr = entry.local_addr().unwrap();
    println!("FLOW_READY {addr}");
    if let Some(ready) = ready {
        ready.send(addr).unwrap();
    }
    // The outer test deadline includes SSH forwarding and sender startup.
    while state.completed.load(Ordering::SeqCst) < 2 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    while entry
        .links_snapshot()
        .await
        .iter()
        .any(|(id, _, _)| id == SOURCE)
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    wait_count(&state.admitted, 1).await;
    assert_eq!(state.admitted.load(Ordering::SeqCst), 1);
    target.shutdown().await.unwrap();
    if let Some((router, local)) = router {
        assert!(router.ingress.relay_table.is_empty());
        router.shutdown().await.unwrap();
        assert_eq!(local.started.load(Ordering::SeqCst), 0);
        assert_eq!(local.admitted.load(Ordering::SeqCst), 0);
    }
    assert_eq!(state.started.load(Ordering::SeqCst), 3);
    assert_eq!(state.released.load(Ordering::SeqCst), 3);
    assert_eq!(state.completed.load(Ordering::SeqCst), 2);
    println!(
        "RECEIPT_RECEIVED {}",
        serde_json::json!({"quic":quic,"admitted":1,"hub":hub,"started":3,"released":3,"completed":2})
    );
}

async fn sender(quic: bool, dir: &Path, hub: bool, addr: SocketAddr) {
    let mut cfg = config(quic, dir, SOURCE, None);
    if hub {
        cfg.topology.mode = TopologyMode::Hub;
    }
    let (source, local) = start(cfg).await;
    let peer = if hub { HUB } else { TARGET };
    source.connect(&address(quic, peer, addr)).await.unwrap();
    let actor = source.remote_ref("parrot://flow-target/target").unwrap();
    let rejected = actor
        .clone()
        .require_peer_capabilities(&["UNSUPPORTED_NEXT_HOP"])
        .unwrap_err();
    assert!(matches!(rejected, parrot_api::errors::ActorError::Other(_)));
    actor.deliver(Box::new(Work(0))).await.unwrap();
    for id in 1..=3 {
        let mut call = Box::pin(actor.deliver_with_ack(Box::new(Work(id as u64)), LIMIT));
        let control =
            |release| actor.send_with_timeout(Box::new(Barrier { id, release }), Some(LIMIT));
        let held = tokio::select! {
            result = &mut call => panic!("receipt before handler release: {result:?}"),
            reply = control(false) => reply.unwrap(),
        };
        assert_eq!(held.downcast_ref::<Work>().unwrap().0, id as u64);
        assert!(tokio::time::timeout(Duration::from_millis(50), &mut call)
            .await
            .is_err());
        let released = control(true).await.unwrap();
        assert_eq!(released.downcast_ref::<Work>().unwrap().0, id as u64);
        let result = call.await;
        if id == 2 {
            let error = result.unwrap_err();
            assert!(error.to_string().contains("rejected work 2"), "{error}");
        } else {
            result.unwrap();
        }
        assert_eq!(source.callbacks.len(), 0);
        println!(
            "RECEIPT_TRIAL {}",
            serde_json::json!({"peer":peer,"id":id,"success":id!=2,"pending_before_release":true})
        );
    }
    let links = source.links_snapshot().await;
    assert_eq!(links.len(), 1);
    assert_eq!(links[0].0, peer);
    assert_eq!(links[0].1.authentication(), PeerAuthentication::MutualTls);
    assert_eq!(local.started.load(Ordering::SeqCst), 0);
    source.shutdown().await.unwrap();
}

async fn exercise() {
    if let Ok(role) = env::var("PARROT_FLOW_ROLE") {
        let dir = std::path::PathBuf::from(env::var_os("PARROT_FLOW_TLS").unwrap());
        let addr = env::var("PARROT_FLOW_ADDR").unwrap().parse().unwrap();
        let hub = match env::var("PARROT_FLOW_TOPOLOGY").unwrap().as_str() {
            "hub" => true,
            "direct" => false,
            _ => panic!("unknown topology"),
        };
        let quic = match env::var("PARROT_FLOW_TRANSPORT").as_deref() {
            Ok("quic") => true,
            Ok("tcp") | Err(env::VarError::NotPresent) => false,
            _ => panic!("invalid flow transport"),
        };
        match role.as_str() {
            "sender" => sender(quic, &dir, hub, addr).await,
            "receiver" => receiver(quic, &dir, hub, addr, None).await,
            _ => panic!("unknown role"),
        }
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let ca = pki::Pki::new().with_hub(HUB);
    for id in [SOURCE, TARGET, HUB] {
        let node = ca.node(id);
        std::fs::write(dir.path().join(format!("{id}.pem")), node.cert_pem).unwrap();
        std::fs::write(dir.path().join(format!("{id}.key")), node.key_pem).unwrap();
        std::fs::write(dir.path().join("ca.pem"), node.ca_pem).unwrap();
    }
    for (quic, hub) in [(false, false), (false, true), (true, false), (true, true)] {
        let (tx, rx) = oneshot::channel();
        tokio::join!(
            receiver(
                quic,
                dir.path(),
                hub,
                "127.0.0.1:0".parse().unwrap(),
                Some(tx)
            ),
            async { sender(quic, dir.path(), hub, rx.await.unwrap()).await }
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mtls_completion_barrier() {
    tokio::time::timeout(Duration::from_secs(45), exercise())
        .await
        .unwrap()
}
