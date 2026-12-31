// SPDX-License-Identifier: AGPL-3.0-only
use parrot_api::{
    address::ActorRef,
    message::MessageOptions,
    types::{ActorResult, BoxedActorRef, BoxedFuture, BoxedMessage},
};
use parrot_remote::NodeAddr;
use parrot_remote::{
    handshake::TopologyRole,
    topology::{TopologyConfig, TopologyMode},
    LocalLookup, RemoteActorSystem, RemoteConfig,
};
use std::process::{Child, Command};
use std::{sync::Arc, time::Duration};

#[derive(serde::Serialize, serde::Deserialize, parrot_api_derive::RemoteMessage)]
struct Work(u64);
impl parrot_api::Message for Work {
    type Result = ();
}

#[derive(Debug, Clone)]
struct Echo(tokio::sync::mpsc::Sender<Option<Duration>>);
#[async_trait::async_trait]
impl LocalLookup for Echo {
    async fn lookup(&self, _: &str) -> Option<BoxedActorRef> {
        tokio::time::sleep(Duration::from_millis(25)).await;
        Some(Box::new(self.clone()))
    }
}

impl ActorRef for Echo {
    fn send<'a>(&'a self, msg: BoxedMessage) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        self.send_with_timeout(msg, None)
    }
    fn send_with_options<'a>(
        &'a self,
        msg: BoxedMessage,
        options: MessageOptions,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        self.send_with_timeout(msg, options.timeout)
    }
    fn send_with_timeout<'a>(
        &'a self,
        msg: BoxedMessage,
        timeout: Option<Duration>,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            self.0.try_send(timeout).unwrap();
            Ok(msg)
        })
    }
    fn deliver<'a>(&'a self, _: BoxedMessage) -> BoxedFuture<'a, ActorResult<()>> {
        panic!("unexpected tell")
    }
    fn stop<'a>(&'a self) -> BoxedFuture<'a, ActorResult<()>> {
        Box::pin(async { Ok(()) })
    }
    fn path(&self) -> String {
        "/echo".into()
    }
    fn is_alive<'a>(&'a self) -> BoxedFuture<'a, bool> {
        Box::pin(async { true })
    }
    fn clone_boxed(&self) -> BoxedActorRef {
        Box::new(self.clone())
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

struct Peer(Child);

impl Drop for Peer {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

const PEER_DIR: &str = "PARROT_ASK_BUDGET_PEER_DIR";

async fn run_peer(dir: &std::path::Path) {
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    let target = RemoteActorSystem::new(
        RemoteConfig::tcp("budget-peer", Some("127.0.0.1:0".parse().unwrap()))
            .with_insecure_development(),
        Arc::new(Echo(tx)),
    )
    .unwrap();
    target.start().await.unwrap();
    std::fs::write(
        dir.join("port.tmp"),
        target.local_addr().unwrap().to_string(),
    )
    .unwrap();
    std::fs::rename(dir.join("port.tmp"), dir.join("port")).unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        while !dir.join("stop").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    target.shutdown().await.unwrap();
    for _ in 0..2 {
        let remaining = rx.try_recv().unwrap().unwrap();
        assert!(remaining > Duration::ZERO && remaining <= Duration::from_millis(2980));
    }
    assert!(rx.try_recv().is_err(), "expired request reached the target");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ask_budget_tcp_process_reconnect() {
    if let Some(dir) = std::env::var_os(PEER_DIR) {
        run_peer(std::path::Path::new(&dir)).await;
        return;
    }
    let (tx, _rx) = tokio::sync::mpsc::channel(1);
    let source = RemoteActorSystem::new(
        RemoteConfig::tcp("budget-caller", None).with_insecure_development(),
        Arc::new(Echo(tx)),
    )
    .unwrap();
    source.start().await.unwrap();
    let mut cached = None;
    for value in [41, 42] {
        let dir = tempfile::tempdir().unwrap();
        let mut peer = Peer(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "ask_budget_tcp_process_reconnect"])
                .env(PEER_DIR, dir.path())
                .stdout(std::process::Stdio::null())
                .spawn()
                .unwrap(),
        );
        let address = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Ok(text) = std::fs::read_to_string(dir.path().join("port")) {
                    break text.parse().unwrap();
                }
                assert!(peer.0.try_wait().unwrap().is_none());
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        source
            .connect(&NodeAddr::tcp("budget-peer", address))
            .await
            .unwrap();
        let reference =
            cached.get_or_insert_with(|| source.remote_ref("parrot://budget-peer/echo").unwrap());
        let reply = reference
            .ask_with_hop_budget(Box::new(Work(value)), Duration::from_secs(3))
            .await
            .unwrap();
        assert_eq!(reply.downcast_ref::<Work>().unwrap().0, value);
        reference
            .deliver_with_ack_and_hop_budget(Box::new(Work(value)), Duration::from_secs(3))
            .await
            .unwrap();
        assert!(reference
            .deliver_with_ack_and_hop_budget(Box::new(Work(0)), Duration::from_millis(5))
            .await
            .is_err());
        assert!(reference
            .ask_with_hop_budget(Box::new(Work(0)), Duration::from_millis(5))
            .await
            .is_err());
        tokio::time::sleep(Duration::from_millis(80)).await;
        std::fs::write(dir.path().join("stop"), b"stop").unwrap();
        let status = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(status) = peer.0.try_wait().unwrap() {
                    break status;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(status.success(), "TCP peer failed: {status}");
    }
    source.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn ask_budget_negotiates_through_hub_and_charges_destination_lookup() {
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    let actor = Arc::new(Echo(tx));
    let config = |name| RemoteConfig::mem(name).with_insecure_development();
    let source = RemoteActorSystem::new(
        config("budget-source").with_topology(TopologyConfig {
            mode: TopologyMode::Hybrid,
            ..Default::default()
        }),
        actor.clone(),
    )
    .unwrap();
    let hub = RemoteActorSystem::new(
        config("budget-hub").with_role(TopologyRole::Hub),
        actor.clone(),
    )
    .unwrap();
    let target = RemoteActorSystem::new(config("budget-target"), actor).unwrap();
    for system in [&source, &hub, &target] {
        system.start().await.unwrap();
    }
    source.connect_mem_pair(&hub).await.unwrap();
    target.connect_mem_pair(&hub).await.unwrap();
    let reference = source.remote_ref("parrot://budget-target/echo").unwrap();
    let ttl = Duration::from_secs(3);
    let reply = reference
        .ask_with_hop_budget(Box::new(Work(42)), ttl)
        .await
        .unwrap();
    assert_eq!(reply.downcast_ref::<Work>().unwrap().0, 42);
    let received = rx.try_recv().unwrap().unwrap();
    assert!(
        received > Duration::ZERO && received <= ttl - Duration::from_millis(20),
        "{received:?}"
    );
    reference
        .deliver_with_ack_and_hop_budget(Box::new(Work(6)), ttl)
        .await
        .unwrap();
    let remaining = rx.try_recv().unwrap().unwrap();
    assert!(remaining > Duration::ZERO && remaining <= ttl - Duration::from_millis(20));
    assert!(reference
        .deliver_with_ack_and_hop_budget(Box::new(Work(7)), Duration::from_millis(5))
        .await
        .is_err());
    assert!(reference
        .ask_with_hop_budget(Box::new(Work(2)), Duration::from_millis(5))
        .await
        .is_err());
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(rx.try_recv().is_err());
    let legacy = reference
        .send_with_timeout(Box::new(Work(3)), Some(ttl))
        .await
        .unwrap();
    assert_eq!(legacy.downcast_ref::<Work>().unwrap().0, 3);
    assert_eq!(rx.try_recv().unwrap(), None);
    for system in [&source, &target, &hub] {
        system.shutdown().await.unwrap();
    }
}
