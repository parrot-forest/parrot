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

#[derive(serde::Serialize, serde::Deserialize, parrot_api_derive::RemoteMessage)]
struct Seen(String, String, [u8; 16], u64);
impl parrot_api::Message for Seen {
    type Result = ();
}

#[derive(Debug, Clone)]
struct Echo(tokio::sync::mpsc::Sender<(u64, Option<Duration>)>);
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
            if let Some(call) = msg.downcast_ref::<parrot_remote::ConnectionRequest>() {
                let value = call.message().downcast_ref::<Work>().unwrap().0;
                assert!(timeout.is_some() && !call.is_closed());
                return Ok(Box::new(Seen(
                    call.peer().into(),
                    call.path().into(),
                    call.generation(),
                    value,
                )) as BoxedMessage);
            }
            self.0
                .try_send((msg.downcast_ref::<Work>().unwrap().0, timeout))
                .unwrap();
            Ok(msg)
        })
    }
    fn deliver<'a>(&'a self, _: BoxedMessage) -> BoxedFuture<'a, ActorResult<()>> {
        panic!("unexpected tell")
    }
    fn deliver_with_options<'a>(
        &'a self,
        msg: BoxedMessage,
        options: MessageOptions,
    ) -> BoxedFuture<'a, ActorResult<()>> {
        Box::pin(async move {
            let value = msg.downcast_ref::<Work>().unwrap().0;
            self.0.try_send((value, options.timeout)).unwrap();
            Ok(())
        })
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

#[tokio::test]
async fn connection_bound_ask_rejects_replacement_and_preserves_peer_scope() {
    let new = |name| {
        RemoteActorSystem::new(
            RemoteConfig::mem(name),
            Arc::new(Echo(tokio::sync::mpsc::channel(1).0)),
        )
        .unwrap()
    };
    let source = new("link-source");
    source.start().await.unwrap();
    let target = new("link-target");
    target.start().await.unwrap();
    source.connect_mem_pair(&target).await.unwrap();
    let reference = source.remote_ref("parrot://link-target/echo").unwrap();
    let old = reference.bind_connection().unwrap();
    let receive = async |client: &parrot_remote::BoundActorRef, id| {
        let response = client
            .ask(Box::new(Work(id)), Duration::from_secs(2))
            .await
            .unwrap();
        let Seen(peer, path, generation, value) = *response.downcast::<Seen>().unwrap();
        assert_eq!(peer, "link-source");
        assert_eq!(path, "parrot://link-target/echo");
        assert_eq!(value, id);
        generation
    };
    let first = receive(&old, 1).await;
    assert_eq!(first, receive(&old.clone(), 2).await);
    target.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), old.closed())
        .await
        .unwrap();
    let replacement = new("link-target");
    replacement.start().await.unwrap();
    source.connect_mem_pair(&replacement).await.unwrap();
    assert!(old
        .ask(Box::new(Work(3)), Duration::from_secs(1))
        .await
        .is_err());
    let current = reference.bind_connection().unwrap();
    assert_ne!(old.generation(), current.generation());
    assert_ne!(first, receive(&current, 4).await);
    source.shutdown().await.unwrap();
    replacement.shutdown().await.unwrap();
}

impl Drop for Peer {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

const PEER_DIR: &str = "PARROT_ASK_BUDGET_PEER_DIR";

async fn run_peer(dir: &std::path::Path) {
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    let mut config = RemoteConfig::tcp("budget-peer", Some("127.0.0.1:0".parse().unwrap()))
        .with_insecure_development();
    if let Some(directory) = std::env::var_os("PARROT_BUDGET_STATE") {
        config = config.with_ordered_receiver_state(parrot_config::OrderedReceiverState {
            directory: directory.into(),
            realm: "budget-recovery".into(),
        });
    }
    let target = RemoteActorSystem::new(config, Arc::new(Echo(tx))).unwrap();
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
    let expected = if dir.join("no-tell").exists() { 2 } else { 3 };
    let value = std::env::var("PARROT_BUDGET_VALUE")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    for i in 0..expected {
        let (received, timeout) = rx.try_recv().unwrap();
        assert_eq!(received, if i == 2 { value + 100 } else { value });
        let remaining = timeout.unwrap();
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
    for mode in ["persistent", "close", "unproven"] {
        restart_pair(mode).await;
    }
}

async fn restart_pair(mode: &str) {
    let state = tempfile::tempdir().unwrap();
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
        let mut command = Command::new(std::env::current_exe().unwrap());
        command.env_remove("PARROT_BUDGET_STATE");
        command.env("PARROT_BUDGET_VALUE", value.to_string());
        if mode == "persistent" {
            command.env("PARROT_BUDGET_STATE", state.path());
        }
        let mut peer = Peer(
            command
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
        assert!(
            reference.bind_connection().is_err(),
            "plaintext TCP cannot bind"
        );
        let reply = reference
            .ask_with_hop_budget(Box::new(Work(value)), Duration::from_secs(3))
            .await
            .unwrap();
        assert_eq!(reply.downcast_ref::<Work>().unwrap().0, value);
        reference
            .deliver_with_ack_and_hop_budget(Box::new(Work(value)), Duration::from_secs(3))
            .await
            .unwrap();
        let result = reference
            .deliver_with_hop_budget(Box::new(Work(value + 100)), Duration::from_secs(3))
            .await;
        if mode == "unproven" && value == 42 {
            let error = result.unwrap_err();
            assert!(
                error.to_string().contains("retirement identity differs"),
                "{error}"
            );
            std::fs::write(dir.path().join("no-tell"), b"").unwrap();
        } else {
            result.unwrap();
            reference
                .deliver_with_hop_budget(Box::new(Work(0)), Duration::from_millis(10))
                .await
                .unwrap();
        }
        assert!(reference
            .deliver_with_ack_and_hop_budget(Box::new(Work(0)), Duration::from_millis(5))
            .await
            .is_err());
        assert!(reference
            .ask_with_hop_budget(Box::new(Work(0)), Duration::from_millis(5))
            .await
            .is_err());
        tokio::time::sleep(Duration::from_millis(150)).await;
        if mode == "close" {
            reference
                .close_ordered_session(Duration::from_secs(3))
                .await
                .unwrap();
        }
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
    assert!(
        reference.bind_connection().is_err(),
        "relay cannot impersonate the endpoint"
    );
    let ttl = Duration::from_secs(3);
    let reply = reference
        .ask_with_hop_budget(Box::new(Work(42)), ttl)
        .await
        .unwrap();
    assert_eq!(reply.downcast_ref::<Work>().unwrap().0, 42);
    let (id, timeout) = rx.try_recv().unwrap();
    assert_eq!(id, 42);
    let received = timeout.unwrap();
    assert!(
        received > Duration::ZERO && received <= ttl - Duration::from_millis(20),
        "{received:?}"
    );
    reference
        .deliver_with_ack_and_hop_budget(Box::new(Work(6)), ttl)
        .await
        .unwrap();
    let (id, timeout) = rx.try_recv().unwrap();
    assert_eq!(id, 6);
    let remaining = timeout.unwrap();
    assert!(remaining > Duration::ZERO && remaining <= ttl - Duration::from_millis(20));
    for (reference, value) in [
        (source.remote_ref("parrot://budget-hub/echo").unwrap(), 8),
        (source.remote_ref("parrot://budget-target/echo").unwrap(), 9),
    ] {
        reference
            .deliver_with_hop_budget(Box::new(Work(value)), ttl)
            .await
            .unwrap();
        let (id, timeout) = tokio::time::timeout(ttl, rx.recv()).await.unwrap().unwrap();
        assert_eq!(id, value);
        let remaining = timeout.unwrap();
        assert!(remaining > Duration::ZERO && remaining <= ttl - Duration::from_millis(20));
    }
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
    assert_eq!(rx.try_recv().unwrap(), (3, None));
    for system in [&source, &target, &hub] {
        system.shutdown().await.unwrap();
    }
}
