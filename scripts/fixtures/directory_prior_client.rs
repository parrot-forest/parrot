// SPDX-License-Identifier: AGPL-3.0-only
//! Compiled only inside the verified historical workspace.
use parrot_remote::{
    roles::directory::{
        client::DirectoryClient, directory_command_digest, DirCmd, DirQuery,
        DirectoryRequestStatus as Status,
    },
    tls::TlsConfig,
    LocalLookup, NodeAddr, RemoteActorSystem, RemoteConfig,
};
use std::{env, fs, path::Path, sync::Arc, time::Duration};

const WRITER: &str = "upgrade-client.test";
const RPC: Duration = Duration::from_secs(4);

struct Empty;
#[async_trait::async_trait]
impl LocalLookup for Empty {
    async fn lookup(&self, _: &str) -> Option<parrot_api::types::BoxedActorRef> {
        None
    }
}

fn command(value: &str) -> DirCmd {
    DirCmd::Upsert {
        node: "worker".into(),
        endpoints: vec![format!("mem://{value}")],
    }
}

async fn read(client: &DirectoryClient, peer: &NodeAddr, value: &str, version: u64) {
    let query = DirQuery::Resolve {
        prefix_or_node: "worker".into(),
    };
    let entry = client
        .query_linearizable(peer, &query, RPC)
        .await
        .unwrap()
        .entry
        .unwrap();
    assert_eq!(entry.endpoints, [format!("mem://{value}")]);
    assert_eq!(entry.version, version);
}

async fn replay(client: &DirectoryClient, peer: &NodeAddr, id: &str, revision: u64) -> Status {
    let cmd = command(id);
    let receipt = client
        .status(peer, id, directory_command_digest(&cmd).unwrap(), RPC)
        .await
        .unwrap();
    assert!(
        matches!(&receipt, Status::Applied { revision: r, .. } if *r == revision),
        "{receipt:?}"
    );
    assert_eq!(
        client.submit_and_wait(peer, id, &cmd, RPC).await.unwrap(),
        receipt
    );
    assert_eq!(
        client
            .submit(peer, id, &command("conflicting"), RPC)
            .await
            .unwrap(),
        Status::Conflict
    );
    receipt
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    let args: Vec<_> = env::args_os().collect();
    assert_eq!(args.len(), 5);
    let root = Path::new(&args[1]);
    let phase = args[2].to_str().unwrap();
    assert!(matches!(phase, "rollback" | "upgrade"));
    let leader = NodeAddr::tcp(
        args[3].to_str().unwrap(),
        args[4].to_str().unwrap().parse().unwrap(),
    );
    let remote = RemoteActorSystem::new(
        RemoteConfig::tcp(WRITER, None).with_mtls(
            TlsConfig {
                ca_pem: fs::read(root.join("ca.pem")).unwrap(),
                key_pem: fs::read(root.join(format!("{WRITER}.key"))).unwrap(),
                cert_pem: fs::read(root.join(format!("{WRITER}.pem"))).unwrap(),
            },
            [],
        ),
        Arc::new(Empty),
    )
    .unwrap();
    remote.start().await.unwrap();
    let client = DirectoryClient::new(remote.clone(), "upgrade").unwrap();
    read(&client, &leader, phase, 2).await;
    let original = replay(&client, &leader, "before", 1).await;
    let committed = replay(&client, &leader, phase, 2).await;
    read(&client, &leader, phase, 2).await;
    let id = format!("prior-{phase}");
    let written = client
        .submit_and_wait(&leader, &id, &command(&id), RPC)
        .await
        .unwrap();
    assert_eq!(replay(&client, &leader, &id, 3).await, written);
    read(&client, &leader, &id, 3).await;
    remote.shutdown().await.unwrap();
    println!(
        "{}",
        serde_json::json!({
            "phase": phase, "original": original, "committed": committed,
            "id": id, "written": written,
        })
    );
}
