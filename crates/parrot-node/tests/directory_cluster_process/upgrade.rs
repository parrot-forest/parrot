// SPDX-License-Identifier: AGPL-3.0-only
use super::*;
use parrot_remote::roles::directory::directory_command_digest;
use std::{fs, path::PathBuf};

const NAMES: [&str; 3] = ["upgrade-a.test", "upgrade-b.test", "upgrade-c.test"];
const WRITER: &str = "upgrade-client.test";
const CURRENT: &str = env!("CARGO_BIN_EXE_parrot-node");
const RPC: Duration = Duration::from_secs(4);

fn write(value: &str) -> DirCmd {
    DirCmd::Upsert {
        node: "worker".into(),
        endpoints: vec![format!("mem://{value}")],
    }
}

async fn start_group(binary: &Path, configs: &[PathBuf]) -> Vec<Child> {
    let mut nodes: Vec<_> = configs
        .iter()
        .map(|cfg| cluster::launch_binary(binary, cfg).spawn().unwrap())
        .collect();
    for child in &mut nodes {
        ready(child).await;
    }
    nodes
}

async fn stop_group(mut nodes: Vec<Child>) {
    for child in &nodes {
        assert!(Command::new("kill")
            .arg("-TERM")
            .arg(child.id().unwrap().to_string())
            .status()
            .await
            .unwrap()
            .success());
    }
    for child in &mut nodes {
        assert!(tokio::time::timeout(Duration::from_secs(30), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success());
    }
}

async fn connect(root: &Path) -> (Arc<RemoteActorSystem>, DirectoryClient) {
    let transport = RemoteActorSystem::new(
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
    transport.start().await.unwrap();
    let client = DirectoryClient::new(transport.clone(), "upgrade").unwrap();
    (transport, client)
}

async fn read_leader<'a>(
    client: &DirectoryClient,
    peers: &'a [NodeAddr],
    value: Option<(&str, u64)>,
) -> &'a NodeAddr {
    let query = DirQuery::Resolve {
        prefix_or_node: "worker".into(),
    };
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            for peer in peers {
                if let Ok(read) = client
                    .query_linearizable(peer, &query, Duration::from_secs(1))
                    .await
                {
                    match value {
                        Some((expected, version)) => {
                            let entry = read.entry.expect("missing committed worker");
                            assert_eq!(entry.endpoints, [format!("mem://{expected}")]);
                            assert_eq!(entry.version, version);
                        }
                        None => assert!(read.entry.is_none()),
                    }
                    return peer;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("no mTLS quorum read")
}

async fn verify_receipt(
    client: &DirectoryClient,
    peers: &[NodeAddr],
    id: &str,
    expected: &DirectoryRequestStatus,
) {
    let digest = directory_command_digest(&write(id)).unwrap();
    for peer in peers {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                match client.status(peer, id, digest, RPC).await {
                    Ok(
                        DirectoryRequestStatus::Unknown | DirectoryRequestStatus::Pending { .. },
                    )
                    | Err(_) => (),
                    Ok(status) => {
                        assert_eq!(&status, expected, "unexpected receipt on {peer:?}");
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("missing {id} receipt on {peer:?}"));
    }
}

fn copy_stopped(from: &Path, to: &Path) {
    for name in NAMES {
        let dest = to.join(name);
        fs::create_dir_all(&dest).unwrap();
        for entry in fs::read_dir(from.join(name)).unwrap() {
            let entry = entry.unwrap();
            assert!(entry.file_type().unwrap().is_file());
            let path = dest.join(entry.file_name());
            fs::copy(entry.path(), &path).unwrap();
            assert_eq!(fs::read(entry.path()).unwrap(), fs::read(path).unwrap());
        }
    }
}

async fn convert(config: &Path, expected: bool) {
    let output = tokio::time::timeout(
        Duration::from_secs(30),
        Command::new(env!("CARGO_BIN_EXE_parrot-membership"))
            .arg("migrate")
            .arg(config)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()["converted"],
        expected
    );
}

async fn run_prior_client(
    binary: &Path,
    root: &Path,
    phase: &str,
    leader: &NodeAddr,
    original: &DirectoryRequestStatus,
    committed: &DirectoryRequestStatus,
) -> DirectoryRequestStatus {
    let output = tokio::time::timeout(
        Duration::from_secs(75),
        Command::new(binary)
            .arg(root)
            .arg(phase)
            .arg(&leader.node_id)
            .arg(leader.addr.to_string())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(output.status.success(), "{output:?}");
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["phase"], phase);
    assert_eq!(report["id"], format!("prior-{phase}"));
    assert_eq!(report["original"], serde_json::to_value(original).unwrap());
    assert_eq!(
        report["committed"],
        serde_json::to_value(committed).unwrap()
    );
    let written = serde_json::from_value(report["written"].clone()).unwrap();
    assert!(matches!(
        written,
        DirectoryRequestStatus::Applied { revision: 3, .. }
    ));
    written
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stopped_group_migrates_and_restores_over_mtls() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let prior = std::env::var_os("PARROT_DIRECTORY_PRIOR_NODE").map(PathBuf::from);
    let prior_client = std::env::var_os("PARROT_DIRECTORY_PRIOR_CLIENT").map(PathBuf::from);
    let old = prior.as_deref().unwrap_or(Path::new(CURRENT));
    certificates(root, &NAMES, WRITER);
    let reserved = cluster_ports();
    let ports: Vec<_> = reserved
        .iter()
        .map(|s| s.as_ref().unwrap().local_addr().unwrap())
        .collect();
    let peers: Vec<_> = (0..3).map(|i| NodeAddr::tcp(NAMES[i], ports[i])).collect();
    let live = root.join("live");
    let backup = root.join("backup");
    let mut fixed = Vec::new();
    let mut upgraded = Vec::new();
    for (i, name) in NAMES.iter().enumerate() {
        let data = live.join(name);
        fs::create_dir_all(&data).unwrap();
        let routes: Vec<_> = (0..3)
            .filter(|j| *j != i)
            .map(|j| format!("tcp://{}@{}", NAMES[j], ports[j]))
            .collect();
        let config = format!("[remote.node]\nnode_id={name:?}\nbind={:?}\ntopology_role='directory'\n\
            [remote.security]\nmode='mtls'\ncert_path={:?}\nkey_path={:?}\nca_path={:?}\nadmin_nodes=[{WRITER:?}]\n\
            [remote.directory]\ngroup='upgrade'\nstorage_dir={data:?}\npeers={routes:?}\n\
            election_ms={}\nheartbeat_ms=80\nrpc_timeout_ms=1500\n",
            ports[i].to_string(), root.join(format!("{name}.pem")), root.join(format!("{name}.key")),
            root.join("ca.pem"), 650 + i*500);
        fixed.push(root.join(format!("fixed-{i}.toml")));
        upgraded.push(root.join(format!("upgraded-{i}.toml")));
        fs::write(&fixed[i], &config).unwrap();
        fs::write(&upgraded[i], format!("{config}initial_voters={NAMES:?}\n")).unwrap();
    }
    drop(reserved);
    let nodes = start_group(old, &fixed).await;
    let (transport, client) = connect(root).await;
    let leader = read_leader(&client, &peers, None).await;
    let original = client
        .submit_and_wait(leader, "before", &write("before"), RPC)
        .await
        .unwrap();
    assert!(matches!(
        original,
        DirectoryRequestStatus::Applied { revision: 1, .. }
    ));
    verify_receipt(&client, &peers, "before", &original).await;
    read_leader(&client, &peers, Some(("before", 1))).await;
    transport.shutdown().await.unwrap();
    stop_group(nodes).await;
    copy_stopped(&live, &backup);
    for config in &upgraded {
        convert(config, true).await;
        convert(config, false).await;
    }
    // Keep the converted group offline and restore every voter before resuming writes.
    let converted = root.join("converted");
    fs::rename(&live, &converted).unwrap();
    copy_stopped(&backup, &live);
    let mut events = Vec::new();
    for (id, binary, configs) in [
        ("rollback", old, &fixed),
        ("upgrade", Path::new(CURRENT), &upgraded),
    ] {
        if id == "upgrade" {
            fs::rename(&live, root.join("rolled-back")).unwrap();
            fs::rename(&converted, &live).unwrap();
        }
        let nodes = start_group(binary, configs).await;
        let (transport, client) = connect(root).await;
        let leader = read_leader(&client, &peers, Some(("before", 1))).await;
        verify_receipt(&client, &peers, "before", &original).await;
        assert_eq!(
            client
                .submit_and_wait(leader, "before", &write("before"), RPC)
                .await
                .unwrap(),
            original
        );
        assert_eq!(
            client
                .submit(leader, "before", &write(id), RPC)
                .await
                .unwrap(),
            DirectoryRequestStatus::Conflict
        );
        let receipt = client
            .submit_and_wait(leader, id, &write(id), RPC)
            .await
            .unwrap();
        assert!(matches!(
            receipt,
            DirectoryRequestStatus::Applied { revision: 2, .. }
        ));
        verify_receipt(&client, &peers, id, &receipt).await;
        transport.shutdown().await.unwrap();
        stop_group(nodes).await;

        let nodes = start_group(binary, configs).await;
        let (transport, client) = connect(root).await;
        let leader = read_leader(&client, &peers, Some((id, 2))).await;
        verify_receipt(&client, &peers, "before", &original).await;
        verify_receipt(&client, &peers, id, &receipt).await;
        transport.shutdown().await.unwrap();
        // The historical client reconnects under the same authenticated identity.
        let historical = if let Some(path) = prior_client.as_deref() {
            Some(run_prior_client(path, root, id, leader, &original, &receipt).await)
        } else {
            None
        };
        stop_group(nodes).await;
        if let Some(written) = &historical {
            let nodes = start_group(binary, configs).await;
            let (transport, client) = connect(root).await;
            let key = format!("prior-{id}");
            let leader = read_leader(&client, &peers, Some((&key, 3))).await;
            verify_receipt(&client, &peers, "before", &original).await;
            verify_receipt(&client, &peers, id, &receipt).await;
            verify_receipt(&client, &peers, &key, written).await;
            assert_eq!(
                &client
                    .submit_and_wait(leader, &key, &write(&key), RPC)
                    .await
                    .unwrap(),
                written
            );
            assert_eq!(
                client.submit(leader, &key, &write(id), RPC).await.unwrap(),
                DirectoryRequestStatus::Conflict
            );
            read_leader(&client, &peers, Some((&key, 3))).await;
            transport.shutdown().await.unwrap();
            stop_group(nodes).await;
        }
        events.push(serde_json::json!({
            "phase": id, "voters": peers.len(), "original": original, "committed": receipt,
            "historical_client": historical,
        }));
    }
    if let Some(path) = std::env::var_os("PARROT_DIRECTORY_UPGRADE_RECEIPT") {
        assert!(
            prior.is_some() && prior_client.is_some(),
            "historical server and client required for release evidence"
        );
        serde_json::to_writer(fs::File::create_new(path).unwrap(), &events).unwrap();
    }
}
