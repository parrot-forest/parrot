// SPDX-License-Identifier: AGPL-3.0-only
//! Real mTLS controller requests and a direct business-state oracle.
#![cfg(unix)]
use parrot_node::{configuration::NodeSettings, runtime::RunningNode, NInc, NTotal};
use serde_json::Value;
use std::{fs, path::Path, time::Duration};

const SPEC: &str = r#"name = "journal-contract"
version = "2.0.0"
[[components]]
name = "base"
engine = "parrot"
artifact = { Props = { factory = "deploy.counter" } }
[[components]]
name = "tail"
engine = "parrot"
deps = ["base"]
artifact = { Props = { factory = "deploy.counter" } }
"#;

async fn start(dir: &Path) -> RunningNode {
    let mut params = rcgen::CertificateParams::default();
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let key = rcgen::KeyPair::generate().unwrap();
    fs::write(dir.join("ca.pem"), params.self_signed(&key).unwrap().pem()).unwrap();
    let issuer = rcgen::Issuer::new(params, key);
    let config = |name: &str, peers: &str| {
        let mut params = rcgen::CertificateParams::new(vec![name.into()]).unwrap();
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, name);
        let key = rcgen::KeyPair::generate().unwrap();
        fs::write(
            dir.join(format!("{name}.crt")),
            params.signed_by(&key, &issuer).unwrap().pem(),
        )
        .unwrap();
        fs::write(dir.join(format!("{name}.key")), key.serialize_pem()).unwrap();
        format!(
            r#"
[remote.node]
node_id="{name}"
scheme="tcp"
bind="127.0.0.1:0"
{peers}
[remote.security]
mode="mtls"
cert_path="{base}/{name}.crt"
key_path="{base}/{name}.key"
ca_path="{base}/ca.pem"
"#,
            base = dir.display()
        )
    };
    let host = dir.join("host.toml");
    fs::write(&host, config("host.test", "")).unwrap();
    let settings = NodeSettings::from_environment(|key| match key {
        "PARROT_CONFIG" => Some(host.clone().into_os_string()),
        "PARROT_ACTORS" => Some("".into()),
        "PARROT_ADMIN_NODES" => Some("deploy.test".into()),
        _ => None,
    })
    .unwrap();
    let node = RunningNode::start(&settings).await.unwrap();
    let addr = node.remote.local_addr().unwrap();
    fs::write(
        dir.join("controller.toml"),
        config("deploy.test", &format!("seeds=['tcp://host.test@{addr}']")),
    )
    .unwrap();
    fs::write(
        dir.join("nodes.toml"),
        "['host.test']\nengine='parrot'\nrole='primary'\nrealm=''\nlabels=[]\n",
    )
    .unwrap();
    fs::write(dir.join("app.toml"), SPEC).unwrap();
    node
}

fn arguments(dir: &Path, command: &str, journal: &str) -> Vec<std::ffi::OsString> {
    let mut args = vec![std::ffi::OsString::from(command)];
    for (flag, name) in [
        ("--config", "controller.toml"),
        ("--inventory", "nodes.toml"),
        ("--manifest", "app.toml"),
    ] {
        args.push(flag.into());
        args.push(dir.join(name).into_os_string());
    }
    if command != "deploy" {
        args.push("--journal".into());
        args.push(dir.join(journal).into_os_string());
    }
    args
}

async fn run(dir: &Path, command: &str, journal: &str) -> Result<(), String> {
    let args = arguments(dir, command, journal);
    if let Some(binary) = std::env::var_os("PARROT_TEST_APP_BINARY") {
        let result = tokio::time::timeout(
            Duration::from_secs(45),
            tokio::process::Command::new(binary)
                .args(args)
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        if result.status.success() {
            let expected = match command {
                "stage" => "staged candidate",
                "activate" => "activated candidate",
                "retire" => "confirmed retirement for",
                "deploy" => "confirmed desired components for",
                _ => unreachable!(),
            };
            let stdout = String::from_utf8(result.stdout).unwrap();
            let receipt = format!("{expected} journal-contract 2.0.0");
            assert_eq!(stdout.lines().last(), Some(receipt.as_str()), "{stdout}");
            return Ok(());
        }
        assert_eq!(result.status.code(), Some(1));
        assert!(result.stdout.is_empty(), "{result:?}");
        return Err(String::from_utf8(result.stderr).unwrap());
    }
    parrot_app::cli::execute(args)
        .await
        .map_err(|e| e.to_string())
}
async fn bump(node: &RunningNode, name: &str, amount: u64) -> u64 {
    node.thread
        .get_actor_ref(name)
        .unwrap()
        .send(Box::new(NInc(amount)))
        .await
        .unwrap()
        .downcast::<NTotal>()
        .unwrap()
        .0
}

enum Fault {
    ClosedOutput,
    Mirror,
    UnconfirmedActivation,
    MismatchedSequence,
    ForeignAttempt,
    Duplicate,
    Missing,
    PartialPool,
}

async fn closed_output(root: &Path, node: &RunningNode) {
    let binary = std::env::var_os("PARROT_TEST_APP_BINARY").expect("build parrot-app first");
    for verb in ["stage", "activate", "retire", "deploy"] {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let child = tokio::process::Command::new(&binary)
            .args(arguments(root, verb, "live"))
            .stdout(writer)
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let output = tokio::time::timeout(Duration::from_secs(45), child.wait_with_output())
            .await
            .unwrap()
            .unwrap();
        let error = String::from_utf8(output.stderr).unwrap();
        assert_eq!(output.status.code(), Some(1), "{verb}: {error}");
        assert!(
            error.contains("[app] deployment output") && !error.contains("panicked"),
            "{verb}: {error}"
        );
        let journal = root.join("live/stage.json");
        let record: Value = serde_json::from_slice(&fs::read(&journal).unwrap()).unwrap();
        assert_eq!(record["generations"].as_object().unwrap().len(), 2);
        match verb {
            "stage" | "activate" => {
                let before = if verb == "stage" { 0 } else { 10 };
                assert_eq!(bump(node, "/user/base", 7).await, before + 7);
                run(root, verb, "live").await.unwrap();
                assert_eq!(bump(node, "/user/base", 3).await, before + 10);
                let after: Value = serde_json::from_slice(&fs::read(&journal).unwrap()).unwrap();
                assert_eq!(after["attempt"], record["attempt"]);
                assert_eq!(after["generations"], record["generations"]);
            }
            "retire" => {
                run(root, verb, "live").await.unwrap();
                for path in ["/user/base", "/user/tail"] {
                    assert!(node.thread.get_actor_ref(path).is_none());
                }
            }
            "deploy" => {
                run(root, verb, "live").await.unwrap();
                assert_eq!(bump(node, "/user/base", 13).await, 13);
                assert_eq!(bump(node, "/user/tail", 17).await, 17);
            }
            _ => unreachable!(),
        }
    }
}

async fn stop_member(root: &Path, node: &RunningNode, member: &str) {
    use parrot_remote::{NodeAddr, RemoteActorSystem, RemoteConfig};
    struct Empty;
    #[async_trait::async_trait]
    impl parrot_remote::LocalLookup for Empty {
        async fn lookup(&self, _: &str) -> Option<parrot_api::types::BoxedActorRef> {
            None
        }
    }
    let credentials = parrot_remote::tls::TlsConfig {
        cert_pem: fs::read(root.join("deploy.test.crt")).unwrap(),
        key_pem: fs::read(root.join("deploy.test.key")).unwrap(),
        ca_pem: fs::read(root.join("ca.pem")).unwrap(),
    };
    let controller = RemoteActorSystem::new(
        RemoteConfig::tcp("deploy.test", None).with_mtls(credentials, []),
        std::sync::Arc::new(Empty),
    )
    .unwrap();
    controller.start().await.unwrap();
    controller
        .connect(&NodeAddr::tcp(
            "host.test",
            node.remote.local_addr().unwrap(),
        ))
        .await
        .unwrap();
    controller
        .stop_component("host.test", member)
        .await
        .unwrap();
    controller.shutdown().await.unwrap();
    assert!(node.thread.get_actor_ref(member).is_none());
}

async fn check(fault: Fault) {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let node = start(root).await;
    let pool = matches!(fault, Fault::PartialPool);
    let mut base = String::from("/user/base");
    let mut stopped = None;
    if pool {
        let mut spec = parrot_app::AppManifest::from_toml(SPEC).unwrap();
        spec.components[0].instances = parrot_app::InstancePolicy::Pool(2);
        let paths = spec.components[0].instance_paths().unwrap();
        base = paths[0].clone();
        stopped = Some(paths[1].clone());
        fs::write(root.join("app.toml"), spec.to_toml().unwrap()).unwrap();
    }
    for name in ["old", "live", "bad"] {
        fs::create_dir(root.join(name)).unwrap();
    }
    if matches!(fault, Fault::ClosedOutput) {
        closed_output(root, &node).await;
        node.shutdown().await.unwrap();
        return;
    }
    if matches!(fault, Fault::Mirror) {
        let spec = format!("{SPEC}\n[[mirrors]]\nsource='base'\nshadow='tail'\n");
        fs::write(root.join("app.toml"), spec).unwrap();
        let error = run(root, "stage", "bad").await.unwrap_err();
        assert!(error.contains("cluster mirror reconciliation"), "{error}");
        assert!(
            fs::read_dir(root.join("bad")).unwrap().next().is_none(),
            "unsupported manifest created journal files"
        );
        assert!(node.thread.get_actor_ref(&base).is_none());
        assert!(node.thread.get_actor_ref("/user/tail").is_none());
        fs::write(root.join("app.toml"), SPEC).unwrap();
        run(root, "stage", "bad").await.unwrap();
        assert_eq!(bump(&node, &base, 7).await, 7);
        run(root, "retire", "bad").await.unwrap();
        node.shutdown().await.unwrap();
        return;
    }
    run(root, "stage", "old").await.unwrap();
    run(root, "retire", "old").await.unwrap();
    if matches!(fault, Fault::UnconfirmedActivation) {
        let mut damaged: Value =
            serde_json::from_slice(&fs::read(root.join("old/stage.json")).unwrap()).unwrap();
        damaged["generations"] = Value::Null;
        damaged["activation_sequence"] = 1.into();
        let path = root.join("bad/stage.json");
        let bytes = serde_json::to_vec_pretty(&damaged).unwrap();
        fs::write(&path, &bytes).unwrap();
        let result = run(root, "stage", "bad").await;
        assert!(
            node.thread.get_actor_ref(&base).is_none(),
            "recreated retired base"
        );
        assert!(node.thread.get_actor_ref("/user/tail").is_none());
        assert_eq!(fs::read(path).unwrap(), bytes);
        let error = result.unwrap_err();
        assert!(error.contains("unconfirmed candidate"), "{error}");
        node.shutdown().await.unwrap();
        return;
    }
    run(root, "stage", "live").await.unwrap();
    let old: Value =
        serde_json::from_slice(&fs::read(root.join("old/stage.json")).unwrap()).unwrap();
    let bytes = fs::read(root.join("live/stage.json")).unwrap();
    let mut live: Value = serde_json::from_slice(&bytes).unwrap();
    assert_ne!(old["attempt"], live["attempt"]);
    for name in ["base", "tail"] {
        assert_ne!(old["generations"][name], live["generations"][name]);
    }
    if let Some(member) = stopped.as_deref() {
        assert_eq!(bump(&node, member, 9).await, 9);
        stop_member(root, &node, member).await;
    }
    assert_eq!(bump(&node, &base, 17).await, 17);
    assert_eq!(bump(&node, "/user/tail", 31).await, 31);
    let (command, expected, corrupt) = match fault {
        Fault::Mirror | Fault::UnconfirmedActivation | Fault::ClosedOutput => unreachable!(),
        Fault::MismatchedSequence => {
            let mut id = [9u8; 16];
            id[..8].copy_from_slice(&1u64.to_be_bytes());
            live["activation_sequence"] = 2.into();
            live["activation"] = serde_json::json!({
                "id": id, "digest": vec![3u8; 32], "sources": ["base"]
            });
            ("stage", "activation sequence", live.to_string())
        }
        Fault::ForeignAttempt | Fault::PartialPool => {
            live["attempt"] = old["attempt"].clone();
            ("retire", "attempt", live.to_string())
        }
        Fault::Duplicate => {
            let replacement = format!(
                r#""generations":{{"b\u0061se":{},"#,
                old["generations"]["base"]
            );
            let ambiguous = live
                .to_string()
                .replacen(r#""generations":{"#, &replacement, 1);
            assert_ne!(ambiguous, live.to_string());
            ("retire", "duplicate", ambiguous)
        }
        Fault::Missing => {
            live.as_object_mut().unwrap().remove("generations").unwrap();
            ("stage", "generations", live.to_string())
        }
    };
    let path = root.join("bad/stage.json");
    fs::write(&path, &corrupt).unwrap();
    let result = run(root, command, "bad").await;
    let present = |name: &str| node.thread.get_actor_ref(name).is_some();
    assert!(
        result.is_err(),
        "bad {command} accepted; base={} tail={}",
        present(&base),
        present("/user/tail")
    );
    assert!(
        result.as_ref().unwrap_err().contains(expected),
        "{result:?}"
    );
    assert_eq!(fs::read_to_string(&path).unwrap(), corrupt);
    assert_eq!(bump(&node, &base, 3).await, 20);
    assert_eq!(bump(&node, "/user/tail", 5).await, 36);
    assert_eq!(fs::read(root.join("live/stage.json")).unwrap(), bytes);
    run(root, "retire", "live").await.unwrap();
    run(root, "retire", "live").await.unwrap();
    assert!(!present(&base) && !present("/user/tail"));
    if let Some(member) = stopped {
        assert!(!present(&member));
    }
    node.shutdown().await.unwrap();
}

// RunningNode owns process-wide state, so each scenario needs a fresh process.
fn isolated(case: &str, fault: Fault) {
    const CHILD: &str = "PARROT_DEPLOY_JOURNAL_CASE";
    if std::env::var(CHILD).as_deref() == Ok(case) {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(3)
            .build()
            .unwrap()
            .block_on(check(fault));
        println!("journal verified {case}");
        return;
    }
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    if matches!(fault, Fault::ClosedOutput) {
        command.arg("--ignored");
    }
    let result = command
        .args(["--exact", case, "--nocapture", "--color=never"])
        .env(CHILD, case)
        .output()
        .unwrap();
    let log = String::from_utf8(result.stdout).unwrap();
    assert!(
        result.status.success()
            && log
                .lines()
                .any(|line| line == format!("journal verified {case}"))
            && log.contains("1 passed; 0 failed; 0 ignored;"),
        "{log}\n{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[test]
#[ignore = "requires a separately built PARROT_TEST_APP_BINARY with parrot-app/host"]
fn deployment_receipt_failure_is_recoverable() {
    isolated(
        "deployment_receipt_failure_is_recoverable",
        Fault::ClosedOutput,
    );
}

#[test]
fn unsupported_mirror_leaves_stage_directory_reusable() {
    isolated(
        "unsupported_mirror_leaves_stage_directory_reusable",
        Fault::Mirror,
    );
}

#[test]
fn pending_stage_with_an_activation_cannot_recreate_retired_components() {
    isolated(
        "pending_stage_with_an_activation_cannot_recreate_retired_components",
        Fault::UnconfirmedActivation,
    );
}

#[test]
fn staging_rejects_inconsistent_activation_sequence() {
    isolated(
        "staging_rejects_inconsistent_activation_sequence",
        Fault::MismatchedSequence,
    );
}

#[test]
fn retirement_resumes_only_the_original_partial_pool() {
    isolated(
        "retirement_resumes_only_the_original_partial_pool",
        Fault::PartialPool,
    );
}

#[test]
fn retirement_rejects_generations_from_a_different_attempt() {
    isolated(
        "retirement_rejects_generations_from_a_different_attempt",
        Fault::ForeignAttempt,
    );
}
#[test]
fn retirement_rejects_escaped_duplicate_generation() {
    isolated(
        "retirement_rejects_escaped_duplicate_generation",
        Fault::Duplicate,
    );
}
#[test]
fn staging_does_not_recreate_a_missing_confirmation_field() {
    isolated(
        "staging_does_not_recreate_a_missing_confirmation_field",
        Fault::Missing,
    );
}
