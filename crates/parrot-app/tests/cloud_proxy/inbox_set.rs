// SPDX-License-Identifier: AGPL-3.0-only
use super::rollback::{legacy_counter_runner, send, success};
use super::*;
#[path = "inbox_set_documents.rs"]
mod documents;
use parrot_remote::durable::OutboxConfig;
use std::{
    collections::BTreeMap, io::Write, os::fd::OwnedFd, os::unix::net::UnixStream, path::Path,
};

async fn cli(
    dir: &Scratch,
    bin: &Path,
    manifest: &AppManifest,
    command: &str,
    flags: &[&str],
) -> std::process::Output {
    let mut cmd = command_for(dir, bin, manifest, command, flags);
    tokio::time::timeout(Duration::from_secs(15), cmd.output())
        .await
        .unwrap()
        .unwrap()
}

fn command_for(
    dir: &Scratch,
    bin: &Path,
    manifest: &AppManifest,
    command: &str,
    flags: &[&str],
) -> tokio::process::Command {
    std::fs::write(dir.0.join("transfer.toml"), manifest.to_toml().unwrap()).unwrap();
    let mut cmd = tokio::process::Command::new(bin);
    for (key, _) in std::env::vars_os().filter(|(k, _)| k.to_string_lossy().starts_with("PARROT_"))
    {
        cmd.env_remove(key);
    }
    cmd.current_dir(&dir.0)
        .kill_on_drop(true)
        .args([command, "--manifest", "transfer.toml"])
        .args(flags);
    cmd
}

#[tokio::test]
async fn unpublished_members_must_still_match_the_staged_transfer() {
    let bin = Path::new(env!("CARGO_BIN_EXE_parrot-app"));
    staged_members(bin, bin, false).await;
    if let Some(old) = std::env::var_os("PARROT_TEST_V1_STAGE_RUNNER") {
        staged_members(Path::new(&old), bin, true).await;
        println!("v1 stage proof retained through publication");
    }
}

async fn staged_members(writer: &Path, bin: &Path, legacy: bool) {
    let dir = Scratch::new();
    let command = "migrate-inbox-set";
    let dest = tempfile::tempdir().unwrap();
    let root = dest.path().canonicalize().unwrap();
    let cohort = uuid::Uuid::new_v4().to_string();
    let node = "warehouse.test";
    let mut manifest = inbox_manifest(&dir, "parrot.counter.v1");
    let mut ledger = manifest.components[0].clone();
    ledger.name = "ledger".into();
    manifest.components.push(ledger);
    for spec in &mut manifest.components {
        spec.config.as_mut().unwrap().insert(
            "directory".into(),
            root.join("live").join(&spec.name).to_str().unwrap().into(),
        );
    }
    provision(&dir, &mut manifest, node, pki::Pki::new().node(node));
    let flags = ["--directory", root.to_str().unwrap(), "--cohort", &cohort];
    let invoke = |runner: &Path, extra: &[&str]| {
        let mut cmd = command_for(&dir, runner, &manifest, command, &flags);
        cmd.args(extra);
        async move {
            tokio::time::timeout(Duration::from_secs(15), cmd.output())
                .await
                .unwrap()
                .unwrap()
        }
    };
    let request = |extra: &[&str]| invoke(bin, extra);
    let prepared = success(invoke(writer, &["--prepare"]).await);
    let tickets: BTreeMap<String, uuid::Uuid> =
        serde_json::from_str(prepared.trim().strip_prefix("tickets ").unwrap()).unwrap();
    assert_eq!(tickets.len(), 2);
    let mut transfers = BTreeMap::new();
    for (name, ticket) in tickets {
        let path = format!("/user/{name}");
        let source = dir.0.join(&name);
        let mut inbox = InboxHandler::named("parrot.counter.v1")
            .unwrap()
            .open(&source, node, &path)
            .await
            .unwrap();
        inbox.close().await.unwrap();
        let (snapshot, receipt) = parrot_remote::durable::inbox_transfer::seal(
            &source,
            ticket,
            node,
            &path,
            Default::default(),
        )
        .unwrap();
        transfers.insert(
            name,
            serde_json::json!({"snapshot":snapshot,"receipt":receipt}),
        );
    }
    let input = dir.0.join("transfers.json");
    std::fs::write(&input, serde_json::to_vec(&transfers).unwrap()).unwrap();
    let staged = success(invoke(writer, &["--stage", "transfers.json"]).await);
    let group: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.join("group.json")).unwrap()).unwrap();
    assert_eq!(group.get("staged_digest").is_none(), legacy);
    let proof = staged.trim().strip_prefix("staged ").unwrap();
    let publish = ["--publish", proof];
    std::fs::remove_file(input).unwrap();
    for transfer in transfers.values() {
        std::fs::remove_file(transfer["snapshot"].as_str().unwrap()).unwrap();
    }
    let member = root.join("members/orders");
    let lock = std::fs::File::open(member.join(".parrot-inbox.lock")).unwrap();
    lock.try_lock().unwrap();
    let busy = request(&publish).await;
    assert_eq!(busy.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&busy.stderr).contains("owner lock"),
        "{busy:?}"
    );
    drop(lock);
    for (file, replacement) in [
        ("inbox.state", None),
        ("inbox.state", Some(b"corrupt".as_slice())),
        ("inbox.received", Some(b"wrong receipt".as_slice())),
        (".parrot-inbox.lock", Some(b"not committed".as_slice())),
    ] {
        let path = member.join(file);
        let bytes = std::fs::read(&path).unwrap();
        match replacement {
            Some(data) => std::fs::write(&path, data).unwrap(),
            None => std::fs::remove_file(&path).unwrap(),
        }
        for action in [publish.as_slice(), &["--stage-proof"]] {
            let refused = request(action).await;
            assert_eq!(
                refused.status.code(),
                Some(1),
                "{file} {action:?}: {refused:?}"
            );
            assert!(
                String::from_utf8_lossy(&refused.stderr).contains("orders"),
                "{refused:?}"
            );
            assert!(refused.stdout.is_empty());
            assert_eq!(
                std::fs::read_link(root.join("live")).unwrap(),
                Path::new("group.lock")
            );
        }
        std::fs::write(path, bytes).unwrap();
    }
    if !legacy {
        // Another valid snapshot has the same node, path, revision and schema.
        let other = dir.0.join("alternate");
        let mut alternate = parrot_remote::durable::TransactionalInbox::open(
            &other,
            node,
            "/user/orders",
            bytes::Bytes::copy_from_slice(&999u64.to_le_bytes()),
            Default::default(),
            |_, _| unreachable!(),
        )
        .await
        .unwrap();
        alternate.close().await.unwrap();
        let state = member.join("inbox.state");
        let original = std::fs::read(&state).unwrap();
        std::fs::copy(other.join("inbox.state"), &state).unwrap();
        for action in [publish.as_slice(), &["--stage-proof"]] {
            let refused = request(action).await;
            assert_eq!(refused.status.code(), Some(1), "{refused:?}");
            assert!(
                String::from_utf8_lossy(&refused.stderr).contains("snapshot digest mismatch"),
                "{refused:?}"
            );
            assert!(!root.join("live/ledger").exists());
        }
        std::fs::write(state, original).unwrap();
    }
    assert_eq!(success(request(&["--stage-proof"]).await), staged);
    let published = success(request(&publish).await);
    assert_eq!(published.trim(), format!("published {proof}"));
    let mut live = Vec::new();
    for name in ["ledger", "orders"] {
        let inbox = InboxHandler::named("parrot.counter.v1")
            .unwrap()
            .open(
                &root.join("live").join(name),
                node,
                &format!("/user/{name}"),
            )
            .await
            .unwrap();
        assert_eq!(inbox.handle().snapshot().state.as_ref(), 0u64.to_le_bytes());
        live.push(inbox);
    }
    // Replay must not require an exclusive inbox lock after publication.
    assert_eq!(success(request(&publish).await), published);
    assert_eq!(success(request(&["--stage-proof"]).await), staged);
    for mut inbox in live {
        inbox.close().await.unwrap();
    }
}

#[tokio::test]
async fn interrupted_receive_rechecks_each_private_member_before_publication() {
    resume_interrupted_group("--receive").await;
}

#[tokio::test]
async fn interrupted_stage_rechecks_each_private_member_before_issuing_proof() {
    resume_interrupted_group("--stage").await;
}

#[tokio::test]
async fn interrupted_sealed_stage_rechecks_members_with_committed_receipts() {
    resume_interrupted_group("--stage-sealed").await;
}

fn increment(name: &str, sequence: u64, amount: u64) -> parrot_remote::durable::DurableEnvelope {
    parrot_remote::durable::DurableEnvelope {
        source: "writer".into(),
        session: "session".into(),
        sequence,
        receiver: "warehouse.test".into(),
        path: format!("/user/{name}"),
        type_key: "bin:deploy::NInc#v1".into(),
        payload: parrot_api::message::serde_remote_serialize(&amount)
            .unwrap()
            .into(),
    }
}

async fn seed_counter(dir: &Path, name: &str, amount: u64) {
    let mut inbox = InboxHandler::named("parrot.counter.v1")
        .unwrap()
        .open(dir, "warehouse.test", &format!("/user/{name}"))
        .await
        .unwrap();
    inbox
        .handle()
        .apply(increment(name, 1, amount))
        .await
        .unwrap();
    let snap = inbox.handle().snapshot();
    assert_eq!((snap.revision, snap.streams), (1, 1));
    assert_eq!(snap.state.as_ref(), amount.to_le_bytes());
    inbox.close().await.unwrap();
}

async fn resume_interrupted_group(action: &str) {
    let coordinated = action != "--receive";
    let dir = Scratch::new();
    let bin = Path::new(env!("CARGO_BIN_EXE_parrot-app"));
    let dest = tempfile::tempdir().unwrap();
    let root = dest.path().canonicalize().unwrap();
    let mut manifest = inbox_manifest(&dir, "parrot.counter.v1");
    let mut ledger = manifest.components[0].clone();
    ledger.name = "ledger".into();
    manifest.components.push(ledger);
    for spec in &mut manifest.components {
        spec.config.as_mut().unwrap().insert(
            "directory".into(),
            root.join("live").join(&spec.name).to_str().unwrap().into(),
        );
    }
    provision(
        &dir,
        &mut manifest,
        "warehouse.test",
        pki::Pki::new().node("warehouse.test"),
    );
    let cohort = uuid::Uuid::new_v4().to_string();
    let mut flags = vec!["--directory", root.to_str().unwrap()];
    if coordinated {
        flags.extend(["--cohort", &cohort]);
    }
    let request = |extra: &[&str]| {
        let mut cmd = command_for(&dir, bin, &manifest, "migrate-inbox-set", &flags);
        if extra.first() == Some(&"--stage-sealed") {
            cmd.stdin(std::fs::File::open(dir.0.join("receipts.json")).unwrap());
        }
        cmd.args(extra);
        async move {
            tokio::time::timeout(Duration::from_secs(15), cmd.output())
                .await
                .unwrap()
                .unwrap()
        }
    };
    let prepared = success(request(&["--prepare"]).await);
    let tickets: BTreeMap<String, uuid::Uuid> =
        serde_json::from_str(prepared.trim().strip_prefix("tickets ").unwrap()).unwrap();
    let mut transfers = BTreeMap::new();
    for (name, amount) in [("ledger", 17), ("orders", 31)] {
        let source = dir.0.join(name);
        seed_counter(&source, name, amount).await;
        let (snapshot, receipt) = parrot_remote::durable::inbox_transfer::seal(
            &source,
            tickets[name],
            "warehouse.test",
            &format!("/user/{name}"),
            Default::default(),
        )
        .unwrap();
        transfers.insert(
            name,
            serde_json::json!({"snapshot":snapshot,"receipt":receipt}),
        );
    }
    std::fs::write(
        dir.0.join("uploads.json"),
        serde_json::to_vec(&transfers).unwrap(),
    )
    .unwrap();
    let receipts: BTreeMap<_, _> = transfers
        .iter()
        .map(|(name, transfer)| (*name, &transfer["receipt"]))
        .collect();
    std::fs::write(
        dir.0.join("receipts.json"),
        serde_json::to_vec(&receipts).unwrap(),
    )
    .unwrap();
    let actions = [action, "uploads.json"];
    let remaining = Path::new(transfers["orders"]["snapshot"].as_str().unwrap());
    let paused = dir.0.join("paused");
    std::fs::rename(remaining, &paused).unwrap();
    let partial = request(&actions).await;
    assert_eq!(partial.status.code(), Some(1), "{partial:?}");
    assert!(
        String::from_utf8_lossy(&partial.stderr).contains("orders:"),
        "{partial:?}"
    );
    let member = root.join("members/ledger");
    assert!(std::fs::read(member.join(".parrot-inbox.lock"))
        .unwrap()
        .is_empty());
    let installed = member.join("inbox.state");
    let original = std::fs::read(&installed).unwrap();
    let group = std::fs::read(root.join("group.json")).unwrap();
    assert!(serde_json::from_slice::<serde_json::Value>(&group).unwrap()["received"].is_null());
    std::fs::rename(paused, remaining).unwrap();
    let alternate = dir.0.join("alternate");
    seed_counter(&alternate, "ledger", 999).await;
    let other = std::fs::read(alternate.join("inbox.state")).unwrap();
    assert_ne!(other, original);
    std::fs::write(&installed, &other).unwrap();
    let refused = request(&actions).await;
    assert_eq!(refused.status.code(), Some(1), "{refused:?}");
    assert!(
        String::from_utf8_lossy(&refused.stderr)
            .contains("ledger: invalid inbox input: pending transfer snapshot mismatch"),
        "{refused:?}"
    );
    assert!(refused.stdout.is_empty());
    assert_eq!(std::fs::read(&installed).unwrap(), other);
    assert_eq!(std::fs::read(root.join("group.json")).unwrap(), group);
    assert!(!root.join("members/orders/inbox.state").exists());
    assert_eq!(
        std::fs::read_link(root.join("live")).unwrap(),
        Path::new("group.lock")
    );
    std::fs::write(&installed, &original).unwrap();
    let complete = success(request(&actions).await);
    if coordinated {
        let proof = complete.trim().strip_prefix("staged ").unwrap();
        assert_eq!(
            success(request(&["--publish", proof]).await).trim(),
            format!("published {proof}")
        );
    } else {
        assert_eq!(complete.trim(), r#"revisions {"ledger":1,"orders":1}"#);
        // Even after publication, a different counter at the same revision
        // must not receive confirmation for the original transfer.
        std::fs::write(&installed, &other).unwrap();
        let retry = request(&actions).await;
        assert_eq!(retry.status.code(), Some(1), "{retry:?}");
        assert!(retry.stdout.is_empty());
        assert!(String::from_utf8_lossy(&retry.stderr).contains("ledger:"));
        assert_eq!(std::fs::read(&installed).unwrap(), other);
        std::fs::write(&installed, &original).unwrap();
        assert_eq!(success(request(&actions).await), complete);
    }
    for (name, amount) in [("ledger", 17u64), ("orders", 31u64)] {
        let mut inbox = InboxHandler::named("parrot.counter.v1")
            .unwrap()
            .open(
                &root.join("live").join(name),
                "warehouse.test",
                &format!("/user/{name}"),
            )
            .await
            .unwrap();
        let snapshot = inbox.handle().snapshot();
        assert_eq!((snapshot.revision, snapshot.streams), (1, 1));
        assert_eq!(snapshot.state.as_ref(), amount.to_le_bytes());
        inbox
            .handle()
            .apply(increment(name, 1, amount))
            .await
            .unwrap();
        inbox.handle().apply(increment(name, 2, 7)).await.unwrap();
        let after = inbox.handle().snapshot();
        assert_eq!(after.revision, 2);
        assert_eq!(after.state.as_ref(), (amount + 7).to_le_bytes());
        inbox.close().await.unwrap();
    }
    if !coordinated {
        let state = root.join("live/ledger/inbox.state");
        let advanced = std::fs::read(&state).unwrap();
        assert_eq!(success(request(&actions).await), complete);
        assert_eq!(std::fs::read(state).unwrap(), advanced);
    }
}

async fn interrupted_seal(
    dir: &Scratch,
    bin: &Path,
    source: &AppManifest,
    source_root: &Path,
    tickets: &BTreeMap<String, String>,
) -> BTreeMap<String, serde_json::Value> {
    let command = "migrate-inbox-set";
    let root = source_root.to_str().unwrap();
    let ticket_file = dir.0.join("outgoing.json");
    std::fs::write(&ticket_file, serde_json::to_vec(tickets).unwrap()).unwrap();
    let seal = [
        "--directory",
        root,
        "--seal-for",
        ticket_file.to_str().unwrap(),
    ];
    let mut last = source.clone();
    last.components.retain(|c| c.name == "orders");
    let (mut writer, _) = launch_binary(dir, &last, bin).await;
    let first = source_root.join("live/ledger/inbox.state");
    let record = source_root.join("group.json");
    let original = std::fs::read(&first).unwrap();
    let before = std::fs::read(&record).unwrap();
    let busy = cli(dir, bin, source, command, &seal).await;
    let error = String::from_utf8_lossy(&busy.stderr);
    assert!(
        !busy.status.success() && error.contains("orders:") && error.contains("owner lock"),
        "{error}"
    );
    assert_eq!(std::fs::read(&first).unwrap(), original);
    assert_eq!(std::fs::read(&record).unwrap(), before);
    stop(&mut writer).await;

    // Backpressure the first durable per-member progress line so SIGKILL
    // lands between members without a timing race or a production failpoint.
    let (_reader, mut sink) = UnixStream::pair().unwrap();
    sink.set_nonblocking(true).unwrap();
    for chunk in [&[0; 4096][..], &[0][..]] {
        loop {
            match sink.write(chunk) {
                Ok(n) => assert!(n > 0),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("{e}"),
            }
        }
    }
    sink.set_nonblocking(false).unwrap();
    let mut child = command_for(dir, bin, source, command, &seal)
        .stderr(OwnedFd::from(sink))
        .spawn()
        .unwrap();
    let sealed = source_root
        .join("members/ledger")
        .join(format!("inbox.sealed-{}", tickets["ledger"]));
    tokio::time::timeout(Duration::from_secs(15), async {
        while !sealed.is_file() {
            assert!(child.try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    child.start_kill().unwrap();
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(child.wait().await.unwrap().signal(), Some(libc::SIGKILL));
    assert_eq!(std::fs::read(&sealed).unwrap(), original);
    let second = source_root.join("members/orders/inbox.state");
    let remaining = std::fs::read(&second).unwrap();
    let old = legacy_counter_runner().await;
    last.components[0]
        .config
        .as_mut()
        .unwrap()
        .insert("handler".into(), "parrot.counter.v1".into());
    let blocked = cli(dir, &old, &last, "run", &["--bind", "127.0.0.1:0"]).await;
    let error = String::from_utf8_lossy(&blocked.stderr);
    assert!(
        !blocked.status.success() && error.contains("Not a directory"),
        "{error}"
    );
    let mut wrong = tickets.clone();
    wrong.insert("orders".into(), uuid::Uuid::new_v4().to_string());
    std::fs::write(&ticket_file, serde_json::to_vec(&wrong).unwrap()).unwrap();
    let refused = cli(dir, bin, source, command, &seal).await;
    assert!(
        !refused.status.success()
            && String::from_utf8_lossy(&refused.stderr).contains("different destination tickets")
    );
    let replay = source_root.join("transfers.json");
    let refused = cli(
        dir,
        bin,
        source,
        command,
        &["--directory", root, "--receive", replay.to_str().unwrap()],
    )
    .await;
    assert!(
        !refused.status.success()
            && String::from_utf8_lossy(&refused.stderr).contains("reserved for outgoing transfer")
    );
    assert_eq!(std::fs::read(&second).unwrap(), remaining);
    std::fs::write(&ticket_file, serde_json::to_vec(tickets).unwrap()).unwrap();
    let recovered = success(cli(dir, bin, source, command, &seal).await);
    assert_eq!(
        success(cli(dir, bin, source, command, &seal).await),
        recovered
    );
    let transfers: BTreeMap<String, serde_json::Value> =
        serde_json::from_str(recovered.trim().strip_prefix("transfers ").unwrap()).unwrap();
    assert_eq!(
        std::fs::read(transfers["orders"]["snapshot"].as_str().unwrap()).unwrap(),
        remaining
    );
    transfers
}

async fn transfer_set(
    dir: &Scratch,
    bin: &Path,
    source: &AppManifest,
    target: &AppManifest,
    root: &Path,
    source_root: Option<&Path>,
) {
    let root_arg = root.to_str().unwrap();
    let command = "migrate-inbox-set";
    let prepare = ["--directory", root_arg, "--prepare"];
    let prepared = success(cli(dir, bin, target, command, &prepare).await);
    let tickets: BTreeMap<String, String> =
        serde_json::from_str(prepared.trim().strip_prefix("tickets ").unwrap()).unwrap();
    assert_eq!(
        tickets.keys().map(String::as_str).collect::<Vec<_>>(),
        ["ledger", "orders"]
    );
    let mut transfers = BTreeMap::new();
    let sealed_set = if let Some(source_root) = source_root {
        Some(interrupted_seal(dir, bin, source, source_root, &tickets).await)
    } else {
        None
    };
    for (name, ticket) in &tickets {
        let single;
        let (snapshot, receipt) = if let Some(set) = &sealed_set {
            (
                set[name]["snapshot"].as_str().unwrap(),
                set[name]["receipt"].as_str().unwrap(),
            )
        } else {
            single = success(
                cli(
                    dir,
                    bin,
                    source,
                    "migrate-inbox",
                    &["--component", name, "--seal-for", ticket],
                )
                .await,
            );
            let mut lines = single.lines();
            let snapshot = lines.next().unwrap().strip_prefix("snapshot ").unwrap();
            let receipt = lines.next().unwrap().strip_prefix("receipt ").unwrap();
            (snapshot, receipt)
        };
        let copy = root.join(format!("{name}.snapshot"));
        std::fs::copy(snapshot, &copy).unwrap();
        transfers.insert(name, serde_json::json!({"snapshot":copy,"receipt":receipt}));
    }
    let last = root.join("orders.snapshot");
    let intact = std::fs::read(&last).unwrap();
    std::fs::write(&last, &intact[..intact.len() / 2]).unwrap();
    let inputs = root.join("transfers.json");
    std::fs::write(&inputs, serde_json::to_vec(&transfers).unwrap()).unwrap();
    let receive = [
        "--directory",
        root_arg,
        "--receive",
        inputs.to_str().unwrap(),
    ];
    let refused = cli(dir, bin, target, command, &receive).await;
    assert!(
        !refused.status.success()
            && String::from_utf8_lossy(&refused.stderr)
                .contains("orders: invalid inbox input: transfer digest mismatch"),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    assert!(root.join("members/ledger/inbox.state").is_file());
    for name in tickets.keys() {
        let result = InboxHandler::named("parrot.counter.v1")
            .unwrap()
            .open(
                &root.join("live").join(name),
                "warehouse.test",
                &format!("/user/{name}"),
            )
            .await;
        assert!(result.is_err(), "incomplete set opened {name}");
    }
    assert_eq!(
        success(cli(dir, bin, target, command, &prepare).await),
        prepared
    );
    std::fs::write(&last, &intact).unwrap();
    if target.version == "1.0.0" {
        let stock = Path::new(env!("CARGO_BIN_EXE_parrot-app"));
        let refused = cli(dir, stock, target, command, &receive).await;
        assert!(
            !refused.status.success()
                && String::from_utf8_lossy(&refused.stderr).contains(
                    "orders: invalid inbox input: no state migration linked for target handler"
                ),
            "{}",
            String::from_utf8_lossy(&refused.stderr)
        );
        for name in tickets.keys() {
            assert!(!root.join("live").join(name).join("inbox.state").exists());
        }
        assert_eq!(std::fs::read(&last).unwrap(), intact);
        assert_eq!(
            success(cli(dir, bin, target, command, &prepare).await),
            prepared
        );
    }
    let published = success(cli(dir, bin, target, command, &receive).await);
    let revisions: BTreeMap<String, u64> =
        serde_json::from_str(published.trim().strip_prefix("revisions ").unwrap()).unwrap();
    assert_eq!(
        revisions.keys().collect::<Vec<_>>(),
        tickets.keys().collect::<Vec<_>>()
    );
    assert!(revisions
        .values()
        .all(|r| *r == if target.version == "2.0.0" { 1 } else { 2 }));
    assert_eq!(
        success(cli(dir, bin, target, command, &receive).await),
        published
    );
}

#[tokio::test]
#[ignore = "requires VERSIONED_INBOX_EXAMPLE and PARROT_TEST_LEGACY_COUNTER_RUNNER"]
async fn two_inboxes_publish_and_roll_back_together_after_a_partial_transfer() {
    let bin = PathBuf::from(std::env::var_os("VERSIONED_INBOX_EXAMPLE").unwrap());
    let old_bin = legacy_counter_runner().await;
    let dir = Scratch::new();
    let wal = Scratch::new();
    let ca = pki::Pki::new();
    let node = "warehouse.test";
    let mut old = inbox_manifest(&dir, "parrot.counter.v1");
    let mut ledger = old.components[0].clone();
    ledger.name = "ledger".into();
    ledger.config.as_mut().unwrap().insert(
        "directory".into(),
        dir.0.join("ledger").to_str().unwrap().into(),
    );
    old.components.push(ledger);
    provision(&dir, &mut old, node, ca.node(node));
    let (mut running, addr) = launch_binary(&dir, &old, &old_bin).await;
    old.config_overlay.as_mut().unwrap()["remote"]["node"]
        .as_table_mut()
        .unwrap()
        .insert("bind".into(), addr.to_string().into());
    let sender = RemoteActorSystem::new(
        RemoteConfig::tcp("writer.test", None).with_mtls(ca.node("writer.test"), []),
        Arc::new(Empty),
    )
    .unwrap();
    sender.start().await.unwrap();
    let mut writers = Vec::new();
    for name in ["ledger", "orders"] {
        writers.push(
            DurableOutbox::open(
                &wal.0.join(name),
                &sender,
                NodeAddr::tcp(node, addr),
                &format!("/user/{name}"),
                "stable",
                OutboxConfig {
                    transactional: true,
                    retry_max: Duration::from_millis(250),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        );
    }
    send(&writers[0], 7, 1).await;
    send(&writers[1], 11, 1).await;
    stop(&mut running).await;
    let target = |root: &Path, handler: &str, version: &str| {
        let mut manifest = old.clone();
        manifest.version = version.into();
        for spec in &mut manifest.components {
            let config = spec.config.as_mut().unwrap();
            config.insert(
                "directory".into(),
                root.join("live").join(&spec.name).to_str().unwrap().into(),
            );
            if spec.name == "orders" {
                config.insert("handler".into(), handler.into());
            }
        }
        manifest
    };
    let next_root = tempfile::tempdir().unwrap();
    let back_root = tempfile::tempdir().unwrap();
    let next_root = next_root.path().canonicalize().unwrap();
    let back_root = back_root.path().canonicalize().unwrap();
    let next = target(&next_root, "example.counter.v2", "2.0.0");
    let back = target(&back_root, "parrot.counter.v1", "1.0.0");
    transfer_set(&dir, &bin, &old, &next, &next_root, None).await;
    let (mut running, _) = launch_binary(&dir, &next, &bin).await;
    send(&writers[0], 17, 2).await;
    send(&writers[1], 31, 2).await;
    stop(&mut running).await;
    let repeated = success(
        cli(
            &dir,
            &bin,
            &next,
            "migrate-inbox-set",
            &[
                "--directory",
                next_root.to_str().unwrap(),
                "--receive",
                next_root.join("transfers.json").to_str().unwrap(),
            ],
        )
        .await,
    );
    assert_eq!(repeated.trim(), r#"revisions {"ledger":1,"orders":1}"#);
    transfer_set(&dir, &bin, &next, &back, &back_root, Some(&next_root)).await;
    let (mut running, _) = launch_binary(&dir, &back, &old_bin).await;
    send(&writers[0], 3, 3).await;
    send(&writers[1], 5, 3).await;
    stop(&mut running).await;
    for (name, want) in [("ledger", 27u64), ("orders", 47u64)] {
        let mut inbox = InboxHandler::named("parrot.counter.v1")
            .unwrap()
            .open(
                &back_root.join("live").join(name),
                node,
                &format!("/user/{name}"),
            )
            .await
            .unwrap();
        let state = inbox.handle().snapshot();
        assert_eq!((state.revision, state.streams), (3, 1));
        assert_eq!(state.state.as_ref(), want.to_le_bytes());
        inbox.close().await.unwrap();
    }
    for writer in &mut writers {
        writer.close().await.unwrap();
    }
    sender.shutdown().await.unwrap();
}
