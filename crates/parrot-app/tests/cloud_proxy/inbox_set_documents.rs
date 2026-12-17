// SPDX-License-Identifier: AGPL-3.0-only
//! Exercise the compiled migration CLI with durable, independently reopened members.
use super::*;
use serde_json::{json, Value};
use std::{fs, process::Output};
use uuid::Uuid;

struct Fixture {
    dir: Scratch,
    dest: tempfile::TempDir,
    manifest: AppManifest,
    cohort: String,
    uploads: Value,
    receipts: Value,
}

impl Fixture {
    async fn new() -> Self {
        let dir = Scratch::new();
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
        let mut fixture = Self {
            dir,
            dest,
            manifest,
            cohort: Uuid::new_v4().to_string(),
            uploads: json!({}),
            receipts: json!({}),
        };
        let tickets = parse(fixture.run(&["--prepare"], None).await, "tickets ");
        for (name, amount) in [("ledger", 17), ("orders", 31)] {
            let source = fixture.dir.0.join(name);
            seed_counter(&source, name, amount).await;
            let (snapshot, receipt) = parrot_remote::durable::inbox_transfer::seal(
                &source,
                tickets[name].as_str().unwrap().parse().unwrap(),
                "warehouse.test",
                &format!("/user/{name}"),
                Default::default(),
            )
            .unwrap();
            fixture.uploads[name] = json!({"snapshot": snapshot, "receipt": receipt});
            fixture.receipts[name] = json!(receipt);
        }
        fixture.write_uploads(&fixture.uploads.to_string());
        fixture
    }

    fn root(&self) -> PathBuf {
        self.dest.path().canonicalize().unwrap()
    }

    fn write_uploads(&self, value: &str) {
        fs::write(self.dir.0.join("uploads.json"), value).unwrap();
    }

    async fn run(&self, flags: &[&str], stdin: Option<&str>) -> Output {
        let root = self.root();
        let mut cmd = command_for(
            &self.dir,
            Path::new(env!("CARGO_BIN_EXE_parrot-app")),
            &self.manifest,
            "migrate-inbox-set",
            &[
                "--directory",
                root.to_str().unwrap(),
                "--cohort",
                &self.cohort,
            ],
        );
        if let Some(text) = stdin {
            let input = self.dir.0.join("document.json");
            fs::write(&input, text).unwrap();
            cmd.stdin(fs::File::open(input).unwrap());
        }
        tokio::time::timeout(Duration::from_secs(15), cmd.args(flags).output())
            .await
            .unwrap()
            .unwrap()
    }

    fn unchanged(&self, record: &[u8], link: &str) {
        let root = self.root();
        assert_eq!(fs::read(root.join("group.json")).unwrap(), record);
        assert_eq!(fs::read_link(root.join("live")).unwrap(), Path::new(link));
        if link == "group.lock" {
            for name in ["ledger", "orders"] {
                assert!(!root.join("members").join(name).join("inbox.state").exists());
            }
        }
    }

    async fn publish(&self) {
        let staged = success(
            self.run(
                &["--stage-sealed", "uploads.json"],
                Some(&self.receipts.to_string()),
            )
            .await,
        );
        let proof = staged.trim().strip_prefix("staged ").unwrap();
        assert_eq!(success(self.run(&["--stage-proof"], None).await), staged);
        let published = success(self.run(&["--publish", proof], None).await);
        assert_eq!(published.trim(), format!("published {proof}"));
        for (name, amount) in [("ledger", 17u64), ("orders", 31u64)] {
            let mut inbox = InboxHandler::named("parrot.counter.v1")
                .unwrap()
                .open(
                    &self.root().join("live").join(name),
                    "warehouse.test",
                    &format!("/user/{name}"),
                )
                .await
                .unwrap();
            let snapshot = inbox.handle().snapshot();
            assert_eq!((snapshot.revision, snapshot.streams), (1, 1));
            assert_eq!(snapshot.state.as_ref(), amount.to_le_bytes());
            inbox.close().await.unwrap();
        }
    }

    async fn claim(&self) -> Value {
        self.publish().await;
        assert_eq!(
            success(self.run(&["--claim-source", "--epoch", "7"], None).await).trim(),
            "claimed 7"
        );
        refuse(
            self.run(&["--claim-source", "--epoch", "6"], None).await,
            "stale",
        );
        json!({"orders": Uuid::new_v4().to_string(), "ledger": Uuid::new_v4().to_string()})
    }

    async fn fence(&self, tickets: &Value) {
        let output = self
            .run(
                &["--fence-for", "-", "--epoch", "7"],
                Some(&tickets.to_string()),
            )
            .await;
        assert_eq!(parse(output, "fenced "), *tickets);
        assert_eq!(
            fs::read_link(self.root().join("live")).unwrap(),
            Path::new("group.json")
        );
    }

    async fn seal(&self, tickets: &Value) -> Value {
        let output = self
            .run(
                &["--seal-for", "-", "--epoch", "7"],
                Some(&tickets.to_string()),
            )
            .await;
        parse(output, "transfers ")
    }

    async fn seal_without_cache(&self, tickets: &Value) -> Value {
        let exports = self.seal(tickets).await;
        let cache = self.root().join("sealed-transfers.json");
        assert_eq!(
            serde_json::from_slice::<Value>(&fs::read(&cache).unwrap()).unwrap(),
            exports
        );
        fs::remove_file(cache).unwrap();
        exports
    }

    async fn remember(&self, exports: &Value) -> Output {
        self.run(
            &["--remember-transfers", "--epoch", "7"],
            Some(&exports.to_string()),
        )
        .await
    }

    async fn recall(&self) -> Output {
        self.run(&["--sealed-transfers", "--epoch", "7"], None)
            .await
    }
}

fn parse(output: Output, prefix: &str) -> Value {
    serde_json::from_str(success(output).trim().strip_prefix(prefix).unwrap()).unwrap()
}

fn refuse(output: Output, reason: &str) {
    assert_eq!(
        output.status.code(),
        Some(1),
        "migration unexpectedly accepted: {output:?}"
    );
    assert!(output.stdout.is_empty(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(reason),
        "{output:?}"
    );
}

// Both spellings decode to the same name. A map that keeps the last wins
// would otherwise accept the original valid record.
fn duplicate(document: &Value, first: &Value) -> String {
    let text = document.to_string();
    format!(
        r#"{{"ord\u0065rs":{first},{}"#,
        text.strip_prefix('{').unwrap()
    )
}

#[tokio::test]
async fn migration_rejects_ambiguous_uploads_before_writing_members() {
    let f = Fixture::new().await;
    let record = fs::read(f.root().join("group.json")).unwrap();
    f.write_uploads(&duplicate(&f.uploads, &f.uploads["ledger"]));
    refuse(
        f.run(&["--stage", "uploads.json"], None).await,
        "duplicate inbox member",
    );
    f.unchanged(&record, "group.lock");
    f.write_uploads(&f.uploads.to_string());
    f.publish().await;
}

#[tokio::test]
async fn migration_rejects_ambiguous_controller_receipts() {
    let f = Fixture::new().await;
    let record = fs::read(f.root().join("group.json")).unwrap();
    let body = duplicate(&f.receipts, &f.receipts["ledger"]);
    refuse(
        f.run(&["--stage-sealed", "uploads.json"], Some(&body))
            .await,
        "duplicate inbox member",
    );
    f.unchanged(&record, "group.lock");
    f.publish().await;
}

#[tokio::test]
async fn migration_rejects_duplicate_persisted_tickets() {
    let f = Fixture::new().await;
    let record = f.root().join("group.json");
    let intact = fs::read_to_string(&record).unwrap();
    let bad = intact.replacen(r#""tickets":{"#, r#""tickets":{"orders":"invalid","#, 1);
    assert_ne!(bad, intact);
    fs::write(&record, &bad).unwrap();
    refuse(f.run(&["--tickets"], None).await, "duplicate inbox member");
    f.unchanged(bad.as_bytes(), "group.lock");
    fs::write(record, intact).unwrap();
    f.publish().await;
}

#[tokio::test]
async fn migration_rejects_ambiguous_fence_before_closing_live_source() {
    let f = Fixture::new().await;
    let tickets = f.claim().await;
    let record = fs::read(f.root().join("group.json")).unwrap();
    let duplicate = duplicate(&tickets, &tickets["ledger"]);
    refuse(
        f.run(&["--fence-for", "-", "--epoch", "7"], Some(&duplicate))
            .await,
        "duplicate inbox member",
    );
    f.unchanged(&record, "members");
    f.fence(&tickets).await;
    let exports = f.seal(&tickets).await;
    assert_eq!(f.seal(&tickets).await, exports);
}

fn wrong_digest(exports: &Value) -> Value {
    let mut wrong = exports.clone();
    let mut value = wrong["orders"]["receipt"].as_str().unwrap().to_owned();
    let last = value.pop().unwrap();
    value.push(if last == '0' { '1' } else { '0' });
    wrong["orders"]["receipt"] = json!(value);
    wrong
}

#[tokio::test]
async fn migration_rejects_receipts_when_source_is_only_fenced() {
    let f = Fixture::new().await;
    let tickets = f.claim().await;
    f.fence(&tickets).await;
    let mut exports = json!({});
    for name in ["ledger", "orders"] {
        let ticket = tickets[name].as_str().unwrap();
        let snapshot = f
            .root()
            .join("members")
            .join(name)
            .join(format!("inbox.sealed-{ticket}"));
        exports[name] =
            json!({"snapshot":snapshot,"receipt":format!("{ticket}:{}", "0".repeat(64))});
    }
    refuse(f.remember(&exports).await, "not sealed");
    assert!(!f.root().join("sealed-transfers.json").exists());
    let sealed = f.seal(&tickets).await;
    assert_eq!(parse(f.remember(&sealed).await, "remembered "), sealed);
}

#[tokio::test]
async fn migration_checks_receipts_against_retained_snapshot() {
    let f = Fixture::new().await;
    let tickets = f.claim().await;
    f.fence(&tickets).await;
    let exports = f.seal_without_cache(&tickets).await;
    let path = Path::new(exports["orders"]["snapshot"].as_str().unwrap());
    let original = fs::read(path).unwrap();
    refuse(f.remember(&wrong_digest(&exports)).await, "sealed snapshot");
    assert_eq!(fs::read(path).unwrap(), original);
    assert!(!f.root().join("sealed-transfers.json").exists());
    assert_eq!(parse(f.remember(&exports).await, "remembered "), exports);
    fs::write(path, b"damaged after export").unwrap();
    refuse(f.recall().await, "seal proof mismatch");
    fs::write(path, original).unwrap();
    assert_eq!(parse(f.recall().await, "transfers "), exports);
}

#[tokio::test]
async fn migration_rejects_foreign_member_even_with_matching_digest() {
    use sha2::{Digest, Sha256};

    let f = Fixture::new().await;
    let tickets = f.claim().await;
    f.fence(&tickets).await;
    let exports = f.seal_without_cache(&tickets).await;
    let ledger = fs::read(exports["ledger"]["snapshot"].as_str().unwrap()).unwrap();
    let orders = Path::new(exports["orders"]["snapshot"].as_str().unwrap());
    let original = fs::read(orders).unwrap();
    fs::write(orders, &ledger).unwrap();
    let id: Uuid = tickets["orders"].as_str().unwrap().parse().unwrap();
    let digest = Sha256::new()
        .chain_update(b"parrot-inbox-handoff-v1")
        .chain_update(id.as_bytes())
        .chain_update(&ledger)
        .finalize();
    let mut wrong = exports.clone();
    wrong["orders"]["receipt"] = json!(format!("{id}:{digest:x}"));
    refuse(f.remember(&wrong).await, "seal proof mismatch");
    let proof = orders.parent().unwrap().join("inbox.sealed.receipt");
    let saved = fs::read(&proof).unwrap();
    let forged = [
        b"PINBOX-SEAL1\0".as_slice(),
        wrong["orders"]["receipt"].as_str().unwrap().as_bytes(),
    ]
    .concat();
    fs::write(&proof, forged).unwrap();
    refuse(f.remember(&wrong).await, "sealed snapshot binding");
    assert!(!f.root().join("sealed-transfers.json").exists());
    fs::write(&proof, saved).unwrap();
    fs::write(orders, original).unwrap();
    assert_eq!(parse(f.remember(&exports).await, "remembered "), exports);
}

#[tokio::test]
async fn migration_checks_original_member_after_upload() {
    let f = Fixture::new().await;
    let tickets = f.claim().await;
    f.fence(&tickets).await;
    let exports = f.seal_without_cache(&tickets).await;
    for name in ["ledger", "orders"] {
        fs::remove_file(exports[name]["snapshot"].as_str().unwrap()).unwrap();
    }
    let members = f.root().join("members");
    let orders = members.join("orders/inbox.received");
    let original = fs::read(&orders).unwrap();
    fs::copy(members.join("ledger/inbox.received"), &orders).unwrap();
    refuse(f.remember(&exports).await, "different transfer");
    assert!(!f.root().join("sealed-transfers.json").exists());
    fs::write(orders, original).unwrap();
    assert_eq!(parse(f.remember(&exports).await, "remembered "), exports);
    assert_eq!(parse(f.recall().await, "transfers "), exports);
}

#[tokio::test]
async fn migration_uses_retained_proof_when_upload_and_cache_are_gone() {
    let f = Fixture::new().await;
    let tickets = f.claim().await;
    f.fence(&tickets).await;
    let exports = f.seal_without_cache(&tickets).await;
    for name in ["ledger", "orders"] {
        fs::remove_file(exports[name]["snapshot"].as_str().unwrap()).unwrap();
    }
    refuse(f.remember(&wrong_digest(&exports)).await, "sealed snapshot");
    assert!(!f.root().join("sealed-transfers.json").exists());
    assert_eq!(parse(f.remember(&exports).await, "remembered "), exports);
}

#[tokio::test]
async fn migration_rejects_forged_export_after_upload() {
    let f = Fixture::new().await;
    let tickets = f.claim().await;
    f.fence(&tickets).await;
    let exports = f.seal(&tickets).await;
    for name in ["ledger", "orders"] {
        fs::remove_file(exports[name]["snapshot"].as_str().unwrap()).unwrap();
    }
    let intact = fs::read(f.root().join("sealed-transfers.json")).unwrap();
    let bad = f.remember(&wrong_digest(&exports)).await;
    assert_eq!(
        fs::read(f.root().join("sealed-transfers.json")).unwrap(),
        intact
    );
    refuse(bad, "source already has different sealed receipts");
    assert_eq!(parse(f.remember(&exports).await, "remembered "), exports);
    assert_eq!(parse(f.recall().await, "transfers "), exports);
}

#[tokio::test]
async fn migration_revalidates_cached_receipts_and_replays_after_upload() {
    let f = Fixture::new().await;
    let tickets = f.claim().await;
    f.fence(&tickets).await;
    let exports = f.seal(&tickets).await;
    // A legacy controller can restore its only remaining copy from Raft
    // after the sealed files have already been uploaded and removed.
    for name in ["ledger", "orders"] {
        fs::remove_file(exports[name]["snapshot"].as_str().unwrap()).unwrap();
    }
    assert_eq!(parse(f.remember(&exports).await, "remembered "), exports);
    assert_eq!(parse(f.recall().await, "transfers "), exports);
    let cache = f.root().join("sealed-transfers.json");
    let intact = fs::read(&cache).unwrap();
    let mut wrong = exports.clone();
    wrong["orders"]["snapshot"] = exports["ledger"]["snapshot"].clone();
    fs::write(&cache, wrong.to_string()).unwrap();
    refuse(f.recall().await, "sealed member");
    fs::write(&cache, duplicate(&exports, &exports["ledger"])).unwrap();
    refuse(f.recall().await, "duplicate inbox member");
    fs::write(&cache, &intact).unwrap();
    refuse(
        f.remember(&wrong_digest(&exports)).await,
        "different sealed receipts",
    );
    assert_eq!(fs::read(&cache).unwrap(), intact);
    assert_eq!(parse(f.remember(&exports).await, "remembered "), exports);
    assert_eq!(parse(f.recall().await, "transfers "), exports);
}
