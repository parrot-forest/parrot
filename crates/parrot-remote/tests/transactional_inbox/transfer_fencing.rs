// SPDX-License-Identifier: AGPL-3.0-only
use super::*;
use std::fs;

#[path = "outgoing.rs"]
mod outgoing;

const LOCK: &str = ".parrot-inbox.lock";

fn schema() -> InboxStateMigration {
    InboxStateMigration {
        validate: |state| (state.len() == 8).then_some(()).ok_or("counter".into()),
        convert: |_| Err("unexpected migration".into()),
    }
}

async fn sealed() -> (Scratch, Scratch, PathBuf, String) {
    let source = Scratch::new();
    let destination = Scratch::new();
    let mut owner = inbox(&source, "receiver").await;
    owner.handle().apply(message(1)).await.unwrap();
    owner.close().await.unwrap();
    let ticket = inbox_transfer::prepare(&destination.0).unwrap();
    let (file, receipt) = inbox_transfer::seal(
        &source.0,
        ticket,
        "receiver",
        "/state",
        InboxLimits::default(),
    )
    .unwrap();
    (source, destination, file, receipt)
}

fn install(destination: &Scratch, file: &std::path::Path, receipt: &str) {
    let revision = inbox_transfer::receive(
        &destination.0,
        file,
        receipt,
        "receiver",
        "/state",
        schema(),
        InboxLimits::default(),
    )
    .unwrap();
    assert_eq!(revision, 1);
}

async fn refuse_bootstrap(dir: &Scratch) {
    let opened = TransactionalInbox::open(
        &dir.0,
        "receiver",
        "/state",
        Bytes::copy_from_slice(&0u64.to_le_bytes()),
        InboxLimits::default(),
        add,
    )
    .await;
    if let Ok(mut owner) = opened {
        owner.handle().apply(message(1)).await.unwrap();
        let state = owner.handle().snapshot();
        owner.close().await.unwrap();
        panic!(
            "reapplied committed delivery at revision {}, value {}",
            state.revision,
            value(&state.state)
        );
    }
    assert!(matches!(opened, Err(InboxError::Storage(_))));
    assert!(!dir.0.join("inbox.state").exists());
    assert!(!dir.0.join("inbox.next").exists());
}

async fn verify_successor(dir: &Scratch) {
    let mut owner = inbox(dir, "receiver").await;
    let handle = owner.handle();
    handle.apply(message(1)).await.unwrap();
    assert_eq!(value(&handle.snapshot().state), 7);
    handle.apply(message(2)).await.unwrap();
    let current = handle.snapshot();
    assert_eq!((current.revision, value(&current.state)), (2, 14));
    owner.close().await.unwrap();
}

#[tokio::test]
async fn sealed_source_without_lock_cannot_restart_as_empty() {
    let (source, destination, file, receipt) = sealed().await;
    let bytes = fs::read(&file).unwrap();
    install(&destination, &file, &receipt);
    fs::remove_file(source.0.join(LOCK)).unwrap();
    refuse_bootstrap(&source).await;
    assert!(!source.0.join(LOCK).exists());
    assert_eq!(fs::read(file).unwrap(), bytes);
    verify_successor(&destination).await;
}

#[tokio::test]
async fn installed_receipt_survives_loss_of_lock_and_state() {
    let (_source, destination, file, receipt) = sealed().await;
    install(&destination, &file, &receipt);
    let record = destination.0.join("inbox.received");
    let bytes = fs::read(&record).unwrap();
    let path = destination.0.join("inbox.state");
    let backup = fs::read(&path).unwrap();
    fs::remove_file(&path).unwrap();
    fs::remove_file(destination.0.join(LOCK)).unwrap();
    refuse_bootstrap(&destination).await;
    assert!(!destination.0.join(LOCK).exists());
    assert_eq!(fs::read(record).unwrap(), bytes);
    fs::write(path, backup).unwrap();
    verify_successor(&destination).await;
}

#[tokio::test]
async fn interrupted_bootstrap_cannot_override_a_seal() {
    let (source, _destination, file, _) = sealed().await;
    let marker = source.0.join(LOCK);
    fs::write(&marker, b"PINBOX-INIT1").unwrap();
    refuse_bootstrap(&source).await;
    assert_eq!(fs::read(marker).unwrap(), b"PINBOX-INIT1");
    assert!(file.is_file());
}

#[tokio::test]
async fn sealed_source_cannot_be_prepared_as_unused_after_lock_loss() {
    let (source, _destination, file, _) = sealed().await;
    fs::remove_file(source.0.join(LOCK)).unwrap();
    assert!(
        inbox_transfer::prepare(&source.0).is_err(),
        "issued a second transfer ticket"
    );
    assert!(!source.0.join(LOCK).exists());
    assert!(file.is_file());
}

#[tokio::test]
async fn seal_retry_requires_a_committed_owner_and_no_abandoned_write() {
    let (source, destination, file, receipt) = sealed().await;
    let ticket = inbox_transfer::prepare(&destination.0).unwrap();
    let retry = || {
        inbox_transfer::seal(
            &source.0,
            ticket,
            "receiver",
            "/state",
            InboxLimits::default(),
        )
    };
    let marker = source.0.join(LOCK);
    fs::write(&marker, fs::read(destination.0.join(LOCK)).unwrap()).unwrap();
    assert!(retry().is_err(), "accepted a receiving owner as sealed");
    fs::write(&marker, []).unwrap();
    let next = source.0.join("inbox.next");
    fs::write(&next, b"unsettled").unwrap();
    assert!(retry().is_err(), "accepted an ambiguous seal");
    assert_eq!(fs::read(&next).unwrap(), b"unsettled");
    fs::remove_file(next).unwrap();
    assert_eq!(retry().unwrap(), (file, receipt));
}
