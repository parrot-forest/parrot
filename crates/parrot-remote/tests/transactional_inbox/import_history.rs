// SPDX-License-Identifier: AGPL-3.0-only
use super::*;
use std::fs;

fn schema() -> InboxStateMigration {
    InboxStateMigration {
        validate: |s| (s.len() == 8).then_some(()).ok_or("counter".into()),
        convert: |_| Err("unexpected conversion".into()),
    }
}

async fn imported() -> (Scratch, Scratch, PathBuf, String) {
    let source = Scratch::new();
    let destination = Scratch::new();
    let mut owner = inbox(&source, "receiver").await;
    owner.handle().apply(message(1)).await.unwrap();
    owner.close().await.unwrap();
    let ticket = inbox_transfer::prepare(&destination.0).unwrap();
    let (sealed, receipt) = inbox_transfer::seal(
        &source.0,
        ticket,
        "receiver",
        "/state",
        InboxLimits::default(),
    )
    .unwrap();
    assert_eq!(receive(&destination, &sealed, &receipt).unwrap(), 1);
    (source, destination, sealed, receipt)
}

fn receive(dir: &Scratch, file: &std::path::Path, receipt: &str) -> Result<u64, InboxError> {
    inbox_transfer::receive(
        &dir.0,
        file,
        receipt,
        "receiver",
        "/state",
        schema(),
        InboxLimits::default(),
    )
}

async fn substitute(dir: &Scratch, other_count: u64) {
    // Complete snapshots from another restore point, including the correct
    // binding, checksum, stream totals and business format.
    let alternate = Scratch::new();
    let mut other = inbox(&alternate, "receiver").await;
    for n in 1..=other_count {
        let mut update = message(n);
        update.session = "other".to_owned();
        other.handle().apply(update).await.unwrap();
    }
    other.close().await.unwrap();
    fs::copy(alternate.0.join("inbox.state"), dir.0.join("inbox.state")).unwrap();
}

fn inspect(dir: &Scratch) -> Result<DeliveryInspection, InboxError> {
    TransactionalInbox::inspect_delivery(
        &dir.0,
        "receiver",
        "/state",
        "source",
        "session",
        1,
        InboxLimits::default(),
    )
}

async fn reject_replay(dir: &Scratch) {
    let main = dir.0.join("inbox.state");
    let before = fs::read(&main).unwrap();
    let next = dir.0.join("inbox.next");
    fs::write(&next, b"retain for recovery").unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let opened = TransactionalInbox::open(
        &dir.0,
        "receiver",
        "/state",
        Bytes::copy_from_slice(&0u64.to_le_bytes()),
        InboxLimits::default(),
        move |state, msg| {
            count.fetch_add(1, Ordering::SeqCst);
            add(state, msg)
        },
    )
    .await;
    if let Ok(mut owner) = opened {
        owner.handle().apply(message(1)).await.unwrap();
        let snapshot = owner.handle().snapshot();
        owner.close().await.unwrap();
        panic!(
            "reopened inconsistent history: calls={}, value={}",
            calls.load(Ordering::SeqCst),
            value(&snapshot.state)
        );
    }
    assert!(matches!(opened, Err(InboxError::Storage(_))));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(fs::read(main).unwrap(), before);
    assert_eq!(fs::read(next).unwrap(), b"retain for recovery");
}

#[tokio::test]
async fn older_backup_cannot_replay_an_imported_delivery() {
    let (_source, dst, file, receipt) = imported().await;
    substitute(&dst, 0).await;
    assert!(receive(&dst, &file, &receipt).is_err());
    reject_replay(&dst).await;
}

#[tokio::test]
async fn same_revision_cannot_substitute_another_stream() {
    let (_source, dst, file, receipt) = imported().await;
    substitute(&dst, 1).await;
    assert!(receive(&dst, &file, &receipt).is_err());
    reject_replay(&dst).await;
}

#[tokio::test]
async fn later_revision_cannot_discard_an_imported_stream() {
    let (_source, dst, file, receipt) = imported().await;
    substitute(&dst, 2).await;
    assert!(receive(&dst, &file, &receipt).is_err());
    reject_replay(&dst).await;
}

#[tokio::test]
async fn inspection_cannot_deny_an_imported_delivery() {
    let (_source, dst, _, _) = imported().await;
    substitute(&dst, 0).await;
    let result = inspect(&dst);
    assert!(
        matches!(result, Err(InboxError::Storage(_))),
        "false inspection: {result:?}"
    );
}

#[tokio::test]
async fn another_handoff_cannot_export_regressed_history() {
    let (_source, dst, _, _) = imported().await;
    substitute(&dst, 1).await;
    let successor = Scratch::new();
    let ticket = inbox_transfer::prepare(&successor.0).unwrap();
    let result = inbox_transfer::seal(&dst.0, ticket, "receiver", "/state", InboxLimits::default());
    assert!(
        matches!(result, Err(InboxError::Storage(_))),
        "false seal: {result:?}"
    );
    assert!(dst.0.join("inbox.state").is_file());
}

#[tokio::test]
async fn corrupted_installation_record_cannot_authorize_recovery() {
    let (_source, dst, _, receipt) = imported().await;
    fs::write(dst.0.join("inbox.received"), format!("{receipt} +1")).unwrap();
    reject_replay(&dst).await;
}

#[tokio::test]
async fn receipt_truncation_and_bit_changes_fail_closed() {
    let (_source, dst, _, _) = imported().await;
    let path = dst.0.join("inbox.received");
    let good = fs::read(&path).unwrap();
    assert!(good.starts_with(b"PINBOX-RECEIVED2\0"));
    for cut in 0..good.len() {
        fs::write(&path, &good[..cut]).unwrap();
        assert!(inspect(&dst).is_err(), "accepted truncated record at {cut}");
        let mut damaged = good.clone();
        damaged[cut] ^= 1;
        fs::write(&path, damaged).unwrap();
        assert!(inspect(&dst).is_err(), "accepted bit change at {cut}");
    }
    fs::write(path, good).unwrap();
    assert_eq!(inspect(&dst).unwrap().outcome, DeliveryOutcome::Committed);
}

#[tokio::test]
async fn old_text_receipt_preserves_its_revision_floor_and_exact_retry() {
    let (_source, dst, file, receipt) = imported().await;
    let record = dst.0.join("inbox.received");
    let legacy = format!("{receipt} 1");
    fs::write(&record, &legacy).unwrap();
    assert_eq!(inspect(&dst).unwrap().outcome, DeliveryOutcome::Committed);
    assert_eq!(receive(&dst, &file, &receipt).unwrap(), 1);
    assert_eq!(fs::read(&record).unwrap(), legacy.as_bytes());
    let mut owner = inbox(&dst, "receiver").await;
    owner.handle().apply(message(2)).await.unwrap();
    owner.close().await.unwrap();
    assert_eq!(inspect(&dst).unwrap().committed_through, 2);
    substitute(&dst, 0).await;
    reject_replay(&dst).await;
}

#[tokio::test]
async fn legacy_receipt_cannot_admit_a_substitute_stream() {
    for revision in [1, 2] {
        let (_source, dst, file, receipt) = imported().await;
        fs::write(dst.0.join("inbox.received"), format!("{receipt} 1")).unwrap();
        substitute(&dst, revision).await;
        assert!(receive(&dst, &file, &receipt).is_err());
        reject_replay(&dst).await;
    }
}

#[tokio::test]
async fn legacy_receipt_cannot_attest_a_substitute_or_export_it() {
    let (_source, dst, _file, receipt) = imported().await;
    fs::write(dst.0.join("inbox.received"), format!("{receipt} 1")).unwrap();
    substitute(&dst, 1).await;
    assert!(inspect(&dst).is_err());
    assert!(inbox_transfer::lock_staged(
        &dst.0,
        &receipt,
        "receiver",
        "/state",
        schema(),
        InboxLimits::default()
    )
    .is_err());
    let next = Scratch::new();
    let ticket = inbox_transfer::prepare(&next.0).unwrap();
    assert!(
        inbox_transfer::seal(&dst.0, ticket, "receiver", "/state", InboxLimits::default()).is_err()
    );
}

#[tokio::test]
async fn legacy_advanced_snapshot_requires_its_original_seal() {
    let (_source, dst, file, receipt) = imported().await;
    let mut owner = inbox(&dst, "receiver").await;
    owner.handle().apply(message(2)).await.unwrap();
    owner.close().await.unwrap();
    let record = dst.0.join("inbox.received");
    let legacy = format!("{receipt} 1");
    fs::write(&record, &legacy).unwrap();
    assert!(inspect(&dst).is_err());
    assert_eq!(receive(&dst, &file, &receipt).unwrap(), 1);
    assert_eq!(inspect(&dst).unwrap().committed_through, 2);
    assert_eq!(fs::read(&record).unwrap(), legacy.as_bytes());
    let mut owner = inbox(&dst, "receiver").await;
    owner.handle().apply(message(1)).await.unwrap();
    assert_eq!(value(&owner.handle().snapshot().state), 14);
    owner.close().await.unwrap();
    substitute(&dst, 2).await;
    reject_replay(&dst).await;
}

#[tokio::test]
async fn legacy_exact_digest_is_read_only_until_exclusive_open() {
    let (_source, dst, _file, receipt) = imported().await;
    let record = dst.0.join("inbox.received");
    let history = dst.0.join("inbox.received.history");
    let text = format!("{receipt} 1");
    fs::write(&record, &text).unwrap();
    assert_eq!(inspect(&dst).unwrap().outcome, DeliveryOutcome::Committed);
    assert!(!history.exists());
    let mut owner = inbox(&dst, "receiver").await;
    assert!(history.is_file());
    owner.handle().apply(message(2)).await.unwrap();
    owner.close().await.unwrap();
    assert_eq!(fs::read(&record).unwrap(), text.as_bytes());
    assert_eq!(inspect(&dst).unwrap().committed_through, 2);
    fs::remove_file(&history).unwrap();
    assert!(inspect(&dst).is_err());
    reject_replay(&dst).await;
}

#[tokio::test]
async fn legacy_proof_is_bound_to_its_receipt_and_cannot_be_ignored() {
    let (_source, dst, file, receipt) = imported().await;
    let record = dst.0.join("inbox.received");
    let history = dst.0.join("inbox.received.history");
    fs::write(&record, format!("{receipt} 1")).unwrap();
    receive(&dst, &file, &receipt).unwrap();
    let proof = fs::read(&history).unwrap();
    let (_other, _other_dst, _other_file, other_id) = imported().await;
    fs::write(&record, format!("{other_id} 1")).unwrap();
    assert!(inspect(&dst).is_err());
    fs::write(&record, format!("{receipt} 1")).unwrap();
    fs::write(&history, &proof[..proof.len() - 1]).unwrap();
    assert!(inspect(&dst).is_err());
    assert!(receive(&dst, &file, &receipt).is_err());
    reject_replay(&dst).await;
    fs::write(&history, proof).unwrap();
    fs::remove_file(&record).unwrap();
    assert!(inspect(&dst).is_err());
    reject_replay(&dst).await;
}

fn fence() -> StreamRetirement {
    StreamRetirement {
        source: "source".into(),
        session: "session".into(),
        through: 1,
    }
}

#[tokio::test]
async fn restored_active_snapshot_cannot_revive_an_imported_retired_stream() {
    let source = Scratch::new();
    let dst = Scratch::new();
    let mut owner = inbox(&source, "receiver").await;
    owner.handle().apply(message(1)).await.unwrap();
    let active = fs::read(source.0.join("inbox.state")).unwrap();
    owner.handle().retire_streams(&[fence()]).await.unwrap();
    owner.close().await.unwrap();
    let id = inbox_transfer::prepare(&dst.0).unwrap();
    let (file, receipt) =
        inbox_transfer::seal(&source.0, id, "receiver", "/state", InboxLimits::default()).unwrap();
    receive(&dst, &file, &receipt).unwrap();
    assert!(inspect(&dst).unwrap().stream_retired);
    fs::write(dst.0.join("inbox.state"), active).unwrap();
    assert!(inspect(&dst).is_err());
    reject_replay(&dst).await;
}

#[tokio::test]
async fn imported_streams_can_split_across_smaller_active_and_retired_maps() {
    let source = Scratch::new();
    let dst = Scratch::new();
    let mut owner = inbox(&source, "receiver").await;
    let mut second = message(1);
    second.session = "second".into();
    owner.handle().apply(message(1)).await.unwrap();
    owner.handle().apply(second.clone()).await.unwrap();
    owner.close().await.unwrap();
    let id = inbox_transfer::prepare(&dst.0).unwrap();
    let (file, receipt) =
        inbox_transfer::seal(&source.0, id, "receiver", "/state", InboxLimits::default()).unwrap();
    assert_eq!(receive(&dst, &file, &receipt).unwrap(), 2);
    let mut current = inbox(&dst, "receiver").await;
    current.handle().retire_streams(&[fence()]).await.unwrap();
    second.sequence = 2;
    current.handle().apply(second.clone()).await.unwrap();
    current.close().await.unwrap();
    let limits = InboxLimits {
        max_streams: 1,
        max_stream_bytes: 13,
        ..Default::default()
    };
    let mut restored = TransactionalInbox::open(
        &dst.0,
        "receiver",
        "/state",
        Bytes::copy_from_slice(&0u64.to_le_bytes()),
        limits,
        add,
    )
    .await
    .unwrap();
    let handle = restored.handle();
    handle.apply(second).await.unwrap();
    assert!(matches!(
        handle.apply(message(2)).await,
        Err(InboxError::Invalid(_))
    ));
    let view = handle.snapshot();
    assert_eq!(
        (
            view.revision,
            value(&view.state),
            view.retired_streams,
            view.streams
        ),
        (3, 21, 1, 1)
    );
    restored.close().await.unwrap();
    assert_eq!(receive(&dst, &file, &receipt).unwrap(), 2);
}
