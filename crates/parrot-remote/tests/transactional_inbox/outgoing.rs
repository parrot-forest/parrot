// SPDX-License-Identifier: AGPL-3.0-only
use super::*;

async fn restored(remove_export: bool) {
    let (src, dst, file, receipt) = sealed().await;
    install(&dst, &file, &receipt);
    let main = src.0.join("inbox.state");
    let bytes = fs::read(&file).unwrap();
    fs::write(&main, &bytes).unwrap();
    if remove_export {
        fs::remove_file(&file).unwrap();
    }
    let next = src.0.join("inbox.next");
    fs::write(&next, b"retain").unwrap();
    let mut live = inbox(&dst, "receiver").await;
    live.handle().apply(message(2)).await.unwrap();
    let opened = TransactionalInbox::open(
        &src.0,
        "receiver",
        "/state",
        Bytes::copy_from_slice(&0u64.to_le_bytes()),
        InboxLimits::default(),
        add,
    )
    .await;
    if let Ok(mut old) = opened {
        old.handle().apply(message(2)).await.unwrap();
        let replay = old.handle().snapshot();
        let committed = live.handle().snapshot();
        old.close().await.unwrap();
        live.close().await.unwrap();
        panic!(
            "two active owners: source={}, destination={}",
            value(&replay.state),
            value(&committed.state)
        );
    }
    assert!(matches!(opened, Err(InboxError::Storage(_))));
    assert_eq!(value(&live.handle().snapshot().state), 14);
    live.close().await.unwrap();
    assert_eq!(fs::read(&main).unwrap(), bytes);
    assert_eq!(fs::read(next).unwrap(), b"retain");
}

#[tokio::test]
async fn restored_snapshot_cannot_reactivate_exporter() {
    restored(false).await;
}

#[tokio::test]
async fn uploaded_snapshot_cannot_reactivate_exporter() {
    restored(true).await;
}

#[tokio::test]
async fn mixed_source_cannot_answer_delivery_queries() {
    let (src, dst, file, receipt) = sealed().await;
    install(&dst, &file, &receipt);
    verify_successor(&dst).await;
    fs::copy(&file, src.0.join("inbox.state")).unwrap();
    let answer = TransactionalInbox::inspect_delivery(
        &src.0,
        "receiver",
        "/state",
        "source",
        "session",
        2,
        InboxLimits::default(),
    );
    assert!(
        matches!(answer, Err(InboxError::Storage(_))),
        "stale answer: {answer:?}"
    );
}

#[tokio::test]
async fn mixed_source_cannot_issue_a_second_seal() {
    let (src, dst, file, receipt) = sealed().await;
    install(&dst, &file, &receipt);
    fs::copy(&file, src.0.join("inbox.state")).unwrap();
    let other = Scratch::new();
    let ticket = inbox_transfer::prepare(&other.0).unwrap();
    let outcome =
        inbox_transfer::seal(&src.0, ticket, "receiver", "/state", InboxLimits::default());
    assert!(outcome.is_err(), "second seal: {outcome:?}");
    assert!(src.0.join("inbox.state").is_file());
    assert!(file.is_file());
}

#[tokio::test]
async fn seal_retry_cannot_rebind_ticket_to_another_valid_snapshot() {
    let (src, dst, file, receipt) = sealed().await;
    let ticket = inbox_transfer::prepare(&dst.0).unwrap();
    let retry =
        || inbox_transfer::seal(&src.0, ticket, "receiver", "/state", InboxLimits::default());
    let original = fs::read(&file).unwrap();
    let alternate = Scratch::new();
    let mut owner = inbox(&alternate, "receiver").await;
    owner.close().await.unwrap();
    fs::copy(alternate.0.join("inbox.state"), &file).unwrap();
    let result = retry();
    assert!(result.is_err(), "rebound ticket: {result:?}");
    fs::write(&file, original).unwrap();
    assert_eq!(retry().unwrap(), (file, receipt));
}

#[tokio::test]
async fn another_seal_does_not_prove_the_requested_export() {
    let (_src, dst, file, receipt) = sealed().await;
    install(&dst, &file, &receipt);
    let next = Scratch::new();
    let id = inbox_transfer::prepare(&next.0).unwrap();
    inbox_transfer::seal(&dst.0, id, "receiver", "/state", InboxLimits::default()).unwrap();
    let other = Scratch::new();
    let wrong = inbox_transfer::prepare(&other.0).unwrap();
    let result = inbox_transfer::retained_seal_receipt(
        &dst.0,
        wrong,
        &receipt,
        "receiver",
        "/state",
        InboxLimits::default(),
    );
    assert!(
        result.is_err(),
        "accepted wrong ticket as uploaded: {result:?}"
    );
}
