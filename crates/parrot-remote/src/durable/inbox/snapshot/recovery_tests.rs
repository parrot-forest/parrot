// SPDX-License-Identifier: AGPL-3.0-only
use super::super::*;
use std::fs;

type Entry = ((&'static str, &'static str), u64);
fn row(session: &'static str, n: u64) -> Entry {
    (("sender", session), n)
}

// A bincode map and a sequence of entries have identical framing. Building
// the bytes independently allows duplicate keys that BTreeMap would collapse.
fn checkpoint(revision: u64, active: &[Entry], retired: &[Entry]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let version = if retired.is_empty() { 1u8 } else { 2 };
    let state = (
        version,
        "node",
        "/orders",
        revision,
        Bytes::from_static(b"committed"),
        active,
    );
    let config = bincode::config::standard();
    let body = if version == 1 {
        bincode::serde::encode_to_vec(state, config).unwrap()
    } else {
        bincode::serde::encode_to_vec((state, retired), config).unwrap()
    };
    let mut bytes = b"PINBOX1\0".to_vec();
    bytes.extend_from_slice(&crc32(&body).to_le_bytes());
    bytes.extend_from_slice(&body);
    fs::write(dir.path().join("inbox.state"), bytes).unwrap();
    fs::write(dir.path().join(".parrot-inbox.lock"), []).unwrap();
    dir
}

fn inspect(dir: &Path, session: &str, sequence: u64) -> Result<DeliveryInspection, InboxError> {
    TransactionalInbox::inspect_delivery(
        dir,
        "node",
        "/orders",
        "sender",
        session,
        sequence,
        InboxLimits::default(),
    )
}

fn reject(revision: u64, active: &[Entry], retired: &[Entry]) {
    let dir = checkpoint(revision, active, retired);
    let path = dir.path();
    let committed = fs::read(path.join("inbox.state")).unwrap();
    fs::write(path.join("inbox.next"), b"preserve").unwrap();
    let outcome = inspect(path, "a", 2);
    assert!(
        matches!(outcome, Err(InboxError::Storage(_))),
        "unexpected inspection {outcome:?}"
    );
    assert!(matches!(
        Store::open(
            path.into(),
            "node".into(),
            "/orders".into(),
            None,
            InboxLimits::default()
        ),
        Err(InboxError::Storage(_))
    ));
    assert_eq!(fs::read(path.join("inbox.next")).unwrap(), b"preserve");
    assert_eq!(fs::read(path.join("inbox.state")).unwrap(), committed);
}

#[test]
fn inflated_watermark_cannot_claim_uncommitted_work() {
    reject(1, &[row("a", 2)], &[]);
}

#[test]
fn total_includes_retired_streams_and_cannot_overflow() {
    reject(5, &[row("b", 1)], &[row("a", 2)]);
    reject(0, &[row("a", u64::MAX)], &[row("b", 1)]);
}

#[test]
fn duplicates_must_not_collapse_into_an_apparently_valid_total() {
    reject(2, &[row("a", 1), row("a", 2)], &[]);
    reject(2, &[], &[row("a", 1), row("a", 2)]);
}

#[tokio::test]
async fn invalid_pending_envelope_cannot_discard_a_recovery_file() {
    for (sequence, receiver) in [(1, "node"), (3, "node"), (2, "other")] {
        let dir = checkpoint(1, &[row("a", 1)], &[]);
        let path = dir.path();
        let limits = InboxLimits::default();
        let (store, _) =
            Store::open(path.into(), "node".into(), "/orders".into(), None, limits).unwrap();
        let message = DurableEnvelope {
            source: "sender".into(),
            session: "a".into(),
            sequence,
            receiver: receiver.into(),
            path: "/orders".into(),
            type_key: "append".into(),
            payload: Bytes::from_static(b"A"),
        };
        store
            .write(&store.saved, snapshot::Write::Accept(&message))
            .unwrap();
        drop(store);
        let main = fs::read(path.join("inbox.state")).unwrap();
        let next = path.join("inbox.next");
        fs::write(&next, b"preserve").unwrap();
        let error = inspect(path, "a", 2).unwrap_err();
        let result =
            TransactionalInbox::open(path, "node", "/orders", Bytes::new(), limits, |_, _| {
                panic!("invalid pending input reached a handler")
            })
            .await;
        for failure in [
            error,
            result.err().expect("invalid pending input was accepted"),
        ] {
            match (sequence, failure) {
                (1, InboxError::Storage(e)) => assert_eq!(e, "pending sequence already committed"),
                (
                    3,
                    InboxError::Gap {
                        expected: 2,
                        received: 3,
                    },
                ) => {}
                (2, InboxError::Invalid(e)) => assert_eq!(e, "receiver binding mismatch"),
                (_, other) => panic!("unexpected recovery error: {other}"),
            }
        }
        assert!(
            next.exists(),
            "removed recovery file before validating pending input"
        );
        assert_eq!(fs::read(&next).unwrap(), b"preserve");
        assert_eq!(fs::read(path.join("inbox.state")).unwrap(), main);
    }
}

#[test]
fn seal_retry_must_validate_even_without_the_live_snapshot() {
    let dir = checkpoint(3, &[row("a", 1)], &[row("a", 2)]);
    let ticket = uuid::Uuid::new_v4();
    let sealed = dir.path().join(format!("inbox.sealed-{ticket}"));
    fs::rename(dir.path().join("inbox.state"), &sealed).unwrap();
    let outcome = transfer::seal(
        dir.path(),
        ticket,
        "node",
        "/orders",
        InboxLimits::default(),
    );
    assert!(
        matches!(outcome, Err(InboxError::Storage(_))),
        "issued invalid receipt: {outcome:?}"
    );
    assert!(sealed.is_file());
}

#[test]
fn valid_active_and_retired_histories_survive_inspection_and_handoff() {
    for retired in [vec![], vec![row("a", 2)]] {
        let revision = if retired.is_empty() { 1 } else { 3 };
        let dir = checkpoint(revision, &[row("b", 1)], &retired);
        let outcome = inspect(dir.path(), "b", 1).unwrap();
        assert_eq!(outcome.outcome, DeliveryOutcome::Committed);
        assert_eq!(outcome.revision, revision);
        assert_eq!(
            inspect(dir.path(), "b", 2).unwrap().outcome,
            DeliveryOutcome::Unrecorded
        );
        if revision == 3 {
            let archived = inspect(dir.path(), "a", 2).unwrap();
            assert!(archived.stream_retired);
            assert_eq!(archived.outcome, DeliveryOutcome::Committed);
        }
        let ticket = uuid::Uuid::new_v4();
        let seal = || {
            transfer::seal(
                dir.path(),
                ticket,
                "node",
                "/orders",
                InboxLimits::default(),
            )
            .unwrap()
        };
        assert_eq!(seal(), seal());
    }
}
