// SPDX-License-Identifier: AGPL-3.0-only
use super::*;
use crate::raft::ManualClock;
use ownership::{OwnershipCommand as Command, OwnershipStatus};

fn allocate(d: &mut DurableDirectory, key: &str) -> LogIndex {
    let status = d
        .submit_ownership(
            "worker",
            key,
            &Command::Claim {
                resource: key.into(),
                expected: None,
            },
        )
        .unwrap();
    let OwnershipStatus::Applied { index, .. } = status else {
        panic!("{status:?}")
    };
    index
}

#[test]
fn preview_matches_compaction_both_codecs_and_restart() {
    for codec in [false, true] {
        let path = tempfile::tempdir().unwrap();
        let clock = Arc::new(ManualClock::new());
        let open = || {
            let mut d =
                DurableDirectory::open(path.path(), "reports", "node", vec![], clock.clone())
                    .unwrap();
            d.set_compressed_snapshots(codec);
            d
        };
        let mut d = open();
        let report = |d: &DurableDirectory| {
            d.capacity_report(
                &["a", "b", "c", "c"],
                &["a", "c", "d", "d"],
                DirectoryReserve {
                    records: 2,
                    snapshot_bytes: 100,
                },
            )
            .unwrap()
        };
        let empty = report(&d);
        assert_eq!(
            (
                empty.held,
                empty.released,
                empty.new_planned,
                empty.new_migration
            ),
            (0, 0, 3, 1)
        );
        clock.advance(1400);
        d.tick().unwrap();
        let gen = allocate(&mut d, "a");
        allocate(&mut d, "b");
        d.submit_ownership(
            "worker",
            "write",
            &Command::WriteValue {
                resource: "a".into(),
                generation: gen,
                expected_revision: None,
                value: vec![9; ownership::MAX_VALUE_BYTES],
            },
        )
        .unwrap();
        d.submit_ownership(
            "worker",
            "release",
            &Command::Release {
                resource: "a".into(),
                expected: gen,
            },
        )
        .unwrap();
        let original = (d.applied_index(), d.snapshot_index());
        let r = report(&d);
        assert_eq!(r.group, "reports");
        assert_eq!(r.compressed, codec);
        assert_eq!(r.applied_index, original.0);
        assert_eq!(
            (r.held, r.released, r.new_planned, r.new_migration),
            (1, 1, 1, 1)
        );
        assert_eq!(r.remaining_records(), Some(4096 - 6));
        assert_eq!(r.ownership_receipts, 4);
        assert_eq!(r.retained_receipts, 4);
        assert_eq!(report(&d), r);
        assert_eq!(original, (d.applied_index(), d.snapshot_index()));
        d.compact().unwrap();
        let snap = d.raft.snapshot().unwrap();
        assert_eq!(r.applied_term, snap.term);
        assert_eq!(r.footprint, SnapshotFootprint::Encoded(snap.data.len()));
        assert_eq!(
            r.remaining_snapshot_bytes(),
            Some(checkpoint::MAX_BYTES - snap.data.len() - 100)
        );
        assert_eq!(report(&d), r);
        drop(d);
        let d = open();
        assert_eq!(report(&d), r);
    }
}

#[test]
fn boundary_reserves_invalid_keys_and_closed_directory() {
    let path = tempfile::tempdir().unwrap();
    let mut d = DurableDirectory::open(
        path.path(),
        "reports",
        "node",
        vec![],
        Arc::new(ManualClock::new()),
    )
    .unwrap();
    let preview = |d: &DurableDirectory, reserve| d.capacity_report(&["new"], &[], reserve);
    let r = preview(&d, DirectoryReserve::default()).unwrap();
    let exact = DirectoryReserve {
        records: r.remaining_records().unwrap(),
        snapshot_bytes: r.remaining_snapshot_bytes().unwrap(),
    };
    let fit = preview(&d, exact).unwrap();
    assert_eq!(fit.remaining_records(), Some(0));
    assert_eq!(fit.remaining_snapshot_bytes(), Some(0));
    let over = preview(
        &d,
        DirectoryReserve {
            records: usize::MAX,
            snapshot_bytes: usize::MAX,
        },
    )
    .unwrap();
    assert_eq!(over.remaining_records(), None);
    assert_eq!(over.remaining_snapshot_bytes(), None);
    for invalid in ["", "bad\nkey", &"x".repeat(4097)] {
        assert!(d
            .capacity_report(&["ok"], &[invalid], Default::default())
            .is_err());
    }
    d.failure = Some("test".into());
    assert!(matches!(
        preview(&d, exact),
        Err(DurableDirectoryError::Closed)
    ));
}

#[test]
fn retained_history_at_limit_and_oversize_snapshot_are_reported_separately() {
    let path = tempfile::tempdir().unwrap();
    let mut d = DurableDirectory::open(
        path.path(),
        "reports",
        "node",
        vec![],
        Arc::new(ManualClock::new()),
    )
    .unwrap();
    // Exercise the actual state machine without fsync per synthetic log entry.
    let mut index = 0;
    for i in 0..ownership::MAX_RESOURCES {
        let key = format!("{i:04}{}", "x".repeat(4092));
        for command in [
            Command::Claim {
                resource: key.clone(),
                expected: None,
            },
            Command::Release {
                resource: key,
                expected: index + 1,
            },
        ] {
            index += 1;
            let bytes = ownership::encode("worker", &index.to_string(), &command).unwrap();
            d.ownership
                .apply(ownership::decode(&bytes).unwrap(), index, 1);
        }
    }
    let existing = format!("0000{}", "x".repeat(4092));
    let r = d
        .capacity_report(&[&existing], &[], Default::default())
        .unwrap();
    assert_eq!(r.released, 4096);
    assert_eq!(r.remaining_records(), Some(0));
    assert_eq!(r.footprint, SnapshotFootprint::ExceedsLimit);
    assert_eq!(r.remaining_snapshot_bytes(), None);
    let r = d
        .capacity_report(&[&existing], &["fresh"], Default::default())
        .unwrap();
    assert_eq!(r.remaining_records(), None);
}
