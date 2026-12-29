use parrot_orchestration_runtime::feed::{EventFeed, FeedPage};

/// Both consumers start at zero. Only the monitoring consumer installs a
/// snapshot. The business consumer must still process every single event.
pub async fn shared_contract(feed: &dyn EventFeed, run: &str) {
    let all = feed.read_feed(run, 0, 1024).await.unwrap();
    assert!(all.len() > 3);
    for (i, e) in all.iter().enumerate() {
        assert_eq!(e.sequence, i as u64 + 1);
        assert!(e.payload.is_none());
    }
    assert!(feed.read_feed_page(run, 0, 0).await.is_err());
    assert!(feed.read_feed_page(run, 0, 1025).await.is_err());
    assert!(feed.read_feed_page(run, u64::MAX, 1).await.is_err());
    let FeedPage::CursorExpired(snap) = feed.read_feed_page(run, 0, 4).await.unwrap() else {
        panic!("expected expired cursor")
    };
    assert_eq!(snap.through, 3);
    assert_eq!(snap.counts.values().sum::<u64>(), 3);
    let mut forged = snap.clone();
    forged.prefix_digest[1] ^= 1;
    assert!(feed
        .ack_feed_snapshot(run, "summary", 0, &forged)
        .await
        .is_err());
    assert!(feed
        .ack_feed_snapshot(run, "summary", 1, &snap)
        .await
        .is_err());
    assert_eq!(feed.feed_cursor(run, "summary").await.unwrap(), 0);
    for _ in 0..2 {
        feed.ack_feed_snapshot(run, "summary", 0, &snap)
            .await
            .unwrap();
    }
    assert_eq!(feed.feed_cursor(run, "summary").await.unwrap(), 3);
    assert_eq!(
        feed.read_feed_page(run, 3, 1).await.unwrap(),
        FeedPage::Events(vec![all[3].clone()])
    );
    assert!(feed
        .ack_feed(run, "each", 2, &all[1].event_id)
        .await
        .is_err());
    assert!(feed
        .ack_feed(run, "each", 1, &all[1].event_id)
        .await
        .is_err());
    assert_eq!(feed.feed_cursor(run, "each").await.unwrap(), 0);
    for event in &all {
        for _ in 0..2 {
            feed.ack_feed(run, "each", event.sequence, &event.event_id)
                .await
                .unwrap();
        }
    }
    assert!(feed
        .ack_feed(run, "each", 1, &all[0].event_id)
        .await
        .is_err());
    assert_eq!(
        feed.feed_cursor(run, "each").await.unwrap(),
        all.len() as u64
    );
    assert_eq!(feed.feed_cursor(run, "summary").await.unwrap(), 3);
    assert!(feed.feed_cursor(run, "\n").await.is_err());
    assert!(feed
        .read_feed(run, all.len() as u64, 1)
        .await
        .unwrap()
        .is_empty());
}
