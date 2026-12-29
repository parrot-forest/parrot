use super::*;
use parrot_orchestration_durable::postgres::FeedPage;
#[path = "../support/feed.rs"]
mod contract;

async fn configure(
    db: &PostgresAtomicDurableStore,
    owner: PostgresRunSupervisor,
    dir: &TempDir,
) -> PostgresRunSupervisor {
    assert!(owner.clone().with_feed_retention().is_err());
    let mut supervisor = owner
        .with_event_retention(policy(), backend(dir))
        .await
        .unwrap()
        .with_feed_retention()
        .unwrap();
    change(
        db,
        "update orchestration_runs set updated_at=now()-interval '65 days' where application_id=$1",
    )
    .await;
    assert_eq!(supervisor.archive_feed_page().await.unwrap().runs, 0);
    assert_eq!(supervisor.archive_completed_page().await.unwrap().runs, 1);
    assert_eq!(supervisor.archive_feed_page().await.unwrap().runs, 0);
    change(db,"update orchestration_feed set body=jsonb_set(body,'{occurred_unix_ms}','1000') where application_id=$1").await;
    supervisor
}

#[tokio::test]
async fn expired_monitor_and_lossless_consumer_cross_the_same_boundary() {
    let Some((db, owner, cp)) = run().await else {
        return;
    };
    let dir = TempDir::new().unwrap();
    let mut owner = configure(&db, owner, &dir)
        .await
        .with_payload_retention()
        .unwrap();
    assert_eq!(owner.archive_payloads_page().await.unwrap().checkpoints, 1);
    change(&db,"update orchestration_feed set body=jsonb_set(body,'{occurred_unix_ms}',to_jsonb(floor(extract(epoch from now())*1000)::bigint)) where application_id=$1 and sequence=4").await;
    let initial = db.read_feed(RUN, 0, 1024).await.unwrap();
    assert!(initial.len() > 4);
    db.ack_feed(RUN, "jobs", 1, &initial[0].event_id)
        .await
        .unwrap();
    let mut peer = owner.clone();
    let (a, b) = tokio::join!(owner.archive_feed_page(), peer.archive_feed_page());
    assert_eq!(a.unwrap().events + b.unwrap().events, 3);
    let FeedPage::CursorExpired(snap) = db.read_feed_page(RUN, 1, 5).await.unwrap() else {
        panic!()
    };
    assert_eq!(snap.through, 3);
    assert_eq!(snap.counts.values().sum::<u64>(), 3);
    assert!(db.read_feed(RUN, 1, 3).await.is_err());
    assert_eq!(
        db.read_feed_page(RUN, 3, 1).await.unwrap(),
        FeedPage::Events(vec![initial[3].clone()])
    );
    let mut forged = snap.clone();
    forged.prefix_digest[0] ^= 1;
    assert!(db
        .ack_feed_snapshot(RUN, "monitor", 0, &forged)
        .await
        .is_err());
    assert!(db
        .ack_feed_snapshot(RUN, "monitor", 1, &snap)
        .await
        .is_err());
    for _ in 0..2 {
        db.ack_feed_snapshot(RUN, "monitor", 0, &snap)
            .await
            .unwrap();
    }
    assert_eq!(db.feed_cursor(RUN, "monitor").await.unwrap(), 3);
    assert_eq!(db.feed_cursor(RUN, "jobs").await.unwrap(), 1);
    let reader = db
        .clone()
        .with_event_archive(policy(), backend(&dir))
        .unwrap();
    assert_eq!(reader.read_feed(RUN, 1, 4).await.unwrap(), initial[1..5]);
    contract::shared_contract(&reader, RUN).await;
    assert!(reader
        .ack_feed(RUN, "jobs", 3, &initial[2].event_id)
        .await
        .is_err());
    assert!(reader
        .ack_feed(RUN, "jobs", 2, &initial[0].event_id)
        .await
        .is_err());
    for _ in 0..2 {
        let (send, mut recv) = tokio::sync::mpsc::channel(1);
        let clone = reader.clone();
        let task = tokio::spawn(async move {
            clone
                .stream_feed(RUN, "jobs", send, &CancellationHandle::new())
                .await
        });
        assert_eq!(
            timeout(Duration::from_secs(3), recv.recv())
                .await
                .unwrap()
                .unwrap(),
            initial[1]
        );
        drop(recv);
        task.await.unwrap().unwrap();
    }
    for _ in 0..2 {
        reader
            .ack_feed(RUN, "jobs", 2, &initial[1].event_id)
            .await
            .unwrap();
    }
    owner.restore_archived_run(RUN).await.unwrap();
    assert_eq!(db.read_feed(RUN, 0, 1024).await.unwrap(), initial);
    assert_eq!(db.load(RUN).await.unwrap().unwrap(), cp);
    assert_eq!(db.feed_cursor(RUN, "jobs").await.unwrap(), 2);
    assert_eq!(db.feed_cursor(RUN, "monitor").await.unwrap(), 3);
    assert!(db.ack_feed_snapshot(RUN, "late", 0, &snap).await.is_err());
}

#[tokio::test]
async fn feed_service_handoff_keeps_cursor_across_pools_and_rejects_stale_snapshot() {
    use parrot_orchestration_durable::service::{
        serve_tcp, DurableServiceClient, FeedAccess, FeedService, TcpDurableServiceTransport,
    };
    use parrot_orchestration_runtime::feed::EventFeed;
    use std::sync::Arc;
    let Some((db, owner, _)) = run().await else {
        return;
    };
    let dir = TempDir::new().unwrap();
    let mut owner = configure(&db, owner, &dir).await;
    change(&db,"update orchestration_feed set body=jsonb_set(body,'{occurred_unix_ms}',to_jsonb(floor(extract(epoch from now())*1000)::bigint)) where application_id=$1 and sequence=4").await;
    let original = db.read_feed(RUN, 0, 1024).await.unwrap();
    assert!(original.len() > 4);
    assert_eq!(owner.archive_feed_page().await.unwrap().events, 3);
    let mut old = None;
    for round in 0..2 {
        let pool = sqlx::PgPool::connect_with((*db.pool().connect_options()).clone())
            .await
            .unwrap();
        let replica = PostgresAtomicDurableStore::new(pool.clone(), db.namespace().clone())
            .with_event_archive(policy(), backend(&dir))
            .unwrap();
        let server = FeedService::new(Arc::new(replica), RUN, "ops", FeedAccess::Monitor).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = DurableServiceClient::new(
            Arc::new(TcpDurableServiceTransport::new(
                listener.local_addr().unwrap().to_string(),
            )),
            db.namespace().clone(),
        );
        let task = tokio::spawn(serve_tcp(listener, Arc::new(server)));
        if round == 0 {
            let FeedPage::CursorExpired(snapshot) =
                client.read_feed_page(RUN, 0, 10).await.unwrap()
            else {
                panic!()
            };
            client
                .ack_feed_snapshot(RUN, "ops", 0, &snapshot)
                .await
                .unwrap();
            old = Some(snapshot);
        } else {
            assert_eq!(client.feed_cursor(RUN, "ops").await.unwrap(), 3);
            assert_eq!(client.read_feed(RUN, 0, 1024).await.unwrap(), original);
            client
                .ack_feed(RUN, "ops", 4, &original[3].event_id)
                .await
                .unwrap();
            assert!(client
                .ack_feed_snapshot(RUN, "ops", 0, old.as_ref().unwrap())
                .await
                .is_err());
            assert_eq!(client.feed_cursor(RUN, "ops").await.unwrap(), 4);
        }
        task.abort();
        let _ = task.await;
        pool.close().await;
    }
    assert_eq!(db.feed_cursor(RUN, "ops").await.unwrap(), 4);
}

#[tokio::test]
async fn impossible_snapshot_blocks_both_read_and_ack_even_with_matching_digest() {
    use sha2::{Digest, Sha256};
    let Some((db, owner, _)) = run().await else {
        return;
    };
    let dir = TempDir::new().unwrap();
    let mut owner = configure(&db, owner, &dir).await;
    assert!(owner.archive_feed_page().await.unwrap().events > 1);
    let FeedPage::CursorExpired(mut snap) = db.read_feed_page(RUN, 0, 1).await.unwrap() else {
        panic!("expected a retained prefix");
    };
    let through = snap.through;
    snap.latest
        .values_mut()
        .find(|e| e.sequence < through)
        .unwrap()
        .sequence = through;
    let body = serde_json::to_vec(&snap).unwrap();
    let count = sqlx::query(
        "update orchestration_feed_snapshots set body=$2,digest=$3 where application_id=$1",
    )
    .bind(&db.namespace().application_id)
    .bind(&body)
    .bind(Sha256::digest(&body).to_vec())
    .execute(db.pool())
    .await
    .unwrap()
    .rows_affected();
    assert_eq!(count, 1);
    assert!(matches!(
        db.read_feed_page(RUN, 0, 1).await,
        Err(DurableError::Conflict)
    ));
    assert!(matches!(
        db.ack_feed_snapshot(RUN, "monitor", 0, &snap).await,
        Err(DurableError::Conflict)
    ));
    assert_eq!(db.feed_cursor(RUN, "monitor").await.unwrap(), 0);
}

#[tokio::test]
async fn fully_archived_cursor_requires_the_matching_head() {
    let Some((db, owner, _)) = run().await else {
        return;
    };
    let dir = TempDir::new().unwrap();
    let mut owner = configure(&db, owner, &dir).await;
    let total = db.read_feed(RUN, 0, 1024).await.unwrap().len() as u64;
    assert!(total > 1);
    assert_eq!(owner.archive_feed_page().await.unwrap().events, total);
    let FeedPage::CursorExpired(snap) = db.read_feed_page(RUN, 0, 1).await.unwrap() else {
        panic!("expected a retained prefix");
    };
    db.ack_feed_snapshot(RUN, "monitor", 0, &snap)
        .await
        .unwrap();
    assert_eq!(db.feed_cursor(RUN, "monitor").await.unwrap(), total);
    change(
        &db,
        "update orchestration_feed_heads set last_sequence=last_sequence-1 where application_id=$1",
    )
    .await;
    assert!(matches!(
        db.feed_cursor(RUN, "monitor").await,
        Err(DurableError::Conflict)
    ));
    assert!(matches!(
        db.ack_feed_snapshot(RUN, "other", 0, &snap).await,
        Err(DurableError::Conflict)
    ));
    change(
        &db,
        "update orchestration_feed_heads set last_sequence=last_sequence+1 where application_id=$1",
    )
    .await;
    assert_eq!(db.feed_cursor(RUN, "other").await.unwrap(), 0);
}

#[tokio::test]
async fn missing_or_corrupt_segment_rolls_back_history_restore() {
    let Some((db, owner, _)) = run().await else {
        return;
    };
    let dir = TempDir::new().unwrap();
    let mut owner = configure(&db, owner, &dir).await;
    let initial = db.read_feed(RUN, 0, 1024).await.unwrap();
    let history = exported(&db).await;
    let old = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|f| f.unwrap().path())
        .collect::<Vec<_>>();
    assert_eq!(
        owner.archive_feed_page().await.unwrap().events,
        initial.len() as u64
    );
    let reader = db
        .clone()
        .with_event_archive(policy(), backend(&dir))
        .unwrap();
    let file = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|f| f.unwrap().path())
        .find(|p| !old.contains(p))
        .unwrap();
    let data = std::fs::read(&file).unwrap();
    std::fs::write(&file, b"bad").unwrap();
    assert!(reader.read_feed(RUN, 0, 1).await.is_err());
    assert!(owner.restore_archived_run(RUN).await.is_err());
    assert_eq!(exported(&db).await, history);
    std::fs::write(&file, data).unwrap();
    assert_eq!(reader.read_feed(RUN, 0, 1024).await.unwrap(), initial);
    change(
        &db,
        "delete from orchestration_feed_segments where application_id=$1",
    )
    .await;
    assert!(owner.restore_archived_run(RUN).await.is_err());
    assert_eq!(exported(&db).await, history);
    assert!(reader.read_feed(RUN, 0, 1).await.is_err());
}

#[tokio::test]
async fn stale_policy_failed_readback_and_protected_prefix_do_not_advance() {
    let Some((db, owner, _)) = run().await else {
        return;
    };
    let dir = TempDir::new().unwrap();
    let mut current = configure(&db, owner.clone(), &dir).await;
    let mut stale = current.clone();
    let mut broken = owner
        .with_event_retention(
            policy(),
            Arc::new(BadReadback(backend(&dir), AtomicUsize::new(1))),
        )
        .await
        .unwrap()
        .with_feed_retention()
        .unwrap();
    assert!(broken.archive_feed_page().await.is_err());
    let original = db.read_feed(RUN, 0, 1024).await.unwrap();
    let mut next = policy();
    next.event_days += 1;
    current
        .revise_retention("extend", 1, next, backend(&dir))
        .await
        .unwrap();
    assert!(matches!(
        stale.archive_feed_page().await,
        Err(DurableError::Conflict)
    ));
    assert_eq!(db.read_feed(RUN, 0, 1024).await.unwrap(), original);
    for kind in ["RunUnknown", "DecisionEvaluated"] {
        let sql = format!(
            r#"update orchestration_feed set body=body || jsonb_build_object('event_type','{kind}','occurred_unix_ms',floor(extract(epoch from now()-interval '20 days')*1000)::bigint) where application_id=$1 and sequence=1"#
        );
        change(&db, &sql).await;
        assert_eq!(current.archive_feed_page().await.unwrap().events, 0);
    }
    change(&db,"update orchestration_feed set body=jsonb_set(body,'{occurred_unix_ms}','1000') where application_id=$1").await;
    assert_eq!(
        current.archive_feed_page().await.unwrap().events,
        original.len() as u64
    );
}

#[tokio::test]
async fn multiple_segments_replay_and_reject_obsolete_snapshot() {
    let Some((db, owner, _)) = run().await else {
        return;
    };
    let dir = TempDir::new().unwrap();
    let mut owner = configure(&db, owner, &dir).await;
    change(&db,"with positions as (
        update orchestration_feed_heads set last_sequence=last_sequence+256 where application_id=$1 returning *
    ), batch as (select h.*,n,gen_random_uuid() id from positions h, lateral generate_series(h.last_sequence-255,h.last_sequence) n)
    insert into orchestration_feed(application_id,runtime_id,tenant_id,run_id,sequence,event_id,body)
        select application_id,runtime_id,tenant_id,run_id,n,id,f.body||jsonb_build_object('event_id',id,'sequence',n)
        from batch join orchestration_feed f using(application_id,runtime_id,tenant_id,run_id) where f.sequence=1").await;
    let original = db.read_feed(RUN, 0, 1024).await.unwrap();
    assert_eq!(owner.archive_feed_page().await.unwrap().events, 128);
    let FeedPage::CursorExpired(first) = db.read_feed_page(RUN, 0, 1).await.unwrap() else {
        panic!()
    };
    assert_eq!(owner.archive_feed_page().await.unwrap().events, 128);
    assert!(db
        .ack_feed_snapshot(RUN, "report", 0, &first)
        .await
        .is_err());
    let reader = db
        .clone()
        .with_event_archive(policy(), backend(&dir))
        .unwrap();
    assert_eq!(
        reader.read_feed(RUN, 127, 131).await.unwrap(),
        original[127..258]
    );
    owner.restore_archived_run(RUN).await.unwrap();
    assert_eq!(db.read_feed(RUN, 0, 1024).await.unwrap(), original);
}
