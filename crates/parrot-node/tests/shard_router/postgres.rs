// SPDX-License-Identifier: AGPL-3.0-only
use super::*;
use parrot_node::sharding::{
    PostgresPartitionMember, PostgresPartitionMemberFactory, ShardMembership,
};
use sqlx::PgPool;

struct SharedAccount {
    member: PostgresPartitionMember,
    db: PgPool,
    host: PgPool,
}

impl SharedAccount {
    async fn durable(&self, op: &str, value: &str) -> Result<String, sqlx::Error> {
        use parrot_node::sharding::postgres::{Admission, Next, Route, Status, Submission};
        let route = Route {
            tenant: "process-test",
            application: "account",
            unit: b"partition-0",
            version: 2,
            layout: 1,
        };
        if op == "init" {
            let mut tx = self.host.begin().await?;
            let version = self
                .member
                .create_route(
                    &mut tx,
                    Route {
                        version: 1,
                        ..route
                    },
                )
                .await?;
            tx.commit().await?;
            return Ok(version.to_string());
        }
        let ops = self.member.postgres_operations(route)?;
        let mut tx = self.db.begin().await?;
        let receipt = ops
            .accept(
                &mut tx,
                Submission {
                    caller: "test",
                    operation: op,
                    canonical_input: value.as_bytes(),
                    deadline_ms: 4_102_444_800_000,
                    max_items: 1,
                    max_bytes: 64,
                },
            )
            .await?;
        if let Admission::Replay(receipt) = receipt {
            if receipt.status == Status::Completed {
                tx.commit().await?;
                return Ok(String::from_utf8(receipt.result.unwrap()).unwrap());
            }
            assert_eq!(receipt.status, Status::Claimed);
        }
        let Next::Compute(claim) = ops.claim(&mut tx, 60_000).await? else {
            panic!("pending operation was not reclaimed")
        };
        tx.commit().await?;
        let mut tx = self.db.begin().await?;
        if claim.epoch == 1 {
            gate(&mut tx, "member-claimed", 74).await;
        }
        let result = format!("committed-{}", claim.epoch);
        ops.complete(&mut tx, &claim, &claim.input, result.as_bytes())
            .await?;
        tx.commit().await?;
        Ok(result)
    }
}

impl MemoryEntity for SharedAccount {
    fn receive<'a>(&'a mut self, msg: BoxedMessage) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            if let Some(NPut(op, value)) = msg.downcast_ref::<NPut>() {
                let outcome = self.durable(op, value).await.map_err(|e| {
                    ActorError::MessageHandlingError(format!(
                        "member SQLSTATE {}",
                        e.as_database_error().unwrap().code().unwrap()
                    ))
                })?;
                return Ok(Box::new(NGot(Some(outcome))) as BoxedMessage);
            }
            let Some(NInc(delta)) = msg.downcast_ref::<NInc>() else {
                return Ok(Box::new(NTotal(self.member.member().generation)) as BoxedMessage);
            };
            let mut tx = self.db.begin().await.unwrap();
            if *delta == 1000 {
                gate(&mut tx, "member-before", 73).await;
            }
            if let Err(e) = self.member.require_current(&mut tx).await {
                let code = e.as_database_error().unwrap().code().unwrap();
                return Err(ActorError::MessageHandlingError(format!(
                    "member SQLSTATE {code}"
                )));
            }
            let total: i64 = sqlx::query_scalar(
                "INSERT INTO shard_business.member_total AS m VALUES ($1,$2)
                 ON CONFLICT(entity) DO UPDATE SET total=m.total+excluded.total RETURNING total",
            )
            .bind(&self.member.member().key)
            .bind(*delta as i64)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
            tx.commit().await.unwrap();
            Ok(Box::new(NTotal(total as u64)) as BoxedMessage)
        })
    }
}

pub(super) async fn install_shared(node: &RunningNode, config: ShardConfig) -> ShardRouter {
    let business = pool("PARROT_TEST_PG_BUSINESS").await;
    let host = pool("PARROT_TEST_PG_HOST").await;
    node.install_postgres_managed_partitions(
        config,
        PartitionLayout::partitioned("process", 1),
        host.clone(),
        PostgresPartitionMemberFactory::Memory(Arc::new(move |member| {
            Ok(Box::new(SharedAccount {
                member,
                db: business.clone(),
                host: host.clone(),
            }))
        })),
        ShardMembership::DirectProbes,
        Default::default(),
        Default::default(),
    )
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "run bash tools/shard_cluster_gate.sh"]
async fn shared_partition_fences_delayed_member_after_takeover() {
    process_contract(Scenario::SharedPostgres).await;
}

pub(super) async fn exercise_shared(
    remote: &Arc<RemoteActorSystem>,
    authority: &OwnershipClusterClient,
    names: &[&str; 4],
) {
    async fn put(actor: BoxedActorRef, op: &str, input: &str) -> ActorResult<String> {
        Ok(actor
            .send_with_timeout(Box::new(NPut(op.into(), input.into())), Some(WAIT))
            .await?
            .downcast::<NGot>()
            .unwrap()
            .0
            .unwrap())
    }
    async fn add(actor: BoxedActorRef, delta: u64) -> ActorResult<u64> {
        Ok(actor
            .send_with_timeout(Box::new(NInc(delta)), Some(WAIT))
            .await?
            .downcast::<NTotal>()
            .unwrap()
            .0)
    }
    let actor = |i: usize, key: &str| -> BoxedActorRef {
        Box::new(
            remote
                .remote_ref(&format!("parrot://{}/shards/process/{key}", names[i]))
                .unwrap(),
        )
    };
    let admin = pool("PARROT_TEST_PG_ADMIN").await;
    let resource = "/shards/process/partitions/0";
    assert_eq!(add(actor(0, "a"), 5).await.unwrap(), 5);
    assert_eq!(add(actor(0, "b"), 7).await.unwrap(), 7);
    let first = owner(authority, resource).await.unwrap();
    assert_eq!(first.holder.as_deref(), Some(names[0]));
    let mut pause = admin.begin().await.unwrap();
    gate(&mut pause, "member-controller", 73).await;
    gate(&mut pause, "claim-controller", 74).await;
    assert_eq!(put(actor(0, "c"), "init", "").await.unwrap(), "2");
    let pending = tokio::spawn(put(actor(0, "c"), "write", "stored"));
    blocked(&admin, "shard_business_user", Some("member-claimed")).await;
    let delayed = tokio::spawn(add(actor(0, "a"), 1000));
    blocked(&admin, "shard_business_user", Some("member-before")).await;
    assert_eq!(add(actor(1, "b"), 11).await.unwrap(), 18);
    assert_eq!(add(actor(1, "a"), 13).await.unwrap(), 18);
    assert_eq!(
        put(actor(1, "c"), "write", "stored").await.unwrap(),
        "committed-2"
    );
    let second = owner(authority, resource).await.unwrap();
    assert!(second.generation > first.generation);
    assert_eq!(second.holder.as_deref(), Some(names[1]));
    pause.commit().await.unwrap();
    let rejected = pending.await.unwrap().unwrap_err();
    assert!(
        rejected.to_string().contains("SQLSTATE 55000"),
        "{rejected}"
    );
    let err = delayed.await.unwrap().unwrap_err();
    assert!(err.to_string().contains("SQLSTATE 55000"), "{err}");
    assert!(add(actor(0, "b"), 2000)
        .await
        .unwrap_err()
        .to_string()
        .contains("superseded"));
    control(remote, names[0], "close", "").await;
    assert_eq!(
        put(actor(1, "c"), "write", "stored").await.unwrap(),
        "committed-2"
    );
    let conflict = put(actor(1, "c"), "write", "changed").await.unwrap_err();
    assert!(
        conflict.to_string().contains("SQLSTATE P0003"),
        "{conflict}"
    );
    let state: (i64, i64, Vec<u8>) = sqlx::query_as(
        "SELECT revision, through_seq, snapshot FROM parrot_shard.entity_state
         WHERE tenant='process-test' AND entity_key='c'::bytea",
    )
    .fetch_one(&admin)
    .await
    .unwrap();
    assert_eq!(state, (1, 1, b"stored".to_vec()));
    assert_eq!(add(actor(1, "a"), 1).await.unwrap(), 19);
    assert_eq!(add(actor(1, "b"), 2).await.unwrap(), 20);
    assert_eq!(owner(authority, resource).await.unwrap(), second);
}

pub(super) async fn pool(key: &str) -> PgPool {
    PgPool::connect(&std::env::var(key).unwrap()).await.unwrap()
}
pub(super) async fn install(
    node: &RunningNode,
    config: ShardConfig,
    events: Arc<Events>,
) -> ShardRouter {
    let options = std::env::var("PARROT_TEST_PG_HOST")
        .unwrap()
        .parse::<sqlx::postgres::PgConnectOptions>()
        .unwrap();
    let host = PgPool::connect_with(options.application_name(&node.remote.config.node_id))
        .await
        .unwrap();
    let business = pool("PARROT_TEST_PG_BUSINESS").await;
    let factory: ShardFactory = Arc::new(move |entity| {
        events
            .created
            .lock()
            .unwrap()
            .push((entity.key.clone(), entity.generation, None));
        Ok(Box::new(Account {
            pool: business.clone(),
            events: events.clone(),
            entity,
        }))
    });
    if std::env::var_os("SHARD_TEST_SWIM_SEED").is_some() {
        node.install_postgres_shards_with_membership(
            config,
            host,
            factory,
            parrot_node::sharding::ShardMembership::Swim,
        )
        .await
        .unwrap()
    } else {
        node.install_postgres_shards(config, host, factory)
            .await
            .unwrap()
    }
}
struct Account {
    pool: PgPool,
    events: Arc<Events>,
    entity: ShardEntity,
}
impl Drop for Account {
    fn drop(&mut self) {
        self.events.dropped.fetch_add(1, Ordering::SeqCst);
    }
}
pub(super) async fn gate(tx: &mut sqlx::PgTransaction<'_>, phase: &str, key: i64) {
    sqlx::query("SELECT set_config('application_name',$1,true)")
        .bind(phase)
        .execute(&mut **tx)
        .await
        .unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(key)
        .execute(&mut **tx)
        .await
        .unwrap();
}
impl Actor for Account {
    type Config = Box<dyn Any + Send>;
    type Context = dyn ActorContext;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn receive_message<'a>(
        &'a mut self,
        msg: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            if msg.is::<NGet>() {
                let state = self
                    .entity
                    .value
                    .as_ref()
                    .map(|v| v.value.as_ref())
                    .unwrap_or_default();
                return Ok(Box::new(NGot(Some(format!(
                    "{}:{}",
                    self.entity.generation,
                    std::str::from_utf8(state).unwrap()
                )))) as BoxedMessage);
            }
            let NPut(phase, amount) = *msg.downcast::<NPut>().unwrap();
            if phase == "save" {
                let status = self
                    .entity
                    .write_value("before-crash", None, amount.into_bytes(), WAIT)
                    .await?;
                assert!(matches!(
                    status,
                    OwnershipStatus::Applied {
                        outcome: OwnershipOutcome::ValueChanged { .. },
                        ..
                    }
                ));
                return Ok(Box::new(NGot(Some("saved".into()))) as BoxedMessage);
            }
            let mut tx = self.pool.begin().await.unwrap();
            if phase == "before" {
                gate(&mut tx, "shard-before", 41).await;
            }
            let result: Result<i64, _> =
                sqlx::query_scalar("SELECT shard_business.credit($1,$2,$3::text::uuid,$4)")
                    .bind("router-process")
                    .bind(&self.entity.resource)
                    .bind(self.entity.postgres_effect_ticket().unwrap().to_string())
                    .bind(amount.parse::<i64>().unwrap())
                    .fetch_one(&mut *tx)
                    .await;
            let balance = result.map_err(|e| {
                ActorError::MessageHandlingError(format!(
                    "effect SQLSTATE {}",
                    e.as_database_error()
                        .and_then(|db| db.code())
                        .as_deref()
                        .unwrap_or("unknown")
                ))
            })?;
            if phase == "after" {
                gate(&mut tx, "shard-after", 42).await;
            }
            tx.commit().await.unwrap();
            Ok(
                Box::new(NGot(Some(format!("{}:{balance}", self.entity.generation))))
                    as BoxedMessage,
            )
        })
    }
}
pub(super) async fn effect(
    actor: BoxedActorRef,
    amount: i64,
    phase: &'static str,
) -> ActorResult<(u64, i64)> {
    let reply = actor
        .send_with_timeout(Box::new(NPut(phase.into(), amount.to_string())), Some(WAIT))
        .await?
        .downcast::<NGot>()
        .unwrap();
    let (epoch, balance) = reply.0.as_ref().unwrap().split_once(':').unwrap();
    Ok((epoch.parse().unwrap(), balance.parse().unwrap()))
}
pub(super) async fn blocked(admin: &PgPool, role: &str, app: Option<&str>) {
    tokio::time::timeout(WAIT,async {
        loop {
            let waiting:bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE usename=$1 AND ($2::text IS NULL OR application_name=$2) AND cardinality(pg_blocking_pids(pid)) > 0)")
                .bind(role).bind(app).fetch_one(admin).await.unwrap();
            if waiting { break; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap_or_else(|_| panic!("expected a blocked database transaction for {role} {app:?}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL database with shard fence and credit fixture"]
async fn receiver_orders_inflight_effects_and_rejects_a_surviving_actor_after_takeover() {
    process_contract(Scenario::FenceOrder).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL database with shard fence and credit fixture"]
async fn normal_route_recovers_state_on_owner_loss_and_rejoin() {
    process_contract(Scenario::CrashRejoin).await;
}

pub(super) async fn restored(
    actor: &dyn ActorRef,
    previous: u64,
    deadline: tokio::time::Instant,
) -> u64 {
    tokio::time::timeout_at(deadline, async {
        loop {
            if let Ok(reply) = actor.send(Box::new(NGet(String::new()))).await {
                let value = reply.downcast::<NGot>().unwrap().0.unwrap();
                let (epoch, state) = value.split_once(':').unwrap();
                let epoch: u64 = epoch.parse().unwrap();
                if epoch > previous {
                    assert_eq!(state, "saved-before-crash");
                    return epoch;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("normal shard route did not restore state within deadline")
}

pub(super) async fn crash_rejoin(
    remote: &Arc<RemoteActorSystem>,
    authority: &OwnershipClusterClient,
    members: &[NodeAddr],
    peer: &NodeAddr,
    first_config: &std::path::Path,
    a: Process,
) {
    use parrot_remote::sharding::HashRing;
    let names: Vec<_> = members.iter().map(|m| m.node_id.clone()).collect();
    let full = HashRing::new(&names, 256);
    let survivors = HashRing::new(&names[1..], 256);
    let key = (0..1000)
        .map(|i| format!("crash{i}"))
        .find(|k| full.node(k) == Some(&names[0]) && survivors.node(k) == Some(&names[1]))
        .unwrap();
    let resource = format!("/shards/process/{key}");
    // The same client reference enters through C before failure, after loss of
    // A, and after A returns. C must forward to the real holder in all phases.
    let via_c = || -> BoxedActorRef {
        Box::new(
            remote
                .remote_ref(&format!("parrot://{}{resource}", names[2]))
                .unwrap(),
        )
    };
    let old = effect(via_c(), 7, "now").await.unwrap();
    assert_eq!(old.1, 7);
    assert_eq!(
        owner(authority, &resource).await.unwrap().holder,
        Some(names[0].clone())
    );
    let actor = via_c();
    assert_eq!(
        actor
            .send(Box::new(NPut("save".into(), "saved-before-crash".into())))
            .await
            .unwrap()
            .downcast::<NGot>()
            .unwrap()
            .0
            .as_deref(),
        Some("saved")
    );
    let start = tokio::time::Instant::now();
    finish(a, true).await;
    let epoch = restored(actor.as_ref(), old.0, start + Duration::from_secs(5)).await;
    let recovery = start.elapsed();
    assert_eq!(
        owner(authority, &resource).await.unwrap().holder,
        Some(names[1].clone())
    );
    assert_eq!(effect(via_c(), 3, "now").await.unwrap(), (epoch, 10));
    let restarted = process(first_config, members, peer, true).await;
    let back = restored(actor.as_ref(), epoch, tokio::time::Instant::now() + WAIT).await;
    assert_eq!(
        owner(authority, &resource).await.unwrap().holder,
        Some(names[0].clone())
    );
    assert_eq!(effect(via_c(), 2, "now").await.unwrap(), (back, 12));
    eprintln!("automatic crash_recovery_ms={} generations={},{},{} balance=12 route=C hosts=A,B,A state=saved-before-crash", recovery.as_millis(), old.0, epoch, back);
    finish(restarted, false).await;
}

pub(super) async fn exercise(
    remote: &Arc<RemoteActorSystem>,
    authority: &OwnershipClusterClient,
    names: &[&str; 4],
    a: Process,
    b: Process,
) {
    let admin = pool("PARROT_TEST_PG_ADMIN").await;
    let business = pool("PARROT_TEST_PG_BUSINESS").await;
    for stmt in [
        "UPDATE shard_business.account SET balance=0",
        "SELECT parrot_shard.install('x','y',1,'a',gen_random_uuid())",
        "SELECT parrot_shard.heartbeat('router-process','process','router-b.test')",
    ] {
        let err = sqlx::query(stmt).execute(&business).await.unwrap_err();
        assert_eq!(
            err.as_database_error().unwrap().code().as_deref(),
            Some("42501")
        );
    }
    control(remote, names[0], "members", names[0]).await;
    control(remote, names[1], "members", names[0]).await;
    let actor = |node: usize, key: &str| -> BoxedActorRef {
        Box::new(
            remote
                .remote_ref(&format!("parrot://{}/shards/process/{key}", names[node]))
                .unwrap(),
        )
    };
    let old_late = effect(actor(0, "late"), 10, "now").await.unwrap();
    let old_locked = effect(actor(0, "locked"), 20, "now").await.unwrap();
    let mut before = admin.begin().await.unwrap();
    let mut after = admin.begin().await.unwrap();
    gate(&mut before, "coordinator", 41).await;
    gate(&mut after, "coordinator", 42).await;
    let delayed = tokio::spawn(effect(actor(0, "late"), 1000, "before"));
    let locked = tokio::spawn(effect(actor(0, "locked"), 5, "after"));
    blocked(&admin, "shard_business_user", Some("shard-before")).await;
    blocked(&admin, "shard_business_user", Some("shard-after")).await;
    control(remote, names[1], "members", names[1]).await;
    let new_late = effect(actor(1, "late"), 2, "now").await.unwrap();
    assert!(new_late.0 > old_late.0);
    assert_eq!(new_late.1, 12);
    before.commit().await.unwrap();
    assert!(delayed
        .await
        .unwrap()
        .unwrap_err()
        .to_string()
        .contains("SQLSTATE 55000"));
    let replacement = tokio::spawn(effect(actor(1, "locked"), 3, "now"));
    blocked(&admin, "shard_host", None).await;
    assert_eq!(
        owner(authority, "/shards/process/locked")
            .await
            .unwrap()
            .holder
            .as_deref(),
        Some(names[1])
    );
    assert!(!replacement.is_finished());
    after.commit().await.unwrap();
    assert_eq!(locked.await.unwrap().unwrap(), (old_locked.0, 25));
    let new_locked = replacement.await.unwrap().unwrap();
    assert!(new_locked.0 > old_locked.0);
    assert_eq!(new_locked.1, 28);
    assert!(effect(actor(0, "late"), 10000, "now")
        .await
        .unwrap_err()
        .to_string()
        .contains("superseded"));
    finish(a, false).await;
    assert_eq!(
        effect(actor(1, "late"), 1, "now").await.unwrap(),
        (new_late.0, 13)
    );
    finish(b, false).await;
    let active: i64 =
        sqlx::query_scalar("SELECT count(*) FROM parrot_shard.authority WHERE ticket IS NOT NULL")
            .fetch_one(&admin)
            .await
            .unwrap();
    assert_eq!(active, 0);
    eprintln!("live host processes=2 old_delayed=55000 serialized_balance=28 surviving_balance=13 active_after_shutdown={active}");
}
