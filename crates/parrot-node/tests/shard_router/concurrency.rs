use super::*;
use parrot_node::sharding::{
    FileShardMigrationSnapshotStore, FileShardMigrationStore, MemoryEntity, MemoryEntityFactory,
    PartitionLayout, ShardAuthorityGroups, ShardHostPolicy, ShardMigrationController,
    ShardMigrationPhase, ShardMigrationSnapshot, ShardMigrationSnapshotStore, ShardMigrationStore,
};
use parrot_remote::roles::directory::ownership::OwnershipCommand;
#[cfg(feature = "scheme")]
use parrot_remote::sharding::HashRingAlgorithm;

struct MemberCounter(u64);

impl MemoryEntity for MemberCounter {
    fn receive<'a>(
        &'a mut self,
        message: BoxedMessage,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            if let Some(NInc(delta)) = message.downcast_ref::<NInc>() {
                self.0 += delta;
            }
            Ok(Box::new(NTotal(self.0)) as BoxedMessage)
        })
    }
}

impl Actor for MemberCounter {
    type Config = Box<dyn Any + Send>;
    type Context = dyn ActorContext;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn receive_message<'a>(
        &'a mut self,
        message: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        MemoryEntity::receive(self, message)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_partition_shares_ownership_but_not_key_state() {
    use parrot_node::sharding::{PartitionMember, PartitionMemberFactory};
    use parrot_remote::roles::directory::DirectoryReserve;
    run_node_scenario(
        "concurrency::managed_partition_shares_ownership_but_not_key_state",
        async {
            let (_data, mut directory, node, routes) = isolated(30000).await;
            let groups = std::collections::BTreeMap::from([(
                "full-capacity".to_owned(),
                (directory.handle(), DirectoryReserve::default()),
            )]);
            for family in ["managed-memory", "managed-actor"] {
                let mut cfg = ShardConfig::new(
                    family,
                    vec![NodeAddr::mem("capacity-host")],
                    "full-capacity",
                    routes.clone(),
                );
                cfg.max_entities = 3;
                let layout = PartitionLayout::partitioned(family, 1);
                let activations = Arc::new(Mutex::new(Vec::new()));
                let log = activations.clone();
                let fail = std::sync::atomic::AtomicBool::new(true);
                let create = move |member: PartitionMember| {
                    assert_eq!(member.partition, 0);
                    assert_eq!(member.resource, format!("/shards/{family}/partitions/0"));
                    if member.key == "retry" && fail.swap(false, Ordering::SeqCst) {
                        return Err(ActorError::MessageHandlingError(
                            "injected activation failure".into(),
                        ));
                    }
                    log.lock().unwrap().push(member);
                    Ok(Box::new(MemberCounter(0)))
                };
                let factory = if family == "managed-memory" {
                    PartitionMemberFactory::Memory(Arc::new(move |m| Ok(create(m)?)))
                } else {
                    PartitionMemberFactory::Actor(Arc::new(move |m| Ok(create(m)?)))
                };
                let preview = layout
                    .preflight_managed_partitions(&cfg, &groups, &["a", "b"], &["retry"])
                    .await
                    .unwrap();
                assert_eq!(preview["full-capacity"].new_planned, 1);
                assert_eq!(preview["full-capacity"].new_migration, 0);
                let router = node
                    .install_managed_partitions(
                        cfg.clone(),
                        layout.clone(),
                        factory,
                        Default::default(),
                        Default::default(),
                        Default::default(),
                    )
                    .await
                    .unwrap();
                assert!(router
                    .prepare_layout_migration(PartitionLayout::partitioned(family, 2))
                    .is_err());
                let a = reference(&node, &router, "a").await;
                let b = reference(&node, &router, "b").await;
                let retry = reference(&node, &router, "retry").await;
                let (left, right) =
                    tokio::join!(a.send(Box::new(NInc(2))), b.send(Box::new(NInc(3))));
                assert_eq!(left.unwrap().downcast::<NTotal>().unwrap().0, 2);
                assert_eq!(right.unwrap().downcast::<NTotal>().unwrap().0, 3);
                assert!(retry.send(Box::new(NInc(9))).await.is_err());
                assert_eq!(generation(retry.as_ref()).await, 0);
                let extra = reference(&node, &router, "extra").await;
                assert!(extra.send(Box::new(NGetTotal)).await.is_err());
                let original = activations.lock().unwrap()[0].generation;
                router.passivate("a").await.unwrap();
                assert_eq!(generation(b.as_ref()).await, 3);
                assert_eq!(generation(a.as_ref()).await, 0);
                {
                    let seen = activations.lock().unwrap();
                    assert_eq!(seen.len(), 4);
                    assert!(seen.iter().all(|m| m.generation == original));
                }
                let report = layout
                    .preflight_managed_partitions(&cfg, &groups, &["a", "b"], &[])
                    .await
                    .unwrap();
                assert_eq!(
                    (
                        report["full-capacity"].held,
                        report["full-capacity"].new_planned
                    ),
                    (1, 0)
                );
                for key in ["a", "b", "retry"] {
                    router.passivate(key).await.unwrap();
                }
                let released = layout
                    .preflight_managed_partitions(&cfg, &groups, &["a"], &[])
                    .await
                    .unwrap();
                assert_eq!(
                    (
                        released["full-capacity"].held,
                        released["full-capacity"].new_planned
                    ),
                    (0, 0)
                );
                assert_eq!(generation(extra.as_ref()).await, 0);
                assert!(activations.lock().unwrap().last().unwrap().generation > original);
                router.close().await.unwrap();
            }
            node.shutdown().await.unwrap();
            directory.close().await.unwrap();
        },
    )
    .await;
}

#[cfg(feature = "postgres")]
async fn gate_pool() -> sqlx::PgPool {
    sqlx::PgPool::connect_with(
        sqlx::postgres::PgConnectOptions::new()
            .socket(std::env::var("PARROT_GATE_TEST_SOCKET").unwrap())
            .port(5432)
            .username("postgres")
            .database("postgres"),
    )
    .await
    .unwrap()
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "run bash tools/shard_routing_gate.sh --rust"]
async fn postgres_online_member_migration() {
    use parrot_node::sharding::postgres::{Admission, Next, Route, Submission};
    use parrot_node::sharding::{PostgresPartitionMemberFactory, ShardMembership};

    const FAMILY: &str = "live-members";
    const CHILD: &str = "PARROT_GATE_LIVE_TARGET";
    async fn run_child(directory: &std::path::Path, revision: u64) {
        let child = tokio::time::timeout(
            Duration::from_secs(30),
            tokio::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--ignored",
                    "--exact",
                    "concurrency::postgres_online_member_migration",
                    "--nocapture",
                ])
                .env(CHILD, revision.to_string())
                .env("PARROT_GATE_SOURCE_DIR", directory)
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            child.status.success() && String::from_utf8_lossy(&child.stdout).contains("1 passed"),
            "{} {}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr)
        );
    }
    let revision = std::env::var(CHILD).map_or(1, |s| s.parse::<u64>().unwrap());
    let target = revision == 2;
    let group = if target { "live-dst" } else { "live-src" };
    let pool = gate_pool().await;
    let data = tempfile::tempdir().unwrap();
    let path = if revision == 3 {
        std::path::PathBuf::from(std::env::var_os("PARROT_GATE_SOURCE_DIR").unwrap())
    } else {
        data.path().to_owned()
    };
    let (mut directory, node, routes) = isolated_group_at(30000, group, &path).await;
    let input = |operation| Submission {
        caller: "client",
        operation,
        canonical_input: b"change",
        deadline_ms: 4_102_444_800_000,
        max_items: 1,
        max_bytes: 6,
    };
    let mut route = Route {
        tenant: "live-host",
        application: "test",
        unit: b"a",
        version: 1,
        layout: 1,
    };
    {
        let mut layout = PartitionLayout::partitioned(FAMILY, 1);
        layout.revision = revision;
        let history = Arc::new(Mutex::new(Vec::new()));
        let seen = history.clone();
        let router = node
            .install_postgres_managed_partitions(
                ShardConfig::new(
                    FAMILY,
                    vec![NodeAddr::mem("capacity-host")],
                    group,
                    routes.clone(),
                ),
                layout,
                pool.clone(),
                PostgresPartitionMemberFactory::Memory(Arc::new(move |member| {
                    let generation = member.member().generation;
                    seen.lock().unwrap().push(member);
                    Ok(Box::new(MemberCounter(generation)))
                })),
                ShardMembership::DirectProbes,
                Default::default(),
                Default::default(),
            )
            .await
            .unwrap();
        let a = reference(&node, &router, "a").await;
        assert!(generation(a.as_ref()).await > 0);
        let member = history.lock().unwrap()[0].clone();
        let mut tx = pool.begin().await.unwrap();
        route.layout = revision as i64;
        let step = route.layout - 1;
        route.version = 1 + 3 * step;
        route.version = if step == 0 {
            member.create_route(&mut tx, route).await.unwrap()
        } else {
            member
                .open_single_member(&mut tx, route, step)
                .await
                .unwrap()
        };
        assert_eq!(route.version, 2 + 3 * step);
        let ops = member.postgres_operations(route).unwrap();
        if step > 0 {
            let Admission::Replay(receipt) = ops.accept(&mut tx, input("first")).await.unwrap()
            else {
                panic!("lost source receipt");
            };
            assert_eq!(receipt.result.as_deref(), Some(b"first".as_slice()));
        }
        let operation = ["first", "second", "third"][step as usize];
        assert!(matches!(
            ops.accept(&mut tx, input(operation)).await.unwrap(),
            Admission::Inserted(_)
        ));
        let Next::Compute(claim) = ops.claim(&mut tx, 60_000).await.unwrap() else {
            panic!("missing member claim");
        };
        assert_eq!(claim.sequence, step + 1);
        assert_eq!(claim.revision, step);
        assert_eq!(
            claim.snapshot.as_deref(),
            [None, Some(b"first".as_slice()), Some(b"second".as_slice())][step as usize]
        );
        ops.complete(&mut tx, &claim, operation.as_bytes(), operation.as_bytes())
            .await
            .unwrap();
        tx.commit().await.unwrap();
        if step == 2 {
            router.close().await.unwrap();
            node.shutdown().await.unwrap();
            directory.close().await.unwrap();
            return;
        }

        // Keep a sibling writer open across the entire remote cutover.
        let mut sibling_tx = pool.begin().await.unwrap();
        let sibling = if !target {
            let b = reference(&node, &router, "b").await;
            assert_eq!(generation(b.as_ref()).await, member.member().generation);
            let sibling = history.lock().unwrap()[1].clone();
            let mut other = Route {
                unit: b"b",
                version: 1,
                ..route
            };
            other.version = sibling.create_route(&mut sibling_tx, other).await.unwrap();
            sibling
                .postgres_operations(other)
                .unwrap()
                .accept(&mut sibling_tx, input("sibling"))
                .await
                .unwrap();
            Some((sibling, other))
        } else {
            None
        };
        let mut freeze = pool.begin().await.unwrap();
        let seal = member.seal_single_member(&mut freeze, route).await.unwrap();
        assert_eq!(
            (seal.version, seal.watermark),
            (route.version + 2, step + 1)
        );
        freeze.commit().await.unwrap();
        router.passivate("a").await.unwrap();
        if let Some((sibling, other)) = sibling {
            run_child(&path, 2).await;
            let mut stale = pool.begin().await.unwrap();
            let Err(err) = ops.accept(&mut stale, input("late")).await else {
                panic!("late source accepted");
            };
            assert_eq!(
                err.as_database_error().unwrap().code().as_deref(),
                Some("55000")
            );
            stale.rollback().await.unwrap();
            let sibling_ops = sibling.postgres_operations(other).unwrap();
            let Next::Compute(sibling_claim) =
                sibling_ops.claim(&mut sibling_tx, 60_000).await.unwrap()
            else {
                panic!("sibling stopped");
            };
            sibling_ops
                .complete(&mut sibling_tx, &sibling_claim, b"state", b"ok")
                .await
                .unwrap();
        }
        sibling_tx.commit().await.unwrap();
        router.close().await.unwrap();
    }
    node.shutdown().await.unwrap();
    directory.close().await.unwrap();
    if revision == 1 {
        run_child(&path, 3).await;
    }
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "run bash tools/shard_routing_gate.sh --rust"]
async fn postgres_partition_members_retire_independently() {
    use parrot_node::sharding::postgres::{Admission, Next, Route, Status, Submission};
    use parrot_node::sharding::{
        PostgresPartitionMember, PostgresPartitionMemberFactory, ShardMembership,
    };
    let pool = gate_pool().await;
    const TARGET: &str = "PARROT_GATE_RESTORE_MEMBERS";
    if std::env::var_os(TARGET).is_some() {
        return restore_partition_members(pool).await;
    }
    let (_data, mut directory, node, routes) = isolated(30000).await;
    for family in ["pg-shared-actor", "pg-shared-memory"] {
        let config = ShardConfig::new(
            family,
            vec![NodeAddr::mem("capacity-host")],
            "full-capacity",
            routes.clone(),
        );
        let history = Arc::new(Mutex::new(Vec::new()));
        let seen = history.clone();
        let create = move |m: PostgresPartitionMember| {
            let generation = m.member().generation;
            let mut log = seen.lock().unwrap();
            let fail = m.member().key == "retry" && log.len() == 3;
            log.push(m);
            if fail {
                return Err(ActorError::MessageHandlingError("injected failure".into()));
            }
            Ok(Box::new(MemberCounter(generation)))
        };
        let factory = if family == "pg-shared-actor" {
            PostgresPartitionMemberFactory::Actor(Arc::new(move |m| Ok(create(m)?)))
        } else {
            PostgresPartitionMemberFactory::Memory(Arc::new(move |m| Ok(create(m)?)))
        };
        let router = node
            .install_postgres_managed_partitions(
                config,
                PartitionLayout::partitioned(family, 1),
                pool.clone(),
                factory,
                ShardMembership::DirectProbes,
                Default::default(),
                Default::default(),
            )
            .await
            .unwrap();
        let a = reference(&node, &router, "a").await;
        let b = reference(&node, &router, "b").await;
        let first = generation(a.as_ref()).await;
        assert_eq!(generation(b.as_ref()).await, first);
        let member = |index: usize| history.lock().unwrap()[index].clone();
        let old = member(0);
        let sibling = member(1);
        let mut route = Route {
            tenant: "managed-host",
            application: "test",
            unit: b"partition-zero",
            version: 1,
            layout: 1,
        };
        let input = |operation| Submission {
            caller: "customer",
            operation,
            canonical_input: b"add",
            deadline_ms: 4_102_444_800_000,
            max_items: 1,
            max_bytes: 3,
        };
        let mut init = pool.begin().await.unwrap();
        route.version = old.create_route(&mut init, route).await.unwrap();
        assert_eq!(route.version, 2);
        let original = old.postgres_operations(route).unwrap();
        assert!(matches!(
            original.accept(&mut init, input("first")).await.unwrap(),
            Admission::Inserted(_)
        ));
        let Next::Compute(abandoned) = original.claim(&mut init, 60_000).await.unwrap() else {
            panic!("expected initial member claim");
        };
        init.commit().await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        old.require_current(&mut tx).await.unwrap();
        let draining = router.clone();
        let task = tokio::spawn(async move { draining.passivate("a").await });
        tokio::time::timeout(WAIT, async {
            loop {
                let blocked: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE wait_event_type='Lock'
                     AND query LIKE 'SELECT parrot_shard.retire_member(%')",
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                if blocked {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(!task.is_finished());
        let mut independent = pool.begin().await.unwrap();
        sibling.require_current(&mut independent).await.unwrap();
        independent.commit().await.unwrap();
        tx.commit().await.unwrap();
        task.await.unwrap().unwrap();
        assert_eq!(generation(a.as_ref()).await, first);
        let current = member(2);
        let successor = current.postgres_operations(route).unwrap();
        let mut failed = pool.begin().await.unwrap();
        let stale_write = original
            .complete(&mut failed, &abandoned, b"late", b"late")
            .await
            .unwrap_err();
        assert_eq!(
            stale_write.as_database_error().unwrap().code().as_deref(),
            Some("55000")
        );
        failed.rollback().await.unwrap();
        let mut resume = pool.begin().await.unwrap();
        let Next::Compute(claim) = successor.claim(&mut resume, 60_000).await.unwrap() else {
            panic!("successor did not reclaim the pending operation");
        };
        assert!(claim.epoch > abandoned.epoch);
        assert_eq!(claim.input, b"add");
        assert_eq!(claim.snapshot, None);
        resume.commit().await.unwrap();
        for commit in [false, true] {
            let mut write = pool.begin().await.unwrap();
            assert_eq!(
                successor
                    .complete(&mut write, &claim, b"state", b"ok")
                    .await
                    .unwrap(),
                1
            );
            if commit {
                write.commit().await.unwrap();
            } else {
                write.rollback().await.unwrap();
            }
        }
        let mut verify = pool.begin().await.unwrap();
        let Admission::Replay(receipt) =
            successor.accept(&mut verify, input("first")).await.unwrap()
        else {
            panic!("completed operation was inserted twice");
        };
        assert_eq!(receipt.status, Status::Completed);
        assert_eq!(receipt.result.unwrap(), b"ok");
        successor
            .accept(&mut verify, input("second"))
            .await
            .unwrap();
        let Next::Compute(next) = successor.claim(&mut verify, 60_000).await.unwrap() else {
            panic!("missing follow-up claim");
        };
        assert_eq!(next.snapshot.unwrap(), b"state");
        assert_eq!(next.revision, 1);
        assert!(sibling
            .postgres_operations(route)
            .unwrap()
            .lookup(&mut verify, "customer", "first")
            .await
            .unwrap()
            .is_none());
        verify.rollback().await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        let stale = old.require_current(&mut tx).await.unwrap_err();
        assert_eq!(
            stale.as_database_error().unwrap().code().as_deref(),
            Some("55000")
        );
        tx.rollback().await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        current.require_current(&mut tx).await.unwrap();
        sibling.require_current(&mut tx).await.unwrap();
        tx.commit().await.unwrap();
        let retry = reference(&node, &router, "retry").await;
        assert!(retry.send(Box::new(NGetTotal)).await.is_err());
        let mut tx = pool.begin().await.unwrap();
        let rejected = member(3).require_current(&mut tx).await.unwrap_err();
        assert_eq!(
            rejected.as_database_error().unwrap().code().as_deref(),
            Some("55000")
        );
        tx.rollback().await.unwrap();
        assert_eq!(generation(retry.as_ref()).await, first);
        let mut freeze = pool.begin().await.unwrap();
        route.version = current.freeze_route(&mut freeze, route).await.unwrap();
        assert_eq!(route.version, 3);
        route.version = sqlx::query_scalar("SELECT parrot_shard.seal_route($1,$2,$3,$4,$5,1)")
            .bind(route.tenant)
            .bind(route.application)
            .bind(family)
            .bind(route.unit)
            .bind(route.version)
            .fetch_one(&mut *freeze)
            .await
            .unwrap();
        freeze.commit().await.unwrap();
        router.close().await.unwrap();
        for retired in [current, sibling, member(4)] {
            let mut tx = pool.begin().await.unwrap();
            let stale = retired.require_current(&mut tx).await.unwrap_err();
            assert_eq!(
                stale.as_database_error().unwrap().code().as_deref(),
                Some("55000")
            );
            tx.rollback().await.unwrap();
        }
        assert_eq!(route.version, 4);
        assert!(old
            .postgres_operations(Route { layout: 2, ..route })
            .is_err());
    }
    node.shutdown().await.unwrap();
    directory.close().await.unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "concurrency::postgres_partition_members_retire_independently",
            "--nocapture",
        ])
        .env(TARGET, "1")
        .output()
        .unwrap();
    assert!(
        child.status.success() && String::from_utf8_lossy(&child.stdout).contains("1 passed"),
        "{} {}",
        String::from_utf8_lossy(&child.stdout),
        String::from_utf8_lossy(&child.stderr)
    );
}

#[cfg(feature = "postgres")]
async fn restore_partition_members(pool: sqlx::PgPool) {
    use parrot_node::sharding::postgres::{Admission, Route, Submission};
    use parrot_node::sharding::{PostgresPartitionMemberFactory, ShardMembership};
    let (_data, mut directory, node, routes) = isolated_group(30000, "target-capacity").await;
    for family in ["pg-shared-actor", "pg-shared-memory"] {
        let mut route = Route {
            tenant: "managed-host",
            application: "test",
            unit: b"partition-zero",
            version: 4,
            layout: 2,
        };
        let history = Arc::new(Mutex::new(Vec::new()));
        let mut target = (2..=32)
            .map(|n| PartitionLayout::partitioned(family, n))
            .find(|layout| layout.partition_for("a").unwrap() != 0)
            .unwrap();
        target.revision = 2;
        let seen = history.clone();
        let destination = node
            .install_postgres_managed_partitions(
                ShardConfig::new(
                    family,
                    vec![NodeAddr::mem("capacity-host")],
                    "target-capacity",
                    routes.clone(),
                ),
                target,
                pool.clone(),
                PostgresPartitionMemberFactory::Memory(Arc::new(move |m| {
                    let generation = m.member().generation;
                    seen.lock().unwrap().push(m);
                    Ok(Box::new(MemberCounter(generation)))
                })),
                ShardMembership::DirectProbes,
                Default::default(),
                Default::default(),
            )
            .await
            .unwrap();
        let next = reference(&node, &destination, "a").await;
        assert!(generation(next.as_ref()).await > 0);
        let moved = history.lock().unwrap()[0].clone();
        assert!(moved
            .postgres_operations(Route { layout: 1, ..route })
            .is_err());
        assert_ne!(moved.member().partition, 0);
        let mut activate = pool.begin().await.unwrap();
        route.version = moved.activate_route(&mut activate, route, 1).await.unwrap();
        assert_eq!(route.version, 5);
        let Admission::Replay(replay) = moved
            .postgres_operations(route)
            .unwrap()
            .accept(
                &mut activate,
                Submission {
                    caller: "customer",
                    operation: "first",
                    canonical_input: b"add",
                    deadline_ms: 4_102_444_800_000,
                    max_items: 1,
                    max_bytes: 3,
                },
            )
            .await
            .unwrap()
        else {
            panic!("layout cutover lost the first receipt")
        };
        assert_eq!(replay.result.unwrap(), b"ok");
        activate.commit().await.unwrap();
        destination.close().await.unwrap();
    }
    node.shutdown().await.unwrap();
    directory.close().await.unwrap();
}

#[test]
fn authority_groups_keep_explicit_route_sets() {
    let first = NodeAddr::mem("directory-a");
    let second = NodeAddr::mem("directory-b");
    let mut groups = ShardAuthorityGroups::new();
    assert!(groups.insert("a", vec![first.clone()]).is_none());
    assert!(groups.insert("b", vec![second.clone()]).is_none());
    assert_eq!(groups.get("a"), Some([first].as_slice()));
    assert_eq!(groups.get("b"), Some([second].as_slice()));
    assert_eq!(groups.get("missing"), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trusted_placement_revocation_drains_without_static_fallback() {
    use parrot_node::sharding::{ShardNodeDescriptor, ShardNodeObservation, ShardPlacementPolicy};
    run_node_scenario(
        "concurrency::trusted_placement_revocation_drains_without_static_fallback",
        async {
            let (_data, mut directory, node, routes) = isolated(30000).await;
            let events = new_events();
            let cfg = ShardConfig::new("trusted", vec![], "full-capacity", routes);
            let router = node.install_shards(cfg, factory(&events)).await.unwrap();
            let members = [NodeAddr::mem("capacity-host")];
            let mut descriptors = [ShardNodeDescriptor {
                address: members[0].clone(),
                incarnation: 3,
                revision: 1,
                expires_at_ms: u64::MAX,
                pool: "isolated".into(),
                zone: "a".into(),
                capabilities: vec![],
                capacity: 4,
            }];
            let observations = [ShardNodeObservation {
                address: members[0].clone(),
                incarnation: 3,
                healthy: true,
                available: 4,
            }];
            let policy = ShardPlacementPolicy {
                required_pool: "isolated".into(),
                required_capabilities: vec![],
                preferred_zone: None,
                min_capacity: 2,
                max_members: 1,
                min_distinct_zones: 1,
            };
            router
                .update_trusted_members(1, &policy, &members, &descriptors, &observations)
                .await
                .unwrap();
            let actor = reference(&node, &router, "sample").await;
            let first = generation(actor.as_ref()).await;
            assert!(router.update_members(members.to_vec()).await.is_err());
            assert!(router
                .update_trusted_members(1, &policy, &members, &descriptors, &observations)
                .await
                .is_err());
            descriptors[0].revision = 2;
            descriptors[0].pool = "revoked".into();
            router
                .update_trusted_members(2, &policy, &members, &descriptors, &observations)
                .await
                .unwrap();
            assert_eq!(router.trusted_placement_revision(), Some(2));
            assert_eq!(events.dropped.load(Ordering::SeqCst), 1);
            descriptors[0].revision = 3;
            descriptors[0].pool = "isolated".into();
            router
                .update_trusted_members(3, &policy, &members, &descriptors, &observations)
                .await
                .unwrap();
            assert!(generation(actor.as_ref()).await > first);
            node.shutdown().await.unwrap();
            directory.close().await.unwrap();
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trusted_placement_requires_minimum_distinct_zones() {
    use parrot_node::sharding::{ShardNodeDescriptor, ShardNodeObservation, ShardPlacementPolicy};
    run_node_scenario(
        "concurrency::trusted_placement_requires_minimum_distinct_zones",
        async {
            let (_data, mut directory, node, routes) = isolated(30000).await;
            let events = new_events();
            let cfg = ShardConfig::new("spread", vec![], "full-capacity", routes);
            let router = node.install_shards(cfg, factory(&events)).await.unwrap();
            let members = vec![NodeAddr::mem("spread-a"), NodeAddr::mem("spread-b")];
            let mut descriptors = members
                .iter()
                .map(|address| ShardNodeDescriptor {
                    address: address.clone(),
                    incarnation: 1,
                    revision: 1,
                    expires_at_ms: u64::MAX,
                    pool: "isolated".into(),
                    zone: "east".into(),
                    capabilities: vec!["compute".into()],
                    capacity: 4,
                })
                .collect::<Vec<_>>();
            let observations = members
                .iter()
                .map(|address| ShardNodeObservation {
                    address: address.clone(),
                    incarnation: 1,
                    healthy: true,
                    available: 4,
                })
                .collect::<Vec<_>>();
            let policy = ShardPlacementPolicy {
                required_pool: "isolated".into(),
                required_capabilities: vec!["compute".into()],
                preferred_zone: None,
                min_capacity: 2,
                max_members: 2,
                min_distinct_zones: 2,
            };
            assert!(router
                .update_trusted_members(1, &policy, &members, &descriptors, &observations)
                .await
                .is_err());
            assert_eq!(router.trusted_placement_revision(), None);
            descriptors[1].zone = "west".into();
            descriptors
                .iter_mut()
                .for_each(|descriptor| descriptor.revision = 2);
            router
                .update_trusted_members(2, &policy, &members, &descriptors, &observations)
                .await
                .unwrap();
            assert_eq!(router.trusted_placement_revision(), Some(2));
            node.shutdown().await.unwrap();
            directory.close().await.unwrap();
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partition_destination_matches_dispatch_and_drain() {
    use parrot_remote::sharding::HashRing;
    run_node_scenario(
        "concurrency::partition_destination_matches_dispatch_and_drain",
        async {
            let (_data, mut directory, node, routes) = isolated(30000).await;
            let members = vec![NodeAddr::mem("capacity-host"), NodeAddr::mem("other")];
            let ring = HashRing::new(&["capacity-host".into(), "other".into()], 256);
            let layout = PartitionLayout::partitioned("layout", 257);
            let key = (0..2000)
                .map(|i| format!("entry-{i}"))
                .find(|key| {
                    ring.node(key) == Some("other")
                        && ring.node(&layout.routing_key(key).unwrap()) == Some("capacity-host")
                })
                .unwrap();
            let config = ShardConfig::new("placed", members.clone(), "full-capacity", routes);
            let events = new_events();
            let mut invalid = layout.clone();
            invalid.authority_group_map = vec!["wrong".into(); 257];
            assert!(node
                .install_partitioned_shards(config.clone(), invalid, factory(&events))
                .await
                .is_err());
            let router = node
                .install_partitioned_shards(config, layout.clone(), factory(&events))
                .await
                .unwrap();
            assert_eq!(
                router.partition_for(&key).unwrap(),
                layout.partition_for(&key).unwrap()
            );
            let actor = reference(&node, &router, &key).await;
            let first = generation(actor.as_ref()).await;
            router.update_members(members.clone()).await.unwrap();
            assert_eq!(generation(actor.as_ref()).await, first);
            router
                .update_members(vec![members[1].clone()])
                .await
                .unwrap();
            assert_eq!(events.dropped.load(Ordering::SeqCst), 1);
            router.update_members(members).await.unwrap();
            assert!(generation(actor.as_ref()).await > first);
            assert_eq!(router.partition_layout(), layout);
            node.shutdown().await.unwrap();
            disposed(&events);
            directory.close().await.unwrap();
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partitioned_family_uses_multiple_directory_authorities() {
    run_node_scenario(
        "concurrency::partitioned_family_uses_multiple_directory_authorities",
        async {
            let (_data, mut directory, node, routes) = isolated(30000).await;
            let secondary_data = tempfile::tempdir().unwrap();
            let mut secondary = NetworkDirectory::start_with_timing(
                secondary_data.path(),
                "second-capacity",
                RemoteConfig::mem("second-authority"),
                vec![],
                Arc::new(Empty),
                DirectoryTiming {
                    election_ms: 100,
                    heartbeat_ms: 20,
                    rpc_timeout_ms: 500,
                },
            )
            .await
            .unwrap();
            tokio::time::timeout(WAIT, async {
                while secondary.handle().observation().role != Role::Leader {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let events = new_events();
            let factory: MemoryEntityFactory = Arc::new(move |entity| {
                Ok(Box::new(ManagedCounter {
                    _entity: entity,
                    total: 0,
                    dropped: Arc::new(AtomicUsize::new(0)),
                }))
            });
            let mut layout = PartitionLayout::partitioned("multi-authority", 2);
            layout.authority_group_map = vec!["full-capacity".into(), "second-capacity".into()];
            use parrot_remote::roles::directory::DirectoryReserve;
            let mut previews = std::collections::BTreeMap::from([
                (
                    "full-capacity".to_owned(),
                    (directory.handle(), DirectoryReserve::default()),
                ),
                (
                    "second-capacity".to_owned(),
                    (secondary.handle(), DirectoryReserve::default()),
                ),
            ]);
            let mut authorities = ShardAuthorityGroups::new();
            authorities.insert("second-capacity", vec![NodeAddr::mem("second-authority")]);
            let config = ShardConfig::new(
                "multi-authority",
                vec![NodeAddr::mem("capacity-host")],
                "full-capacity",
                routes,
            );
            let mut invalid_authorities = authorities.clone();
            let preview_config = config.clone();
            invalid_authorities.insert("unused-capacity", vec![NodeAddr::mem("unused")]);
            let invalid = node
                .install_memory_shards_with_authorities(
                    config.clone(),
                    layout.clone(),
                    factory.clone(),
                    Default::default(),
                    Default::default(),
                    invalid_authorities,
                )
                .await;
            assert!(invalid.is_err());
            let router = node
                .install_memory_shards_with_authorities(
                    config,
                    layout.clone(),
                    factory,
                    Default::default(),
                    Default::default(),
                    authorities,
                )
                .await
                .unwrap();
            let key = (0..100)
                .map(|i| format!("authority-key-{i}"))
                .find(|key| layout.partition_for(key).unwrap() == 1)
                .unwrap();
            let primary = (0..100)
                .map(|i| format!("authority-key-{i}"))
                .find(|key| layout.partition_for(key).unwrap() == 0)
                .unwrap();
            let before = layout
                .preflight_authorities(&preview_config, &previews, &[&key], &[&primary, &key])
                .await
                .unwrap();
            assert_eq!(before["full-capacity"].new_migration, 1);
            let second = &before["second-capacity"];
            assert_eq!((second.new_planned, second.new_migration), (1, 0));
            let direct = PartitionLayout::direct("preview");
            let repeated = vec![key.as_str(); second.record_limit + 1];
            let duplicates = direct
                .preflight_authorities(&preview_config, &previews, &repeated, &repeated)
                .await
                .unwrap();
            assert_eq!(duplicates["full-capacity"].new_planned, 1);
            assert_eq!(duplicates["full-capacity"].new_migration, 0);
            let oversized = (0..=second.record_limit)
                .map(|index| format!("entity-{index}"))
                .collect::<Vec<_>>();
            let oversized = oversized.iter().map(String::as_str).collect::<Vec<_>>();
            assert!(direct
                .preflight_authorities(&preview_config, &previews, &oversized, &[])
                .await
                .unwrap_err()
                .to_string()
                .contains("record budget exceeded for full-capacity"));
            let mut wrong = previews.clone();
            wrong.get_mut("second-capacity").unwrap().0 = directory.handle();
            assert!(layout
                .preflight_authorities(&preview_config, &wrong, &[], &[])
                .await
                .is_err());
            wrong.remove("second-capacity");
            assert!(layout
                .preflight_authorities(&preview_config, &wrong, &[], &[])
                .await
                .is_err());
            previews.get_mut("second-capacity").unwrap().1.records = second.record_limit;
            let overflow = layout
                .preflight_authorities(&preview_config, &previews, &[&key], &[])
                .await
                .unwrap_err();
            assert!(overflow
                .to_string()
                .contains("record budget exceeded for second-capacity"));
            previews.get_mut("second-capacity").unwrap().1 = DirectoryReserve {
                records: 0,
                snapshot_bytes: second.snapshot_limit,
            };
            assert!(layout
                .preflight_authorities(&preview_config, &previews, &[], &[])
                .await
                .unwrap_err()
                .to_string()
                .contains("snapshot budget exceeded for second-capacity"));
            previews.get_mut("second-capacity").unwrap().1 = DirectoryReserve::default();
            let actor = reference(&node, &router, &key).await;
            let reply = actor
                .send_with_timeout(Box::new(NInc(1)), Some(WAIT))
                .await
                .unwrap()
                .downcast::<NTotal>()
                .unwrap();
            assert_eq!(reply.0, 1);
            let held = layout
                .preflight_authorities(&preview_config, &previews, &[&key], &[])
                .await
                .unwrap();
            let held = &held["second-capacity"];
            assert_eq!((held.held, held.new_planned), (1, 0));
            assert_eq!(held.remaining_records(), second.remaining_records());
            router.passivate(&key).await.unwrap();
            let released = layout
                .preflight_authorities(&preview_config, &previews, &[], &[&key])
                .await
                .unwrap();
            let released = &released["second-capacity"];
            assert_eq!(
                (released.held, released.released, released.new_migration),
                (0, 1, 0)
            );
            assert_eq!(released.remaining_records(), second.remaining_records());
            node.shutdown().await.unwrap();
            disposed(&events);
            secondary.close().await.unwrap();
            directory.close().await.unwrap();
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layout_migration_is_versioned_and_rejects_stale_plans() {
    run_node_scenario(
        "concurrency::layout_migration_is_versioned_and_rejects_stale_plans",
        async {
            let (_data, mut directory, node, routes) = isolated(30000).await;
            let config = ShardConfig::new(
                "migration",
                vec![NodeAddr::mem("capacity-host")],
                "full-capacity",
                routes,
            );
            let router = node
                .install_shards(config, factory(&new_events()))
                .await
                .unwrap();
            let mut target = router.partition_layout();
            target.revision = 2;
            target.mode = parrot_node::sharding::PartitionMode::Partitioned;
            target.partition_count = 8;
            let store = FileShardMigrationStore::new(_data.path());
            let controller = ShardMigrationController::new(router.clone(), store.clone());
            let plan = controller.prepare(target.clone()).await.unwrap();
            assert_eq!(
                plan.phase,
                parrot_node::sharding::ShardMigrationPhase::Prepare
            );
            let completed = controller.apply(plan.clone()).await.unwrap();
            assert_eq!(
                completed.phase,
                parrot_node::sharding::ShardMigrationPhase::Complete
            );
            assert_eq!(router.partition_layout(), target);
            let resumed = ShardMigrationController::new(router.clone(), store.clone())
                .resume()
                .await
                .unwrap();
            assert_eq!(
                resumed.phase,
                parrot_node::sharding::ShardMigrationPhase::Complete
            );

            let mut invalid = target;
            invalid.revision = 2;
            assert!(router.prepare_layout_migration(invalid).is_err());

            // Simulate a controller crash after the target placement became
            // visible but before the phase journal reached Commit. Resume
            // must preserve the recorded phase and converge without a second
            // rebalance.
            let mut target_after_restart = router.partition_layout();
            target_after_restart.revision += 1;
            let second = controller
                .prepare(target_after_restart.clone())
                .await
                .unwrap();
            let mut interrupted = second.clone();
            while interrupted.phase != ShardMigrationPhase::Acquire {
                let next = router
                    .apply_layout_migration(interrupted.clone())
                    .await
                    .unwrap();
                store.compare_and_save(&interrupted, &next).await.unwrap();
                interrupted = next;
            }
            let after_rebalance = router.apply_layout_migration(interrupted).await.unwrap();
            assert_eq!(
                after_rebalance.phase,
                parrot_node::sharding::ShardMigrationPhase::Commit
            );
            assert_eq!(router.partition_layout(), target_after_restart);
            let resumed_after_restart = controller.resume().await.unwrap();
            assert_eq!(
                resumed_after_restart.phase,
                parrot_node::sharding::ShardMigrationPhase::Complete
            );
            let at_acquire = |revision| {
                let mut layout = router.partition_layout();
                layout.revision = revision;
                let mut plan = router.prepare_layout_migration(layout).unwrap();
                while plan.phase != ShardMigrationPhase::Acquire {
                    plan.advance().unwrap();
                }
                plan
            };
            let (a, b) = tokio::join!(
                router.apply_layout_migration(at_acquire(4)),
                router.apply_layout_migration(at_acquire(5))
            );
            assert_ne!(a.is_ok(), b.is_ok());
            assert_eq!(router.partition_layout(), a.or(b).unwrap().target);
            node.shutdown().await.unwrap();
            directory.close().await.unwrap();
        },
    )
    .await;
}

struct WrongGeneration(FileShardMigrationSnapshotStore);

#[async_trait::async_trait]
impl ShardMigrationSnapshotStore for WrongGeneration {
    async fn transfer(&self, snapshot: &ShardMigrationSnapshot) -> ActorResult<()> {
        self.0.transfer(snapshot).await
    }

    async fn acquire(
        &self,
        family: &str,
        key: &str,
        layout: u64,
    ) -> ActorResult<ShardMigrationSnapshot> {
        let mut snapshot = self.0.acquire(family, key, layout).await?;
        snapshot.source_generation += 1;
        Ok(snapshot)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layout_migration_controller_transfers_and_acquires_snapshots() {
    run_node_scenario(
        "concurrency::layout_migration_controller_transfers_and_acquires_snapshots",
        async {
            let (_data, mut directory, node, routes) = isolated(30000).await;
            let config = ShardConfig::new(
                "migration-snapshot",
                vec![NodeAddr::mem("capacity-host")],
                "full-capacity",
                routes,
            );
            let router = node
                .install_shards(config, factory(&new_events()))
                .await
                .unwrap();
            let mut target = router.partition_layout();
            target.revision = 2;
            target.mode = parrot_node::sharding::PartitionMode::Partitioned;
            target.partition_count = 8;
            let journal = FileShardMigrationStore::new(_data.path());
            let snapshot_store = FileShardMigrationSnapshotStore::new(_data.path());
            let controller = ShardMigrationController::new(router.clone(), journal.clone());
            let plan = controller.prepare(target).await.unwrap();
            let snapshots = vec![
                ShardMigrationSnapshot::new(
                    "migration-snapshot",
                    "order/1",
                    1,
                    1,
                    2,
                    b"one".to_vec(),
                )
                .unwrap(),
                ShardMigrationSnapshot::new(
                    "migration-snapshot",
                    "order/2",
                    1,
                    2,
                    2,
                    b"two".to_vec(),
                )
                .unwrap(),
            ];
            use parrot_node::sharding::{ShardMigrationLimiter, ShardMigrationLimits};
            let limited = |burst_bytes| {
                controller.clone().with_limiter(
                    ShardMigrationLimiter::new(ShardMigrationLimits {
                        burst_bytes,
                        ..Default::default()
                    })
                    .unwrap(),
                )
            };
            assert!(limited(5)
                .apply_with_snapshots(plan.clone(), &snapshots, &snapshot_store)
                .await
                .is_err());
            assert_eq!(
                journal.load("migration-snapshot").await.unwrap().as_ref(),
                Some(&plan)
            );
            assert!(limited(6)
                .apply_with_snapshots(plan, &snapshots, &WrongGeneration(snapshot_store.clone()))
                .await
                .is_err());
            let interrupted = journal.load("migration-snapshot").await.unwrap().unwrap();
            assert_eq!(interrupted.phase, ShardMigrationPhase::Acquire);
            assert_eq!(router.partition_layout().revision, 1);
            let restarted = ShardMigrationController::new(router.clone(), journal.clone());
            assert!(restarted.resume().await.is_err());
            assert!(router
                .apply_layout_migration(interrupted.clone())
                .await
                .is_err());
            assert!(restarted
                .apply_with_snapshots(interrupted.clone(), &snapshots[..1], &snapshot_store)
                .await
                .is_err());
            assert_eq!(
                journal.load("migration-snapshot").await.unwrap().unwrap(),
                interrupted
            );
            assert_eq!(router.partition_layout().revision, 1);
            let (completed, acquired) = restarted
                .resume_with_snapshots(&snapshots, &snapshot_store)
                .await
                .unwrap();
            assert_eq!(
                completed.phase,
                parrot_node::sharding::ShardMigrationPhase::Complete
            );
            assert_eq!(acquired, snapshots);
            assert_eq!(router.partition_layout().revision, 2);
            let replay = restarted
                .resume_with_snapshots(&snapshots, &snapshot_store)
                .await
                .unwrap();
            assert_eq!(replay, (completed, snapshots));
            node.shutdown().await.unwrap();
            directory.close().await.unwrap();
        },
    )
    .await;
}

struct ManagedCounter {
    _entity: parrot_node::sharding::ShardEntity,
    total: u64,
    dropped: Arc<AtomicUsize>,
}
impl Drop for ManagedCounter {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}
impl MemoryEntity for ManagedCounter {
    fn receive<'a>(
        &'a mut self,
        message: BoxedMessage,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            if message.is::<NInc>() {
                let value = message.downcast::<NInc>().expect("checked message type");
                self.total = self
                    .total
                    .checked_add(value.0)
                    .ok_or_else(|| ActorError::MessageHandlingError("counter overflow".into()))?;
                return Ok(Box::new(NTotal(self.total)) as BoxedMessage);
            }
            if message.is::<NGetTotal>() {
                return Ok(Box::new(NTotal(self.total)) as BoxedMessage);
            }
            if message.is::<NSlowEcho>() {
                let value = message
                    .downcast::<NSlowEcho>()
                    .expect("checked message type");
                tokio::time::sleep(Duration::from_millis(value.0)).await;
                return Ok(Box::new(NEchoed(value.0)) as BoxedMessage);
            }
            if message.is::<NEcho>() {
                let value = message.downcast::<NEcho>().expect("checked message type");
                return Ok(Box::new(NEchoed(value.0)) as BoxedMessage);
            }
            Err(ActorError::MessageHandlingError(
                "managed counter: unhandled".into(),
            ))
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_memory_entities_are_serial_and_retire_without_actor_children() {
    run_node_scenario(
        "concurrency::managed_memory_entities_are_serial_and_retire_without_actor_children",
        async {
            let (_data, mut directory, node, routes) = isolated(30000).await;
            let created = Arc::new(AtomicUsize::new(0));
            let dropped = Arc::new(AtomicUsize::new(0));
            let factory: MemoryEntityFactory = {
                let created = created.clone();
                let dropped = dropped.clone();
                Arc::new(move |entity| {
                    created.fetch_add(1, Ordering::SeqCst);
                    Ok(Box::new(ManagedCounter {
                        _entity: entity,
                        total: 0,
                        dropped: dropped.clone(),
                    }))
                })
            };
            let mut config = ShardConfig::new(
                "managed-memory",
                vec![NodeAddr::mem("capacity-host")],
                "full-capacity",
                routes,
            );
            config.max_entities = 8;
            let router = node
                .install_memory_shards_with_options(
                    config,
                    PartitionLayout::partitioned("managed-memory-layout", 8),
                    factory,
                    Default::default(),
                    Default::default(),
                )
                .await
                .unwrap();
            let first: Arc<dyn ActorRef> = Arc::from(reference(&node, &router, "memory-key").await);
            for value in [1, 2, 3, 4] {
                let total = first
                    .send_with_timeout(Box::new(NInc(value)), Some(WAIT))
                    .await
                    .unwrap()
                    .downcast::<NTotal>()
                    .unwrap();
                assert_eq!(total.0, [1, 3, 6, 10][(value - 1) as usize]);
            }
            assert_eq!(created.load(Ordering::SeqCst), 1);
            let mut concurrent = Vec::new();
            for _ in 0..8 {
                let actor = first.clone();
                concurrent.push(tokio::spawn(async move {
                    actor
                        .send_with_timeout(Box::new(NInc(1)), Some(WAIT))
                        .await
                        .unwrap()
                        .downcast::<NTotal>()
                        .unwrap()
                        .0
                }));
            }
            for task in concurrent {
                task.await.unwrap();
            }
            let total = first
                .send_with_timeout(Box::new(NGetTotal), Some(WAIT))
                .await
                .unwrap()
                .downcast::<NTotal>()
                .unwrap();
            assert_eq!(total.0, 18);
            let slow: Arc<dyn ActorRef> = Arc::from(reference(&node, &router, "slow-key").await);
            let fast: Arc<dyn ActorRef> = Arc::from(reference(&node, &router, "fast-key").await);
            let slow_call = tokio::spawn(async move {
                slow.send_with_timeout(Box::new(NSlowEcho(250)), Some(WAIT))
                    .await
                    .unwrap()
                    .downcast::<NEchoed>()
                    .unwrap()
                    .0
            });
            tokio::time::sleep(Duration::from_millis(10)).await;
            let fast_result = tokio::time::timeout(
                Duration::from_millis(100),
                fast.send_with_timeout(Box::new(NEcho(7)), Some(WAIT)),
            )
            .await
            .expect("a slow memory entity blocked an unrelated key")
            .unwrap()
            .downcast::<NEchoed>()
            .unwrap();
            assert_eq!(fast_result.0, 7);
            assert_eq!(slow_call.await.unwrap(), 250);
            router.passivate("memory-key").await.unwrap();
            assert_eq!(dropped.load(Ordering::SeqCst), 1);
            let second = reference(&node, &router, "memory-key").await;
            let total = second
                .send_with_timeout(Box::new(NGetTotal), Some(WAIT))
                .await
                .unwrap()
                .downcast::<NTotal>()
                .unwrap();
            assert_eq!(total.0, 0);
            assert_eq!(created.load(Ordering::SeqCst), 4);
            node.shutdown().await.unwrap();
            assert_eq!(dropped.load(Ordering::SeqCst), 4);
            directory.close().await.unwrap();
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_memory_entity_fairness_pressure_keeps_independent_keys_live() {
    run_node_scenario(
        "concurrency::managed_memory_entity_fairness_pressure_keeps_independent_keys_live",
        async {
            let (_data, mut directory, node, routes) = isolated(30000).await;
            let events = new_events();
            let dropped = Arc::new(AtomicUsize::new(0));
            let config = ShardConfig::new(
                "managed-fairness",
                vec![NodeAddr::mem("capacity-host")],
                "full-capacity",
                routes,
            );
            let factory: MemoryEntityFactory = {
                let events = events.clone();
                Arc::new(move |entity| {
                    events.created.lock().unwrap().push((
                        entity.key.clone(),
                        entity.generation,
                        entity.value.as_ref().map(|v| v.value.to_vec()),
                    ));
                    Ok(Box::new(ManagedCounter {
                        _entity: entity,
                        total: 0,
                        dropped: dropped.clone(),
                    }))
                })
            };
            let router = node
                .install_memory_shards_with_options(
                    config,
                    PartitionLayout::partitioned("managed-fairness-layout", 32),
                    factory,
                    ShardHostPolicy::default(),
                    Default::default(),
                )
                .await
                .unwrap();
            let slow: Arc<dyn ActorRef> = Arc::from(reference(&node, &router, "slow").await);
            let slow_call = tokio::spawn(async move {
                slow.send_with_timeout(Box::new(NSlowEcho(1_000)), Some(WAIT))
                    .await
                    .unwrap()
                    .downcast::<NEchoed>()
                    .unwrap()
                    .0
            });
            tokio::time::sleep(Duration::from_millis(20)).await;
            let mut fast = Vec::new();
            for index in 0..64_u64 {
                let actor: Arc<dyn ActorRef> =
                    Arc::from(reference(&node, &router, &format!("fast-{index}")).await);
                fast.push(tokio::spawn(async move {
                    actor
                        .send_with_timeout(Box::new(NEcho(index)), Some(WAIT))
                        .await
                        .unwrap()
                        .downcast::<NEchoed>()
                        .unwrap()
                        .0
                }));
            }
            // The fairness check runs in a subprocess while the parent test
            // binary may start other shard scenarios concurrently. Keep the
            // bound finite, but leave enough room for cold ownership claims
            // and entity activation under that intentional suite pressure.
            tokio::time::timeout(Duration::from_secs(2), async {
                for (index, task) in fast.into_iter().enumerate() {
                    assert_eq!(task.await.unwrap(), index as u64);
                }
            })
            .await
            .expect("independent keys starved behind a slow key");
            assert_eq!(slow_call.await.unwrap(), 1_000);
            router.close().await.unwrap();
            node.shutdown().await.unwrap();
            directory.close().await.unwrap();
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_retirement_defers_work_and_restores_state() {
    use parrot_node::sharding::{PartitionLayout, ShardLifecyclePolicy};
    run_node_scenario(
        "concurrency::idle_retirement_defers_work_and_restores_state",
        async {
            let (_data, mut directory, mut node, routes) = isolated(30000).await;
            let mut config = ShardConfig::new(
                "idle",
                vec![NodeAddr::mem("capacity-host")],
                "full-capacity",
                routes,
            );
            let mut limits = budget();
            limits.max_key_items = 4;
            config.max_entities = 3;
            node.set_shard_capacity(limits, |_, _| Some(5)).unwrap();
            let load = || node.shard_capacity().unwrap().unwrap().total;
            config.max_inflight = 4;
            let events = new_events();
            let _release = Release(events.clone());
            let ttl = ShardLifecyclePolicy {
                idle_ttl_ms: Some(100),
                scan_interval_ms: 10,
                max_passivations_per_scan: 2,
            };
            let router = node
                .install_shards_with_options(
                    config,
                    PartitionLayout::partitioned("p", 1),
                    factory(&events),
                    Default::default(),
                    ttl,
                )
                .await
                .unwrap();
            assert_eq!(router.lifecycle_policy(), ttl);
            let cold = reference(&node, &router, "blocked-stop").await;
            let busy = reference(&node, &router, "blocked").await;
            let busy_first = generation(busy.as_ref()).await;
            admitted(busy.as_ref(), Box::new(NSlowEcho(90))).await;
            tokio::time::timeout(WAIT, events.entered.notified())
                .await
                .unwrap();
            let first = generation(cold.as_ref()).await;
            let put = cold
                .send(Box::new(NPut("save:none".into(), "stored".into())))
                .await
                .unwrap();
            assert!(put.downcast::<NGot>().unwrap().0.is_some());
            tokio::time::timeout(WAIT, events.stopping.notified())
                .await
                .unwrap();
            let other = reference(&node, &router, "other").await;
            independent(other.as_ref(), 53).await;
            tokio::time::timeout(WAIT, async {
                while load().inflight != 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            for value in 1..=3 {
                admitted(cold.as_ref(), Box::new(NEcho(value))).await;
            }
            assert!(cold
                .send(Box::new(NEcho(4)))
                .await
                .unwrap_err()
                .to_string()
                .contains("capacity"));
            assert_eq!(load().inflight_bytes, 20);
            assert!(!events
                .processed
                .lock()
                .unwrap()
                .iter()
                .any(|(k, _, _)| k == "blocked-stop"));
            events.work.add_permits(1);
            tokio::time::timeout(WAIT, async {
                while load().inflight != 3 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(generation(busy.as_ref()).await, busy_first);
            events.stop.add_permits(2);
            tokio::time::timeout(WAIT, async {
                while load().inflight != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(load().inflight_bytes, 0);
            assert!(generation(cold.as_ref()).await > first);
            let values = events
                .processed
                .lock()
                .unwrap()
                .iter()
                .filter(|(k, _, _)| k == "blocked-stop")
                .map(|(_, n, _)| *n)
                .collect::<Vec<_>>();
            assert_eq!(values, [1, 2, 3]);
            let loaded = events
                .created
                .lock()
                .unwrap()
                .iter()
                .filter(|(k, _, _)| k == "blocked-stop")
                .cloned()
                .collect::<Vec<_>>();
            assert_eq!(loaded.len(), 2);
            assert_eq!(loaded[1].2.as_deref(), Some(b"stored".as_slice()));
            node.shutdown().await.unwrap();
            disposed(&events);
            directory.close().await.unwrap();
        },
    )
    .await;
}

struct Release(Arc<Events>);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.work.add_permits(4096);
        self.0.stop.add_permits(4096);
    }
}
async fn install(
    node: &RunningNode,
    name: &str,
    members: &[NodeAddr],
    routes: &[NodeAddr],
    events: &Arc<Events>,
) -> ShardRouter {
    node.install_shards(
        ShardConfig::new(name, members.to_vec(), "router-test", routes.to_vec()),
        factory(events),
    )
    .await
    .unwrap()
}
async fn independent(actor: &dyn ActorRef, value: u64) {
    tokio::time::timeout(Duration::from_secs(2), echo(actor, value))
        .await
        .expect("an unrelated entity was blocked by another entity's work");
}
async fn admitted(actor: &dyn ActorRef, message: BoxedMessage) {
    tokio::time::timeout(Duration::from_secs(2), actor.deliver(message))
        .await
        .expect("family admission was blocked by an executing entity")
        .unwrap();
}
fn disposed(events: &Events) {
    assert_eq!(
        events.created.lock().unwrap().len(),
        events.dropped.load(Ordering::SeqCst)
    );
}

fn budget() -> parrot_node::sharding::ShardNodePolicy {
    parrot_node::sharding::ShardNodePolicy {
        max_entities: 6,
        max_inflight: 8,
        max_supervisors: 2,
        max_inflight_bytes: 24,
        max_key_items: 2,
        max_key_bytes: 20,
        max_memory_bytes: 1000,
        reserved_bytes: 76,
        resident_bytes: 100,
        activation_bytes: 50,
    }
}

#[test]
fn node_budget_plans_peak_memory_and_rejects_overflow() {
    let mut a = ShardConfig::new("first", vec![], "group", vec![]);
    a.max_entities = 3;
    a.max_inflight = 4;
    let mut b = a.clone();
    b.name = "second".into();
    let family = ShardHostPolicy::default();
    let plan = [(&a, family), (&b, family)];
    let policy = budget();
    let capacity = policy.plan(plan).unwrap();
    assert_eq!(capacity.estimated_bytes, 1000);
    assert_eq!(capacity.supervisors, 2);
    assert_eq!(capacity.simultaneous_activations, 6);
    assert!(policy.plan([(&a, family), (&a, family)]).is_err());
    for (field, value) in [
        ("max_memory_bytes", 999),
        ("max_supervisors", 1),
        ("max_inflight", 7),
        ("max_entities", 5),
        ("max_key_items", 0),
        ("max_key_bytes", 25),
    ] {
        let mut json = serde_json::to_value(policy).unwrap();
        json[field] = value.into();
        let p: parrot_node::sharding::ShardNodePolicy = serde_json::from_value(json).unwrap();
        assert!(p.plan(plan).is_err(), "{field}");
    }
    let mut bad = policy;
    bad.activation_bytes = usize::MAX;
    assert!(bad.plan(plan).is_err());
    assert_eq!(
        toml::from_str::<parrot_node::sharding::ShardNodePolicy>(
            &toml::to_string(&policy).unwrap()
        )
        .unwrap(),
        policy
    );
    assert_eq!(
        serde_json::from_value::<parrot_node::sharding::ShardNodePolicy>(
            serde_json::to_value(policy).unwrap()
        )
        .unwrap(),
        policy
    );
}

#[cfg(feature = "scheme")]
#[test]
fn node_budget_scheme_uses_native_checked_fields() {
    use parrot_node::sharding::ShardNodePolicy;
    let source = "((max-entities 6)(max-inflight 8)(max-supervisors 2)(max-inflight-bytes 24)
                   (max-key-items 2)(max-key-bytes 20)(max-memory-bytes 1000)
                   (reserved-bytes 76)(resident-bytes 100)(activation-bytes 50))";
    assert_eq!(ShardNodePolicy::from_sexp(source).unwrap(), budget());
    let expr = format!("`{}", source.replace("1000", ",(* 10 100)"));
    assert_eq!(ShardNodePolicy::from_scheme(&expr).unwrap(), budget());
    for value in ["-1", "0", "1.5", "#f", "25"] {
        assert!(ShardNodePolicy::from_sexp(
            &source.replace("bytes 20)", &format!("bytes {value})"))
        )
        .is_err());
    }
    assert!(
        ShardNodePolicy::from_sexp(&source.replace("resident-bytes", "reserved-bytes")).is_err()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn node_budget_is_shared_and_charges_live_until_completion() {
    run_node_scenario(
        "concurrency::node_budget_is_shared_and_charges_live_until_completion",
        async {
            let (_data, mut directory, mut node, routes) = isolated(30000).await;
            assert!(node.shard_capacity().unwrap().is_none());
            fn cost(_: &str, msg: &(dyn std::any::Any + Send)) -> Option<usize> {
                if msg.is::<String>() {
                    panic!("meter failed")
                }
                if msg.is::<NSlowEcho>() {
                    return Some(8);
                }
                msg.downcast_ref::<NEcho>().map(|v| v.0 as usize)
            }
            node.set_shard_capacity(budget(), cost).unwrap();
            let config = |name: &str| {
                let mut c = ShardConfig::new(
                    name,
                    vec![NodeAddr::mem("capacity-host")],
                    "full-capacity",
                    routes.clone(),
                );
                c.max_entities = 3;
                c.max_inflight = 4;
                c
            };
            let events = new_events();
            let _release = Release(events.clone());
            let first = node
                .install_shards(config("first"), factory(&events))
                .await
                .unwrap();
            assert!(node.set_shard_capacity(budget(), cost).is_err());
            let (a, b) = tokio::join!(
                node.install_shards(config("second"), factory(&events)),
                node.install_shards(config("third"), factory(&events))
            );
            let (other, loser) = match (a, b) {
                (Ok(other), Err(e)) => {
                    assert!(e.to_string().contains("entities"));
                    (other, "third")
                }
                (Err(e), Ok(other)) => {
                    assert!(e.to_string().contains("entities"));
                    (other, "second")
                }
                _ => panic!("only one family fits"),
            };
            assert!(ActorSystem::get_actor(
                node.facade.as_ref(),
                &ActorPath::placeholder(format!("/shards/{loser}/blocked"))
            )
            .await
            .is_none());
            let snap = || node.shard_capacity().unwrap().unwrap();
            assert_eq!(snap().families.len(), 2);
            assert_eq!(snap().plan.estimated_bytes, 1000);
            let busy = reference(&node, &first, "blocked").await;
            let free = reference(&node, &other, "blocked").await;
            assert!(busy.send(Box::new(())).await.is_err());
            assert!(busy.send(Box::new(NEcho(0))).await.is_err());
            assert!(busy.send(Box::new(NEcho(21))).await.is_err());
            assert!(matches!(
                busy.send(Box::new(String::new())).await,
                Err(ActorError::Panic(_))
            ));
            assert_eq!(snap().total.inflight, 0);
            assert!(events.created.lock().unwrap().is_empty());
            let mut started = Box::pin(busy.send(Box::new(NSlowEcho(1))));
            tokio::select! {
                result=&mut started => panic!("unexpected result {result:?}"),
                entered=tokio::time::timeout(WAIT,events.entered.notified()) => entered.unwrap(),
            }
            assert_eq!(snap().total.queue_items, 0);
            drop(started);
            assert_eq!(snap().total.inflight_bytes, 8);
            assert!(busy.deliver(Box::new(NEcho(13))).await.is_err());
            busy.deliver(Box::new(NEcho(8))).await.unwrap();
            assert!(busy.deliver(Box::new(NEcho(1))).await.is_err());
            let sample = snap();
            assert_eq!(sample.total.active_entities, 1);
            assert_eq!(sample.total.inflight_bytes, 16);
            assert_eq!(sample.families["first"].queue_items, 1);
            assert_eq!(sample.total.queue_bytes, 8);
            assert!(sample.total.oldest_queued.is_some());
            assert!(free.send(Box::new(NEcho(9))).await.is_err());
            echo(free.as_ref(), 8).await;
            events.work.add_permits(1);
            first.passivate("blocked").await.unwrap();
            other.passivate("blocked").await.unwrap();
            assert_eq!(snap().total, parrot_node::sharding::ShardLoad::default());
            let starting = reference(&node, &first, "late-init").await;
            starting.deliver(Box::new(NEcho(1))).await.unwrap();
            tokio::time::timeout(WAIT, events.entered.notified())
                .await
                .unwrap();
            assert_eq!(snap().families["first"].activating, 1);
            events.work.add_permits(1);
            first.passivate("late-init").await.unwrap();
            let stopping = reference(&node, &other, "blocked-stop").await;
            echo(stopping.as_ref(), 1).await;
            let mut retire = Box::pin(other.passivate("blocked-stop"));
            tokio::select! {
                result=&mut retire => panic!("unexpected retirement {result:?}"),
                entered=tokio::time::timeout(WAIT,events.stopping.notified()) => entered.unwrap(),
            }
            assert_eq!(snap().total.draining, 1);
            events.stop.add_permits(1);
            retire.await.unwrap();
            assert_eq!(snap().total, parrot_node::sharding::ShardLoad::default());
            echo(busy.as_ref(), 20).await;
            first.close().await.unwrap();
            other.close().await.unwrap();
            disposed(&events);
            node.shutdown().await.unwrap();
            directory.close().await.unwrap();
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ten_thousand_requests_share_one_cold_activation() {
    run_node_scenario(
        "concurrency::ten_thousand_requests_share_one_cold_activation",
        async {
            let (_data, mut directory, mut node, routes) = isolated(30000).await;
            let mut limits = budget();
            limits.max_key_items = 32;
            limits.max_key_bytes = 256;
            limits.max_inflight_bytes = 264;
            limits.max_inflight = 256;
            limits.max_memory_bytes = 4096;
            node.set_shard_capacity(limits, |_, msg| {
                if let Some(bytes) = msg.downcast_ref::<Vec<u8>>() {
                    return Some(bytes.len());
                }
                msg.is::<NEcho>().then_some(8)
            })
            .unwrap();
            let events = new_events();
            let _release = Release(events.clone());
            let mut cfg = ShardConfig::new(
                "burst",
                vec![NodeAddr::mem("capacity-host")],
                "full-capacity",
                routes,
            );
            cfg.max_entities = 2;
            let router = node.install_shards(cfg, factory(&events)).await.unwrap();
            let target = reference(&node, &router, "late-init").await;
            let mut group = tokio::task::JoinSet::new();
            let gate = Arc::new(tokio::sync::Barrier::new(10001));
            for i in 0..10000 {
                let actor = target.clone_boxed();
                let start = gate.clone();
                group.spawn(async move {
                    start.wait().await;
                    let result = if i % 100 == 0 {
                        actor.deliver(Box::new(vec![0u8; 256 * 1024])).await
                    } else {
                        actor.deliver(Box::new(NEcho(i))).await
                    };
                    (i, result)
                });
            }
            let mut admitted = Vec::new();
            let mut refused = 0;
            tokio::time::timeout(WAIT, async {
                gate.wait().await;
                events.entered.notified().await;
                while let Some(result) = group.join_next().await {
                    let (id, outcome) = result.unwrap();
                    match outcome {
                        Ok(()) => admitted.push(id),
                        Err(ActorError::MessageHandlingError(reason))
                            if reason.contains("capacity") || reason.contains("byte limit") =>
                        {
                            refused += 1
                        }
                        unexpected => panic!("unexpected burst admission: {unexpected:?}"),
                    }
                }
            })
            .await
            .unwrap();
            assert_eq!((admitted.len(), refused), (32, 9968));
            let load = node.shard_capacity().unwrap().unwrap().total;
            assert_eq!(
                (load.activating, load.inflight, load.queue_items),
                (1, 32, 31)
            );
            assert_eq!((load.inflight_bytes, load.queue_bytes), (256, 248));
            assert_eq!(events.created.lock().unwrap().len(), 1);
            let neighbor = reference(&node, &router, "neighbor").await;
            independent(neighbor.as_ref(), 10001).await;
            events.work.add_permits(1);
            router.passivate("late-init").await.unwrap();
            let mut processed: Vec<_> = events
                .processed
                .lock()
                .unwrap()
                .iter()
                .filter_map(|(key, id, _)| (key == "late-init").then_some(*id))
                .collect();
            processed.sort_unstable();
            admitted.sort_unstable();
            assert_eq!(processed, admitted);
            assert!(processed.iter().all(|id| id % 100 != 0));
            router.close().await.unwrap();
            disposed(&events);
            assert_eq!(
                node.shard_capacity().unwrap().unwrap().total,
                Default::default()
            );
            node.shutdown().await.unwrap();
            directory.close().await.unwrap();
        },
    )
    .await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the isolated database from tools/shard_routing_gate.sh --rust"]
async fn postgres_controller_recovers_partial_snapshot_batches() {
    use parrot_node::sharding::postgres::PostgresShardMigrationStore;
    const FAMILY: &str = "controller-recovery";
    const WORKER: &str = "PARROT_JOURNAL_RESTART_PHASE";
    const ROOT: &str = "PARROT_JOURNAL_SNAPSHOTS";
    let Ok(phase) = std::env::var(WORKER) else {
        let root = tempfile::tempdir().unwrap();
        for (phase, code) in [("transfer", 41), ("acquire", 42), ("finish", 0)] {
            let output = tokio::time::timeout(
                Duration::from_secs(45),
                tokio::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--ignored",
                        "--exact",
                        "concurrency::postgres_controller_recovers_partial_snapshot_batches",
                        "--nocapture",
                    ])
                    .env(ROOT, root.path())
                    .env(WORKER, phase)
                    .kill_on_drop(true)
                    .output(),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(output.status.code(), Some(code), "{phase}: {output:?}");
            if code == 0 {
                assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            }
        }
        return;
    };
    struct Interrupted {
        store: FileShardMigrationSnapshotStore,
        phase: String,
    }
    #[async_trait::async_trait]
    impl ShardMigrationSnapshotStore for Interrupted {
        async fn transfer(&self, snapshot: &ShardMigrationSnapshot) -> ActorResult<()> {
            self.store.transfer(snapshot).await?;
            if self.phase == "transfer" && snapshot.key == "first" {
                std::process::exit(41);
            }
            Ok(())
        }
        async fn acquire(
            &self,
            family: &str,
            key: &str,
            layout: u64,
        ) -> ActorResult<ShardMigrationSnapshot> {
            let value = self.store.acquire(family, key, layout).await?;
            if self.phase == "acquire" && key == "first" {
                std::process::exit(42);
            }
            Ok(value)
        }
    }
    let pool = sqlx::PgPool::connect_with(
        sqlx::postgres::PgConnectOptions::new()
            .socket(std::env::var("PARROT_GATE_TEST_SOCKET").unwrap())
            .port(5432)
            .username("postgres")
            .database("postgres"),
    )
    .await
    .unwrap();
    let journal = PostgresShardMigrationStore::new(pool, "tenant", "app").unwrap();
    let (_data, mut directory, node, routes) = isolated(30000).await;
    let config = ShardConfig::new(
        FAMILY,
        vec![NodeAddr::mem("capacity-host")],
        "full-capacity",
        routes,
    );
    let router = node
        .install_shards(config, factory(&new_events()))
        .await
        .unwrap();
    let controller = ShardMigrationController::new(router.clone(), journal.clone());
    let snapshots = [
        ShardMigrationSnapshot::new(FAMILY, "first", 5, 12, 2, vec![1]).unwrap(),
        ShardMigrationSnapshot::new(FAMILY, "second", 8, 14, 2, vec![2]).unwrap(),
    ];
    let backend = Interrupted {
        store: FileShardMigrationSnapshotStore::new(std::env::var_os(ROOT).unwrap()),
        phase: phase.clone(),
    };
    let expected = match phase.as_str() {
        "transfer" => {
            let mut target = router.partition_layout();
            target.revision += 1;
            controller
                .prepare_with_snapshots(target, &snapshots)
                .await
                .unwrap();
            ShardMigrationPhase::Prepare
        }
        "acquire" => ShardMigrationPhase::Transfer,
        "finish" => ShardMigrationPhase::Acquire,
        _ => unreachable!(),
    };
    let stored = journal.load(FAMILY).await.unwrap().unwrap();
    assert_eq!(stored.phase, expected);
    assert!(stored.snapshot_manifest.is_some());
    assert!(controller.resume().await.is_err());
    assert_eq!(router.partition_layout().revision, 1);
    let (completed, acquired) = controller
        .resume_with_snapshots(&snapshots, &backend)
        .await
        .unwrap();
    assert_eq!(acquired, snapshots);
    assert_eq!(completed.phase, ShardMigrationPhase::Complete);
    assert_eq!(completed.plan_id, stored.plan_id);
    assert_eq!(router.partition_layout(), completed.target);
    assert_eq!(journal.load(FAMILY).await.unwrap(), Some(completed));
    node.shutdown().await.unwrap();
    directory.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the isolated database from tools/shard_routing_gate.sh --rust"]
async fn postgres_operation_survives_real_reactivation() {
    use parrot_node::sharding::postgres::{Admission, Next, Route, Status, Submission};
    let socket = std::env::var("PARROT_GATE_TEST_SOCKET").unwrap();
    let db = sqlx::PgPool::connect_with(
        sqlx::postgres::PgConnectOptions::new()
            .socket(socket)
            .port(5432)
            .username("postgres")
            .database("postgres"),
    )
    .await
    .unwrap();
    let (_data, mut directory, node, routes) = isolated(30000).await;
    let cfg = ShardConfig::new(
        "reactivate",
        vec![NodeAddr::mem("capacity-host")],
        "full-capacity",
        routes,
    );
    let events = new_events();
    let create = factory(&events);
    let (tx, mut rx) = tokio::sync::mpsc::channel(2);
    let router = node
        .install_postgres_shards(
            cfg,
            db.clone(),
            Arc::new(move |entity| {
                tx.try_send(entity.clone()).unwrap();
                create(entity)
            }),
        )
        .await
        .unwrap();
    let actor = reference(&node, &router, "document").await;
    let generation_one = generation(actor.as_ref()).await;
    let old = rx.recv().await.unwrap();
    assert_eq!(generation_one, old.generation);
    let resource = router.path("document").unwrap();
    assert_eq!(old.resource, resource);
    let version: i64 = sqlx::query_scalar(
        "SELECT parrot_shard.create_route('tenant','app','reactivate','unit',1,'full-capacity',$1)",
    )
    .bind(&resource)
    .fetch_one(&db)
    .await
    .unwrap();
    let active:i64=sqlx::query_scalar("SELECT parrot_shard.activate_route('tenant','app','reactivate','unit',$1,1,'full-capacity',$2,$3::text::uuid,0)")
        .bind(version).bind(&resource).bind(old.postgres_effect_ticket().unwrap().to_string()).fetch_one(&db).await.unwrap();
    let route = Route {
        tenant: "tenant",
        application: "app",
        unit: b"unit",
        version: active,
        layout: 1,
    };
    let original = old.postgres_operations(route).unwrap();
    let submit = || Submission {
        caller: "authenticated",
        operation: "once",
        canonical_input: b"contract-v1:input",
        deadline_ms: i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap()
            + 60000,
        max_items: 2,
        max_bytes: 1024,
    };
    let mut tx = db.begin().await.unwrap();
    assert!(matches!(
        original.accept(&mut tx, submit()).await.unwrap(),
        Admission::Inserted(_)
    ));
    tx.commit().await.unwrap();
    let mut tx = db.begin().await.unwrap();
    let Next::Compute(stale) = original.claim(&mut tx, 60000).await.unwrap() else {
        panic!("missing claim")
    };
    tx.commit().await.unwrap();
    router.passivate("document").await.unwrap();
    let generation_two = generation(actor.as_ref()).await;
    assert!(generation_two > generation_one);
    let current = rx.recv().await.unwrap();
    assert_ne!(
        old.postgres_effect_ticket(),
        current.postgres_effect_ticket()
    );
    let mut tx = db.begin().await.unwrap();
    let failure = original
        .complete(&mut tx, &stale, b"old", b"late")
        .await
        .unwrap_err();
    assert_eq!(
        failure.as_database_error().unwrap().code().as_deref(),
        Some("55000")
    );
    tx.rollback().await.unwrap();
    let live = current.postgres_operations(route).unwrap();
    let mut tx = db.begin().await.unwrap();
    let Next::Compute(recovered) = live.claim(&mut tx, 60000).await.unwrap() else {
        panic!("no recovery")
    };
    assert!(recovered.epoch > stale.epoch);
    assert_eq!(stale.sequence, recovered.sequence);
    tx.commit().await.unwrap();
    let mut tx = db.begin().await.unwrap();
    assert!(live
        .complete(&mut tx, &stale, b"old", b"late")
        .await
        .is_err());
    assert_eq!(
        live.complete(&mut tx, &recovered, b"new", b"receipt")
            .await
            .unwrap(),
        1
    );
    tx.commit().await.unwrap();
    let mut tx = db.begin().await.unwrap();
    let Admission::Replay(result) = live.accept(&mut tx, submit()).await.unwrap() else {
        panic!("duplicate acceptance")
    };
    assert_eq!(result.status, Status::Completed);
    assert_eq!(result.result.as_deref(), Some(b"receipt".as_slice()));
    assert!(matches!(
        live.claim(&mut tx, 60000).await.unwrap(),
        Next::EmptyOrBusy
    ));
    tx.commit().await.unwrap();
    router.close().await.unwrap();
    disposed(&events);
    node.shutdown().await.unwrap();
    directory.close().await.unwrap();
    db.close().await;
}

struct Forward {
    facade: std::sync::Weak<parrot::system::ParrotActorSystem>,
    target: String,
    events: Arc<Events>,
}
struct DisposalGate {
    entered: Notify,
    released: (Mutex<bool>, Condvar),
}
struct SlowInput(Arc<DisposalGate>);
impl Drop for SlowInput {
    fn drop(&mut self) {
        self.0.entered.notify_one();
        let (guard, timeout) = self
            .0
            .released
            .1
            .wait_timeout_while(self.0.released.0.lock().unwrap(), WAIT, |ready| !*ready)
            .unwrap();
        drop(guard);
        assert!(!timeout.timed_out(), "test owner abandoned input disposal");
    }
}
struct ReleaseInput(Arc<DisposalGate>);
impl Drop for ReleaseInput {
    fn drop(&mut self) {
        *self.0.released.0.lock().unwrap() = true;
        self.0.released.1.notify_all();
    }
}
impl Drop for Forward {
    fn drop(&mut self) {
        self.events.dropped.fetch_add(1, Ordering::SeqCst);
    }
}
impl Actor for Forward {
    type Config = Box<dyn Any + Send>;
    type Context = dyn ActorContext;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn receive_message<'a>(
        &'a mut self,
        message: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let facade = self.facade.upgrade().ok_or(ActorError::Stopped)?;
            let actor =
                ActorSystem::get_actor(facade.as_ref(), &ActorPath::placeholder(&self.target))
                    .await
                    .ok_or(ActorError::Stopped)?;
            actor.send(message).await
        })
    }
}

pub(super) async fn run(
    node: &RunningNode,
    members: &[NodeAddr],
    routes: &[NodeAddr],
    authority: &OwnershipClusterClient,
) {
    let fenced_events = new_events();
    let fenced = install(node, "fenced-retirement", members, routes, &fenced_events).await;
    let old = reference(node, &fenced, "entity").await;
    let generation_before = generation(old.as_ref()).await;
    let resource = fenced.path("entity").unwrap();
    let replacement = authority
        .submit_and_wait(
            "operator-fence",
            &OwnershipCommand::Claim {
                resource: resource.clone(),
                expected: Some(generation_before),
            },
            WAIT,
        )
        .await
        .unwrap();
    let OwnershipStatus::Applied {
        outcome: OwnershipOutcome::Changed(successor),
        ..
    } = replacement
    else {
        panic!("{replacement:?}")
    };
    fenced.passivate("entity").await.unwrap();
    assert_eq!(fenced_events.dropped.load(Ordering::SeqCst), 1);
    assert_eq!(owner(authority, &resource).await, Some(successor));
    fenced.close().await.unwrap();
    let events = new_events();
    let _release = Release(events.clone());
    let router = install(node, "parallel-work", members, routes, &events).await;
    let blocked = reference(node, &router, "blocked").await;
    let healthy = reference(node, &router, "healthy").await;
    let blocked_trace = TraceContext::root();
    trace::scope(Some(blocked_trace.clone()), async {
        admitted(blocked.as_ref(), Box::new(NSlowEcho(701))).await;
        tokio::time::timeout(WAIT, events.entered.notified())
            .await
            .unwrap();
        // With engine mailbox capacity one, multiple queued messages must not
        // make the family host wait on the busy entity's runtime mailbox.
        admitted(blocked.as_ref(), Box::new(NEcho(702))).await;
        admitted(blocked.as_ref(), Box::new(NEcho(703))).await;
        assert!(matches!(
            blocked
                .send_with_timeout(Box::new(NEcho(704)), Some(Duration::from_millis(80)))
                .await,
            Err(ActorError::Timeout)
        ));
    })
    .await;
    let healthy_trace = TraceContext::root();
    trace::scope(
        Some(healthy_trace.clone()),
        independent(healthy.as_ref(), 705),
    )
    .await;
    let later_trace = TraceContext::root();
    trace::scope(
        Some(later_trace.clone()),
        independent(healthy.as_ref(), 706),
    )
    .await;
    assert!(!events
        .processed
        .lock()
        .unwrap()
        .iter()
        .any(|(key, _, _)| key == "blocked"));
    events.work.add_permits(1);
    router.passivate("blocked").await.unwrap();
    let processed = events.processed.lock().unwrap().clone();
    assert_eq!(
        processed
            .iter()
            .filter(|(key, _, _)| key == "blocked")
            .map(|(_, value, _)| *value)
            .collect::<Vec<_>>(),
        [701, 702, 703, 704]
    );
    for (key, value, context) in &processed {
        assert_eq!(
            context.as_ref().unwrap().trace_id(),
            if key == "blocked" {
                blocked_trace.trace_id()
            } else if *value == 706 {
                later_trace.trace_id()
            } else {
                healthy_trace.trace_id()
            }
        );
    }
    router.close().await.unwrap();
    disposed(&events);

    let events = new_events();
    let _release = Release(events.clone());
    let router = install(node, "parallel-init", members, routes, &events).await;
    let late = reference(node, &router, "late-init").await;
    late.deliver(Box::new(NEcho(711))).await.unwrap();
    tokio::time::timeout(WAIT, events.entered.notified())
        .await
        .unwrap();
    let healthy = reference(node, &router, "healthy").await;
    independent(healthy.as_ref(), 712).await;
    events.work.add_permits(1);
    router.passivate("late-init").await.unwrap();
    assert!(events
        .processed
        .lock()
        .unwrap()
        .iter()
        .any(|(key, value, _)| key == "late-init" && *value == 711));
    router.close().await.unwrap();
    disposed(&events);

    let events = new_events();
    let standard = factory(&events);
    let captured = events.clone();
    let facade = Arc::downgrade(&node.facade);
    let router = node
        .install_shards(
            ShardConfig::new(
                "parallel-calls",
                members.to_vec(),
                "router-test",
                routes.to_vec(),
            ),
            Arc::new(move |entity| {
                if entity.key == "caller" {
                    captured
                        .created
                        .lock()
                        .unwrap()
                        .push((entity.key, entity.generation, None));
                    Ok(Box::new(Forward {
                        facade: facade.clone(),
                        target: "/shards/parallel-calls/callee".into(),
                        events: captured.clone(),
                    }))
                } else {
                    standard(entity)
                }
            }),
        )
        .await
        .unwrap();
    let caller = reference(node, &router, "caller").await;
    independent(caller.as_ref(), 721).await;
    assert!(events
        .processed
        .lock()
        .unwrap()
        .iter()
        .any(|(key, value, _)| key == "callee" && *value == 721));
    router.close().await.unwrap();
    disposed(&events);

    let events = new_events();
    let _release = Release(events.clone());
    let router = install(node, "parallel-retire", members, routes, &events).await;
    let stopping = reference(node, &router, "blocked-stop").await;
    generation(stopping.as_ref()).await;
    let healthy = reference(node, &router, "healthy").await;
    let mut retirement = Box::pin(router.passivate("blocked-stop"));
    tokio::select! {
        _ = events.stopping.notified() => {},
        result = &mut retirement => panic!("retirement finished before hook release: {result:?}"),
    }
    independent(healthy.as_ref(), 731).await;
    drop(retirement);
    assert!(
        tokio::time::timeout(Duration::from_millis(80), router.update_members(vec![]))
            .await
            .is_err()
    );
    events.stop.add_permits(1);
    router.passivate("blocked-stop").await.unwrap();
    independent(healthy.as_ref(), 732).await;
    router.close().await.unwrap();
    disposed(&events);

    for rebalance in [false, true] {
        let events = new_events();
        let _release = Release(events.clone());
        let name = if rebalance {
            "parallel-rebalance"
        } else {
            "parallel-drain"
        };
        let router = install(node, name, members, routes, &events).await;
        let blocked = reference(node, &router, "blocked").await;
        let healthy = reference(node, &router, "healthy").await;
        generation(healthy.as_ref()).await;
        blocked.deliver(Box::new(NSlowEcho(741))).await.unwrap();
        tokio::time::timeout(WAIT, events.entered.notified())
            .await
            .unwrap();
        admitted(blocked.as_ref(), Box::new(NEcho(742))).await;
        let mut closing = Box::pin(async {
            if rebalance {
                router.update_members(vec![]).await
            } else {
                router.close().await
            }
        });
        tokio::select! {
            result = &mut closing => panic!("close finished while accepted work was blocked: {result:?}"),
            result = tokio::time::timeout(Duration::from_secs(2), async {
                while owner(authority, &router.path("healthy").unwrap()).await.unwrap().holder.is_some() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }) => result.expect("blocked work prevented a healthy sibling's retirement"),
        }
        assert!(owner(authority, &router.path("blocked").unwrap())
            .await
            .unwrap()
            .holder
            .is_some());
        events.work.add_permits(1);
        closing.await.unwrap();
        assert!(owner(authority, &router.path("blocked").unwrap())
            .await
            .unwrap()
            .holder
            .is_none());
        assert_eq!(
            events
                .processed
                .lock()
                .unwrap()
                .iter()
                .filter(|(key, _, _)| key == "blocked")
                .map(|(_, value, _)| *value)
                .collect::<Vec<_>>(),
            [741, 742]
        );
        router.close().await.unwrap();
        disposed(&events);
    }

    let events = new_events();
    let mut config = ShardConfig::new(
        "parallel-disposal",
        members.to_vec(),
        "router-test",
        routes.to_vec(),
    );
    config.max_entities = 1;
    let router = node.install_shards(config, factory(&events)).await.unwrap();
    let resource = router.path("held").unwrap();
    let claimed = authority
        .submit_and_wait(
            "concurrency-disposal-claim",
            &OwnershipCommand::Claim {
                resource: resource.clone(),
                expected: None,
            },
            WAIT,
        )
        .await
        .unwrap();
    let OwnershipStatus::Applied {
        outcome: OwnershipOutcome::Changed(held),
        ..
    } = claimed
    else {
        panic!("test owner failed to reserve the resource: {claimed:?}");
    };
    let gate = Arc::new(DisposalGate {
        entered: Notify::new(),
        released: (Mutex::new(false), Condvar::new()),
    });
    let release = ReleaseInput(gate.clone());
    let held_actor = reference(node, &router, "held").await;
    let mut rejected = Box::pin(held_actor.send(Box::new(SlowInput(gate.clone()))));
    tokio::select! {
        _ = gate.entered.notified() => {},
        result = &mut rejected => panic!("input disposal completed before release: {result:?}"),
    }
    let next = reference(node, &router, "next").await;
    let mut retiring = Box::pin(router.passivate("held"));
    tokio::select! {
        biased;
        result = &mut retiring => panic!("retirement finished during input disposal: {result:?}"),
        _ = async {
            // This response also orders the probe after the accepted control.
            assert!(matches!(
                next.send_with_timeout(Box::new(NEcho(751)), Some(Duration::from_millis(100))).await,
                Err(ActorError::MessageHandlingError(text)) if text.contains("entity capacity")
            ), "unfinished input disposal must retain the cell's activity reservation");
            assert!(matches!(
                held_actor.send_with_timeout(Box::new(NEcho(753)), Some(Duration::from_millis(100))).await,
                Err(ActorError::MessageHandlingError(text)) if text.contains("generation is retiring")
            ), "an idle but retiring worker must reject later work before admission");
        } => {},
    }
    drop(release);
    assert!(matches!(rejected.await,
        Err(ActorError::MessageHandlingError(text)) if text.contains("generation still held")));
    retiring.await.unwrap();
    independent(next.as_ref(), 752).await;
    assert_eq!(events.created.lock().unwrap().len(), 1);
    let released = authority
        .submit_and_wait(
            "concurrency-disposal-release",
            &OwnershipCommand::Release {
                resource,
                expected: held.generation,
            },
            WAIT,
        )
        .await
        .unwrap();
    assert!(matches!(released, OwnershipStatus::Applied {
        outcome: OwnershipOutcome::Changed(record), ..
    } if record.holder.is_none()));
    router.close().await.unwrap();
    disposed(&events);
}

async fn isolated(
    shutdown_timeout_ms: u64,
) -> (
    tempfile::TempDir,
    NetworkDirectory,
    RunningNode,
    Vec<NodeAddr>,
) {
    isolated_group(shutdown_timeout_ms, "full-capacity").await
}

async fn isolated_group(
    shutdown_timeout_ms: u64,
    group: &str,
) -> (
    tempfile::TempDir,
    NetworkDirectory,
    RunningNode,
    Vec<NodeAddr>,
) {
    let data = tempfile::tempdir().unwrap();
    let (directory, node, routes) =
        isolated_group_at(shutdown_timeout_ms, group, data.path()).await;
    (data, directory, node, routes)
}

async fn isolated_group_at(
    shutdown_timeout_ms: u64,
    group: &str,
    path: &std::path::Path,
) -> (NetworkDirectory, RunningNode, Vec<NodeAddr>) {
    let directory = NetworkDirectory::start_with_timing(
        path,
        group,
        RemoteConfig::mem("capacity-authority"),
        vec![],
        Arc::new(Empty),
        DirectoryTiming {
            election_ms: 100,
            heartbeat_ms: 20,
            rpc_timeout_ms: 500,
        },
    )
    .await
    .unwrap();
    tokio::time::timeout(WAIT, async {
        while directory.handle().observation().role != Role::Leader {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let node = capacity_host(shutdown_timeout_ms).await;
    let routes = vec![NodeAddr::mem("capacity-authority")];
    (directory, node, routes)
}

async fn capacity_host(shutdown_timeout_ms: u64) -> RunningNode {
    let mut settings = NodeSettings::from_environment(|key| match key {
        "PARROT_NODE_ID" => Some("capacity-host".into()),
        "PARROT_SCHEME" => Some("mem".into()),
        "PARROT_ACTORS" => Some("".into()),
        _ => None,
    })
    .unwrap();
    settings.resolved.thread.default_mailbox_capacity = 1;
    settings.resolved.thread.shutdown_timeout_ms = shutdown_timeout_ms;
    RunningNode::start(&settings).await.unwrap()
}

// RunningNode owns a process-wide singleton. Let libtest schedule these cases
// together while each scenario owns its node until shutdown.
async fn run_node_scenario(name: &str, scenario: impl std::future::Future<Output = ()>) {
    const CHILD: &str = "PARROT_SHARD_SCENARIO_CHILD";
    if std::env::var(CHILD).as_deref() == Ok(name) {
        scenario.await;
        return;
    }
    let output = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--include-ignored", "--exact", name, "--show-output"])
        .env(CHILD, name)
        .kill_on_drop(true)
        .output()
        .await
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    print!("{stdout}");
    assert!(
        output.status.success()
            && stdout.contains(&format!(
                "successes:\n    {name}\n\ntest result: ok. 1 passed;"
            )),
        "{name} child exited with {}: {stderr}",
        output.status
    );
}

#[test]
#[cfg(feature = "scheme")]
fn shard_policy_scheme_matches_native_toml_json_and_datum() {
    let config = ShardConfig::new("policy", vec![], "test", vec![]);
    let policy = ShardHostPolicy {
        max_members: 32,
        vnodes_per_member: 256,
        hash_seed: 0,
        hash_algorithm: HashRingAlgorithm::Fnv1aSplitMix64,
        workers_per_supervisor: 128,
        max_supervisors: 8,
        authority_parallelism: 8,
        observation_interval_ms: 500,
        probe_dial_timeout_ms: 500,
        probe_parallelism: 4,
        probe_failure_threshold: 3,
    };
    let source = include_str!("../../examples/shard-policy.sexp");
    let computed = include_str!("../../examples/shard-policy.ss");
    let datum = parrot_scheme::parse_portable_sexpr(source).unwrap();
    assert_eq!(
        ShardHostPolicy::from_scheme_datum(&datum, &config).unwrap(),
        policy
    );
    assert_eq!(ShardHostPolicy::from_sexp(source, &config).unwrap(), policy);
    assert_eq!(
        ShardHostPolicy::from_scheme(computed, &config).unwrap(),
        policy
    );
    assert_eq!(
        toml::from_str::<ShardHostPolicy>(&toml::to_string(&policy).unwrap()).unwrap(),
        policy
    );
    assert_eq!(
        serde_json::from_value::<ShardHostPolicy>(serde_json::to_value(policy).unwrap()).unwrap(),
        policy
    );
    assert_eq!(
        ShardHostPolicy::from_sexp("()", &config).unwrap(),
        ShardHostPolicy::default()
    );
    assert_eq!(
        ShardHostPolicy::from_sexp("((max_members 8))", &config)
            .unwrap()
            .max_members,
        8
    );
}

#[test]
#[cfg(feature = "scheme")]
fn shard_policy_scheme_rejects_ambiguous_or_invalid_data() {
    let config = ShardConfig::new("policy", vec![], "test", vec![]);
    for bad in [
        "((max-members 1) (max-members 2))",
        "((max-members . 1) (max_members 2))",
        "((max-member 1))",
        "((max-members 1 2))",
        "((max-members . -2))",
        "((max-members . 1.5))",
        "((max-members . 2.0))",
        "((max-members . #t))",
        "((max-members . 65))",
        "((probe-failure-threshold . 256))",
        "((workers-per-supervisor 2) (max-supervisors 3))",
        "((probe_dial-timeout-ms 1))",
        "((max-members . 1)) ()",
        "(list (cons 'max-members 8))",
        "#(1 2 3)",
    ] {
        assert!(ShardHostPolicy::from_sexp(bad, &config).is_err(), "{bad}");
    }
    for bad in [
        "(values '() '())",
        "'((max-members . 2) (max-members . 3))",
        "'((max-members . 0))",
        "(list (cons 'max-members (not-a-function)))",
    ] {
        assert!(ShardHostPolicy::from_scheme(bad, &config).is_err(), "{bad}");
    }
}

#[test]
fn shard_policy_checks_limits_and_defaults() {
    let mut config = ShardConfig::new("policy", vec![], "test", vec![]);
    let defaults: ShardHostPolicy = toml::from_str("").unwrap();
    assert_eq!(defaults, ShardHostPolicy::default());
    assert_eq!(defaults.workers_per_supervisor, 512);
    assert_eq!(defaults.authority_parallelism, 16);
    assert_eq!(defaults.vnodes_per_member, 256);
    config.max_entities = 4096;
    defaults.validate(&config).unwrap();
    for invalid in [
        "max_members = 0",
        "max_members = 65",
        "vnodes_per_member = 0",
        "vnodes_per_member = 257",
        "max_supervisors = 7",
        "max_supervisors = 513",
        "workers_per_supervisor = 0",
        "workers_per_supervisor = 513",
        "authority_parallelism = 0",
        "authority_parallelism = 4097",
        "observation_interval_ms = 0",
        "probe_dial_timeout_ms = 60001",
        "probe_parallelism = 0",
        "probe_parallelism = 65",
        "probe_failure_threshold = 0",
    ] {
        let policy: ShardHostPolicy = toml::from_str(invalid).unwrap();
        assert!(policy.validate(&config).is_err(), "{invalid}");
    }
    assert!(toml::from_str::<ShardHostPolicy>("max_member = 16").is_err());
    let policy: ShardHostPolicy =
        toml::from_str("max_members = 32\nvnodes_per_member = 512\nmax_supervisors = 8").unwrap();
    policy.validate(&config).unwrap();
    assert_eq!(
        toml::from_str::<ShardHostPolicy>(&toml::to_string(&policy).unwrap()).unwrap(),
        policy
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shard_policy_preserves_admission_across_membership_updates() {
    run_node_scenario(
        "concurrency::shard_policy_preserves_admission_across_membership_updates",
        async {
            let (_data, mut directory, node, routes) = isolated(30000).await;
            let members = vec![NodeAddr::mem("capacity-host")];
            let mut config = ShardConfig::new("custom", members.clone(), "full-capacity", routes);
            config.max_entities = 5;
            let mut policy = ShardHostPolicy {
                max_members: 1,
                vnodes_per_member: 32,
                workers_per_supervisor: 2,
                max_supervisors: 2,
                authority_parallelism: 1,
                ..Default::default()
            };
            let events = new_events();
            assert!(node
                .install_shards_with_policy(config.clone(), factory(&events), policy)
                .await
                .is_err());
            policy.max_supervisors = 3;
            #[cfg(feature = "scheme")]
            let policy = {
                let scheme = ShardHostPolicy::from_scheme(
                    "'((max-members 1) (vnodes-per-member 32) (workers-per-supervisor 2)
                       (max-supervisors 3) (authority-parallelism 1))",
                    &config,
                )
                .unwrap();
                assert_eq!(scheme, policy);
                scheme
            };
            let router = node
                .install_shards_with_policy(config, factory(&events), policy)
                .await
                .unwrap();
            assert_eq!(router.host_policy(), policy);
            assert!(router
                .update_members(vec![members[0].clone(), NodeAddr::mem("excess")])
                .await
                .is_err());
            router.update_members(members).await.unwrap();
            for i in 0..5 {
                let actor = reference(&node, &router, &format!("key-{i}")).await;
                assert!(generation(actor.as_ref()).await > 0);
            }
            assert_eq!(events.created.lock().unwrap().len(), 5);
            router.close().await.unwrap();
            disposed(&events);
            node.shutdown().await.unwrap();
            directory.close().await.unwrap();
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit isolated validation of the full 4096-entity capacity"]
async fn full_entity_capacity_and_control_reservation() {
    run_node_scenario(
        "concurrency::full_entity_capacity_and_control_reservation",
        full_capacity(),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit managed partition residency and Directory history check"]
async fn managed_partition_residency() {
    use parrot_node::sharding::PartitionMemberFactory;
    use parrot_remote::roles::directory::DirectoryReserve;
    run_node_scenario("concurrency::managed_partition_residency", async {
        let (_data, mut directory, node, routes) = isolated(60000).await;
        let groups = std::collections::BTreeMap::from([("full-capacity".to_owned(), (directory.handle(), DirectoryReserve::default()))]);
        let mut config = ShardConfig::new("residency",vec![NodeAddr::mem("capacity-host")],"full-capacity",routes);
        config.max_entities = 4096;
        let layout = PartitionLayout::partitioned("bounded", 64);
        for count in [100_000, 1_000_000] {
            let keys = (0..count).map(|i| format!("id-{i}")).collect::<Vec<_>>();
            let names = keys.iter().map(String::as_str).collect::<Vec<_>>();
            let report = layout.preflight_managed_partitions(&config,&groups,&names,&names[..1000]).await.unwrap();
            let group = &report["full-capacity"];
            assert_eq!((group.new_planned,group.new_migration,group.held),(64,0,0));
            println!("planned_keys={count} planned_records={}",group.new_planned);
        }
        let activated = Arc::new(AtomicUsize::new(0));
        let record = activated.clone();
        let router = node.install_managed_partitions(config.clone(),layout.clone(),PartitionMemberFactory::Memory(Arc::new(move |_| {
            record.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(MemberCounter(0)))
        })), Default::default(), Default::default(), Default::default()).await.unwrap();
        let started = std::time::Instant::now();
        let mut refs = Vec::with_capacity(config.max_entities);
        for i in 0..config.max_entities {
            let actor = reference(&node, &router, &format!("id-{i}")).await;
            let total=actor.send_with_timeout(Box::new(NInc(i as u64 + 1)),Some(WAIT)).await.unwrap().downcast::<NTotal>().unwrap();
            assert_eq!(total.0, i as u64 + 1);
            refs.push(actor);
        }
        let cold = started.elapsed();
        let extra = reference(&node, &router, "full").await;
        assert!(matches!(extra.send(Box::new(NGetTotal)).await,Err(ActorError::MessageHandlingError(text)) if text.contains("entity capacity")));
        let report = layout.preflight_managed_partitions(&config,&groups,&[],&[]).await.unwrap();
        assert_eq!(report["full-capacity"].held,64);
        for (i,actor) in refs.iter().enumerate().rev() {
            assert_eq!(generation(actor.as_ref()).await, i as u64+1);
        }
        assert_eq!(activated.load(Ordering::SeqCst),config.max_entities);
        println!("resident={} held=64 cold_ms={} round_trip_ms={}",refs.len(),cold.as_millis(),started.elapsed().as_millis());
        tokio::time::timeout(Duration::from_secs(60),router.close()).await.unwrap().unwrap();
        let report = layout.preflight_managed_partitions(&config,&groups,&["id-0"],&[]).await.unwrap();
        let group = &report["full-capacity"];
        assert_eq!((group.held,group.new_planned),(0,0));
        node.shutdown().await.unwrap();
        directory.close().await.unwrap();
    }).await;
}

async fn full_capacity() {
    let (_data, mut directory, node, routes) = isolated(30000).await;
    let mut config = ShardConfig::new(
        "full",
        vec![NodeAddr::mem("capacity-host")],
        "full-capacity",
        routes.clone(),
    );
    config.max_entities = 4096;
    let events = new_events();
    let router = node.install_shards(config, factory(&events)).await.unwrap();
    let started = std::time::Instant::now();
    let mut generations = Vec::with_capacity(4096);
    for index in 0..4096 {
        let actor = reference(&node, &router, &format!("key-{index}")).await;
        let claimed = generation(actor.as_ref()).await;
        assert!(claimed > 0);
        generations.push(claimed);
        if (index + 1) % 512 == 0 {
            eprintln!(
                "activated {} entities in {:?}",
                index + 1,
                started.elapsed()
            );
        }
    }
    assert_eq!(events.created.lock().unwrap().len(), 4096);
    let overflow = reference(&node, &router, "one-too-many").await;
    assert!(matches!(overflow.send(Box::new(NEcho(1))).await,
        Err(ActorError::MessageHandlingError(text)) if text.contains("entity capacity")));
    // Control must still be admitted at the exact business capacity. The real
    // runtime parent limit cannot strand otherwise healthy ownership records.
    // Durable authority work grows with retained history. This is a correctness
    // cleanup bound, not a latency SLO; report the actual elapsed time below.
    let closing = std::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(600), router.close())
        .await
        .unwrap()
        .unwrap();
    eprintln!("closed 4096 entities in {:?}", closing.elapsed());
    disposed(&events);
    let authority =
        OwnershipClusterClient::new(node.remote.clone(), "full-capacity", routes).unwrap();
    for (index, claimed) in generations.into_iter().enumerate() {
        let resource = router.path(&format!("key-{index}")).unwrap();
        let record = owner(&authority, &resource).await.expect(&resource);
        assert_eq!(record.resource, resource);
        assert!(record.holder.is_none(), "{resource} still has a holder");
        assert!(record.generation > claimed, "{resource} was not released");
    }
    assert!(owner(&authority, &router.path("one-too-many").unwrap())
        .await
        .is_none());
    node.shutdown().await.unwrap();
    directory.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit isolated validation of repeated generation retirement"]
async fn repeated_generations_do_not_retain_child_notifications() {
    run_node_scenario(
        "concurrency::repeated_generations_do_not_retain_child_notifications",
        repeated_generations(),
    )
    .await;
}

async fn repeated_generations() {
    // Keep notification timeouts longer than this run: a pass must come from
    // retiring the real worker, not from waiting for old notifications to expire.
    let (data, mut directory, node, routes) = isolated(600000).await;
    let mut config = ShardConfig::new(
        "cycles",
        vec![NodeAddr::mem("capacity-host")],
        "full-capacity",
        routes.clone(),
    );
    config.max_entities = 1;
    let events = new_events();
    let router = node.install_shards(config, factory(&events)).await.unwrap();
    let actor = reference(&node, &router, "same").await;
    let started = std::time::Instant::now();
    let mut previous = 0;
    for index in 0..1030 {
        let current = generation(actor.as_ref()).await;
        assert!(
            current > previous,
            "reactivation reused the previous generation"
        );
        previous = current;
        router.passivate("same").await.unwrap();
        assert_eq!(events.created.lock().unwrap().len(), index + 1);
        assert_eq!(events.dropped.load(Ordering::SeqCst), index + 1);
        if (index + 1) % 128 == 0 || index == 1029 {
            directory.handle().compact().await.unwrap();
            let bytes = std::fs::metadata(data.path().join("raft.state"))
                .unwrap()
                .len();
            assert!(
                bytes < 4096,
                "control checkpoint grew to {bytes} bytes at cycle {}",
                index + 1
            );
            eprintln!(
                "retired {} generations, checkpoint {bytes} bytes in {:?}",
                index + 1,
                started.elapsed()
            );
        }
    }
    let authority =
        OwnershipClusterClient::new(node.remote.clone(), "full-capacity", routes).unwrap();
    assert!(owner(&authority, &router.path("same").unwrap())
        .await
        .unwrap()
        .holder
        .is_none());
    tokio::time::timeout(Duration::from_secs(30), router.close())
        .await
        .unwrap()
        .unwrap();
    disposed(&events);
    node.shutdown().await.unwrap();
    directory.close().await.unwrap();
}
