//! Controlled by tools/orchestration_inspection.py. Only the server and
//! the independent worker have database access. The reader uses the public RPC.
use super::*;
use parrot_orchestration_core::FlowDefinition;
use parrot_orchestration_runtime::{
    ControlPlaneError, InlineRuntime, MemoryControlPlane, NodeRegistry, OrchestrationControlPlane,
};
use std::io::Write;

async fn reader(namespace: DurableNamespace, revision_race: bool) {
    let endpoint = std::env::var("PARROT_INSPECTION_ENDPOINT").unwrap();
    let transport = Arc::new(TcpDurableServiceTransport::new(endpoint));
    let client = DurableServiceClient::new(transport, namespace.clone()).with_dispatch_inspection();
    let node = work_node();
    let flow = FlowDefinition {
        id: "flow".into(),
        version: 1,
        input_schema: node.input_schema.clone(),
        state_schema: node.input_schema.clone(),
        output_schema: node.output_schema.clone(),
        nodes: vec![node],
        transitions: vec![],
        policies: Default::default(),
    };
    let runtime = InlineRuntime::new(
        namespace.application_id,
        namespace.runtime_id,
        flow,
        NodeRegistry::default(),
    )
    .unwrap();
    let plane = MemoryControlPlane::new(runtime).with_checkpoint_store(Arc::new(client));
    let inspect = || plane.inspect("a", "order");
    let before = inspect().await.unwrap();
    assert_eq!(before.queue_position, Some(2));
    assert_eq!(before.checkpoint.checkpoint_version, 1);
    assert_eq!(before.lease, None);
    let errors = if revision_race { 1 } else { 2 };
    for _ in 0..errors {
        assert!(matches!(
            inspect().await,
            Err(ControlPlaneError::Durable(_))
        ));
    }
    let after = inspect().await.unwrap();
    let revision = if revision_race { 2 } else { 1 };
    assert_eq!(after.checkpoint.checkpoint_version, revision);
    assert_eq!(after.queue_position, (!revision_race).then_some(1));
    let lease = after.lease.as_ref().unwrap();
    assert_eq!(lease.owner, "replacement");
    assert_eq!(lease.fencing_token, 1);
    assert_eq!(after.checkpoint.fencing_token, u64::from(revision_race));
    assert_eq!(inspect().await.unwrap(), after);
    assert!(matches!(
        plane.inspect("b", "order").await,
        Err(ControlPlaneError::RunNotFound(_))
    ));
    println!("INSPECTION_OK {errors} {revision}");
}

#[tokio::test]
#[ignore = "requires the isolated inspection controller"]
async fn inspection_handoff() {
    let ns = DurableNamespace::new("inspection", "runtime", "a", "");
    let role = std::env::var("PARROT_INSPECTION_ROLE").unwrap();
    let revision_race = std::env::var("PARROT_INSPECTION_CASE").unwrap() == "revision";
    if role == "reader" {
        reader(ns, revision_race).await;
        return;
    }
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&std::env::var("PARROT_INSPECTION_PG").unwrap())
        .await
        .unwrap();
    let db = Arc::new(PostgresAtomicDurableStore::new(pool, ns.clone()));
    if role == "server" {
        db.migrate().await.unwrap();
        let q = queue(&db, 60_000).await;
        for (run, priority) in [("order", 1), ("urgent", 2)] {
            q.enqueue(&item(&db, "a", run, None).await, &route(priority))
                .await
                .unwrap();
        }
        let service = StoreBackedDurableService::new(db, ns);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        println!("INSPECTION_READY {}", listener.local_addr().unwrap());
        std::io::stdout().flush().unwrap();
        serve_tcp(listener, Arc::new(service)).await.unwrap();
        return;
    }
    assert_eq!(role, "advance");
    let q = queue(&db, 60_000).await;
    let claimed = q.poll(&descriptor("worker"), 1).await.unwrap();
    assert_eq!(claimed[0].work_id, "urgent");
    let lease = db
        .acquire_run_lease("order", "replacement", 60_000)
        .await
        .unwrap();
    if revision_race {
        let mut cp = db.load("order").await.unwrap().unwrap();
        cp.fencing_token = lease.fencing_token;
        cp.checkpoint_version = 2;
        db.compare_and_set_fenced("order", 1, lease.fencing_token, cp)
            .await
            .unwrap();
    }
    let scope = tenant_store(&db, "a", "order");
    let hint = scope
        .inspect_dispatch(
            scope.namespace(),
            if revision_race { 2 } else { 1 },
            u64::from(revision_race),
        )
        .await
        .unwrap();
    assert_eq!(hint.queue_position, (!revision_race).then_some(1));
    assert_eq!(hint.lease.unwrap().fencing_token, lease.fencing_token);
    println!("ADVANCE_OK");
}
