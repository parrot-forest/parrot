//! Run the same checks in memory or one process per phase via orchestration_handoff.py.
use super::*;
use parrot_orchestration_durable::service::{DurableServiceClient, TcpDurableServiceTransport};
use parrot_orchestration_runtime::DurableNamespace;
use parrot_scheme::render_portable_sexpr;

const TENANT: &str = "tenant-a";

#[tokio::test]
async fn scheme_step_control_requires_the_inspected_revision_and_grant() {
    use parrot_orchestration_core::{NodeOutcome, WaitHandle};
    use parrot_orchestration_scheme_adapter::SchemeProjection::PortableDatum;
    use parrot_scheme::ProtocolProfile::PortableSExpr1;
    struct Review(AtomicUsize);
    #[async_trait]
    impl NodeExecutor for Review {
        async fn execute(
            &self,
            _: &NodeSpec,
            _: parrot_orchestration_core::NodeContext,
        ) -> Result<NodeOutcome, parrot_orchestration_runtime::NodeError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(NodeOutcome::Waiting(WaitHandle {
                key: "approval".into(),
                reason: "review".into(),
            }))
        }
    }
    let role = std::env::var("PARROT_SCHEME_STEP_ROLE").ok();
    let phase = |name: &str| role.as_deref().is_none_or(|r| r == name);
    let review = Arc::new(Review(AtomicUsize::new(0)));
    let mut graph = runtime(review.clone()).flow().clone();
    graph.nodes = vec![node("left"), node("right")];
    let rt = InlineRuntime::new(
        "scheme-consumer",
        "runtime-a",
        graph,
        NodeRegistry::default().with_executor("scheme.node", review.clone()),
    )
    .unwrap();
    let mut plane = MemoryControlPlane::new(rt.clone());
    if role.is_some() {
        let endpoint = std::env::var("PARROT_SCHEME_FEDERATION_ENDPOINT").unwrap();
        let remote = Arc::new(DurableServiceClient::new(
            Arc::new(TcpDurableServiceTransport::new(endpoint)),
            DurableNamespace::new(rt.application_id(), rt.runtime_id(), TENANT, ""),
        ));
        plane = plane
            .with_checkpoint_store(remote.clone())
            .with_idempotency_store(remote.clone())
            .with_command_journal(remote, "step-v1")
            .unwrap();
    }
    let plane = Arc::new(plane);
    let control = Arc::new(
        SchemeControl::new(
            plane.clone(),
            &rt,
            "operator",
            BudgetSnapshot {
                max_concurrency: 2,
                ..BudgetSnapshot::new(10, rt.flow().policies.max_wall_time_ms)
            },
            CapabilitySet::default(),
        )
        .unwrap()
        .with_projection(PortableDatum),
    );
    let (_host, ctx) = deploy_with_profile(&control, TENANT, PortableSExpr1);
    let reader = ctx
        .restrict(&["script.steps/v1", "orders.steps/v1"])
        .unwrap();
    let snapshot = if phase("start") {
        ctx.invoke("script.start/v1", args(r#"("42" "begin" 1/3)"#))
            .await
            .unwrap();
        assert_eq!(
            observe(&ctx, "waiting").await,
            args(r#"("waiting" #f ("approval" "approval"))"#)
        );
        reader
            .invoke("script.steps/v1", args(r#"("42")"#))
            .await
            .unwrap()
    } else {
        args(&std::env::var("PARROT_SCHEME_STEP_SNAPSHOT").unwrap())
    };
    let Datum::List(fields, None) = snapshot.clone() else {
        panic!("expected snapshot")
    };
    let Datum::List(steps, None) = &fields[1] else {
        panic!("expected steps")
    };
    assert_eq!(steps.len(), 2);
    let target = |i: usize, node: &str| {
        let Datum::List(row, None) = &steps[i] else {
            panic!("invalid row")
        };
        assert_eq!(row[0], Datum::String(node.into()));
        assert_eq!(row[2], Datum::String("waiting".into()));
        assert_eq!(row[3], Datum::String("approval".into()));
        row[1].clone()
    };
    let left = target(0, "left");
    let right = target(1, "right");
    assert_ne!(left, right);
    let request = |cmd: &str, version: &Datum, step: &Datum, output: &str| {
        Datum::List(
            vec![
                Datum::String("42".into()),
                Datum::String(cmd.into()),
                version.clone(),
                step.clone(),
                Datum::String("approval".into()),
                args(output),
            ],
            None,
        )
    };
    let submit = "script.resolve-step/v1";
    let command = request("right", &fields[0], &right, "2/3");
    if phase("start") {
        assert!(reader.invoke(submit, command.clone()).await.is_err());
        assert!(ctx
            .invoke("script.resolve/v1", args(r#"("42" "old" "approval" 2/3)"#))
            .await
            .is_err());
        assert!(ctx
            .invoke(submit, request("bad", &args("1/2"), &right, "2/3"))
            .await
            .is_err());
        assert_eq!(
            reader
                .invoke("script.steps/v1", args(r#"("42")"#))
                .await
                .unwrap(),
            snapshot
        );
        assert_eq!(review.0.load(Ordering::SeqCst), 2);
        if role.is_some() {
            println!("SNAPSHOT {}", render_portable_sexpr(&snapshot).unwrap());
            println!("STEP start");
            return;
        }
    }
    let run = control.run_id(TENANT, "42");
    if phase("resolve") {
        assert_eq!(
            reader
                .invoke("script.steps/v1", args(r#"("42")"#))
                .await
                .unwrap(),
            snapshot
        );
        assert_eq!(
            ctx.invoke(submit, command.clone()).await.unwrap(),
            Datum::String("waiting".into())
        );
        if role.is_some() {
            let cp = plane.inspect(TENANT, &run).await.unwrap().checkpoint;
            assert_eq!(cp.active_nodes.len(), 1);
            assert_eq!(cp.active_nodes[0].node.id, "left");
            assert_eq!(review.0.load(Ordering::SeqCst), 0);
            println!("STEP resolve");
            return;
        }
    }
    assert_eq!(
        ctx.invoke(submit, command).await.unwrap(),
        Datum::String("waiting".into())
    );
    assert!(ctx
        .invoke(submit, request("right", &fields[0], &right, "3/4"))
        .await
        .is_err());
    let partial = plane.inspect(TENANT, &run).await.unwrap().checkpoint;
    if role.as_deref() == Some("verify") {
        assert!(partial.completed && partial.active_nodes.is_empty());
        assert_eq!(partial.state.updated_by.as_deref(), Some("left"));
        assert_eq!(
            parrot_orchestration_scheme_adapter::decode_portable_datum(&partial.state.value)
                .unwrap(),
            args("1/3")
        );
        assert_eq!(review.0.load(Ordering::SeqCst), 0);
        println!("STEP verify");
        return;
    }
    assert!(phase("replay"));
    assert_eq!(partial.active_nodes.len(), 1);
    assert_eq!(partial.active_nodes[0].node.id, "left");
    assert_eq!(partial.state.updated_by.as_deref(), Some("right"));
    assert_eq!(
        parrot_orchestration_scheme_adapter::decode_portable_datum(&partial.state.value).unwrap(),
        args("2/3")
    );
    assert!(ctx
        .invoke(submit, request("stale", &fields[0], &left, "1/3"))
        .await
        .is_err());
    assert_eq!(
        plane.inspect(TENANT, &run).await.unwrap().checkpoint,
        partial
    );
    let Datum::List(next, None) = reader
        .invoke("script.steps/v1", args(r#"("42")"#))
        .await
        .unwrap()
    else {
        panic!("missing updated checkpoint")
    };
    assert_ne!(fields[0], next[0]);
    assert_eq!(
        ctx.invoke(submit, request("left", &next[0], &left, "1/3"))
            .await
            .unwrap(),
        Datum::String("completed".into())
    );
    let final_cp = plane.inspect(TENANT, &run).await.unwrap().checkpoint;
    assert!(final_cp.completed && final_cp.active_nodes.is_empty());
    assert_eq!(
        review.0.load(Ordering::SeqCst),
        if role.is_some() { 0 } else { 2 }
    );
    println!("STEP replay");
}
