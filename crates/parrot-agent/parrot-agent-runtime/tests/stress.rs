use async_trait::async_trait;
use parrot_agent_core::*;
use parrot_agent_runtime::*;
use std::sync::Arc;
struct Echo;
#[async_trait]
impl NodeExecutor for Echo {
    fn retry_safe(&self) -> bool {
        true
    }
    async fn execute(
        &self,
        _: &NodeDefinition,
        ctx: NodeContext,
    ) -> Result<NodeResult, RuntimeError> {
        Ok(NodeResult {
            output: ctx.state.value,
            events: vec![],
        })
    }
}
fn graph() -> GraphDefinition {
    let s = AgentSchema::from_scheme_datum(
        "stress",
        1,
        b"(integer)".to_vec(),
        CanonicalSchema::Integer,
    )
    .unwrap();
    GraphDefinition {
        id: "stress".into(),
        version: 1,
        input_schema: s.clone(),
        state_schema: s.clone(),
        output_schema: s.clone(),
        nodes: vec![
            NodeDefinition {
                id: "a".into(),
                kind: NodeKind::Transform,
                input_schema: s.clone(),
                output_schema: s.clone(),
                state_reads: vec![],
                state_writes: vec![],
                timeout_ms: Some(100),
                metadata: Default::default(),
            },
            NodeDefinition {
                id: "b".into(),
                kind: NodeKind::Transform,
                input_schema: s.clone(),
                output_schema: s.clone(),
                state_reads: vec![],
                state_writes: vec![],
                timeout_ms: Some(100),
                metadata: Default::default(),
            },
        ],
        edges: vec![EdgeDefinition {
            from: "a".into(),
            to: "b".into(),
            condition: EdgeCondition::Always,
        }],
        budgets: GraphBudget {
            max_steps: 4,
            max_wall_time_ms: 1000,
            ..Default::default()
        },
        metadata: Default::default(),
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_runs_and_event_subscribers_remain_bounded() {
    let bus = EventBus::new(64);
    let mut receivers = (0..32).map(|_| bus.subscribe()).collect::<Vec<_>>();
    let runner = Arc::new(
        GraphRunner::new(graph())
            .unwrap()
            .with_events(bus.clone())
            .with_executor("a", Arc::new(Echo))
            .with_executor("b", Arc::new(Echo)),
    );
    let mut tasks = vec![];
    for i in 0..500 {
        let r = runner.clone();
        tasks.push(tokio::spawn(async move {
            r.run(format!("s{i}"), AgentValue::Integer(i))
                .await
                .unwrap()
                .output
        }));
    }
    let results = futures::future::try_join_all(tasks).await.unwrap();
    assert_eq!(results.len(), 500);
    assert!(results
        .iter()
        .enumerate()
        .all(|(i, v)| *v == AgentValue::Integer(i as i64)));
    let mut lagged = 0;
    for receiver in receivers.iter_mut() {
        if matches!(
            receiver.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_))
        ) {
            lagged += 1
        }
    }
    assert_eq!(lagged, 32);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn long_stability_does_not_grow_runner_or_deadlock() {
    let runner = Arc::new(
        GraphRunner::new(graph())
            .unwrap()
            .with_executor("a", Arc::new(Echo))
            .with_executor("b", Arc::new(Echo)),
    );
    for round in 0..200 {
        let mut tasks = vec![];
        for i in 0..20 {
            let r = runner.clone();
            tasks.push(tokio::spawn(async move {
                r.run(format!("{round}-{i}"), AgentValue::Integer(i)).await
            }));
        }
        for result in futures::future::join_all(tasks).await {
            assert!(result.unwrap().is_ok())
        }
    }
}
