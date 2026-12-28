use super::*;
use parrot_orchestration_core::{CapabilityGrant, CapabilityPolicy, NodeRetryPolicy};
use std::sync::atomic::AtomicUsize;

fn grants(expiry: u64) -> CapabilitySet {
    let grant = CapabilityGrant {
        name: "orders".into(),
        tenant_id: "acme".into(),
        resource: Some("invoice".into()),
        operations: BTreeSet::from(["read".into()]),
        expires_unix_ms: Some(expiry),
        delegation_depth: 1,
    };
    let mut other = grant.clone();
    other.tenant_id = "other".into();
    other.name = "admin".into();
    CapabilitySet::scoped(CapabilityPolicy {
        grants: vec![grant, other],
        denies: vec![],
        policy_version: "v1".into(),
        delegations_used: 0,
    })
    .unwrap()
}

fn protected() -> NodeSpec {
    let mut spec = node("charge");
    spec.required_capabilities = CapabilitySet::default().grant("orders");
    spec.metadata.insert(
        "parrot.auth.resource".into(),
        OrchestrationValue::text("invoice"),
    );
    spec.metadata.insert(
        "parrot.auth.operation".into(),
        OrchestrationValue::text("read"),
    );
    spec
}

#[test]
fn scoped_capability_cross_tenant_deny_expiry_and_delegation() {
    let spec = protected();
    let all = grants(200);
    let tenant = all.admit_tenant("acme", None).unwrap();
    assert!(!serde_json::to_string(&tenant).unwrap().contains("other"));
    assert!(tenant.for_node(&spec, "other", 100).is_err());
    assert!(tenant.for_node(&spec, "acme", 200).is_err());
    for field in ["parrot.auth.resource", "parrot.auth.operation"] {
        let mut bad = spec.clone();
        bad.metadata
            .insert(field.into(), OrchestrationValue::text("wrong"));
        assert!(tenant.for_node(&bad, "acme", 100).is_err());
    }
    let scoped = tenant.for_node(&spec, "acme", 199).unwrap();
    assert_eq!(scoped.names, BTreeSet::from(["orders".into()]));
    let child = scoped.delegated().unwrap();
    assert!(child.is_narrower_than(&scoped));
    assert!(!scoped.is_narrower_than(&child));
    assert!(child
        .delegated()
        .unwrap()
        .for_node(&spec, "acme", 100)
        .is_err());
    let mut denied = tenant.clone();
    let policy = denied.policy.as_mut().unwrap();
    policy.denies.push(policy.grants[0].clone());
    assert!(denied.for_node(&spec, "acme", 100).is_err());
    assert!(denied.admit(&tenant).is_err());
    assert!(denied
        .admit(&CapabilitySet::default().grant("orders"))
        .unwrap()
        .for_node(&spec, "acme", 100)
        .is_err());
    let old: CapabilitySet = serde_json::from_str(r#"{"names":["orders"]}"#).unwrap();
    assert!(old.allows("orders"));
    assert!(!old.is_narrower_than(&tenant));
    assert_eq!(
        serde_json::to_string(&old).unwrap(),
        r#"{"names":["orders"]}"#
    );
}

struct Busy(AtomicUsize);
#[async_trait]
impl NodeExecutor for Busy {
    async fn execute(&self, _: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        assert_eq!(ctx.capabilities.names, BTreeSet::from(["orders".into()]));
        Err(NodeError::Failed("busy".into()))
    }
}

#[tokio::test]
async fn scoped_capability_revalidated_during_backoff_and_resume() {
    let mut spec = protected()
        .with_retry_policy(NodeRetryPolicy::fixed(600))
        .unwrap();
    spec.max_attempts = 2;
    let executor = Arc::new(Busy(AtomicUsize::new(0)));
    let policy = grants(now_unix_ms() + 400);
    let rt = InlineRuntime::new(
        "app",
        "runtime",
        flow(vec![spec], vec![]),
        NodeRegistry::default().with_executor("replace", executor.clone()),
    )
    .unwrap()
    .with_capabilities(policy.clone());
    let cp = Arc::new(MemoryCheckpointStore::default());
    let cancel = CancellationHandle::new();
    let context = RunContextOverrides {
        tenant_id: "acme".into(),
        ..Default::default()
    };
    let run = rt.run_with_cancel_and_budget_context_and_checkpoint(
        "expire",
        OrchestrationValue::Null,
        &cancel,
        false,
        BudgetSnapshot::new(4, 5000),
        context,
        cp.clone(),
    );
    let revoke = async {
        let saved = loop {
            if let Some(snapshot) = cp.load("expire").await.unwrap() {
                if snapshot
                    .active_nodes
                    .iter()
                    .any(|a| matches!(a.outcome, ActiveNodeOutcome::RetryScheduled { .. }))
                {
                    break snapshot;
                }
            }
            tokio::task::yield_now().await;
        };
        assert!(!serde_json::to_string(&saved).unwrap().contains("admin"));
        let mut revoked = policy.clone();
        revoked.policy.as_mut().unwrap().policy_version = "v2".into();
        let redeployed = rt.clone().with_capabilities(revoked);
        assert!(matches!(
            redeployed
                .resume_from_checkpoint(saved, &cancel, false, cp.clone())
                .await,
            Err(RuntimeError::InvalidInput(_))
        ));
    };
    let (result, ()) =
        tokio::time::timeout(Duration::from_secs(3), async { tokio::join!(run, revoke) })
            .await
            .unwrap();
    assert!(
        matches!(result, Err(RuntimeError::CapabilityDenied { .. })),
        "{result:?}"
    );
    assert_eq!(executor.0.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn online_policy_revocation_blocks_retry_and_restart() {
    let mut spec = protected()
        .with_retry_policy(NodeRetryPolicy::fixed(150))
        .unwrap();
    spec.max_attempts = 2;
    let busy = Arc::new(Busy(AtomicUsize::new(0)));
    let policy = grants(u64::MAX).for_tenant("acme");
    let scope = PolicyScope::new("app", "runtime", "acme");
    let source = Arc::new(MemoryCapabilityAuthority::default());
    source
        .publish(&scope, 0, policy.policy.clone())
        .await
        .unwrap();
    let runtime = InlineRuntime::new(
        "app",
        "runtime",
        flow(vec![spec], vec![]),
        NodeRegistry::default().with_executor("replace", busy.clone()),
    )
    .unwrap()
    .with_capabilities(policy.clone())
    .with_capability_authority(source.clone());
    let cp = Arc::new(MemoryCheckpointStore::default());
    let cancel = CancellationHandle::new();
    let run = runtime.run_with_cancel_and_budget_context_and_checkpoint(
        "live",
        OrchestrationValue::Null,
        &cancel,
        false,
        BudgetSnapshot::new(4, 5000),
        RunContextOverrides {
            tenant_id: "acme".into(),
            ..Default::default()
        },
        cp.clone(),
    );
    let revoke = async {
        let saved = loop {
            if let Some(c) = cp.load("live").await.unwrap() {
                if c.active_nodes
                    .iter()
                    .any(|a| matches!(a.outcome, ActiveNodeOutcome::RetryScheduled { .. }))
                {
                    break c;
                }
            }
            tokio::task::yield_now().await;
        };
        assert_eq!(source.publish(&scope, 1, None).await, Ok(2));
        assert_eq!(
            source.publish(&scope, 2, policy.policy.clone()).await,
            Err(AuthorityError::Conflict)
        );
        assert!(matches!(
            runtime
                .resume_from_checkpoint(saved, &cancel, false, cp.clone())
                .await,
            Err(RuntimeError::CapabilityDenied { .. })
        ));
    };
    let (result, ()) =
        tokio::time::timeout(Duration::from_secs(3), async { tokio::join!(run, revoke) })
            .await
            .unwrap();
    assert!(
        matches!(result, Err(RuntimeError::CapabilityDenied { .. })),
        "{result:?}"
    );
    assert_eq!(busy.0.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn online_policy_blocks_control_replay_and_reads_but_allows_cancel() {
    let policy = grants(u64::MAX).for_tenant("acme");
    let scope = PolicyScope::new("app", "runtime", "acme");
    let source = Arc::new(MemoryCapabilityAuthority::default());
    source
        .publish(&scope, 0, policy.policy.clone())
        .await
        .unwrap();
    let runtime = InlineRuntime::new(
        "app",
        "runtime",
        flow(vec![protected()], vec![]),
        NodeRegistry::default().with_executor("replace", Arc::new(Busy(AtomicUsize::new(0)))),
    )
    .unwrap()
    .with_capabilities(policy)
    .with_capability_authority(source.clone());
    let plane = MemoryControlPlane::new(runtime);
    plane.remember_binding("acme", "live").await.unwrap();
    let handle = CancellationHandle::new();
    plane
        .cancellations
        .lock()
        .await
        .insert("live".into(), handle.clone());
    let mut envelope = CommandEnvelope {
        command_id: "pause".into(),
        actor_id: "alice".into(),
        tenant_id: "acme".into(),
        trace: Default::default(),
        deadline_unix_ms: None,
        command: RunCommand::Pause {
            run_id: "live".into(),
            reason: "hold".into(),
        },
    };
    let result = plane.submit(envelope.clone()).await.unwrap();
    assert_eq!(result.status, RunStatus::Accepted);
    assert!(handle.is_paused());
    assert_eq!(plane.submit(envelope.clone()).await.unwrap(), result);
    source.publish(&scope, 1, None).await.unwrap();
    assert!(matches!(
        plane.submit(envelope.clone()).await,
        Err(ControlPlaneError::Rejected(_))
    ));
    assert!(matches!(
        plane.events("acme", "live", 0, 10).await,
        Err(ControlPlaneError::Rejected(_))
    ));
    envelope.command_id = "cancel".into();
    envelope.command = RunCommand::Cancel {
        run_id: "live".into(),
        reason: "revoke".into(),
    };
    let receipt = plane.submit(envelope.clone()).await.unwrap();
    assert_eq!(receipt.status, RunStatus::Accepted);
    assert_eq!(plane.submit(envelope).await.unwrap(), receipt);
    assert!(handle.is_cancelled());
}

struct Offline;
#[async_trait]
impl CapabilityAuthority for Offline {
    async fn current(&self, _: &PolicyScope) -> Result<Option<PolicySnapshot>, AuthorityError> {
        Err(AuthorityError::Unavailable)
    }
}

#[tokio::test]
async fn online_policy_offline_authority_cannot_fall_back_to_grants() {
    let busy = Arc::new(Busy(AtomicUsize::new(0)));
    let runtime = InlineRuntime::new(
        "app",
        "runtime",
        flow(vec![protected()], vec![]),
        NodeRegistry::default().with_executor("replace", busy.clone()),
    )
    .unwrap()
    .with_capabilities(grants(u64::MAX))
    .with_capability_authority(Arc::new(Offline));
    let result = runtime
        .run_with_cancel_and_budget_context_and_checkpoint(
            "offline",
            OrchestrationValue::Null,
            &CancellationHandle::new(),
            false,
            BudgetSnapshot::new(4, 5000),
            RunContextOverrides {
                tenant_id: "acme".into(),
                ..Default::default()
            },
            Arc::new(MemoryCheckpointStore::default()),
        )
        .await;
    assert!(matches!(result, Err(RuntimeError::CapabilityDenied { .. })));
    assert_eq!(busy.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn online_policy_completed_checkpoint_and_cached_result_cannot_bypass_revocation() {
    let grants = grants(u64::MAX).for_tenant("acme");
    let scope = PolicyScope::new("app", "runtime", "acme");
    let source = Arc::new(MemoryCapabilityAuthority::default());
    source
        .publish(&scope, 0, grants.policy.clone())
        .await
        .unwrap();
    let runtime = InlineRuntime::new(
        "app",
        "runtime",
        flow(vec![protected()], vec![]),
        NodeRegistry::default()
            .with_executor("replace", Arc::new(MemoryNode::new(|ctx| Ok(ctx.input)))),
    )
    .unwrap()
    .with_capabilities(grants)
    .with_capability_authority(source.clone());
    let cp = Arc::new(MemoryCheckpointStore::default());
    let result = runtime
        .run_with_cancel_and_budget_context_and_checkpoint(
            "done",
            OrchestrationValue::Null,
            &CancellationHandle::new(),
            false,
            BudgetSnapshot::new(4, 5000),
            RunContextOverrides {
                tenant_id: "acme".into(),
                ..Default::default()
            },
            cp.clone(),
        )
        .await
        .unwrap();
    let saved = cp.load("done").await.unwrap().unwrap();
    let keys = Arc::new(MemoryIdempotencyStore::default());
    keys.put("read".into(), result).await.unwrap();
    let durable = DurableRuntime::new(runtime.clone(), cp.clone(), keys);
    durable
        .run("read", "done", OrchestrationValue::Null)
        .await
        .unwrap();
    source.publish(&scope, 1, None).await.unwrap();
    assert!(matches!(
        durable.run("read", "done", OrchestrationValue::Null).await,
        Err(RuntimeError::CapabilityDenied { .. })
    ));
    assert!(durable.checkpoint("done").await.is_err());
    assert!(matches!(
        durable
            .resolve("read", "done", "old", OrchestrationValue::Null)
            .await,
        Err(RuntimeError::CapabilityDenied { .. })
    ));
    assert!(matches!(
        runtime
            .resume_from_checkpoint(saved, &CancellationHandle::new(), false, cp)
            .await,
        Err(RuntimeError::CapabilityDenied { .. })
    ));
}
