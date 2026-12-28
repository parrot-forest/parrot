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
