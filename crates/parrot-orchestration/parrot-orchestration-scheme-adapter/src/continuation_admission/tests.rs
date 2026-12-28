use super::*;
use crate::{
    DurableSchemeContinuationStore, FileSchemeContinuationStore, InMemorySchemeContinuationStore,
};
use parrot_orchestration_core::OrchestrationValue;
use parrot_orchestration_runtime::{DurableNamespace, MemoryEventStore};
use std::sync::Arc;

fn record() -> Record {
    let request = SchemeContinuationRequest {
        continuation_id: "call".into(),
        application_id: "app".into(),
        tenant_id: "tenant".into(),
        run_id: "run".into(),
        node_id: "node".into(),
        step_id: "step".into(),
        operation_id: "op".into(),
        generation: 1,
        procedure: "compute".into(),
        payload_digest: SchemeContinuationAdmission::digest("1/3"),
        deadline_unix_ms: Some(now_unix_ms() + 30_000),
    };
    let admission = SchemeContinuationAdmission::new(
        1,
        "flow",
        "v1",
        "(+ 1/3 (request))",
        &CapabilitySet::default(),
        BudgetSnapshot::new(1, 60_000),
        SchemeProjection::PortableDatum,
    )
    .unwrap();
    Record::pending_bound(request, admission).unwrap()
}

fn completed(value: &str) -> State {
    State::Completed {
        output: OrchestrationValue::Bytes(value.as_bytes().to_vec()),
    }
}

#[test]
fn legacy_records_stay_native_without_inferring_portable_data() {
    let mut legacy = record();
    legacy.protocol_version = Record::PROTOCOL_VERSION;
    legacy.admission = None;
    let wire = serde_json::to_string(&legacy).unwrap();
    assert!(!wire.contains("admission"));
    let restored: Record = serde_json::from_str(&wire).unwrap();
    let result = restored.resolved(completed("1/3")).unwrap();
    assert_eq!(result.projection(), SchemeProjection::Native);
    let mut downgraded = record();
    downgraded.protocol_version = Record::PROTOCOL_VERSION;
    assert!(downgraded.validate().is_err());
    downgraded.protocol_version = Record::BOUND_PROTOCOL_VERSION;
    downgraded.admission = None;
    assert!(downgraded.validate().is_err());
}

#[test]
fn every_deployment_input_is_pinned_on_replay() {
    let pending = record();
    let terminal = pending.resolved(completed("2/3")).unwrap();
    terminal.verify_binding(&pending).unwrap();
    let changes: &[fn(&mut SchemeContinuationAdmission)] = &[
        |a| a.flow_version += 1,
        |a| a.flow_digest = SchemeContinuationAdmission::digest("alternate"),
        |a| a.procedure_version.push('2'),
        |a| a.procedure_digest = SchemeContinuationAdmission::digest("(+ 2)"),
        |a| a.projection = SchemeProjection::Native,
        |a| a.capability_digest = SchemeContinuationAdmission::digest("admin"),
        |a| a.budget.max_steps += 1,
        |a| a.budget.consumed_external_calls += 1,
    ];
    for change in changes {
        let mut altered = pending.clone();
        change(altered.admission.as_mut().unwrap());
        assert!(terminal.verify_binding(&altered).is_err());
    }
}

#[test]
fn expired_callbacks_cannot_publish_new_success_or_reset_the_budget() {
    let mut pending = record();
    pending.deadline_unix_ms = Some(1);
    assert!(pending.authorize_dispatch(&pending).is_err());
    assert!(pending.validate_create().is_err());
    assert!(pending.resolved(completed("2/3")).is_err());
    assert!(pending.resolved(State::Cancelled).is_ok());
    pending.deadline_unix_ms = Some(u64::MAX);
    assert!(pending.validate_create().is_err());
    let mut pending = record();
    pending.admission.as_mut().unwrap().budget.max_bytes = 1;
    assert!(pending.resolved(completed("2/3")).is_err());
    pending.admission.as_mut().unwrap().budget.consumed_bytes = 2;
    assert!(pending.validate_create().is_err());
}

async fn check_store(store: &dyn SchemeContinuationStore) {
    let pending = record();
    let id = &pending.continuation_id;
    let fake = pending.resolved(State::Cancelled).unwrap();
    assert!(matches!(store.create(fake).await, Err(Error::Invalid(_))));
    store.create(pending.clone()).await.unwrap();
    for state in [
        completed("("),
        completed("2/3 1"),
        completed(" 2/3"),
        State::Completed {
            output: OrchestrationValue::Number(f64::NAN),
        },
        State::Completed {
            output: OrchestrationValue::text("1/3"),
        },
    ] {
        assert!(matches!(
            store.resolve(id, 1, state).await,
            Err(Error::Invalid(_))
        ));
        assert_eq!(store.load(id).await.unwrap(), Some(pending.clone()));
    }
    let end = commit_continuation(store, &pending, completed("2/3"))
        .await
        .unwrap();
    assert!(end.authorize_dispatch(&pending).is_err());
    assert_eq!(store.load(id).await.unwrap(), Some(end));
    assert!(matches!(
        commit_continuation(store, &pending, State::Cancelled).await,
        Err(Error::Conflict { actual: 2, .. })
    ));
}

#[tokio::test]
async fn memory_file_and_durable_enforce_the_same_contract() {
    check_store(&InMemorySchemeContinuationStore::default()).await;
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let file = FileSchemeContinuationStore::new_in_namespace(&root, "tenant");
    check_store(&file).await;
    std::fs::remove_dir_all(root).unwrap();
    let journal = DurableSchemeContinuationStore::new(
        Arc::new(MemoryEventStore::default()),
        DurableNamespace::new("app", "runtime", "tenant", "run"),
    )
    .unwrap();
    check_store(&journal).await;
}

#[test]
fn scoped_capability_digest_binds_policy_even_with_unchanged_names() {
    use parrot_orchestration_core::{CapabilityGrant, CapabilityPolicy};
    let mut cap = CapabilitySet::scoped(CapabilityPolicy {
        grants: vec![CapabilityGrant {
            name: "lookup".into(),
            tenant_id: "a".into(),
            resource: None,
            operations: ["read".into()].into(),
            expires_unix_ms: None,
            delegation_depth: 1,
        }],
        denies: vec![],
        delegations_used: 0,
        policy_version: "v1".into(),
    })
    .unwrap();
    let digest = |set: &CapabilitySet| {
        SchemeContinuationAdmission::new(
            1,
            "source",
            "1",
            "procedure",
            set,
            BudgetSnapshot::new(10, 500),
            SchemeProjection::PortableDatum,
        )
        .unwrap()
        .capability_digest
    };
    let first = digest(&cap);
    cap.policy.as_mut().unwrap().policy_version = "v2".into();
    assert_ne!(first, digest(&cap));
    assert_ne!(digest(&cap), digest(&cap.delegated().unwrap()));
    let legacy = CapabilitySet::default().grant("lookup");
    assert_eq!(
        digest(&legacy),
        SchemeContinuationAdmission::digest(r#"["lookup"]"#)
    );
}
