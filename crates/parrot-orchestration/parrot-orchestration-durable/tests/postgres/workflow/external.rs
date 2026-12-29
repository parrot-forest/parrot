use super::*;
#[path = "signed.rs"]
mod signed;
use parrot_orchestration_core::ResourceCost;
use parrot_orchestration_durable::postgres::{
    ExternalSubflowKey as Key, ExternalSubflowPart as Part, ExternalSubflowResult as Outcome,
};
use parrot_orchestration_runtime::CheckpointStatus;
use parrot_workflow_core::SubflowCompletionCommand;

fn result() -> Part {
    Part::Result(Outcome::Completed(OrchestrationValue::text("confirmed")))
}

fn charge() -> Part {
    Part::Charge {
        usage: ResourceCost {
            external_calls: 1,
            bytes: 23,
            cost_micros: 40,
        },
        steps: 2,
    }
}

async fn begin(base: &PostgresAtomicDurableStore) -> (Workflow, Key) {
    let store = Workflow::new(base.clone()).unwrap();
    let record = store.register_external_subflow("order", 0).await.unwrap();
    start_registered(base, store, record).await
}

async fn start_registered(
    base: &PostgresAtomicDurableStore,
    store: Workflow,
    record: SubflowRecord,
) -> (Workflow, Key) {
    let owner = supervisor(base, true);
    start_with_owner(
        base,
        store,
        record,
        owner,
        OrchestrationValue::text("order"),
    )
    .await
}

async fn start_with_owner(
    base: &PostgresAtomicDurableStore,
    store: Workflow,
    record: SubflowRecord,
    owner: PostgresRunSupervisor,
    input: OrchestrationValue,
) -> (Workflow, Key) {
    let started = owner
        .start(
            "run-1",
            input,
            BudgetSnapshot {
                max_bytes: 100,
                max_cost_micros: 90,
                max_external_calls: 2,
                ..BudgetSnapshot::new(10, 60000)
            },
            RunContextOverrides {
                tenant_id: "tenant-a".into(),
                ..Default::default()
            },
            &CancellationHandle::new(),
            &CancellationHandle::new(),
        )
        .await;
    assert!(
        matches!(
            started,
            RecoveryStatus::Runtime(RuntimeError::Unknown { .. })
        ),
        "{started:?}"
    );
    let cp = base.load("run-1").await.unwrap().unwrap();
    let key = Key {
        namespace: base.namespace().clone(),
        child_run_id: record.child_run_id,
        parent_step_id: cp.active_nodes[0].context.step_id.clone(),
        parent_budget_version: 0,
    };
    (store, key)
}

async fn finish(base: &PostgresAtomicDurableStore, key: &Key) {
    let mut successor = supervisor(base, true);
    let stop = CancellationHandle::new();
    let reports = successor.recover_page(&stop).await.unwrap();
    assert!(
        matches!(&reports[..],[report] if matches!(&report.status,RecoveryStatus::Completed(r) if r.output==OrchestrationValue::text("confirmed"))),
        "{reports:?}"
    );
    let cp = base.load("run-1").await.unwrap().unwrap();
    assert!(cp.completed);
    let budget = &cp.admission.as_ref().unwrap().budget;
    assert_eq!(
        (
            cp.steps,
            budget.consumed_steps,
            budget.consumed_bytes,
            budget.consumed_external_calls,
            budget.consumed_cost_micros
        ),
        (3, 3, 23, 1, 40)
    );
    let reopened = reopen(key.namespace.clone()).await;
    for part in [charge(), result()] {
        assert_eq!(
            reopened
                .accept_external_subflow_part(key, part)
                .await
                .unwrap()
                .status,
            SubflowStatus::Completed
        );
    }
    assert!(successor.recover_page(&stop).await.unwrap().is_empty());
    assert_eq!(base.load("run-1").await.unwrap().unwrap(), cp);
}

#[tokio::test]
async fn either_arrival_order_survives_process_exit() {
    const VAR: &str = "PARROT_TEST_EXTERNAL_RECEIPT_KEY";
    if let Ok(value) = std::env::var(VAR) {
        let (key, first): (Key, Part) = serde_json::from_str(&value).unwrap();
        let store = reopen(key.namespace.clone()).await;
        let pending = store
            .accept_external_subflow_part(&key, first)
            .await
            .unwrap();
        assert_eq!(pending.status, SubflowStatus::Running);
        assert_eq!(pending.usage, None);
        assert_eq!(pending.result, None);
        std::process::exit(73);
    }
    for (first, last) in [(result(), charge()), (charge(), result())] {
        let Some(base) = store().await else { return };
        let (writer, key) = begin(&base).await;
        let cp = base.load("run-1").await.unwrap().unwrap();
        let exit = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "workflow::external::either_arrival_order_survives_process_exit",
                "--nocapture",
            ])
            .env(VAR, serde_json::to_string(&(&key, &first)).unwrap())
            .status()
            .unwrap();
        assert_eq!(exit.code(), Some(73));
        assert_eq!(
            writer
                .accept_external_subflow_part(&key, first)
                .await
                .unwrap()
                .status,
            SubflowStatus::Running
        );
        assert!(writer
            .apply_completion(SubflowCompletionCommand::Completed {
                child_run_id: key.child_run_id.clone(),
                result: OrchestrationValue::text("bypass")
            })
            .await
            .is_err());
        let mut owner = supervisor(&base, true);
        assert!(owner
            .recover_page(&CancellationHandle::new())
            .await
            .unwrap()
            .is_empty());
        assert_eq!(base.load("run-1").await.unwrap().unwrap(), cp);
        let next = reopen(key.namespace.clone()).await;
        assert_eq!(
            next.accept_external_subflow_part(&key, last)
                .await
                .unwrap()
                .status,
            SubflowStatus::Completed
        );
        finish(&base, &key).await;
    }
}

#[tokio::test]
async fn rejects_foreign_conflicting_and_excessive_receipts() {
    let Some(base) = store().await else { return };
    let (writer, key) = begin(&base).await;
    for i in 0..7 {
        let mut bad = key.clone();
        match i {
            0 => bad.namespace.application_id.push('x'),
            1 => bad.namespace.runtime_id.push('x'),
            2 => bad.namespace.tenant_id.push('x'),
            3 => bad.namespace.run_id.push('x'),
            4 => bad.child_run_id.push('x'),
            5 => bad.parent_step_id.push('x'),
            _ => bad.parent_budget_version += 1,
        }
        assert!(writer
            .accept_external_subflow_part(&bad, result())
            .await
            .is_err());
    }
    for part in [
        Part::Result(Outcome::Completed(OrchestrationValue::Null)),
        Part::Result(Outcome::Failed(" ".into())),
        Part::Charge {
            usage: Default::default(),
            steps: 0,
        },
        Part::Charge {
            usage: Default::default(),
            steps: 10,
        },
        Part::Charge {
            usage: ResourceCost {
                bytes: 101,
                ..Default::default()
            },
            steps: 1,
        },
        Part::Charge {
            usage: ResourceCost {
                external_calls: 3,
                ..Default::default()
            },
            steps: 1,
        },
        Part::Charge {
            usage: ResourceCost {
                cost_micros: 91,
                ..Default::default()
            },
            steps: 1,
        },
    ] {
        assert!(
            writer
                .accept_external_subflow_part(&key, part.clone())
                .await
                .is_err(),
            "{part:?}"
        );
    }
    let peer = reopen(key.namespace.clone()).await;
    let (a, b) = tokio::join!(
        writer.accept_external_subflow_part(&key, result()),
        peer.accept_external_subflow_part(&key, charge())
    );
    assert_ne!(a.unwrap().status, b.unwrap().status);
    assert!(peer
        .accept_external_subflow_part(
            &key,
            Part::Charge {
                usage: Default::default(),
                steps: 1
            }
        )
        .await
        .is_err());
    assert!(peer
        .accept_external_subflow_part(&key, Part::Result(Outcome::Cancelled("other".into())))
        .await
        .is_err());
    finish(&base, &key).await;
}

#[tokio::test]
async fn competing_bills_cannot_replace_the_first_committed_amount() {
    let Some(base) = store().await else { return };
    let (a, key) = begin(&base).await;
    let b = reopen(key.namespace.clone()).await;
    let other = Part::Charge {
        usage: ResourceCost {
            cost_micros: 80,
            ..Default::default()
        },
        steps: 1,
    };
    let (first, second) = tokio::join!(
        a.accept_external_subflow_part(&key, charge()),
        b.accept_external_subflow_part(&key, other.clone())
    );
    assert_ne!(first.is_ok(), second.is_ok());
    let (winner, loser, amount) = if first.is_ok() {
        (charge(), other, 40)
    } else {
        (other, charge(), 80)
    };
    assert!(a
        .accept_external_subflow_part(&key, loser.clone())
        .await
        .is_err());
    let pending = b
        .accept_external_subflow_part(&key, winner.clone())
        .await
        .unwrap();
    assert_eq!(pending.status, SubflowStatus::Running);
    let settled = b
        .accept_external_subflow_part(&key, result())
        .await
        .unwrap();
    assert_eq!(settled.usage.unwrap().cost_micros, amount);
    assert!(a.accept_external_subflow_part(&key, loser).await.is_err());
    assert_eq!(
        a.accept_external_subflow_part(&key, winner).await.unwrap(),
        settled
    );
    let reports = supervisor(&base, true)
        .recover_page(&CancellationHandle::new())
        .await
        .unwrap();
    assert!(
        matches!(&reports[..], [report] if matches!(report.status, RecoveryStatus::Completed(_)))
    );
    let cp = base.load("run-1").await.unwrap().unwrap();
    assert_eq!(cp.admission.unwrap().budget.consumed_cost_micros, amount);
}

#[tokio::test]
async fn failed_and_cancelled_both_charge_before_parent_stops() {
    for failed in [true, false] {
        let Some(base) = store().await else { return };
        let (writer, key) = begin(&base).await;
        let outcome = if failed {
            Outcome::Failed("denied".into())
        } else {
            Outcome::Cancelled("stopped".into())
        };
        writer
            .accept_external_subflow_part(&key, Part::Result(outcome))
            .await
            .unwrap();
        writer
            .accept_external_subflow_part(&key, charge())
            .await
            .unwrap();
        let reports = supervisor(&base, true)
            .recover_page(&CancellationHandle::new())
            .await
            .unwrap();
        assert_eq!(reports.len(), 1);
        let cp = base.load("run-1").await.unwrap().unwrap();
        assert!(matches!(
            (failed, cp.status),
            (true, CheckpointStatus::Failed { .. }) | (false, CheckpointStatus::Cancelled)
        ));
        assert_eq!(cp.steps, 3);
        assert_eq!(cp.admission.unwrap().budget.consumed_cost_micros, 40);
    }
}
