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

fn failure(code: &str, message: &str) -> State {
    State::Failed {
        code: code.into(),
        message: message.into(),
        retryable: false,
    }
}

fn uncertain(reason: &str) -> State {
    State::Unknown {
        reason: reason.into(),
        retryable: true,
    }
}

#[test]
fn recovery_unknown_obeys_encoded_budget_and_legacy_policy() {
    let mut pending = record();
    let state = uncertain("receipt \"pending\"\n");
    let size = serde_json::to_vec(&state).unwrap().len() as u64;
    let budget = &mut pending.admission.as_mut().unwrap().budget;
    budget.max_bytes = size + 7;
    budget.consumed_bytes = 7;
    pending.resolved(state.clone()).unwrap();
    pending.admission.as_mut().unwrap().budget.consumed_bytes += 1;
    assert!(matches!(pending.resolved(state), Err(Error::Invalid(_))));
    pending.resolved(State::Cancelled).unwrap();
    pending.admission = None;
    pending.protocol_version = Record::PROTOCOL_VERSION;
    pending.resolved(uncertain("")).unwrap();
}

#[test]
fn recovery_only_accepts_the_pending_and_terminal_revisions() {
    let mut pending = record();
    let mut terminal = pending.resolved(completed("2/3")).unwrap();
    for version in [2, 3, u64::MAX] {
        pending.version = version;
        assert!(matches!(pending.validate(), Err(Error::Invalid(_))));
    }
    for version in [1, 3, u64::MAX] {
        terminal.version = version;
        assert!(matches!(terminal.validate(), Err(Error::Invalid(_))));
    }
    pending.admission = None;
    pending.protocol_version = Record::PROTOCOL_VERSION;
    for version in [2, 3, u64::MAX] {
        pending.version = version;
        pending.validate().unwrap();
        assert!(matches!(
            pending.resolved(State::Cancelled),
            Err(Error::Invalid(_))
        ));
    }
}

#[tokio::test]
async fn recovery_file_rejects_inconsistent_status_before_resolution() {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let store = FileSchemeContinuationStore::new(&root);
    let mut cp = record();
    store.create(cp.clone()).await.unwrap();
    cp.version = 2;
    let path = store.path_for("call");
    let bytes = serde_json::to_vec(&cp).unwrap();
    std::fs::write(&path, &bytes).unwrap();
    let read = store.load("call").await;
    let write = store.resolve("call", 2, completed("2/3")).await;
    let after = std::fs::read(path).unwrap();
    std::fs::remove_dir_all(root).unwrap();
    assert!(matches!(read, Err(Error::Invalid(_))));
    assert!(matches!(write, Err(Error::Invalid(_))));
    assert_eq!(bytes, after);
}

#[test]
fn failure_budget_uses_encoded_bytes_and_keeps_legacy_compatibility() {
    let mut pending = record();
    let escaped = failure("E", "quoted \"text\"\n");
    let size = serde_json::to_vec(&escaped).unwrap().len() as u64;
    let budget = &mut pending.admission.as_mut().unwrap().budget;
    budget.max_bytes = 20 + size;
    budget.consumed_bytes = 20;
    pending.resolved(escaped.clone()).unwrap();
    pending.admission.as_mut().unwrap().budget.consumed_bytes += 1;
    assert!(pending.resolved(escaped.clone()).is_err());
    pending.resolved(State::Cancelled).unwrap();
    pending.admission = None;
    pending.protocol_version = Record::PROTOCOL_VERSION;
    pending.resolved(escaped).unwrap();
    pending.resolved(failure("", "")).unwrap();
}

#[tokio::test]
async fn invalid_terminal_never_reaches_external_store() {
    struct ReadOnly(Record);
    #[async_trait::async_trait]
    impl SchemeContinuationStore for ReadOnly {
        async fn load(&self, _: &str) -> Result<Option<Record>, Error> {
            Ok(Some(self.0.clone()))
        }
        async fn create(&self, _: Record) -> Result<(), Error> {
            panic!("unexpected creation")
        }
        async fn resolve(&self, _: &str, _: u64, _: State) -> Result<Record, Error> {
            panic!("invalid result reached external storage")
        }
    }
    let pending = record();
    let store = ReadOnly(pending.clone());
    for state in [
        failure(" ", "error"),
        failure("E", " "),
        completed("("),
        uncertain("  "),
    ] {
        assert!(matches!(
            commit_continuation(&store, &pending, state).await,
            Err(Error::Invalid(_))
        ));
    }
}

async fn check_store(store: &dyn SchemeContinuationStore) {
    let pending = record();
    let id = &pending.continuation_id;
    let fake = pending.resolved(State::Cancelled).unwrap();
    assert!(matches!(store.create(fake).await, Err(Error::Invalid(_))));
    store.create(pending.clone()).await.unwrap();
    for state in [
        failure("", "error"),
        failure("E", "  "),
        uncertain(" \t"),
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

async fn expire_during_file_sync(create: bool) {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let mut store = FileSchemeContinuationStore::new(&root);
    let mut pending = record();
    let deadline = now_unix_ms() + 750;
    pending.deadline_unix_ms = Some(deadline);
    let id = &pending.continuation_id;
    if !create {
        store.create(pending.clone()).await.unwrap();
    }
    let entered = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen = entered.clone();
    store.before_publish = Some(Arc::new(move || {
        seen.store(true, std::sync::atomic::Ordering::SeqCst);
        while now_unix_ms() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }));
    let result = if create {
        store.create(pending.clone()).await
    } else {
        store.resolve(id, 1, completed("2/3")).await.map(|_| ())
    };
    assert!(entered.load(std::sync::atomic::Ordering::SeqCst));
    let reopened = FileSchemeContinuationStore::new(&root);
    let saved = reopened.load(id).await.unwrap();
    let cancelled = if !create && saved.as_ref() == Some(&pending) {
        Some(reopened.resolve(id, 1, State::Cancelled).await.unwrap())
    } else {
        None
    };
    std::fs::remove_dir_all(root).unwrap();
    assert!(
        matches!(result, Err(Error::Fenced(_))),
        "late publication create={create}: {result:?}"
    );
    assert_eq!(saved, (!create).then_some(pending));
    assert_eq!(
        cancelled.map(|r| r.state),
        (!create).then_some(State::Cancelled)
    );
}

#[tokio::test]
async fn file_publication_checks_create_deadline() {
    expire_during_file_sync(true).await;
}

#[tokio::test]
async fn file_publication_checks_completion_deadline_and_allows_cancel() {
    expire_during_file_sync(false).await;
}

#[tokio::test]
async fn file_publication_rejects_replaced_owner() {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let mut store = FileSchemeContinuationStore::new(&root);
    let pending = record();
    let id = &pending.continuation_id;
    store.create(pending.clone()).await.unwrap();
    let lock = store.path_for(id).with_extension("lock");
    let replace = lock.clone();
    store.before_publish = Some(Arc::new(move || {
        let mut owner: crate::ContinuationLockRecord =
            serde_json::from_slice(&std::fs::read(&replace).unwrap()).unwrap();
        owner.token = "next-owner".into();
        std::fs::write(&replace, serde_json::to_vec(&owner).unwrap()).unwrap();
    }));
    let result = store.resolve(id, 1, completed("2/3")).await;
    let owner: crate::ContinuationLockRecord =
        serde_json::from_slice(&std::fs::read(&lock).unwrap()).unwrap();
    let saved = store.load(id).await.unwrap();
    std::fs::remove_dir_all(root).unwrap();
    assert_eq!(owner.token, "next-owner");
    assert!(
        matches!(result, Err(Error::Fenced(_))),
        "former owner published: {}",
        result.is_ok()
    );
    assert_eq!(saved, Some(pending));
}

#[tokio::test(flavor = "current_thread")]
async fn file_publication_waiter_yields_and_cannot_commit_after_drop() {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let store = FileSchemeContinuationStore::new(&root);
    let pending = record();
    let id = &pending.continuation_id;
    store.create(pending.clone()).await.unwrap();
    let owner = store.lock(id).unwrap();
    let next = store.clone();
    let task = tokio::spawn(async move { next.resolve("call", 1, completed("2/3")).await });
    tokio::task::yield_now().await;
    assert!(!task.is_finished());
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    drop(owner);
    let cancelled = store.resolve(id, 1, State::Cancelled).await.unwrap();
    assert_eq!(store.load(id).await.unwrap(), Some(cancelled));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn cancelled_queued_waiter_cannot_recreate_retired_directory() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let store = FileSchemeContinuationStore::new(&root);
        store.create(record()).await.unwrap();
        let owner = store.lock("call").unwrap();
        let (release, wait) = std::sync::mpsc::channel();
        let (started, ready) = tokio::sync::oneshot::channel();
        let busy = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            let _ = wait.recv();
        });
        ready.await.unwrap();
        let mut request = Box::pin(store.resolve("call", 1, completed("2/3")));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(request.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        drop(request);
        drop(owner);
        std::fs::remove_dir_all(&root).unwrap();
        release.send(()).unwrap();
        busy.await.unwrap();
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        let recreated = root.exists();
        if recreated {
            std::fs::remove_dir_all(&root).unwrap();
        }
        assert!(
            !recreated,
            "cancelled waiter recreated the retired directory"
        );
    });
}

#[tokio::test]
async fn file_publication_directory_sync_failure_is_unknown_and_recoverable() {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let mut store = FileSchemeContinuationStore::new(&root);
    let pending = record();
    let id = &pending.continuation_id;
    store.create(pending.clone()).await.unwrap();
    store.sync_parent = |_| Err(std::io::Error::other("simulated directory sync failure"));
    assert!(matches!(store.resolve(id, 1, completed("2/3")).await,
        Err(Error::OutcomeUnknown { operation_id, .. }) if operation_id == pending.operation_id));
    let reopened = FileSchemeContinuationStore::new(&root);
    let winner = reopened.load(id).await.unwrap().unwrap();
    assert_eq!(winner.version, 2);
    assert_eq!(winner.state, completed("2/3"));
    assert!(matches!(
        reopened.resolve(id, 1, State::Cancelled).await,
        Err(Error::Conflict { actual: 2, .. })
    ));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn file_publication_process_exit_releases_guard_and_reclaims_marker() {
    const ROOT: &str = "PARROT_TEST_CONTINUATION_GUARD_ROOT";
    const MODE: &str = "PARROT_TEST_CONTINUATION_GUARD_MODE";
    if let Some(root) = std::env::var_os(ROOT) {
        let store = FileSchemeContinuationStore::new(root);
        if std::env::var(MODE).unwrap() == "probe" {
            let guard = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(store.path_for("call").with_extension("guard"))
                .unwrap();
            assert!(matches!(
                guard.try_lock(),
                Err(std::fs::TryLockError::WouldBlock)
            ));
            std::process::exit(42);
        }
        let _owner = store.lock("call").unwrap();
        std::process::exit(43);
    }
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let store =
        FileSchemeContinuationStore::new(&root).with_stale_lock_after(std::time::Duration::ZERO);
    let child = |mode, code| {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "continuation_admission::tests::file_publication_process_exit_releases_guard_and_reclaims_marker"])
            .env(ROOT, &root).env(MODE, mode).output().unwrap();
        assert_eq!(output.status.code(), Some(code), "{output:?}");
    };
    let owner = store.lock("call").unwrap();
    child("probe", 42);
    assert!(owner.is_current());
    drop(owner);
    child("exit", 43);
    let marker = store.path_for("call").with_extension("lock");
    assert!(marker.exists());
    let replacement = store.lock("call").unwrap();
    assert!(replacement.is_current());
    store.write(&record(), &replacement).unwrap();
    drop(replacement);
    assert!(!marker.exists());
    assert_eq!(store.read("call").unwrap().unwrap().state, State::Pending);
    std::fs::remove_dir_all(root).unwrap();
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
