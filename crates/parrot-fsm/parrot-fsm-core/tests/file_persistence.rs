use parrot_fsm_core::prelude::*;
use std::collections::VecDeque;
use std::sync::{Arc, Barrier};
use std::thread;
use tempfile::tempdir;

fn snapshot(instance_id: &str, version: u64, state: &str) -> InstanceSnapshot<String, ContextMap> {
    InstanceSnapshot {
        instance_id: instance_id.into(),
        machine_id: "orders".into(),
        definition_version: "v1".into(),
        version,
        status: InstanceStatus::Running,
        current_state: state.into(),
        context: ContextMap::from([("version".into(), serde_json::json!(version))]),
        created_at_ms: 1,
        entered_at_ms: 1,
        deadline_ms: None,
        paused_at_ms: None,
        resumed_at_ms: None,
        history: VecDeque::new(),
        dedup_window: VecDeque::new(),
        outputs: VecDeque::new(),
        last_failure: None,
    }
}

#[test]
fn file_persistence_survives_reopen_and_enforces_versioned_cas() {
    let dir = tempdir().unwrap();
    let first = FilePersistence::<String, ContextMap>::new(dir.path());
    let initial = snapshot("order-1", 0, "created");
    let mut create = || {
        assert!(first.create_if_absent(initial.clone())?);
        Ok(())
    };
    first.with_instance_lock("order-1", &mut create).unwrap();

    let reopened = FilePersistence::<String, ContextMap>::new(dir.path());
    assert_eq!(reopened.load("order-1").unwrap(), Some(initial.clone()));
    assert!(!reopened
        .compare_and_set(1, snapshot("order-1", 2, "paid"))
        .unwrap());
    let next = snapshot("order-1", 1, "paid");
    let mut update = || {
        assert!(reopened.compare_and_set(0, next.clone())?);
        Ok(())
    };
    reopened.with_instance_lock("order-1", &mut update).unwrap();
    assert_eq!(
        reopened.load("order-1").unwrap().unwrap().current_state,
        "paid"
    );
    assert!(reopened
        .find_by_machine_and_status("orders", InstanceStatus::Running)
        .unwrap()
        .iter()
        .any(|item| item.instance_id == "order-1"));
}

#[test]
fn file_persistence_lock_is_exclusive_across_cloned_providers() {
    let dir = tempdir().unwrap();
    let first = FilePersistence::<String, ContextMap>::new(dir.path());
    let second = first.clone();
    let barrier = Arc::new(Barrier::new(2));
    let entered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let first_barrier = barrier.clone();
    let first_entered = entered.clone();
    let first_thread = thread::spawn(move || {
        let mut callback = || {
            first_entered.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            first_barrier.wait();
            std::thread::sleep(std::time::Duration::from_millis(30));
            Ok(())
        };
        first.with_instance_lock("shared", &mut callback).unwrap();
    });
    barrier.wait();
    let second_entered = entered.clone();
    let second_thread = thread::spawn(move || {
        let mut callback = || {
            second_entered.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        };
        second.with_instance_lock("shared", &mut callback).unwrap();
    });
    first_thread.join().unwrap();
    second_thread.join().unwrap();
    assert_eq!(entered.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[test]
fn file_persistence_reports_corrupt_snapshot_without_panicking() {
    let dir = tempdir().unwrap();
    let provider = FilePersistence::<String, ContextMap>::new(dir.path());
    let mut hasher = sha2::Sha256::new();
    use sha2::Digest;
    hasher.update(b"broken");
    let key = hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    std::fs::create_dir_all(dir.path().join("instances")).unwrap();
    std::fs::write(
        dir.path().join("instances").join(format!("{key}.json")),
        b"not-json",
    )
    .unwrap();
    assert!(matches!(
        provider.load("broken"),
        Err(parrot_fsm_core::FsmError::Persistence(message)) if message.contains("invalid FSM snapshot")
    ));
}
