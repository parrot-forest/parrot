use parrot_orchestration_durable::FileIdempotencyStore;
use parrot_orchestration_runtime::IdempotencyStore;
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

#[tokio::test]
async fn file_idempotency_claim_is_serialized_across_processes() {
    if std::env::var_os("PARROT_DURABLE_CLAIM_CHILD").is_some() {
        return;
    }

    let root = tempfile::tempdir().expect("temporary durable root");
    let executable = std::env::current_exe().expect("current test executable");
    let root_path = root.path().to_path_buf();
    let executable_for_child = executable.clone();
    let command = |root: PathBuf| {
        let executable = executable_for_child.clone();
        std::thread::spawn(move || {
            Command::new(executable)
                .arg("--exact")
                .arg("cross_process_claim_child")
                .arg("--nocapture")
                .env("PARROT_DURABLE_CLAIM_CHILD", "1")
                .env("PARROT_DURABLE_CLAIM_ROOT", root)
                .output()
                .expect("spawn durable child")
        })
    };

    let first = command(root_path.clone());
    let second = command(root_path);
    let first = first.join().expect("first child join");
    let second = second.join().expect("second child join");
    assert!(first.status.success(), "first child failed: {first:?}");
    assert!(second.status.success(), "second child failed: {second:?}");
    let first_stdout = String::from_utf8_lossy(&first.stdout);
    let second_stdout = String::from_utf8_lossy(&second.stdout);
    let claims = [first_stdout.as_ref(), second_stdout.as_ref()]
        .into_iter()
        .filter(|output| output.contains("CLAIMED"))
        .count();
    assert_eq!(
        claims, 1,
        "child outputs did not serialize claim: {first_stdout}{second_stdout}"
    );
}

#[tokio::test]
async fn cross_process_claim_child() {
    let Some(root) = std::env::var_os("PARROT_DURABLE_CLAIM_ROOT") else {
        return;
    };
    let claimed = FileIdempotencyStore::new(PathBuf::from(root))
        .claim("cross-process-key")
        .await
        .expect("claim idempotency key");
    if claimed {
        println!("CLAIMED");
        std::thread::sleep(Duration::from_millis(100));
    } else {
        println!("SKIPPED");
    }
}
