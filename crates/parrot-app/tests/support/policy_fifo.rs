#[path = "../../../parrot-remote/tests/support/exact_child.rs"]
mod exact_child;

use parrot_app::assemble::DeployError;
use std::{future::Future, os::unix::ffi::OsStrExt, path::PathBuf, time::Duration};

pub fn rejects_without_writer<T, F: Future<Output = Result<T, DeployError>>>(
    name: &str,
    load: impl FnOnce(PathBuf) -> F,
) {
    const CHILD: &str = "PARROT_POLICY_FIFO_CHILD";
    if let Some(path) = std::env::var_os(CHILD) {
        let result = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(load(path.into()));
        assert!(
            matches!(result, Err(DeployError::Config(ref detail)) if detail.contains("expected a regular file")),
            "FIFO must be rejected as a special file"
        );
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("no-writer.fifo");
    let encoded = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(encoded.as_ptr(), 0o600) }, 0);
    exact_child::run_blocking(name, CHILD, path.as_os_str(), Duration::from_secs(5));
}
