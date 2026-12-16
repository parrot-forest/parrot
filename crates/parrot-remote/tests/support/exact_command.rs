// SPDX-License-Identifier: AGPL-3.0-only
//! Re-execute one libtest case. A successful exit also occurs for empty filters.
use std::{process::Stdio, time::Duration};
use tokio::{io::AsyncReadExt, process::Command};

#[path = "exact_report.rs"]
mod exact_report;

pub async fn run(test: &str, command: std::process::Command, timeout: Duration) {
    let mut child = Command::from(command)
        .args(exact_report::args(test))
        .stdin(Stdio::null())
        .env("RUST_BACKTRACE", "0")
        .env_remove("RUST_TEST_NOCAPTURE")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    // RLIMIT_FSIZE in storage probes must not affect their diagnostics.
    let mut out = child.stdout.take().unwrap();
    let mut err = child.stderr.take().unwrap();
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let result = tokio::time::timeout(timeout, async {
        tokio::try_join!(
            child.wait(),
            out.read_to_end(&mut stdout),
            err.read_to_end(&mut stderr)
        )
    })
    .await;
    if !matches!(result, Ok(Ok(_))) {
        let _ = child.kill().await;
        let _ = child.wait().await;
    }
    let stdout = String::from_utf8_lossy(&stdout);
    let stderr = String::from_utf8_lossy(&stderr);
    let (status, _, _) = result
        .unwrap_or_else(|_| panic!("{test}: child timed out after {timeout:?}\n{stdout}\n{stderr}"))
        .unwrap();
    assert!(status.success(), "{test}: {status}\n{stdout}\n{stderr}");
    exact_report::verify(test, &stdout, &stderr);
}
