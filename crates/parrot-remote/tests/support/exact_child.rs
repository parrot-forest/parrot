// SPDX-License-Identifier: AGPL-3.0-only
//! Re-execute one libtest case. A successful exit also occurs for empty filters.
use std::{ffi::OsStr, time::Duration};

#[path = "exact_command.rs"]
pub(crate) mod exact_command;

pub async fn run(test: &str, key: &str, value: &OsStr, timeout: Duration) {
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command.env(key, value);
    exact_command::run(test, command, timeout).await;
}

pub fn run_blocking(test: &str, key: &str, value: &OsStr, timeout: Duration) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(run(test, key, value, timeout));
}
