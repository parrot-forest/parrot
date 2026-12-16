// SPDX-License-Identifier: AGPL-3.0-only
//! Shared application runner and replay command line.

#[tokio::main]
async fn main() -> std::process::ExitCode {
    let result = parrot_app::cli::execute(std::env::args_os().skip(1)).await;
    parrot_app::cli::exit_code(result)
}
