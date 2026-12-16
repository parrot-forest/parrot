// SPDX-License-Identifier: AGPL-3.0-only
use super::{exact_child, Scratch};

#[test]
#[should_panic(expected = "expected one successful child test")]
fn storage_probe_rejects_an_empty_exact_selection() {
    let scratch = Scratch::new();
    exact_child::run_blocking(
        "__missing_storage_probe__",
        "PARROT_STORAGE_MISSING",
        scratch.0.as_os_str(),
        std::time::Duration::from_secs(120),
    );
}

#[test]
fn storage_probe_drains_both_output_streams() {
    const KEY: &str = "PARROT_STORAGE_OUTPUT_CHILD";
    if std::env::var_os(KEY).is_some() {
        let diagnostic = "x".repeat(256 * 1024);
        use std::io::Write;
        std::io::stderr().write_all(diagnostic.as_bytes()).unwrap();
        std::io::stdout().write_all(diagnostic.as_bytes()).unwrap();
        return;
    }
    let scratch = Scratch::new();
    exact_child::run_blocking(
        "storage_probe::storage_probe_drains_both_output_streams",
        KEY,
        scratch.0.as_os_str(),
        std::time::Duration::from_secs(120),
    );
}

#[test]
fn storage_probe_rejects_false_completion_and_hung_children() {
    const KEY: &str = "PARROT_STORAGE_NEGATIVE_CHILD";
    const NAME: &str = "storage_probe::storage_probe_rejects_false_completion_and_hung_children";
    match std::env::var(KEY).as_deref() {
        Ok("partial") => {
            use std::io::Write;
            writeln!(
                std::io::stdout(),
                "test result: ok. 1 passed; 0 failed; 0 ignored;"
            )
            .unwrap();
            std::process::exit(0);
        }
        Ok(mode @ ("wrong" | "truncated")) => {
            use std::io::Write;
            let (name, tail) = if mode == "wrong" {
                ("other_test", "1 filtered out; finished in 0.00s")
            } else {
                (NAME, "")
            };
            writeln!(
                std::io::stdout(),
                "\nsuccesses:\n    {name}\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; {tail}"
            )
            .unwrap();
            std::process::exit(0);
        }
        Ok("hang") => std::thread::sleep(std::time::Duration::from_secs(60)),
        _ => {
            for (mode, message, seconds) in [
                ("partial", "expected one successful child test", 10),
                ("wrong", "expected one successful child test", 10),
                ("truncated", "expected one successful child test", 10),
                ("hang", "child timed out", 2),
            ] {
                let err = std::panic::catch_unwind(|| {
                    exact_child::run_blocking(
                        NAME,
                        KEY,
                        mode.as_ref(),
                        std::time::Duration::from_secs(seconds),
                    );
                })
                .expect_err("the probe must reject an incomplete child");
                let error = err.downcast_ref::<String>().unwrap();
                assert!(error.contains(message), "{error}");
            }
        }
    }
}
