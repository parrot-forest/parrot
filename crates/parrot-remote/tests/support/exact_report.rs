// SPDX-License-Identifier: AGPL-3.0-only
//! Common libtest options and completion check for piped and file-backed probes.
pub fn args(test: &str) -> [&str; 6] {
    [
        "--exact",
        test,
        "--test-threads=1",
        "--format=pretty",
        "--color=never",
        "--show-output",
    ]
}

fn completed(test: &str, output: &str) -> bool {
    // A test can print nested reports. Read the harness header and final list,
    // including the end of the summary so a truncated write cannot pass.
    let mut lines = output.lines().filter(|line| !line.is_empty());
    if lines.next() != Some("running 1 test") {
        return false;
    }
    let Some((filtered, elapsed)) = lines
        .next_back()
        .and_then(|line| {
            line.strip_prefix("test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; ")
        })
        .and_then(|line| line.strip_suffix('s'))
        .and_then(|line| line.split_once(" filtered out; finished in "))
    else {
        return false;
    };
    filtered.parse::<usize>().is_ok()
        && elapsed
            .parse::<f64>()
            .is_ok_and(|s| s.is_finite() && s >= 0.0)
        && lines.next_back().and_then(|line| line.strip_prefix("    ")) == Some(test)
        && lines.next_back() == Some("successes:")
}

pub fn verify(test: &str, stdout: &str, stderr: &str) {
    assert!(
        completed(test, stdout),
        "{test}: expected one successful child test\n{stdout}\n{stderr}"
    );
    println!("PARROT_CHILD_OK {test}");
}
