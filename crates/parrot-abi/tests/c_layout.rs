// SPDX-License-Identifier: AGPL-3.0-only
#![cfg(any(target_os = "linux", target_os = "macos"))]
use parrot_abi::*;
use std::mem::{align_of, offset_of, size_of};
use std::process::Command;

fn c_layout(reversed: bool) -> Vec<String> {
    let dir = tempfile::tempdir().unwrap();
    let exe = dir.path().join("layout");
    let mut cc = Command::new("cc");
    cc.args(["-std=c11", "-Wall", "-Wextra", "-Werror"]);
    if reversed {
        cc.arg("-DREVERSED_REPLY");
    }
    let build = cc
        .arg("tests/fixtures/abi_layout.c")
        .arg("-o")
        .arg(&exe)
        .output()
        .unwrap();
    assert!(
        build.status.success(),
        "{}",
        String::from_utf8_lossy(&build.stderr)
    );
    let result = Command::new(exe).output().unwrap();
    assert!(result.status.success());
    String::from_utf8(result.stdout)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

#[test]
fn independent_c11_consumer_matches_all_v1_offsets_and_detects_reversed_fields() {
    macro_rules! row {
        ($ty:ty, $($field:ident),+) => {{
            let mut value = format!("{} {} {}", stringify!($ty), size_of::<$ty>(), align_of::<$ty>());
            $(value.push_str(&format!(" {}", offset_of!($ty, $field)));)+
            value
        }};
    }
    let rust = vec![
        row!(AbiStr, ptr, len),
        row!(AbiMsg, type_key, key_len, payload, payload_len),
        row!(AbiReplyBuf, buf, cap, written),
        row!(AbiVt, handle_msg, on_drain),
        row!(AbiTraceParentV1, trace_id, span_id),
        row!(AbiTraceV1, handle_msg),
        row!(AbiLifecycleV1, construct, on_drain, destroy),
        row!(AbiSpanV1, handle, parent),
        row!(AbiRecordingHostV1, context, start, finish),
        row!(AbiRecordingV1, handle_msg),
        row!(AbiMessagingHostV1, context, ask, tell),
        row!(AbiMessagingV1, handle_msg),
        row!(
            AbiServicesHostV1,
            context,
            register,
            deregister,
            subscribe,
            next,
            close
        ),
        row!(AbiServicesV1, handle_msg),
        row!(AbiComponent, vt, self_),
        row!(AbiHooks, construct, destroy),
        row!(AbiMeta, abi_version, parrot_min, name, name_len, hooks),
    ];
    assert_eq!(c_layout(false), rust);
    let mut reversed = rust.clone();
    let position = reversed
        .iter()
        .position(|s| s.starts_with("AbiReplyBuf "))
        .unwrap();
    reversed[position] = row!(AbiReplyBuf, buf, written, cap);
    assert_ne!(reversed, rust);
    assert_eq!(c_layout(true), reversed);
    for row in rust {
        println!("{row}");
    }
}
