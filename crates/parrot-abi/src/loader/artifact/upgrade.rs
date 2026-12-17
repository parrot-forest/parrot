// SPDX-License-Identifier: AGPL-3.0-only
//! Only the pinned-history runner supplies these independently built images.
use super::*;
use crate::{AbiMsg, AbiReplyBuf, Violation, ABI_ERR_OVERFLOW, ABI_ERR_STATE};

fn prepare(key: &str) -> Result<NativeArtifact, LoadError> {
    let path = std::env::var_os(format!("PARROT_UPGRADE_{key}")).unwrap();
    let digest = std::env::var(format!("PARROT_UPGRADE_{key}_SHA256")).unwrap();
    NativeArtifact::prepare(Path::new(&path), &digest, Default::default())
}

fn exercise(artifact: &NativeArtifact, legacy: bool) {
    // SAFETY: the runner builds both trusted fixtures in private directories.
    // Observe the same staged image through unload, then close the observer.
    let observer = unsafe { libloading::Library::new(&artifact.staged.path) }.unwrap();
    let observe =
        unsafe { observer.get::<unsafe extern "C" fn(u32) -> u64>(b"lifecycle_observe") }.unwrap();
    let counters = || unsafe { [observe(0), observe(1), observe(2), observe(3)] };
    assert_eq!(counters(), [0; 4]);
    let handle = unsafe { artifact.load() }.unwrap();
    assert_eq!(handle.name, "testcomp");
    let first = DylibLoader.construct(&handle, "{}").unwrap();
    let second = DylibLoader.construct(&handle, "{}").unwrap();
    let ask = |component, key: &str, data: &[u8]| {
        let mut bytes = [0u8; 8];
        let mut reply = AbiReplyBuf::new(&mut bytes);
        reply.written = 7;
        // SAFETY: both instances are owned by this handle and used exclusively.
        let response = unsafe {
            DylibLoader.handle_msg(&handle, component, AbiMsg::new(key, data), &mut reply)
        };
        match response {
            Ok(()) => Ok(bytes[..reply.written as usize].to_vec()),
            Err((code, _)) => {
                assert_eq!(reply.written, 0);
                Err(code)
            }
        }
    };
    assert_eq!(ask(first, "cnt", b"").unwrap(), 2u64.to_le_bytes());
    let payload = [0, 255, 1, 128];
    assert_eq!(ask(first, "echo", &payload).unwrap(), payload);
    assert_eq!(
        ask(first, "up", &41u64.to_le_bytes()).unwrap(),
        42u64.to_le_bytes()
    );
    assert_eq!(ask(first, "err", b""), Err(ABI_ERR_STATE));
    // Only the new fixture implements this key. A short buffer distinguishes
    // its overflow from the old fixture's unknown-key error.
    let expected = if legacy {
        ABI_ERR_STATE
    } else {
        ABI_ERR_OVERFLOW
    };
    assert_eq!(ask(first, "write-then-error", &[9; 9]), Err(expected));
    assert_eq!(ask(first, "msgs", b"").unwrap(), 6u64.to_le_bytes());
    for _ in 0..2 {
        unsafe { DylibLoader.drain_instance(&handle, first) }.unwrap();
    }
    assert_eq!(ask(first, "echo", &payload), Err(ABI_ERR_STATE));
    assert_eq!(ask(second, "msgs", b"").unwrap(), 1u64.to_le_bytes());
    assert_eq!(counters(), [1, 0, 0, 0]);
    let report = DylibLoader.unload_blocking(handle).unwrap();
    assert_eq!(
        (report.drained, report.aborted, report.force_closed),
        (2, 0, false)
    );
    assert_eq!(counters(), [2, 2, 0, 2]);
    observer.close().unwrap();
    println!("legacy={legacy} discriminator={expected} drains=2 destroys=2 order_errors=0");
}

#[test]
#[ignore = "requires independently built historical plugins via scripts/check_native_upgrade.py"]
fn historical_native_upgrade_and_rollback() {
    let old = prepare("OLD_TESTCOMP").unwrap();
    let new = prepare("NEW_TESTCOMP").unwrap();
    exercise(&old, true);
    exercise(&new, false);
    for key in ["OLD_VIOLATING", "NEW_VIOLATING"] {
        let LoadError::Forbidden(violations) = prepare(key).unwrap_err() else {
            panic!("expected a forbidden image for {key}");
        };
        assert!(violations
            .iter()
            .any(|v| matches!(v, Violation::TlsDestructor { .. })));
        // Only the current fixture imports pthread_create directly. The old
        // plugin delegates thread creation to dynamically linked libstd.
        let direct_thread = violations
            .iter()
            .any(|v| matches!(v, Violation::ThreadSpawn { .. }));
        if key == "NEW_VIOLATING" {
            assert!(direct_thread);
        }
        println!("rejected {key} tls=true direct_thread={direct_thread}");
    }
    exercise(&old, true);
}
