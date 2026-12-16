// SPDX-License-Identifier: AGPL-3.0-only
//! External loader contract for a known, locally built C fixture.

use parrot_abi::{AbiMsg, AbiReplyBuf, DylibLoader, ABI_ERR_STATE};
use std::sync::atomic::{AtomicU64, Ordering};

#[test]
fn external_loader_roundtrip() {
    let root = tempfile::tempdir().unwrap();
    let image = root.path().join("roundtrip.so");
    let source =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/native_unload.c");
    let built = std::process::Command::new("cc")
        .args([
            "-std=c11", "-Wall", "-Wextra", "-Werror", "-shared", "-fPIC",
        ])
        .arg(source)
        .arg("-o")
        .arg(&image)
        .output()
        .unwrap();
    assert!(built.status.success(), "{:?}", built.stderr);
    let loader = DylibLoader;
    for explicit in [true, false] {
        // The C fixture borrows this allocation through its finalizer. The
        // synchronous close completes before it is inspected and dropped.
        let slots: Box<[AtomicU64; 10]> = Box::new(std::array::from_fn(|_| AtomicU64::new(0)));
        slots[1].store(1, Ordering::SeqCst);
        slots[6].store(1, Ordering::SeqCst);
        let config = format!("probe_address = {}\n", slots.as_ptr() as usize);
        // SAFETY: the private image is built from the reviewed C source
        // above. Calls are exclusive, synchronous and precede destruction.
        let handle = unsafe { DylibLoader::load(&image, "") }.unwrap();
        let component = loader.construct(&handle, &config).unwrap();
        let payload = [0, 255, u8::from(explicit), 128, 42];
        let mut buf = [0u8; 8];
        let mut reply = AbiReplyBuf::new(&mut buf);
        let mut dispatch = |key: &str| unsafe {
            loader.handle_msg(&handle, component, AbiMsg::new(key, &payload), &mut reply)
        };
        assert_eq!(dispatch("error").unwrap_err().0, 2);
        dispatch("echo").unwrap();
        handle.set_quarantined(true);
        assert_eq!(dispatch("echo").unwrap_err().0, ABI_ERR_STATE);
        assert_eq!(reply.written, 0);
        handle.set_quarantined(false);
        unsafe {
            loader
                .handle_msg(
                    &handle,
                    component,
                    AbiMsg::new("echo", &payload),
                    &mut reply,
                )
                .unwrap();
        }
        assert_eq!(&buf[..reply.written as usize], &payload);
        if explicit {
            unsafe {
                loader.drain_instance(&handle, component).unwrap();
                loader.drain_instance(&handle, component).unwrap();
            }
        }
        assert_eq!(slots[3].load(Ordering::SeqCst), u64::from(explicit));
        let report = loader.unload_blocking(handle).unwrap();
        assert_eq!(
            (report.drained, report.aborted, report.force_closed),
            (1, 0, false)
        );
        assert_eq!(
            slots.each_ref().map(|x| x.load(Ordering::SeqCst)),
            [1, 1, 1, 1, 1, 1, 1, 1, 0, 0]
        );
    }
    println!("external loader verified both drains, replies, quarantines and finalizers");
}
