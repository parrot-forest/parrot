// SPDX-License-Identifier: AGPL-3.0-only
use super::durable_ffi::{path, status, text, INVALID, RUNTIME};
use std::os::unix::ffi::OsStrExt;
use std::panic::panic_any;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

struct ThrowsOnDrop(Arc<AtomicUsize>);
impl Drop for ThrowsOnDrop {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
        panic!("injected panic while retiring a panic payload");
    }
}

#[test]
fn status_contains_a_second_unwind_while_retiring_the_first_payload() {
    let drops = Arc::new(AtomicUsize::new(0));
    let rc = status(|| panic_any(ThrowsOnDrop(drops.clone())));
    assert_eq!(rc, RUNTIME);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert_eq!(status(|| Ok(())), 0);
    assert_eq!(status(|| Err(INVALID)), INVALID);
}

#[test]
fn unix_paths_preserve_non_utf8_bytes_but_text_rejects_them() {
    let bytes = c"store-\xff";
    // SAFETY: these are static C strings or null, explicitly handled by both helpers.
    unsafe {
        assert_eq!(text(std::ptr::null()), Err(INVALID));
        assert_eq!(path(std::ptr::null()), Err(INVALID));
        assert_eq!(path(c"".as_ptr()), Err(INVALID));
        assert_eq!(text(bytes.as_ptr()), Err(INVALID));
        assert_eq!(
            path(bytes.as_ptr()).unwrap().as_os_str().as_bytes(),
            b"store-\xff"
        );
        assert_eq!(text(c"orders".as_ptr()), Ok("orders"));
    }
}

#[test]
fn stop_joins_worker_and_retires_its_throwing_payload_before_returning() {
    let drops = Arc::new(AtomicUsize::new(0));
    let observed = drops.clone();
    let (stop, cancelled) = tokio::sync::oneshot::channel();
    let worker = std::thread::spawn(move || {
        cancelled.blocking_recv().unwrap();
        panic_any(ThrowsOnDrop(observed));
    });
    let handle = Box::into_raw(Box::new(super::Bridge {
        stop,
        worker,
        roles: Arc::default(),
    }));
    // SAFETY: the uniquely owned bridge is consumed exactly once by this call.
    unsafe { super::pl_tls_stop(handle) };
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}
