// SPDX-License-Identifier: AGPL-3.0-only
use parrot_remote::tls::TlsConfig;
use std::{
    ffi::{c_char, CStr, OsStr},
    os::unix::ffi::OsStrExt,
    panic::{catch_unwind, AssertUnwindSafe},
    path::Path,
};

pub(super) const INVALID: i32 = -1;
pub(super) const CLOSED: i32 = -2;
pub(super) const RUNTIME: i32 = -7;

// Both catch_unwind and JoinHandle::join can return a payload with a
// throwing destructor. Retire it before crossing the non-unwinding C ABI.
pub(super) fn recover<T>(result: std::thread::Result<T>) -> Option<T> {
    match result {
        Ok(value) => Some(value),
        Err(payload) => {
            if let Err(next) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
                if let Err(last) = catch_unwind(AssertUnwindSafe(|| drop(next))) {
                    // Bound a chain of payloads whose destructors keep panicking.
                    std::mem::forget(last);
                }
            }
            None
        }
    }
}

pub(super) fn guard<T>(f: impl FnOnce() -> T) -> Option<T> {
    recover(catch_unwind(AssertUnwindSafe(f)))
}

pub(super) fn status(f: impl FnOnce() -> Result<(), i32>) -> i32 {
    match guard(f) {
        Some(Ok(())) => 0,
        Some(Err(rc)) => rc,
        None => RUNTIME,
    }
}

// These borrows are valid only while the synchronous C call is active.
unsafe fn cstr<'a>(value: *const c_char) -> Result<&'a CStr, i32> {
    if value.is_null() {
        Err(INVALID)
    } else {
        Ok(CStr::from_ptr(value))
    }
}
pub(super) unsafe fn text<'a>(value: *const c_char) -> Result<&'a str, i32> {
    cstr(value)?.to_str().map_err(|_| INVALID)
}
pub(super) unsafe fn path<'a>(value: *const c_char) -> Result<&'a Path, i32> {
    let bytes = cstr(value)?.to_bytes();
    if bytes.is_empty() {
        return Err(INVALID);
    }
    Ok(Path::new(OsStr::from_bytes(bytes)))
}
pub(super) unsafe fn credentials(directory: *const c_char) -> Result<TlsConfig, i32> {
    let dir = path(directory)?;
    TlsConfig::from_file_paths(
        &dir.join("cert.pem"),
        &dir.join("key.pem"),
        &dir.join("ca.pem"),
    )
    .map_err(|_| INVALID)
}
pub(super) fn runtime() -> Result<tokio::runtime::Runtime, i32> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|_| RUNTIME)
}
