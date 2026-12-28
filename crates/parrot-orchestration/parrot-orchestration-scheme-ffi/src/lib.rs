//! Native entry points for a trusted Scheme program. See include/parrot_orch.h.
#![deny(unsafe_op_in_unsafe_fn)]

use parrot_orchestration_scheme_adapter::{
    native::{Error, Host, Result, Run},
    wire,
};
use std::cell::Cell;
use std::collections::HashMap;
use std::ffi::c_void;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

type Handle = *mut c_void;
type Callback = unsafe extern "C" fn(Handle, i32, u64, *const u8, usize) -> i32;
thread_local! {
    static LAST: Cell<Option<Error>> = const { Cell::new(None) };
}

fn boundary(f: impl FnOnce() -> Result<()>) -> i32 {
    let result =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).unwrap_or(Err(Error::Internal));
    LAST.set(result.err());
    result.map_or_else(|e| e as i32, |_| 0)
}

// Never dereference a foreign handle or recycle its identity. The table lock
// protects host removal vs. child creation, never a VM call or C callback.
#[derive(Default)]
struct Handles {
    hosts: HashMap<usize, Arc<Host>>,
    runs: HashMap<usize, Arc<Run>>,
}

static HANDLES: LazyLock<Mutex<Handles>> = LazyLock::new(Mutex::default);

fn next_id() -> Result<usize> {
    static ID: AtomicUsize = AtomicUsize::new(1);
    ID.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |x| x.checked_add(1))
        .map_err(|_| Error::Limit)
}

fn run(handle: Handle) -> Result<Arc<Run>> {
    HANDLES
        .lock()
        .map_err(|_| Error::Internal)?
        .runs
        .get(&(handle as usize))
        .cloned()
        .ok_or(Error::Handle)
}

unsafe fn datum(ptr: *const u8, len: usize) -> Result<Vec<u8>> {
    if ptr.is_null() || len == 0 || len > wire::MAX_PAYLOAD {
        return Err(Error::Invalid);
    }
    // SAFETY: the C caller lends exactly len readable bytes for this call.
    let bytes = unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec();
    Ok(bytes)
}

#[no_mangle]
pub extern "C" fn parrot_orch_abi_version() -> u32 {
    u32::from(wire::SCHEME_PROTOCOL_VERSION)
}

/// # Safety
/// The input must be readable for len bytes and out writable for one handle.
#[no_mangle]
pub unsafe extern "C" fn parrot_orch_host_create(
    ptr: *const u8,
    len: usize,
    out: *mut Handle,
) -> i32 {
    boundary(|| {
        if out.is_null() {
            return Err(Error::Invalid);
        }
        unsafe {
            out.write(std::ptr::null_mut());
        }
        let host = Host::from_config(unsafe { datum(ptr, len)? })?;
        let id = next_id()?;
        let mut table = HANDLES.lock().map_err(|_| Error::Internal)?;
        if table.hosts.len() >= 256 {
            return Err(Error::Limit);
        }
        table.hosts.insert(id, Arc::new(host));
        unsafe {
            out.write(id as Handle);
        }
        Ok(())
    })
}

/// # Safety
/// The input must be readable for len bytes and out writable for one handle.
#[no_mangle]
pub unsafe extern "C" fn parrot_orch_run_create(
    host: Handle,
    ptr: *const u8,
    len: usize,
    out: *mut Handle,
) -> i32 {
    boundary(|| {
        if out.is_null() {
            return Err(Error::Invalid);
        }
        unsafe {
            out.write(std::ptr::null_mut());
        }
        let bytes = unsafe { datum(ptr, len)? };
        let owner = HANDLES
            .lock()
            .map_err(|_| Error::Internal)?
            .hosts
            .get(&(host as usize))
            .cloned()
            .ok_or(Error::Handle)?;
        let id = next_id()?;
        let run = Run::new(id, owner, bytes)?;
        let mut table = HANDLES.lock().map_err(|_| Error::Internal)?;
        if !table.hosts.contains_key(&(host as usize)) {
            return Err(Error::Handle);
        }
        if table.runs.len() >= 1024 {
            return Err(Error::Limit);
        }
        table.runs.insert(id, Arc::new(run));
        unsafe {
            out.write(id as Handle);
        }
        Ok(())
    })
}

/// # Safety
/// The callback and its user data must be valid until return and must not unwind.
#[no_mangle]
pub unsafe extern "C" fn parrot_orch_run_start(
    handle: Handle,
    cb: Option<Callback>,
    user: Handle,
) -> i32 {
    boundary(|| {
        let cb = cb.ok_or(Error::Invalid)?;
        run(handle)?
            .start(|kind, seq, data| unsafe { cb(user, kind, seq, data.as_ptr(), data.len()) })
    })
}

/// # Safety
/// The input must be readable for len bytes.
#[no_mangle]
pub unsafe extern "C" fn parrot_orch_run_complete(
    handle: Handle,
    token: u64,
    ptr: *const u8,
    len: usize,
) -> i32 {
    boundary(|| run(handle)?.complete(token, unsafe { datum(ptr, len)? }))
}

/// # Safety
/// A nonempty UTF-8 reason must be readable for len bytes.
#[no_mangle]
pub unsafe extern "C" fn parrot_orch_run_cancel(
    handle: Handle,
    reason: *const u8,
    len: usize,
) -> i32 {
    boundary(|| {
        if len > 1024
            || (len > 0
                && (reason.is_null()
                    || std::str::from_utf8(unsafe { std::slice::from_raw_parts(reason, len) })
                        .is_err()))
        {
            return Err(Error::Invalid);
        }
        run(handle)?.cancel()
    })
}

/// # Safety
/// The callback and its user data must be valid until return and must not unwind.
#[no_mangle]
pub unsafe extern "C" fn parrot_orch_run_observe(
    handle: Handle,
    after: u64,
    cb: Option<Callback>,
    user: Handle,
) -> i32 {
    boundary(|| {
        let cb = cb.ok_or(Error::Invalid)?;
        run(handle)?.observe(after, |kind, seq, data| unsafe {
            cb(user, kind, seq, data.as_ptr(), data.len())
        })
    })
}

#[no_mangle]
pub extern "C" fn parrot_orch_run_free(handle: Handle) {
    boundary(|| {
        let removed = HANDLES
            .lock()
            .map_err(|_| Error::Internal)?
            .runs
            .remove(&(handle as usize));
        if let Some(run) = removed {
            let _ = run.cancel();
        }
        Ok(())
    });
}

#[no_mangle]
pub extern "C" fn parrot_orch_host_free(handle: Handle) {
    boundary(|| {
        let mut table = HANDLES.lock().map_err(|_| Error::Internal)?;
        let Some(host) = table.hosts.remove(&(handle as usize)) else {
            return Ok(());
        };
        let children: Vec<_> = table
            .runs
            .extract_if(|_, run| run.belongs_to(&host))
            .collect();
        drop(table);
        for (_, run) in children {
            let _ = run.cancel();
        }
        host.close();
        Ok(())
    });
}

/// # Safety
/// ptr and len must be distinct, writable output locations.
#[no_mangle]
pub unsafe extern "C" fn parrot_orch_last_error(ptr: *mut *mut u8, len: *mut usize) -> i32 {
    let last = LAST.get();
    boundary(|| {
        if ptr.is_null() || len.is_null() {
            return Err(Error::Invalid);
        }
        let msg = match last {
            Some(Error::Version) => "unsupported orchestration ABI version",
            Some(Error::Invalid) => "invalid argument or Scheme datum",
            Some(Error::Limit) => "host or run capacity exceeded",
            Some(Error::Handle) => "invalid or revoked handle",
            Some(Error::State) => "run state or pending token conflict",
            Some(Error::Deadline) => "run deadline expired",
            Some(Error::Unknown) => "outcome unknown, do not replay",
            Some(Error::Cancelled) => "run cancelled",
            Some(Error::Failed) => "Scheme execution or capability check failed",
            Some(Error::Callback) => "callback rejected delivery",
            Some(Error::Internal) => "internal runtime failure",
            None => "ok",
        };
        let bytes = msg.as_bytes().to_vec().into_boxed_slice();
        unsafe {
            len.write(bytes.len());
            ptr.write(Box::into_raw(bytes).cast());
        }
        Ok(())
    })
}

/// # Safety
/// Pass the exact allocation from last_error once, or null.
#[no_mangle]
pub unsafe extern "C" fn parrot_orch_buffer_free(ptr: *mut u8, len: usize) {
    if !ptr.is_null() {
        // SAFETY: the caller transfers the original boxed byte slice back.
        unsafe {
            drop(Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, len)));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn panics_do_not_escape_or_overwrite_other_threads() {
        assert_eq!(boundary(|| Err(Error::Handle)), Error::Handle as i32);
        std::thread::spawn(|| {
            assert_eq!(LAST.get(), None);
            assert_eq!(boundary(|| panic!("test")), Error::Internal as i32);
            assert_eq!(LAST.get(), Some(Error::Internal));
        })
        .join()
        .unwrap();
        assert_eq!(LAST.get(), Some(Error::Handle));
    }
}
