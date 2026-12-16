// SPDX-License-Identifier: AGPL-3.0-only
//! A test executor whose waker clone can reenter the channel being polled.
use std::{
    mem::ManuallyDrop,
    sync::Arc,
    task::{RawWaker, RawWakerVTable, Waker},
};

struct Probe(Box<dyn Fn() + Send + Sync>);

unsafe fn clone(data: *const ()) -> RawWaker {
    // Each handle owns one Arc count. Borrow the source even on unwind.
    let owner = ManuallyDrop::new(unsafe { Arc::from_raw(data.cast::<Probe>()) });
    (owner.0)();
    raw(Arc::clone(&owner))
}

unsafe fn release(data: *const ()) {
    // SAFETY: wake and drop each consume exactly the supplied count.
    drop(unsafe { Arc::from_raw(data.cast::<Probe>()) });
}

fn raw(owner: Arc<Probe>) -> RawWaker {
    static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, release, |_| {}, release);
    RawWaker::new(Arc::into_raw(owner).cast(), &VTABLE)
}

pub(crate) fn on_clone(callback: impl Fn() + Send + Sync + 'static) -> Waker {
    // SAFETY: all operations preserve the count of the Send + Sync Probe.
    unsafe { Waker::from_raw(raw(Arc::new(Probe(Box::new(callback))))) }
}
