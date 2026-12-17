use crate::{Context, Error, Host, Result};
use std::time::Instant;
use tokio::sync::watch;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    pub draining: bool,
    pub calls: usize,
    pub vms: usize,
}

pub(super) struct Lease {
    usage: watch::Sender<Usage>,
    vm: bool,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.usage.send_if_modified(|state| {
            if self.vm {
                state.vms -= 1;
            } else {
                state.calls -= 1;
            }
            state.draining && state.calls == 0 && state.vms == 0
        });
    }
}

impl Context {
    pub(super) fn enter(&self, vm: bool) -> Result<Lease> {
        self.remaining()?;
        let mut granted = false;
        self.usage.send_if_modified(|state| {
            if !state.draining
                || (self.trace.is_some() && self.in_call && state.calls + state.vms > 0)
            {
                if vm {
                    state.vms += 1;
                } else {
                    state.calls += 1;
                }
                granted = true;
            }
            false
        });
        if !granted {
            return Err(Error::Revoked);
        }
        let lease = Lease {
            usage: self.usage.clone(),
            vm,
        };
        self.remaining()?;
        Ok(lease)
    }
}

impl Host {
    pub fn usage(&self) -> Usage {
        *self.usage.borrow()
    }

    pub(super) fn seal(&self) {
        self.usage.send_if_modified(|state| {
            let changed = !state.draining;
            state.draining = true;
            changed
        });
    }

    /// Reject new roots and allow already accepted call chains to complete.
    /// Cancelling observation leaves admission sealed. Timeout is not cleanup.
    pub async fn drain(&self, deadline: Instant) -> Result<()> {
        self.seal();
        let mut changes = self.usage.subscribe();
        loop {
            let status = *changes.borrow_and_update();
            if status.calls == 0 && status.vms == 0 {
                self.close();
                return Ok(());
            }
            tokio::time::timeout_at(deadline.into(), changes.changed())
                .await
                .map_err(|_| Error::Deadline)?
                .map_err(|_| Error::Revoked)?;
        }
    }

    /// Revoke access immediately and wait for bridge-owned work to be released.
    pub async fn cancel_and_wait(&self, deadline: Instant) -> Result<()> {
        self.close();
        self.drain(deadline).await
    }
}
