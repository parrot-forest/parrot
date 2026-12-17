use crate::{Context, Error, Registry, Result};
use parrot_api::trace::{SpanGuard, SpanKind, SpanStatus, TraceContext};
use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

const MAX_UNITS: usize = 4096;

impl Registry {
    /// Identify operations on the same serial resource, including distinct
    /// protocol views of one actor. Overlapping groups are merged transitively.
    pub fn same_instance(&mut self, keys: &[&str]) -> Result<()> {
        let identities = keys
            .iter()
            .map(|key| {
                self.0
                    .get(*key)
                    .map(|op| op.instance.clone())
                    .ok_or(Error::InvalidKey)
            })
            .collect::<Result<Vec<_>>>()?;
        let first = identities.first().ok_or(Error::InvalidKey)?;
        for op in self.0.values_mut() {
            if identities.iter().any(|id| Arc::ptr_eq(id, &op.instance)) {
                op.instance = first.clone();
            }
        }
        Ok(())
    }
}

impl Context {
    /// Reserve the serial owner already executing this turn before calling
    /// back into Scheme. This grants no access to the owner's other operations.
    pub fn from_owner(&self, alias: &str) -> Result<Self> {
        self.remaining()?;
        let key = self.allowed.get(alias).ok_or(Error::Denied)?;
        self.check_cycle(key)?;
        let mut child = self.clone();
        child.path.push(key.clone());
        Ok(child)
    }

    pub(super) fn check_cycle(&self, key: &str) -> Result<()> {
        let instance = &self.ops[key].instance;
        if self
            .path
            .iter()
            .any(|p| Arc::ptr_eq(instance, &self.ops[p].instance))
        {
            return Err(Error::Cycle);
        }
        if self.path.len() >= 8 {
            return Err(Error::Limit);
        }
        Ok(())
    }

    /// A unit covers one admitted dispatch or VM evaluation. Clones and
    /// descendants share this allowance. It cannot be reset on a child.
    pub fn with_budget(&self, units: usize) -> Result<Self> {
        self.remaining()?;
        if self.quota.is_some() || !(1..=MAX_UNITS).contains(&units) {
            return Err(Error::Limit);
        }
        let mut child = self.clone();
        child.quota = Some(Arc::new(AtomicUsize::new(units)));
        Ok(child)
    }

    pub(super) fn charge(&self) -> Result<()> {
        self.quota
            .as_ref()
            .ok_or(Error::Limit)?
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
            .map(|_| ())
            .map_err(|_| Error::Limit)
    }

    pub(super) async fn traced<T, F: Future<Output = Result<T>>>(
        &self,
        stage: &'static str,
        f: impl FnOnce(Self) -> F,
    ) -> Result<T> {
        let trace = self
            .trace
            .clone()
            .or_else(TraceContext::current)
            .map_or_else(TraceContext::root, |parent| parent.child());
        let mut child = self.clone();
        child.trace = Some(trace.clone());
        child
            .quota
            .get_or_insert_with(|| Arc::new(AtomicUsize::new(MAX_UNITS)));
        trace
            .scope(async move {
                let span = SpanGuard::current(SpanKind::Application, stage);
                let result = f(child).await;
                span.finish(if result.is_ok() {
                    SpanStatus::Ok
                } else {
                    SpanStatus::Error
                });
                result
            })
            .await
    }
}
