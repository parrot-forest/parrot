//! Optional, task-scoped observation. Business values never cross this boundary.
use super::*;
use futures::future::BoxFuture;
use std::future::Future;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Completed,
    Failed,
    Cancelled,
    Waiting,
    Unknown,
    Retry,
}

impl Outcome {
    pub(crate) fn runtime<T>(result: &Result<T, RuntimeError>) -> Self {
        match result {
            Ok(_) => Self::Completed,
            Err(RuntimeError::Unknown { .. }) => Self::Unknown,
            Err(RuntimeError::Cancelled(_)) => Self::Cancelled,
            Err(
                RuntimeError::Waiting { .. }
                | RuntimeError::Suspended { .. }
                | RuntimeError::Paused(_),
            ) => Self::Waiting,
            Err(_) => Self::Failed,
        }
    }

    pub(crate) fn attempt(result: &Result<Attempt, RuntimeError>) -> Self {
        match result {
            Err(_) => Self::runtime(result),
            Ok(Attempt::Continue(_)) => Self::Retry,
            Ok(Attempt::Break(value)) => Self::node(value),
        }
    }

    pub fn node(value: &NodeOutcome) -> Self {
        match value {
            NodeOutcome::Completed { .. } => Self::Completed,
            NodeOutcome::Waiting(_) | NodeOutcome::Suspended(_) => Self::Waiting,
            NodeOutcome::Cancelled => Self::Cancelled,
            NodeOutcome::Unknown { .. } => Self::Unknown,
            NodeOutcome::Failed(_) => Self::Failed,
        }
    }
}

/// Only static, low-cardinality operation names are allowed. Never pass payloads.
pub trait Observer: Send + Sync {
    fn child(&self, operation: &'static str) -> (Arc<dyn Observer>, Box<dyn Completion>);
    /// Trusted adapters must poll the supplied operation to completion in its
    /// causal context, restoring that context at every suspension and drop.
    fn scope<'a>(&self, work: BoxFuture<'a, ()>) -> BoxFuture<'a, ()>;
}

/// A dropped unfinished completion indicates cancellation or unwinding.
pub trait Completion: Send {
    fn finish(self: Box<Self>, outcome: Outcome);
}

tokio_orchestration::task_local! {
    static ACTIVE: Arc<dyn Observer>;
}

/// Install an observer only for this future. A root must be fresh per request.
pub async fn scoped<F: Future + Send>(observer: Arc<dyn Observer>, future: F) -> F::Output
where
    F::Output: Send,
{
    let mut output = None;
    let mut pending = std::pin::pin!(future);
    let work = ACTIVE.scope(observer.clone(), async {
        output = Some(pending.as_mut().await);
    });
    observer.scope(Box::pin(work)).await;
    // A misconfigured observer cannot suppress a request or cause a second
    // dispatch. Continue polling the exact same future without observation.
    match output {
        Some(value) => value,
        None => pending.await,
    }
}

/// Carry observation across an explicit task boundary. Capture before spawning.
pub fn capture<F: Future + Send>(future: F) -> impl Future<Output = F::Output> + Send
where
    F::Output: Send,
{
    let inherited = ACTIVE.try_with(Arc::clone).ok();
    let meter = metrics::Metrics::current();
    async move {
        let task = async move {
            match inherited {
                Some(observer) => scoped(observer, future).await,
                None => future.await,
            }
        };
        match meter {
            Some(metrics) => metrics.scope(task).await,
            None => task.await,
        }
    }
}

/// Measure the actual lifetime, including errors, retries and interrupted futures.
pub async fn observe<F: Future + Send>(
    name: &'static str,
    work: F,
    classify: impl FnOnce(&F::Output) -> Outcome + Send,
) -> F::Output
where
    F::Output: Send,
{
    let timing = metrics::Timing::start(name);
    let (output, guard) = match ACTIVE.try_with(|o| o.child(name)) {
        Ok((observer, guard)) => (scoped(observer, work).await, Some(guard)),
        Err(_) => (work.await, None),
    };
    if guard.is_some() || timing.is_some() {
        let outcome = classify(&output);
        if let Some(timing) = timing {
            timing.finish(outcome)
        }
        if let Some(guard) = guard {
            guard.finish(outcome)
        }
    }
    output
}
