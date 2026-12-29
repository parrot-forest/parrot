//! Bridge the VM-neutral runtime to Parrot's poll-scoped tracing implementation.
use futures::future::BoxFuture;
use parrot_api::trace::{SpanGuard, SpanKind, SpanStatus, TraceContext};
use parrot_orchestration_runtime::observation::{self, Completion, Observer, Outcome};
use std::{future::Future, sync::Arc};

struct Context(TraceContext);
struct Guard(SpanGuard);

impl Observer for Context {
    fn child(&self, operation: &'static str) -> (Arc<dyn Observer>, Box<dyn Completion>) {
        let child = self.0.child();
        let guard = child.in_scope(|| SpanGuard::current(SpanKind::Application, operation));
        (Arc::new(Self(child)), Box::new(Guard(guard)))
    }

    fn scope<'a>(&self, work: BoxFuture<'a, ()>) -> BoxFuture<'a, ()> {
        let context = self.0.clone();
        Box::pin(async move { context.scope(work).await })
    }
}

impl Completion for Guard {
    fn finish(self: Box<Self>, outcome: Outcome) {
        self.0.finish(match outcome {
            Outcome::Completed | Outcome::Waiting => SpanStatus::Ok,
            Outcome::Cancelled => SpanStatus::Cancelled,
            Outcome::Unknown | Outcome::Failed | Outcome::Retry => SpanStatus::Error,
        });
    }
}

/// Attach one request to a Parrot trace. Pass a fresh recorder/exporter root
/// or an authenticated remote parent. Only child operations consume span IDs.
/// Do not attach private business values as operation names.
pub async fn trace_execution<F: Future + Send>(parent: TraceContext, work: F) -> F::Output
where
    F::Output: Send,
{
    observation::scoped(Arc::new(Context(parent)), work).await
}
