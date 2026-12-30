use super::{now_unix_ms, ActorNodeAdapter, ActorNodeRequest, NodeContext, NodeSpec};
use parrot_orchestration_core::BudgetSnapshot;
use std::{future::Future, time::Duration};
use tokio::time::Instant;

/// One clock for admission, delivery and consumption. The wire deadline
/// also bounds local work, but clock rollback cannot grant extra time.
#[derive(Clone, Copy)]
pub(super) struct CallDeadline {
    started: Instant,
    timeout: Option<Duration>,
    pub(super) unix_ms: Option<u64>,
}

impl CallDeadline {
    fn budget_remaining(budget: &BudgetSnapshot) -> Option<Duration> {
        // Legacy standalone executors omit the whole snapshot. An explicitly
        // configured zero limit (including BudgetSnapshot::new(_, 0)) is final.
        (budget != &BudgetSnapshot::default()).then(|| {
            Duration::from_millis(
                budget
                    .max_wall_time_ms
                    .saturating_sub(budget.consumed_wall_time_ms),
            )
        })
    }

    pub(super) fn new(adapter: &ActorNodeAdapter, node: &NodeSpec, ctx: &NodeContext) -> Self {
        let started = Instant::now();
        let now = now_unix_ms();
        let timeout = [
            adapter.timeout,
            node.timeout_ms.map(Duration::from_millis),
            adapter
                .tell_journal
                .as_ref()
                .map(|_| Duration::from_secs(30)),
            ctx.deadline_unix_ms
                .map(|d| Duration::from_millis(d.saturating_sub(now))),
        ]
        .into_iter()
        .flatten()
        .min()
        .or_else(|| {
            adapter
                .incremental
                .as_ref()
                .map(|_| Duration::from_secs(30))
        })
        .into_iter()
        .chain(Self::budget_remaining(&ctx.budget))
        .min();
        let unix_ms = timeout
            .map(|limit| now.saturating_add(u64::try_from(limit.as_millis()).unwrap_or(u64::MAX)));
        Self {
            started,
            timeout,
            unix_ms,
        }
    }

    pub(super) fn stream_open(request: &ActorNodeRequest, lifetime: Duration) -> Self {
        let started = Instant::now();
        let now = now_unix_ms();
        let wire = request
            .deadline_unix_ms
            .unwrap_or_default()
            .saturating_sub(now);
        let timeout = Duration::from_millis(wire)
            .min(lifetime)
            .min(Self::budget_remaining(&request.budget).unwrap_or(Duration::MAX));
        Self {
            started,
            timeout: Some(timeout),
            // The wire bound already fits in u64 milliseconds.
            unix_ms: Some(now.saturating_add(timeout.as_millis() as u64)),
        }
    }

    pub(super) fn remaining(self) -> Option<Duration> {
        self.timeout.zip(self.unix_ms).map(|(timeout, end)| {
            timeout
                .saturating_sub(self.started.elapsed())
                .min(Duration::from_millis(end.saturating_sub(now_unix_ms())))
        })
    }

    pub(super) fn expired(self) -> bool {
        self.remaining().is_some_and(|left| left.is_zero())
    }

    pub(super) async fn wait<F: Future>(self, work: F) -> Option<F::Output> {
        let Some(left) = self.remaining() else {
            return Some(work.await);
        };
        if left.is_zero() {
            return None;
        }
        // Tokio can return Ready after the timer expires in a long poll.
        let result = tokio::time::timeout(left, work).await.ok()?;
        (!self.expired()).then_some(result)
    }
}
