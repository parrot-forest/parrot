use super::*;

type Observer = dyn Fn(&ActorAttemptTicket) + Send + Sync;

/// Opt-in for a v2 endpoint. The cleanup limit is independent of the business
/// deadline. An observer may retain the ticket for a later scoped Lookup.
#[derive(Clone)]
pub struct ActorAttemptPolicy {
    cleanup: Duration,
    observer: Option<Arc<Observer>>,
    capacity: Arc<tokio::sync::Semaphore>,
}

impl ActorAttemptPolicy {
    pub fn new(cleanup: Duration) -> Result<Self, ActorAdapterError> {
        if cleanup.is_zero() || cleanup > Duration::from_secs(30) {
            return Err(ActorAdapterError::Request(
                "invalid cancellation wait".into(),
            ));
        }
        Ok(Self {
            cleanup,
            observer: None,
            capacity: Arc::new(tokio::sync::Semaphore::new(256)),
        })
    }

    /// Bound admitted calls including detached cancellation tasks. Set this
    /// before cloning the policy. The default is 256 across all its clones.
    pub fn with_max_inflight(mut self, limit: NonZeroUsize) -> Result<Self, ActorAdapterError> {
        if limit.get() > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(ActorAdapterError::Request("invalid attempt limit".into()));
        }
        self.capacity = Arc::new(tokio::sync::Semaphore::new(limit.get()));
        Ok(self)
    }

    /// Query the authenticated endpoint without dispatching another Start.
    /// A lost, stale or mismatched reply cannot attest to the business outcome.
    pub async fn lookup(
        &self,
        actor: &dyn ActorRef,
        ticket: &ActorAttemptTicket,
    ) -> ActorAttemptStatus {
        let started = Instant::now();
        let query = send(
            actor,
            ActorAttemptCommand::Lookup(ticket.clone()),
            self.cleanup,
        );
        match tokio::time::timeout(self.cleanup, query).await {
            Ok(Some(ActorAttemptReply::Status(id, status)))
                if &id == ticket && started.elapsed() < self.cleanup =>
            {
                status
            }
            _ => ActorAttemptStatus::Unknown,
        }
    }

    /// Called before Start. Do not block the executor or log ticket contents.
    pub fn on_prepared(
        mut self,
        observe: impl Fn(&ActorAttemptTicket) + Send + Sync + 'static,
    ) -> Self {
        self.observer = Some(Arc::new(observe));
        self
    }
}

async fn send(
    actor: &dyn ActorRef,
    command: ActorAttemptCommand,
    timeout: Duration,
) -> Option<ActorAttemptReply> {
    if timeout.is_zero() {
        return None;
    }
    let response = actor
        .send_with_timeout(Box::new(command), Some(timeout))
        .await
        .ok()?;
    response.downcast::<ActorAttemptReply>().ok().map(|r| *r)
}

struct Guard<'a> {
    actor: &'a dyn ActorRef,
    pending: Option<(ActorAttemptTicket, tokio::sync::OwnedSemaphorePermit)>,
    cleanup: Duration,
}

impl Guard<'_> {
    fn cancel(&mut self) -> Option<tokio::task::JoinHandle<ActorAttemptStatus>> {
        let (ticket, permit) = self.pending.take()?;
        let runtime = tokio::runtime::Handle::try_current().ok()?;
        let actor = self.actor.clone_boxed();
        let wait = self.cleanup;
        let started = Instant::now();
        Some(runtime.spawn(async move {
            let _permit = permit;
            use ActorAttemptStatus::*;
            let run = async {
                let mut command = ActorAttemptCommand::Cancel(ticket.clone());
                loop {
                    let remaining = wait.saturating_sub(started.elapsed());
                    match send(actor.as_ref(), command, remaining).await {
                        Some(ActorAttemptReply::Status(id, status)) if id == ticket => {
                            if status != Requested {
                                return status;
                            }
                        }
                        _ => return Unknown,
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    command = ActorAttemptCommand::Lookup(ticket.clone());
                }
            };
            match tokio::time::timeout(wait.saturating_sub(started.elapsed()), run).await {
                Ok(status) if started.elapsed() < wait => status,
                _ => Unknown,
            }
        }))
    }
}

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        drop(self.cancel());
    }
}

impl ActorNodeAdapter {
    /// Require a v2 server on the target path. No silent downgrade to v1.
    /// Incremental streams and durable tell journals have separate protocols.
    /// Use the same policy for endpoints that share one admission limit.
    ///
    /// ```rust
    /// use parrot_api::types::BoxedActorRef;
    /// use parrot_orchestration_parrot_adapter::{
    ///     ActorAdapterError, ActorAttemptPolicy, ActorNodeAdapter,
    /// };
    /// use std::{num::NonZeroUsize, time::Duration};
    ///
    /// fn endpoint(actor: BoxedActorRef) -> Result<ActorNodeAdapter, ActorAdapterError> {
    ///     let policy = ActorAttemptPolicy::new(Duration::from_millis(100))?
    ///         .with_max_inflight(NonZeroUsize::new(32).unwrap())?;
    ///     Ok(ActorNodeAdapter::new(actor)
    ///         .with_timeout(Duration::from_secs(2))
    ///         .with_confirmed_cancellation(policy))
    /// }
    /// ```
    pub fn with_confirmed_cancellation(mut self, policy: ActorAttemptPolicy) -> Self {
        self.attempt_policy = Some(policy);
        self
    }

    pub(crate) async fn run_attempt(
        &self,
        policy: &ActorAttemptPolicy,
        request: ActorNodeRequest,
        limit: CallDeadline,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        use ActorAttemptCommand::*;
        use ActorAttemptReply::*;
        use ActorAttemptStatus::*;
        let actor = self.actor.as_ref();
        let permit = policy
            .capacity
            .clone()
            .try_acquire_owned()
            .map_err(|_| NodeError::Failed("actor attempt client capacity exhausted".into()))?;
        let operation_id = request.operation_id.clone();
        let id = ActorAttemptId::for_request(&request)
            .map_err(|e| NodeError::NonRetryable(e.to_string()))?;
        let Some(left) = limit.remaining() else {
            return Err(NodeError::NonRetryable(
                "confirmed cancellation requires a deadline".into(),
            ));
        };
        let prepared = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(NodeError::Cancelled),
            r = limit.wait(send(actor,Prepare(id.clone()),left)) => r.flatten(),
        };
        let ticket = match prepared {
            Some(Prepared(ticket)) if ticket.id == id => ticket,
            Some(Busy) => return Err(NodeError::Failed("actor attempt capacity exhausted".into())),
            _ => {
                return Err(NodeError::NonRetryable(
                    "actor attempt v2 unavailable or admission denied".into(),
                ))
            }
        };
        let mut guard = Guard {
            actor,
            pending: Some((ticket.clone(), permit)),
            cleanup: policy.cleanup,
        };
        if let Some(observer) = &policy.observer {
            observer(&ticket);
        }
        let command = Start(ticket.clone(), Box::new(request));
        // Some local ActorRefs execute the handler inside the send future.
        // Keep polling an admitted Start during cancellation, but never make
        // the first dispatch from the cleanup path.
        let start = async {
            if cancellation.is_cancelled() {
                return None;
            }
            limit
                .wait(send(actor, command, limit.remaining().unwrap_or_default()))
                .await
                .flatten()
        };
        tokio::pin!(start);
        let response = tokio::select! {
            biased;
            _ = cancellation.cancelled() => {
                let status = match guard.cancel() {
                    Some(mut confirmation) => tokio::select! {
                        result = &mut confirmation => result.unwrap_or(Unknown),
                        _ = &mut start => confirmation.await.unwrap_or(Unknown),
                    },
                    None => Unknown,
                };
                Some(Status(ticket.clone(),status))
            },
            r = &mut start => r,
        };
        let status = match response {
            Some(Completed(received, reply)) if received == ticket => {
                guard.pending = None;
                return Ok(NodeOutcome::Completed {
                    output: if self.mode == ActorCallMode::Tell {
                        OrchestrationValue::Null
                    } else {
                        reply.output
                    },
                    state_patch: None,
                });
            }
            Some(Status(received, status)) if received == ticket => {
                guard.pending = None;
                status
            }
            _ => match guard.cancel() {
                Some(task) => task.await.unwrap_or(Unknown),
                None => Unknown,
            },
        };
        if cancellation.is_cancelled() && matches!(status, NotStarted | Stopped { effects: false })
        {
            return Err(NodeError::Cancelled);
        }
        Ok(NodeOutcome::Unknown {
            operation_id,
            reason: format!("actor attempt requires reconciliation ({status:?})"),
        })
    }
}
