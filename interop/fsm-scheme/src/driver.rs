// SPDX-License-Identifier: AGPL-3.0-only
use crate::{
    PendingFsmWork, SchemeFsmHost,
    host_lib::{WorkSender, build_library_inner},
};
use parrot_fsm_core::prelude::FsmError;
use parrot_scheme::{Datum, EngineSecurityPolicy, build_shared_template};
use parrot_scheme_rust::{Error, ErrorKind, PendingState, RunState, Vm};
use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    time::Instant,
};
use tokio::sync::{OwnedSemaphorePermit, mpsc};

#[derive(Debug)]
pub enum SchemeAsyncError {
    Busy,
    Deadline,
    /// A dispatched operation may have committed. Reconcile before retrying.
    OutcomeUnknown,
    Evaluation(FsmError),
}

impl fmt::Display for SchemeAsyncError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Busy => f.write_str("FSM Scheme host busy"),
            Self::Deadline => f.write_str("FSM Scheme deadline expired"),
            Self::OutcomeUnknown => f.write_str("FSM operation outcome unknown"),
            Self::Evaluation(err) => err.fmt(f),
        }
    }
}
impl std::error::Error for SchemeAsyncError {}

fn vm_error(err: Error) -> SchemeAsyncError {
    SchemeAsyncError::Evaluation(FsmError::InvalidArgument(format!(
        "Scheme evaluation: {err:?}"
    )))
}

const QUEUED: u8 = 0;
const STARTED: u8 = 1;
const CANCELLED: u8 = 2;

struct Dispatch(Arc<AtomicU8>);

impl Dispatch {
    fn cancel(&self) -> SchemeAsyncError {
        match self
            .0
            .compare_exchange(QUEUED, CANCELLED, Ordering::AcqRel, Ordering::Acquire)
        {
            Err(STARTED) => SchemeAsyncError::OutcomeUnknown,
            _ => SchemeAsyncError::Deadline,
        }
    }
}

impl Drop for Dispatch {
    fn drop(&mut self) {
        self.cancel();
    }
}

struct Session(Vm);
impl Drop for Session {
    fn drop(&mut self) {
        let _ = self.0.close_interaction();
    }
}

async fn dispatch(
    pending: PendingFsmWork,
    deadline: Instant,
    slot: Arc<OwnedSemaphorePermit>,
) -> Result<(), SchemeAsyncError> {
    let PendingFsmWork::Op { token, task } = pending;
    let permit = Dispatch(Arc::new(AtomicU8::new(QUEUED)));
    let gate = permit.0.clone();
    let ticket = token.clone();
    let mut worker = tokio::task::spawn_blocking(move || {
        let _slot = slot;
        if Instant::now() >= deadline
            || ticket.remaining().is_zero()
            || ticket.is_retired()
            || ticket.state() != PendingState::Pending
            || gate
                .compare_exchange(QUEUED, STARTED, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            return None;
        }
        Some(task())
    });
    let outcome = match tokio::time::timeout_at(deadline.into(), &mut worker).await {
        Err(_) => {
            let error = permit.cancel();
            worker.abort();
            return Err(error);
        }
        Ok(Err(_)) => return Err(SchemeAsyncError::OutcomeUnknown),
        Ok(Ok(None)) => return Err(SchemeAsyncError::Deadline),
        Ok(Ok(Some(outcome))) => outcome,
    };
    if Instant::now() >= deadline {
        return Err(SchemeAsyncError::OutcomeUnknown);
    }
    let accepted = match outcome {
        Ok(value) => token
            .succeed(vec![value])
            .map_err(|_| SchemeAsyncError::OutcomeUnknown)?,
        Err(error) => token.fail(Error::new(ErrorKind::Host, error)),
    };
    if !accepted {
        return Err(SchemeAsyncError::OutcomeUnknown);
    }
    Ok(())
}

impl SchemeFsmHost {
    /// One absolute deadline covers template creation, VM slices, blocking queue and replies.
    /// Only one native operation can be pending per suspended VM. Dropping this future
    /// cancels queued work, but cannot undo an operation already in progress.
    pub async fn eval_program_until(
        &self,
        source: &str,
        deadline: Instant,
    ) -> Result<Datum, SchemeAsyncError> {
        if Instant::now() >= deadline {
            return Err(SchemeAsyncError::Deadline);
        }
        let slot = Arc::new(
            self.async_slots
                .clone()
                .try_acquire_owned()
                .map_err(|_| SchemeAsyncError::Busy)?,
        );
        let (tx, mut rx) = mpsc::channel(1);
        let mut security = EngineSecurityPolicy::trusted_host();
        security.allow_filesystem = false;
        let lib = build_library_inner(self.host_context().clone(), Some(WorkSender::Driver(tx)))
            .map_err(vm_error)?;
        let template = build_shared_template(security, &[lib])
            .map_err(|e| SchemeAsyncError::Evaluation(FsmError::Internal(e.to_string())))?;
        if Instant::now() >= deadline {
            return Err(SchemeAsyncError::Deadline);
        }
        let mut session =
            Session(Vm::from_template(&template, self.limits.clone()).map_err(vm_error)?);
        let vm = &mut session.0;
        vm.start_named("fsm-host.ss", source).map_err(vm_error)?;
        let mut dispatched = false;
        loop {
            let expired = if dispatched {
                SchemeAsyncError::OutcomeUnknown
            } else {
                SchemeAsyncError::Deadline
            };
            if Instant::now() >= deadline {
                return Err(expired);
            }
            match vm.run_slice(512).map_err(vm_error)? {
                RunState::Yielded => tokio::task::yield_now().await,
                RunState::Waiting { .. } => {
                    let pending = rx.try_recv().map_err(|_| {
                        SchemeAsyncError::Evaluation(FsmError::Internal(
                            "missing pending FSM operation".into(),
                        ))
                    })?;
                    let PendingFsmWork::Op { token, .. } = &pending;
                    let until = Instant::now()
                        .checked_add(token.remaining())
                        .unwrap_or(deadline)
                        .min(deadline);
                    if Instant::now() >= until {
                        return Err(expired);
                    }
                    match dispatch(pending, until, slot.clone()).await {
                        Err(SchemeAsyncError::Deadline) => return Err(expired),
                        other => other?,
                    }
                    dispatched = true;
                }
                RunState::Complete(result) => {
                    let answer = match result.objects.last() {
                        Some(last) => vm.export_value(last).map_err(vm_error)?,
                        None => Datum::Boolean(true),
                    };
                    if Instant::now() >= deadline {
                        return Err(expired);
                    }
                    return Ok(answer);
                }
            }
        }
    }
}
