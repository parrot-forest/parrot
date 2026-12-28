use super::*;
use parrot::{
    actix::{ActixActor, ActixContext},
    thread::ThreadContext,
};
use parrot_api::{
    actor::{ActixEngineExt, Actor, ActorState, EmptyConfig},
    errors::ActorError,
    types::{ActorResult, BoxedFuture, BoxedMessage},
};

impl RunActor {
    pub(super) async fn with_usage<F: std::future::Future>(
        usage: Option<RunUsage>,
        run: F,
    ) -> F::Output {
        match usage {
            Some(meter) => meter.scope(run).await,
            None => run.await,
        }
    }

    async fn refresh(&mut self) {
        if self.worker.as_ref().is_some_and(|task| task.is_finished()) {
            let result = self
                .worker
                .take()
                .unwrap()
                .await
                .map_err(|err| RuntimeError::Actor(err.to_string()))
                .and_then(|r| r);
            if self.status == RunStatus::Cancelled {
                return;
            }
            match result {
                Ok(result) => {
                    self.state = Some(result.state);
                    self.status = RunStatus::Completed;
                }
                Err(RuntimeError::ApprovalRequired) => {
                    self.status = RunStatus::Paused;
                    if let Some(store) = &self.runner.journal {
                        if let Ok(run) = store.restore(&self.run_id).await {
                            self.state = Some(run.checkpoint.state);
                        }
                    }
                }
                Err(e) => {
                    self.last_error = Some(e.to_string());
                    self.status = if matches!(e, RuntimeError::Cancelled(_)) {
                        RunStatus::Cancelled
                    } else {
                        RunStatus::Failed
                    };
                }
            }
        }
    }

    pub(super) async fn dispatch(
        &mut self,
        command: RunCommand,
    ) -> Result<RunInspection, RuntimeError> {
        self.refresh().await;
        match command {
            RunCommand::Start { input } if self.status == RunStatus::Created => {
                self.usage = self.usage.take().or_else(RunUsage::current);
                self.status = RunStatus::Running;
                let (id, runner, flag) = (
                    self.run_id.clone(),
                    self.runner.clone(),
                    self.cancellation.clone(),
                );
                self.worker = Some(tokio::spawn(Self::with_usage(
                    self.usage.clone(),
                    async move {
                        let result = runner.run_with_cancel(id.clone(), input, &flag).await;
                        if let (Err(e), Some(bus)) = (&result, &runner.bus) {
                            if matches!(e, RuntimeError::ApprovalRequired) {
                                return result;
                            }
                            let _ = bus.publish(AgentEvent::RunFailed {
                                event_id: format!("{id}:failed"),
                                run_id: id,
                                error: e.to_string(),
                            });
                        }
                        result
                    },
                )));
            }
            RunCommand::Pause { reason } if self.status == RunStatus::Running => self.pause(reason),
            RunCommand::Resume { input: None }
                if self.status == RunStatus::Paused && self.worker.is_some() =>
            {
                self.resume()
            }
            RunCommand::Approve { operator }
                if self.status == RunStatus::Paused
                    && self.worker.is_none()
                    && !operator.trim().is_empty() =>
            {
                let store = self
                    .runner
                    .journal
                    .clone()
                    .ok_or_else(|| RuntimeError::Actor("missing journal".into()))?;
                let mut run = store.restore(&self.run_id).await?;
                if run.graph != *self.runner.graph {
                    return Err(RuntimeError::InvalidInput("graph mismatch".into()));
                }
                run.transition(
                    parrot_agent_durable::JournalStatus::Ready,
                    &format!("approved by {operator}"),
                )?;
                store.commit(&mut run).await?;
                self.resume();
                let runner = self.runner.clone();
                let flag = self.cancellation.clone();
                self.worker = Some(tokio::spawn(Self::with_usage(
                    self.usage.clone().or_else(RunUsage::current),
                    async move { runner.run_journal(&mut run, store.as_ref(), &flag).await },
                )));
            }
            RunCommand::Cancel { reason }
                if matches!(self.status, RunStatus::Paused | RunStatus::Running) =>
            {
                if let Some(store) = &self.runner.journal {
                    if let Ok(mut run) = store.restore(&self.run_id).await {
                        run.transition(parrot_agent_durable::JournalStatus::Cancelled, &reason)?;
                        store.commit(&mut run).await?;
                    }
                }
                self.cancel(reason)
            }
            RunCommand::Inspect => (),
            _ => {
                return Err(RuntimeError::Actor(format!(
                    "invalid command in {:?}",
                    self.status
                )))
            }
        }
        Ok(self.inspect())
    }
    fn receive(&mut self, message: BoxedMessage) -> BoxedFuture<'_, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let command = message
                .downcast::<RunCommand>()
                .map_err(|_| ActorError::MessageHandlingError("expected RunCommand".into()))?;
            let response = self
                .dispatch(*command)
                .await
                .map_err(|e| ActorError::MessageHandlingError(e.to_string()))?;
            Ok(Box::new(response) as BoxedMessage)
        })
    }
}

impl Drop for RunActor {
    fn drop(&mut self) {
        if let Some(task) = self.worker.take() {
            self.cancellation.cancel();
            task.abort();
        }
    }
}

impl Actor for RunActor {
    type Config = EmptyConfig;
    type Context = ThreadContext<Self>;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn use_async_handler(&self) -> bool {
        true
    }
    fn receive_message<'a>(
        &'a mut self,
        message: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        self.receive(message)
    }
}

pub struct ActixRunActor(pub RunActor);
impl ActixEngineExt for ActixRunActor {}
impl Actor for ActixRunActor {
    type Config = EmptyConfig;
    type Context = ActixContext<ActixActor<Self>>;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn use_async_handler(&self) -> bool {
        true
    }
    fn receive_message<'a>(
        &'a mut self,
        message: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        self.0.receive(message)
    }
}
