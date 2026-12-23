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
                self.status = RunStatus::Running;
                let (id, runner, flag) = (
                    self.run_id.clone(),
                    self.runner.clone(),
                    self.cancellation.clone(),
                );
                self.worker = Some(tokio::spawn(async move {
                    let result = runner.run_with_cancel(id.clone(), input, &flag).await;
                    if let (Err(e), Some(bus)) = (&result, &runner.bus) {
                        let _ = bus.publish(AgentEvent::RunFailed {
                            event_id: format!("{id}:failed"),
                            run_id: id,
                            error: e.to_string(),
                        });
                    }
                    result
                }));
            }
            RunCommand::Pause { reason } if self.status == RunStatus::Running => self.pause(reason),
            RunCommand::Resume { input: None } if self.status == RunStatus::Paused => self.resume(),
            RunCommand::Cancel { reason }
                if matches!(self.status, RunStatus::Paused | RunStatus::Running) =>
            {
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
