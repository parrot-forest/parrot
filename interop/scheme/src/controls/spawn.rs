// SPDX-License-Identifier: AGPL-3.0-only
use super::{ActorControls, Mask, Target};
use crate::{
    ActorHostBackend, DEFAULT_DATUM_TYPE_KEY, Datum, Error, Result, SchemeActor, SchemeActorConfig,
    Status, datum_to_envelope, envelope_to_datum,
};
use parrot_api::{
    actor::{Actor, ActorState},
    address::stop_for_owned_cleanup,
    context::ActorContext,
    engine::{AsyncEngineRuntime, SpawnOptions},
    errors::ActorError,
    types::{ActorResult, BoxedFuture, BoxedMessage},
};
use std::{
    any::Any,
    sync::{Arc, Weak},
};
use tokio::sync::Mutex;

pub(super) struct Child {
    name: String,
    source: Arc<str>,
    engine: Weak<dyn AsyncEngineRuntime>,
    config: SchemeActorConfig,
    backend: Arc<dyn ActorHostBackend>,
    rights: Mask,
    instance: Mutex<Option<Target>>,
}
impl Child {
    pub(super) fn target(&self, mask: Mask) -> Result<Target> {
        if !self.rights.contains(mask) {
            return Err(Error::Denied);
        }
        self.instance
            .try_lock()
            .map_err(|_| Error::Busy)?
            .clone()
            .ok_or(Error::Denied)
    }
    pub(super) async fn shutdown(&self) -> Result<()> {
        let instance = self.instance.lock().await.clone();
        if let Some(actor) = instance {
            stop_for_owned_cleanup(actor.as_ref())
                .await
                .map_err(Error::Actor)?;
        }
        Ok(())
    }
}

impl ActorControls {
    /// Authorize a single creation of a known script at config.path. Retain
    /// the runtime externally. Give the child an independent backend and VM
    /// capability set. Rights describe the parent's access to the child.
    pub fn grant_spawn(
        &mut self,
        name: impl Into<String>,
        source: impl Into<Arc<str>>,
        engine: Arc<dyn AsyncEngineRuntime>,
        config: SchemeActorConfig,
        backend: Arc<dyn ActorHostBackend>,
        rights: Mask,
    ) -> Result<()> {
        let name = name.into();
        let source = source.into();
        if name.is_empty()
            || config.path == self.owner
            || !config.path.starts_with('/')
            || SpawnOptions::at(&config.path).validate().is_err()
        {
            return Err(Error::InvalidKey);
        }
        if self.targets.contains_key(&config.path)
            || self.children.contains_key(&config.path)
            || self.children.values().any(|c| c.name == name)
        {
            return Err(Error::Duplicate);
        }
        self.children.insert(
            config.path.clone(),
            Child {
                name,
                source,
                engine: Arc::downgrade(&engine),
                config,
                backend,
                rights,
                instance: Mutex::new(None),
            },
        );
        Ok(())
    }
    pub(super) async fn spawn(&self, name: &str, source: &str) -> Result<Datum> {
        if self.children.is_empty() {
            return Err(Error::Unsupported);
        }
        let child = self
            .children
            .values()
            .find(|c| c.name == name)
            .ok_or(Error::Denied)?;
        if source != child.source.as_ref() {
            return Err(Error::Denied);
        }
        let mut instance = child.instance.try_lock().map_err(|_| Error::Busy)?;
        if self.stop.is_cancelled() {
            return Err(Error::Revoked);
        }
        if instance.is_some() {
            return Err(Error::Duplicate);
        }
        let engine = child.engine.upgrade().ok_or(Error::Revoked)?;
        let actor = Resident {
            config: child.config.clone(),
            source: child.source.clone(),
            backend: child.backend.clone(),
            vm: Mutex::new(None),
        };
        let reference = engine
            .spawn(
                Box::new(actor),
                Box::new(()),
                SpawnOptions::at(&child.config.path),
            )
            .await
            .map_err(|e| Error::Component(e.to_string()))?;
        *instance = Some(Arc::from(reference));
        if self.stop.is_cancelled() {
            return Err(Error::Revoked);
        }
        Ok(Datum::String(child.config.path.clone()))
    }
}

struct Resident {
    config: SchemeActorConfig,
    source: Arc<str>,
    backend: Arc<dyn ActorHostBackend>,
    vm: Mutex<Option<SchemeActor>>,
}
fn failed(err: Error) -> ActorError {
    ActorError::MessageHandlingError(err.to_string())
}
impl Actor for Resident {
    type Config = Box<dyn Any + Send>;
    type Context = dyn ActorContext;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn init<'a>(&'a mut self, _: &'a mut Self::Context) -> BoxedFuture<'a, ActorResult<()>> {
        Box::pin(async move {
            let vm = SchemeActor::start(
                self.config.clone(),
                self.backend.clone(),
                &self.config.path,
                &self.source,
            )
            .await
            .map_err(failed)?;
            *self.vm.get_mut() = Some(vm);
            Ok(())
        })
    }
    fn receive_message<'a>(
        &'a mut self,
        msg: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let body = envelope_to_datum(
                msg.downcast_ref()
                    .ok_or_else(|| failed(Error::InvalidValue))?,
            )
            .map_err(failed)?;
            let reply = self
                .vm
                .get_mut()
                .as_mut()
                .ok_or(ActorError::Stopped)?
                .deliver(body)
                .await
                .map_err(failed)?;
            Ok(
                Box::new(datum_to_envelope(DEFAULT_DATUM_TYPE_KEY, &reply).map_err(failed)?)
                    as BoxedMessage,
            )
        })
    }
    fn before_stop<'a>(&'a mut self, _: &'a mut Self::Context) -> BoxedFuture<'a, ActorResult<()>> {
        Box::pin(async move {
            if let Some(vm) = self.vm.get_mut().as_mut() {
                let result = vm.stop().await;
                if result.status != Status::Stopped {
                    return Err(ActorError::MessageHandlingError(
                        "Scheme child failed to retire".into(),
                    ));
                }
            }
            Ok(())
        })
    }
}
