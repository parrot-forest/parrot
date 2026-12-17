//! Optional in-process Scheme host. Only register trusted code.
//! Every invocation gets a fresh VM and a closed set of capabilities.
mod runtime;
mod value;

use parrot_api::{
    typed::{ParrotMsgVariant, ParrotTypedDispatch},
    typed_channel::TypedActorRef,
};
pub use parrot_scheme_rust::{Datum, Number};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::watch;

#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    InvalidKey,
    Duplicate,
    Denied,
    InvalidValue,
    Limit,
    Cycle,
    Revoked,
    Deadline,
    /// Work has already been dispatched. Do not automatically retry writes.
    OutcomeUnknown,
    Actor(parrot_api::errors::ActorError),
    Scheme(parrot_scheme_rust::Error),
    Component(String),
}

impl From<parrot_scheme_rust::Error> for Error {
    fn from(e: parrot_scheme_rust::Error) -> Self {
        Self::Scheme(e)
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Call,
    Ask,
    Tell,
}

type Reply = Pin<Box<dyn Future<Output = Result<Datum>> + Send>>;
type Handler = dyn Fn(Context, Datum) -> Reply + Send + Sync;

struct Operation {
    mode: Mode,
    handler: Arc<Handler>,
}

/// Keys are namespaced and versioned, e.g. "units.to-f/v1".
#[derive(Default)]
pub struct Registry(BTreeMap<String, Operation>);

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    fn bind(&mut self, key: &str, mode: Mode, handler: Arc<Handler>) -> Result<()> {
        let (name, version) = key.split_once("/v").ok_or(Error::InvalidKey)?;
        if key.len() > 128
            || !name.contains('.')
            || name.split('.').any(|part| {
                part.is_empty()
                    || !part
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            })
            || version.starts_with('0')
            || !version.bytes().all(|b| b.is_ascii_digit())
            || version.parse::<u32>().is_err()
        {
            return Err(Error::InvalidKey);
        }
        if self.0.contains_key(key) {
            return Err(Error::Duplicate);
        }
        self.0.insert(key.to_owned(), Operation { mode, handler });
        Ok(())
    }

    /// Short nonblocking functions only. Use an isolated pool for blocking code.
    pub fn function(
        &mut self,
        key: &str,
        f: impl Fn(Datum) -> Result<Datum> + Send + Sync + 'static,
    ) -> Result<()> {
        self.service(key, move |_, value| std::future::ready(f(value)))
    }

    /// A service can re-enter Scheme using its restricted child context.
    pub fn service<F, Fut>(&mut self, key: &str, f: F) -> Result<()>
    where
        F: Fn(Context, Datum) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Datum>> + Send + 'static,
    {
        self.bind(
            key,
            Mode::Call,
            Arc::new(move |ctx, value| Box::pin(f(ctx, value))),
        )
    }

    pub fn ask<A, M>(
        &mut self,
        key: &str,
        target: TypedActorRef<A, M>,
        decode: fn(Datum) -> Result<M>,
        encode: fn(M::Result) -> Result<Datum>,
    ) -> Result<()>
    where
        A: ParrotTypedDispatch,
        M: ParrotMsgVariant<A>,
    {
        self.bind(
            key,
            Mode::Ask,
            Arc::new(move |ctx, value| {
                let target = target.clone();
                Box::pin(async move {
                    let msg = decode(value)?;
                    let wait = ctx.remaining()?;
                    let reply = target
                        .ask_with_timeout(msg, wait)
                        .await
                        .map_err(Error::Actor)?;
                    encode(reply)
                })
            }),
        )
    }

    /// Returns Scheme #t on admission, not on completion.
    pub fn tell<A, M>(
        &mut self,
        key: &str,
        target: TypedActorRef<A, M>,
        decode: fn(Datum) -> Result<M>,
    ) -> Result<()>
    where
        A: ParrotTypedDispatch,
        M: ParrotMsgVariant<A>,
    {
        self.bind(
            key,
            Mode::Tell,
            Arc::new(move |ctx, value| {
                let target = target.clone();
                Box::pin(async move {
                    let msg = decode(value)?;
                    ctx.remaining()?;
                    target.tell(msg).await.map_err(Error::Actor)?;
                    Ok(Datum::Boolean(true))
                })
            }),
        )
    }

    /// A host owns a generation. Shutdown invalidates all contexts issued by it.
    pub fn build(self) -> Host {
        Host {
            ops: Arc::new(self.0),
            closed: watch::channel(false).0,
        }
    }
}

pub struct Host {
    ops: Arc<BTreeMap<String, Operation>>,
    closed: watch::Sender<bool>,
}

impl Host {
    pub fn scope(&self, keys: &[&str], deadline: Instant) -> Result<Context> {
        let ctx = Context {
            ops: self.ops.clone(),
            closed: self.closed.subscribe(),
            deadline,
            allowed: keys.iter().map(|k| k.to_string()).collect(),
            path: vec![],
        };
        ctx.remaining()?;
        if keys.iter().any(|k| !self.ops.contains_key(*k)) {
            return Err(Error::Denied);
        }
        Ok(ctx)
    }

    pub fn close(&self) {
        self.closed.send_replace(true);
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        self.close();
    }
}

#[derive(Clone)]
pub struct Context {
    ops: Arc<BTreeMap<String, Operation>>,
    closed: watch::Receiver<bool>,
    allowed: BTreeSet<String>,
    path: Vec<String>,
    deadline: Instant,
}

impl Context {
    pub fn remaining(&self) -> Result<Duration> {
        if *self.closed.borrow() {
            return Err(Error::Revoked);
        }
        self.deadline
            .checked_duration_since(Instant::now())
            .filter(|d| !d.is_zero())
            .ok_or(Error::Deadline)
    }

    /// Subsets only. No authority can be acquired by guessing a target name.
    pub fn restrict(&self, keys: &[&str]) -> Result<Self> {
        self.remaining()?;
        let mut ctx = self.clone();
        ctx.allowed = keys.iter().map(|k| k.to_string()).collect();
        if !ctx.allowed.is_subset(&self.allowed) {
            return Err(Error::Denied);
        }
        Ok(ctx)
    }

    async fn dispatch(&self, mode: Mode, key: String, value: Datum) -> Result<Datum> {
        self.remaining()?;
        if !self.allowed.contains(&key) {
            return Err(Error::Denied);
        }
        let op = self
            .ops
            .get(&key)
            .filter(|op| op.mode == mode)
            .ok_or(Error::Denied)?;
        if self.path.contains(&key) {
            return Err(Error::Cycle);
        }
        if self.path.len() >= 8 {
            return Err(Error::Limit);
        }
        value::check(&value)?;
        let mut child = self.clone();
        child.path.push(key);
        let result = (op.handler)(child, value).await?;
        value::check(&result)?;
        Ok(result)
    }
}
