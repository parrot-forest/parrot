//! Explicit acknowledgements for the control plane's recovery event stream.
use super::control::{identifier, natural, project_events};
use super::{SchemeControl, SchemeGraphHost};
use parrot_orchestration_core::{OrchestrationEvent, OrchestrationValue, RunState};
use parrot_orchestration_runtime::{
    AtomicDurableStore, CheckpointStatus, CheckpointStore, DurableCommitRequest, DurableError,
    RunCheckpoint,
};
use parrot_scheme::{Access, Binding, Context, Contract, Datum, Error, Registry, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio::time::{sleep, Duration, Instant};
use uuid::Uuid;

const FORMAT: &str = "scheme-event-cursor";
const MAX_BATCH: usize = 64;

#[derive(Clone, Copy)]
pub enum SubscriptionOperation {
    /// (logical-run wait-ms) -> #f or (receipt ((event-id kind) ...))
    Poll,
    /// (logical-run receipt) -> #t. Only the latest ack can be repeated.
    Ack,
}

/// One host-chosen consumer. Bind Poll and Ack to separate capability names.
/// Use a dedicated, trusted cursor namespace shared by all its replicas.
pub struct SchemeEventSubscription<S> {
    store: Arc<S>,
    consumer: String,
    limit: usize,
}

#[derive(Clone)]
enum Source {
    Graph(Arc<SchemeGraphHost>),
    Control(Arc<SchemeControl>),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    token: String,
    count: usize,
    digest: [u8; 32],
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    offset: u64,
    // The previous event anchors the boundary on every read, even at EOF.
    anchor: Option<[u8; 32]>,
    last_ack: Option<String>,
    pending: Option<Batch>,
}

fn digest<T: Serialize + ?Sized>(value: &T) -> Result<[u8; 32]> {
    let bytes = serde_json::to_vec(value).map_err(|_| Error::Integrity)?;
    Ok(Sha256::digest(bytes).into())
}

impl<S: AtomicDurableStore + CheckpointStore + 'static> SchemeEventSubscription<S> {
    pub fn new(store: Arc<S>, consumer: impl Into<String>, limit: usize) -> Result<Self> {
        let consumer = consumer.into();
        if consumer.trim().is_empty() || consumer.len() > 128 {
            return Err(Error::InvalidValue);
        }
        if !(1..=MAX_BATCH).contains(&limit) {
            return Err(Error::Limit);
        }
        Ok(Self {
            store,
            consumer,
            limit,
        })
    }

    /// Graph arguments start with the flow name and exact version.
    pub fn bind_graph(
        self: &Arc<Self>,
        registry: &mut Registry,
        key: &str,
        host: Arc<SchemeGraphHost>,
        op: SubscriptionOperation,
    ) -> Result<()> {
        self.bind(registry, key, Source::Graph(host), op)
    }

    pub fn bind_control(
        self: &Arc<Self>,
        registry: &mut Registry,
        key: &str,
        control: Arc<SchemeControl>,
        op: SubscriptionOperation,
    ) -> Result<()> {
        self.bind(registry, key, Source::Control(control), op)
    }

    fn bind(
        self: &Arc<Self>,
        registry: &mut Registry,
        key: &str,
        source: Source,
        op: SubscriptionOperation,
    ) -> Result<()> {
        let this = self.clone();
        let access = match op {
            SubscriptionOperation::Poll => Access::Read,
            SubscriptionOperation::Ack => Access::Write,
        };
        registry.service(
            Binding::new(
                key,
                Contract {
                    access,
                    ..Default::default()
                },
            ),
            move |ctx, value| {
                let source = source.clone();
                let this = this.clone();
                async move {
                    let (control, args) = match source {
                        Source::Graph(host) => host.resolve(&ctx, &value).await?,
                        Source::Control(control) => {
                            let Datum::List(fields, None) = &value else {
                                return Err(Error::InvalidValue);
                            };
                            (control, fields.as_slice())
                        }
                    };
                    let [logical, arg] = args else {
                        return Err(Error::InvalidValue);
                    };
                    if ctx.tenant().trim().is_empty() {
                        return Err(Error::Denied);
                    }
                    let run = control.run_id(ctx.tenant(), identifier(logical)?);
                    this.invoke(&ctx, &control, &run, op, arg).await
                }
            },
        )
    }

    async fn load(&self, key: &str) -> Result<(u64, Cursor)> {
        let Some(cp) = self
            .store
            .load(key)
            .await
            .map_err(|_| Error::OutcomeUnknown)?
        else {
            return Ok((0, Cursor::default()));
        };
        let OrchestrationValue::Bytes(bytes) = &cp.state.value else {
            return Err(Error::Integrity);
        };
        let rev = cp.checkpoint_version;
        let cursor: Cursor = serde_json::from_slice(bytes).map_err(|_| Error::Integrity)?;
        if cp != Self::checkpoint(key, rev, &cursor)? {
            return Err(Error::Integrity);
        }
        Ok((rev, cursor))
    }

    fn checkpoint(key: &str, rev: u64, cursor: &Cursor) -> Result<RunCheckpoint> {
        let confirmed = rev / 2;
        if rev == 0
            || cursor.offset < confirmed
            || cursor.offset > confirmed.saturating_mul(MAX_BATCH as u64)
            || (cursor.offset > 0) != cursor.anchor.is_some()
            || (cursor.offset > 0) != cursor.last_ack.is_some()
            || cursor
                .last_ack
                .as_ref()
                .is_some_and(|t| Uuid::parse_str(t).is_err())
            || (rev % 2 == 1) != cursor.pending.is_some()
            || cursor.pending.as_ref().is_some_and(|b| {
                !(1..=MAX_BATCH).contains(&b.count)
                    || Uuid::parse_str(&b.token).is_err()
                    || cursor.last_ack.as_ref() == Some(&b.token)
                    || cursor.offset.checked_add(b.count as u64).is_none()
            })
        {
            return Err(Error::Integrity);
        }
        let bytes = serde_json::to_vec(cursor).map_err(|_| Error::Integrity)?;
        Ok(RunCheckpoint {
            admission: None,
            run_id: key.into(),
            flow_id: FORMAT.into(),
            flow_version: 1,
            state: RunState {
                version: rev,
                ..RunState::new(OrchestrationValue::Bytes(bytes))
            },
            checkpoint_version: rev,
            fencing_token: rev,
            output: Some(OrchestrationValue::Bytes(
                digest(&(key, rev, cursor))?.to_vec(),
            )),
            steps: 0,
            completed: false,
            input: None,
            pending: Default::default(),
            completed_nodes: Default::default(),
            terminal: vec![],
            events: vec![],
            active_nodes: vec![],
            status: CheckpointStatus::InProgress,
        })
    }

    async fn commit(&self, key: &str, expected: u64, cursor: &Cursor) -> Result<bool> {
        let rev = expected.checked_add(1).ok_or(Error::Limit)?;
        let checkpoint = Self::checkpoint(key, rev, cursor)?;
        match self
            .store
            .commit(DurableCommitRequest {
                checkpoint,
                expected_checkpoint_version: expected,
                expected_event_sequence: 0,
                events: vec![],
                effects: vec![],
                fencing_token: rev,
            })
            .await
        {
            Ok(()) => Ok(true),
            Err(DurableError::Conflict | DurableError::Fenced) => Ok(false),
            Err(_) => Err(Error::OutcomeUnknown),
        }
    }

    async fn invoke(
        &self,
        ctx: &Context,
        control: &SchemeControl,
        run: &str,
        op: SubscriptionOperation,
        arg: &Datum,
    ) -> Result<Datum> {
        let (wait, receipt) = match op {
            SubscriptionOperation::Poll => (natural(arg)?, None),
            SubscriptionOperation::Ack => (0, Some(identifier(arg)?)),
        };
        if wait > 30_000 {
            return Err(Error::Limit);
        }
        let end = Instant::now() + Duration::from_millis(wait);
        // File-backed stores hex-encode keys and add lock and temp suffixes.
        let mut identity = Sha256::new();
        identity.update((run.len() as u64).to_be_bytes());
        identity.update(run);
        identity.update(&self.consumer);
        let key = format!("{FORMAT}-v1-{:x}", identity.finalize());
        let mut conflicts = 0;
        loop {
            ctx.remaining()?;
            let (rev, mut cursor) = self.load(&key).await?;
            ctx.remaining()?;
            // An acknowledgement verifies an already issued batch without
            // disclosing events above a replacement reader's smaller limit.
            let limit = if receipt.is_some() {
                cursor.pending.as_ref().map_or(0, |batch| batch.count)
            } else {
                self.limit
            };
            let events = cursor.read(control, ctx, run, limit).await?;
            ctx.remaining()?;
            let result = if let Some(receipt) = receipt {
                if cursor.last_ack.as_deref() == Some(receipt) {
                    return Ok(Datum::Boolean(true));
                }
                let pending = cursor.pending.take().ok_or(Error::Denied)?;
                if pending.token != receipt {
                    return Err(Error::Denied);
                }
                cursor.offset = cursor
                    .offset
                    .checked_add(pending.count as u64)
                    .ok_or(Error::Limit)?;
                cursor.anchor = Some(digest(events.last().ok_or(Error::Integrity)?)?);
                cursor.last_ack = Some(pending.token);
                Datum::Boolean(true)
            } else if events.is_empty() {
                let remaining = end.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Ok(Datum::Boolean(false));
                }
                sleep(
                    remaining
                        .min(Duration::from_millis(50))
                        .min(ctx.remaining()?),
                )
                .await;
                continue;
            } else {
                let issued = cursor.pending.is_some();
                if !issued {
                    cursor.pending = Some(Batch {
                        token: Uuid::new_v4().to_string(),
                        count: events.len(),
                        digest: digest(&events)?,
                    });
                }
                let token = cursor
                    .pending
                    .as_ref()
                    .ok_or(Error::Integrity)?
                    .token
                    .clone();
                let batch = Datum::List(vec![Datum::String(token), project_events(events)], None);
                if issued {
                    return Ok(batch);
                }
                batch
            };
            ctx.remaining()?;
            if self.commit(&key, rev, &cursor).await? {
                // The cursor and source can live in different stores. While
                // committing we may have lost access to the source. Recheck
                // the issued batch or the new ack anchor before replying.
                ctx.remaining().map_err(|_| Error::OutcomeUnknown)?;
                let count = cursor.pending.as_ref().map_or(0, |batch| batch.count);
                cursor
                    .read(control, ctx, run, count)
                    .await
                    .map_err(|_| Error::OutcomeUnknown)?;
                ctx.remaining().map_err(|_| Error::OutcomeUnknown)?;
                return Ok(result);
            }
            // A competing reader or acknowledger advanced the same cursor.
            // Reload the winner, never return an uncommitted receipt.
            conflicts += 1;
            if conflicts >= 8 {
                return Err(Error::Busy);
            }
        }
    }
}

impl Cursor {
    async fn read(
        &self,
        control: &SchemeControl,
        ctx: &Context,
        run: &str,
        limit: usize,
    ) -> Result<Vec<OrchestrationEvent>> {
        let count = self.pending.as_ref().map_or(limit, |p| p.count);
        if count > limit {
            return Err(Error::Limit);
        }
        let mut events = control
            .event_page(
                ctx.tenant(),
                run,
                self.offset.saturating_sub(1),
                (count + usize::from(self.anchor.is_some())).max(1),
            )
            .await?;
        if let Some(anchor) = self.anchor {
            if digest(events.first().ok_or(Error::Integrity)?)? != anchor {
                return Err(Error::Integrity);
            }
            events.remove(0);
        }
        // The backend can return fewer rows than requested. A page containing
        // only the anchor says nothing about EOF. A replay needs every row.
        if (self.anchor.is_some() && events.is_empty()) || self.pending.is_some() {
            while events.len() < count {
                ctx.remaining()?;
                let offset = self
                    .offset
                    .checked_add(events.len() as u64)
                    .ok_or(Error::Limit)?;
                let page = control
                    .event_page(ctx.tenant(), run, offset, count - events.len())
                    .await?;
                if page.is_empty() {
                    break;
                }
                events.extend(page);
                if self.pending.is_none() {
                    break;
                }
            }
        }
        if let Some(p) = &self.pending {
            if events.len() != p.count || digest(&events)? != p.digest {
                return Err(Error::Integrity);
            }
        }
        Ok(events)
    }
}
