//! An authenticated RPC host chooses one run, consumer and access class.
//! The reference TCP listener is for loopback conformance tests only.
use super::*;
use parrot_orchestration_core::EventEnvelope;
use parrot_orchestration_runtime::feed::{
    check_scope, consumer_id, validate_envelope, EventFeed, FeedPage, FeedSnapshot,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FeedAccess {
    /// Every event must be acknowledged in order.
    Business,
    /// An installed snapshot may replace a retained prefix.
    Monitor,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum FeedOperation {
    Replay {
        after: u64,
        limit: usize,
    },
    Page {
        after: u64,
        limit: usize,
    },
    Cursor {
        consumer: String,
    },
    Ack {
        consumer: String,
        sequence: u64,
        event_id: String,
    },
    AckSnapshot {
        consumer: String,
        expected: u64,
        snapshot: Box<FeedSnapshot>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum FeedReply {
    Page(FeedPage),
    Cursor { consumer: String, sequence: u64 },
    Ack { consumer: String, sequence: u64 },
}

fn snapshot_ok(ns: &DurableNamespace, after: u64, s: &FeedSnapshot) -> bool {
    s.schema_version == 1
        && s.through > after
        && s.counts.len() == s.latest.len()
        && s.counts
            .values()
            .try_fold(0u64, |acc, n| acc.checked_add(*n))
            == Some(s.through)
        && s.latest.values().map(|e| e.sequence).max() == Some(s.through)
        && s.latest.iter().all(|(kind, e)| {
            e.event_type == *kind
                && s.counts.get(kind).is_some_and(|n| *n > 0)
                && validate_envelope(ns, &ns.run_id, e, e.sequence).is_ok()
        })
}

impl FeedOperation {
    fn validate(&self, ns: &DurableNamespace) -> Result<(), DurableError> {
        check_scope(ns, &ns.run_id)?;
        match self {
            Self::Replay { limit, .. } | Self::Page { limit, .. } if (1..=1024).contains(limit) => {
                Ok(())
            }
            Self::Cursor { consumer } => consumer_id(consumer),
            Self::Ack {
                consumer,
                sequence,
                event_id,
            } if *sequence > 0 && uuid::Uuid::parse_str(event_id).is_ok() => consumer_id(consumer),
            Self::AckSnapshot {
                consumer,
                expected,
                snapshot,
            } if snapshot_ok(ns, *expected, snapshot) => consumer_id(consumer),
            _ => Err(DurableError::Conflict),
        }
    }

    fn accepts(&self, ns: &DurableNamespace, reply: &FeedReply) -> bool {
        match (self, reply) {
            (
                Self::Replay { after, limit } | Self::Page { after, limit },
                FeedReply::Page(FeedPage::Events(events)),
            ) => {
                let mut ids = std::collections::BTreeSet::new();
                events.len() <= *limit
                    && events.iter().enumerate().all(|(i, e)| {
                        ids.insert(&e.event_id)
                            && after
                                .checked_add(i as u64 + 1)
                                .is_some_and(|n| validate_envelope(ns, &ns.run_id, e, n).is_ok())
                    })
            }
            (Self::Page { after, .. }, FeedReply::Page(FeedPage::CursorExpired(snapshot))) => {
                snapshot_ok(ns, *after, snapshot)
            }
            (Self::Cursor { consumer }, FeedReply::Cursor { consumer: c, .. }) => consumer == c,
            (
                Self::Ack {
                    consumer, sequence, ..
                },
                FeedReply::Ack {
                    consumer: c,
                    sequence: n,
                },
            ) => consumer == c && sequence == n,
            (
                Self::AckSnapshot {
                    consumer, snapshot, ..
                },
                FeedReply::Ack {
                    consumer: c,
                    sequence: n,
                },
            ) => consumer == c && snapshot.through == *n,
            _ => false,
        }
    }
}

/// Bind one authenticated principal to a named consumer. Do not allow clients
/// to select their own access mode or use a monitor name for a business sink.
pub struct FeedService {
    store: Arc<dyn EventFeed>,
    namespace: DurableNamespace,
    consumer: String,
    access: FeedAccess,
}

impl FeedService {
    pub fn new(
        store: Arc<dyn EventFeed>,
        run: &str,
        consumer: &str,
        access: FeedAccess,
    ) -> Result<Self, DurableError> {
        let mut namespace = store
            .feed_namespace()
            .ok_or(DurableError::Conflict)?
            .clone();
        check_scope(&namespace, run)?;
        consumer_id(consumer)?;
        namespace.run_id = run.into();
        Ok(Self {
            store,
            namespace,
            consumer: consumer.into(),
            access,
        })
    }

    async fn dispatch(
        &self,
        request: &DurableServiceRequest,
    ) -> Result<DurableServiceValue, DurableError> {
        if request.version != DURABLE_SERVICE_PROTOCOL_VERSION
            || request.request_id.trim().is_empty()
            || request.namespace != self.namespace
        {
            return Err(DurableError::Conflict);
        }
        let DurableServiceOperation::Feed(op) = &request.operation else {
            return Err(DurableError::Conflict);
        };
        op.validate(&self.namespace)?;
        let run = &self.namespace.run_id;
        let result = match op {
            FeedOperation::Replay { after, limit } => FeedReply::Page(FeedPage::Events(
                self.store.read_feed(run, *after, *limit).await?,
            )),
            FeedOperation::Page { after, limit } => {
                FeedReply::Page(self.store.read_feed_page(run, *after, *limit).await?)
            }
            FeedOperation::Cursor { consumer } if consumer == &self.consumer => FeedReply::Cursor {
                consumer: consumer.clone(),
                sequence: self.store.feed_cursor(run, consumer).await?,
            },
            FeedOperation::Ack {
                consumer,
                sequence,
                event_id,
            } if consumer == &self.consumer => {
                self.store
                    .ack_feed(run, consumer, *sequence, event_id)
                    .await?;
                FeedReply::Ack {
                    consumer: consumer.clone(),
                    sequence: *sequence,
                }
            }
            FeedOperation::AckSnapshot {
                consumer,
                expected,
                snapshot,
            } if consumer == &self.consumer && self.access == FeedAccess::Monitor => {
                self.store
                    .ack_feed_snapshot(run, consumer, *expected, snapshot)
                    .await?;
                FeedReply::Ack {
                    consumer: consumer.clone(),
                    sequence: snapshot.through,
                }
            }
            _ => return Err(DurableError::Conflict),
        };
        if !op.accepts(&self.namespace, &result) {
            return Err(DurableError::Conflict);
        }
        Ok(DurableServiceValue::Feed(Box::new(result)))
    }
}

#[async_trait]
impl DurableServiceHandler for FeedService {
    async fn handle(&self, request: DurableServiceRequest) -> DurableServiceResponse {
        let result = self.dispatch(&request).await.map_err(Into::into);
        DurableServiceResponse {
            version: DURABLE_SERVICE_PROTOCOL_VERSION,
            request_id: request.request_id,
            result,
        }
    }
}

impl<T: DurableServiceTransport + 'static> DurableServiceClient<T> {
    async fn feed_call(&self, run: &str, op: FeedOperation) -> Result<FeedReply, DurableError> {
        check_scope(&self.namespace, run)?;
        let mut ns = self.namespace.clone();
        ns.run_id = run.into();
        op.validate(&ns)?;
        let scoped = Self::new(self.transport.clone(), ns);
        let (id, value) = scoped
            .request(DurableServiceOperation::Feed(op.clone()))
            .await?;
        match value {
            DurableServiceValue::Feed(reply) if op.accepts(&scoped.namespace, &reply) => Ok(*reply),
            _ => Err(Self::wrong_value(id, "feed")),
        }
    }
}

#[async_trait]
impl<T: DurableServiceTransport + 'static> EventFeed for DurableServiceClient<T> {
    fn feed_namespace(&self) -> Option<&DurableNamespace> {
        Some(&self.namespace)
    }
    async fn read_feed(
        &self,
        run: &str,
        after: u64,
        limit: usize,
    ) -> Result<Vec<EventEnvelope>, DurableError> {
        match self
            .feed_call(run, FeedOperation::Replay { after, limit })
            .await?
        {
            FeedReply::Page(FeedPage::Events(events)) => Ok(events),
            _ => Err(DurableError::Conflict),
        }
    }
    async fn read_feed_page(
        &self,
        run: &str,
        after: u64,
        limit: usize,
    ) -> Result<FeedPage, DurableError> {
        match self
            .feed_call(run, FeedOperation::Page { after, limit })
            .await?
        {
            FeedReply::Page(page) => Ok(page),
            _ => Err(DurableError::Conflict),
        }
    }
    async fn feed_cursor(&self, run: &str, consumer: &str) -> Result<u64, DurableError> {
        match self
            .feed_call(
                run,
                FeedOperation::Cursor {
                    consumer: consumer.into(),
                },
            )
            .await?
        {
            FeedReply::Cursor { sequence, .. } => Ok(sequence),
            _ => Err(DurableError::Conflict),
        }
    }
    async fn ack_feed(
        &self,
        run: &str,
        consumer: &str,
        sequence: u64,
        event_id: &str,
    ) -> Result<(), DurableError> {
        self.feed_call(
            run,
            FeedOperation::Ack {
                consumer: consumer.into(),
                sequence,
                event_id: event_id.into(),
            },
        )
        .await?;
        Ok(())
    }
    async fn ack_feed_snapshot(
        &self,
        run: &str,
        consumer: &str,
        expected: u64,
        snapshot: &FeedSnapshot,
    ) -> Result<(), DurableError> {
        self.feed_call(
            run,
            FeedOperation::AckSnapshot {
                consumer: consumer.into(),
                expected,
                snapshot: Box::new(snapshot.clone()),
            },
        )
        .await?;
        Ok(())
    }
}
