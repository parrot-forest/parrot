//! Checkpointed actor output. Storage is scoped by the host to a tenant and
//! application. The invocation nonce is a storage key, not an authorization token.
use super::{ActorStreamId, StreamChunk, StreamSink, StreamSinkError};
use async_trait::async_trait;
use parrot_orchestration_core::{
    EventKind, OrchestrationEvent, OrchestrationValue as Value, RunState,
};
use parrot_orchestration_runtime::{
    AtomicDurableStore, CancellationHandle, CheckpointStatus, CheckpointStore,
    DurableCommitRequest, DurableError, EventCursor, EventStore, OutboxRecord, RunCheckpoint,
};
use std::sync::Arc;
use tokio::sync::Mutex;

mod operation;
mod receipt;
mod retention;
pub use operation::ActorStreamRecovery;
pub(crate) use operation::Subscription;
use receipt::Producer;
pub use receipt::{ActorStreamManifest, ActorStreamOutcome, ActorStreamReceipt};
pub use retention::ActorStreamRetention;

trait Store: AtomicDurableStore + CheckpointStore + EventStore {}
impl<T: AtomicDurableStore + CheckpointStore + EventStore> Store for T {}

/// Durable output and consumer offsets. The store must allow dedicated run ids.
/// Keep the id supplied to the sink factory for reconciliation after a restart.
#[derive(Clone)]
pub struct ActorStreamJournal {
    store: Arc<dyn Store>,
}

/// A missing summary means the producer may still be active or interrupted.
/// It never authorizes another invocation of the original actor operation.
#[derive(Debug, Clone, PartialEq)]
pub struct ActorStreamProgress {
    pub next_sequence: u64,
    pub summary: Option<Value>,
}

#[derive(Debug, thiserror::Error)]
pub enum ActorStreamRecoveryError {
    #[error(transparent)]
    Durable(#[from] DurableError),
    #[error("stream replay gap from sequence {requested_from}, first retained sequence {available_from:?}")]
    Gap {
        requested_from: u64,
        available_from: Option<u64>,
    },
    #[error(transparent)]
    Sink(#[from] StreamSinkError),
}

fn event_sequence(key: &str, event: &OrchestrationEvent) -> Option<u64> {
    event
        .event_id
        .strip_prefix(key)
        .and_then(|suffix| suffix.strip_prefix('-'))
        .and_then(|sequence| sequence.parse().ok())
}

fn stream_key(id: &ActorStreamId) -> String {
    format!("actor-stream-v1-{:032x}", u128::from_be_bytes(id.nonce))
}

fn key_for(id: &ActorStreamId, consumer: &str) -> Result<String, DurableError> {
    validate_consumer(consumer)?;
    Ok(format!("{}-ack-{consumer}", stream_key(id)))
}

fn validate_consumer(consumer: &str) -> Result<(), DurableError> {
    if consumer.is_empty()
        || consumer.len() > 40
        || !consumer
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
    {
        return Err(DurableError::Store("invalid stream consumer name".into()));
    }
    Ok(())
}

fn snapshot(id: &ActorStreamId, key: &str, version: u64, output: Option<Value>) -> RunCheckpoint {
    let completed = output.is_some();
    RunCheckpoint {
        admission: None,
        run_id: key.into(),
        flow_id: "actor-stream".into(),
        flow_version: 1,
        state: RunState::new(Value::List(vec![
            Value::Text(id.tenant_id.clone()),
            Value::Text(id.application_id.clone()),
            Value::Text(id.operation_id.clone()),
            Value::Integer(id.attempt.into()),
            Value::Bytes(id.nonce.to_vec()),
        ])),
        checkpoint_version: version,
        fencing_token: version,
        output,
        completed,
        steps: 0,
        input: None,
        pending: Default::default(),
        completed_nodes: Default::default(),
        terminal: Vec::new(),
        events: Vec::new(),
        active_nodes: Vec::new(),
        status: if completed {
            CheckpointStatus::Completed
        } else {
            CheckpointStatus::InProgress
        },
    }
}

fn event(key: &str, sequence: u64, value: Value, terminal: bool) -> OrchestrationEvent {
    OrchestrationEvent {
        run_id: key.into(),
        event_id: format!("{key}-{sequence}"),
        kind: if terminal {
            EventKind::NodeCompleted
        } else {
            EventKind::ExternalEventAccepted
        },
        payload: Some(value),
        node_id: None,
        step_id: None,
    }
}

impl ActorStreamJournal {
    pub fn new<S: AtomicDurableStore + CheckpointStore + EventStore + 'static>(
        store: Arc<S>,
    ) -> Self {
        Self { store }
    }

    async fn commit(
        &self,
        id: &ActorStreamId,
        key: &str,
        expected: u64,
        output: Option<Value>,
        frame: Option<OrchestrationEvent>,
        effects: Vec<OutboxRecord>,
    ) -> Result<(), DurableError> {
        let revision = expected
            .checked_add(1)
            .filter(|v| *v <= i64::MAX as u64)
            .ok_or(DurableError::Conflict)?;
        self.store
            .commit(DurableCommitRequest {
                checkpoint: snapshot(id, key, revision, output),
                expected_checkpoint_version: expected,
                expected_event_sequence: if frame.is_some() {
                    expected.checked_sub(1).ok_or(DurableError::Conflict)?
                } else {
                    0
                },
                events: frame.into_iter().collect(),
                effects,
                fencing_token: revision,
            })
            .await
    }

    // Both sides reserve version one under a deadline. Recording frames and
    // consumer receipts afterwards must remain possible during recovery.
    async fn reserve(&self, checkpoint: RunCheckpoint, deadline: u64) -> Result<(), DurableError> {
        self.store
            .commit_with_validity(
                DurableCommitRequest {
                    checkpoint,
                    expected_checkpoint_version: 0,
                    expected_event_sequence: 0,
                    events: vec![],
                    effects: vec![],
                    fencing_token: 1,
                },
                Some(0..deadline),
            )
            .await
    }

    pub(super) async fn begin(
        &self,
        id: &ActorStreamId,
        deadline: u64,
    ) -> Result<(), DurableError> {
        self.reserve(snapshot(id, &stream_key(id), 1, None), deadline)
            .await
    }

    pub(super) async fn append(
        &self,
        id: &ActorStreamId,
        sequence: u64,
        value: Value,
        terminal: bool,
    ) -> Result<(), DurableError> {
        let key = stream_key(id);
        let current = self.progress(id).await?;
        if current.next_sequence != sequence || current.summary.is_some() {
            return Err(DurableError::Conflict);
        }
        let expected = sequence.checked_add(1).ok_or(DurableError::Conflict)?;
        let summary = terminal.then(|| value.clone());
        self.commit(
            id,
            &key,
            expected,
            summary,
            Some(event(&key, sequence, value, terminal)),
            Vec::new(),
        )
        .await
    }

    async fn load(
        &self,
        id: &ActorStreamId,
        key: &str,
    ) -> Result<Option<RunCheckpoint>, DurableError> {
        let Some(row) = self.store.load(key).await? else {
            return Ok(None);
        };
        if row.checkpoint_version == 0
            || row != snapshot(id, key, row.checkpoint_version, row.output.clone())
        {
            return Err(DurableError::Conflict);
        }
        Ok(Some(row))
    }

    /// Read the high water mark without polling the actor, even after it exits.
    pub async fn progress(&self, id: &ActorStreamId) -> Result<ActorStreamProgress, DurableError> {
        match self.producer(id).await? {
            Some(Producer::Frames(progress)) => Ok(progress),
            Some(Producer::Stopped(_)) => Err(DurableError::Conflict),
            None => Err(DurableError::Unknown {
                operation_id: id.operation_id.clone(),
                reason: "stream admission not confirmed".into(),
            }),
        }
    }

    /// One live delivery per invocation and consumer. Resume interrupted
    /// deliveries through replay instead of opening the original operation again.
    pub fn subscribe(
        &self,
        id: ActorStreamId,
        consumer: &str,
        sink: Arc<dyn StreamSink>,
    ) -> Result<Arc<JournaledStreamSink>, DurableError> {
        let key = key_for(&id, consumer)?;
        Ok(Arc::new(JournaledStreamSink {
            journal: self.clone(),
            cancellation: CancellationHandle::new(),
            id,
            key,
            sink,
            delivery: Mutex::new(Delivery {
                next: 0,
                final_value: None,
                closed: false,
            }),
        }))
    }

    /// Deliver at most one page (up to 256 frames). Use the same consumer
    /// on restart. The receiver must deduplicate by (invocation, sequence) when
    /// a crash separates the receiver's acknowledgement from the cursor commit.
    pub async fn replay(
        &self,
        id: &ActorStreamId,
        consumer: &str,
        sink: Arc<dyn StreamSink>,
        limit: usize,
    ) -> Result<ActorStreamProgress, ActorStreamRecoveryError> {
        let subscription = key_for(id, consumer)?;
        let cursor = self.load(id, &subscription).await?;
        let offset = cursor.as_ref().map_or(0, |c| c.checkpoint_version);
        let source = self.progress(id).await?;
        if offset > source.next_sequence {
            return Err(DurableError::Conflict.into());
        }
        if let Some(summary) = cursor.and_then(|c| c.output) {
            if offset != source.next_sequence || source.summary.as_ref() != Some(&summary) {
                return Err(DurableError::Conflict.into());
            }
            return Ok(source);
        }
        if offset == source.next_sequence && source.summary.is_some() {
            return Err(DurableError::Conflict.into());
        }
        let mut progress = ActorStreamProgress {
            next_sequence: offset,
            summary: None,
        };
        let count = limit.min(256).min(
            usize::try_from(source.next_sequence - offset).map_err(|_| DurableError::Conflict)?,
        );
        if count == 0 {
            return Ok(progress);
        }
        let key = stream_key(id);
        let position = EventCursor {
            run_id: key.clone(),
            offset: usize::try_from(offset).map_err(|_| DurableError::Conflict)?,
        };
        let page = match self.store.read_from(&key, Some(&position), count).await {
            Err(DurableError::Conflict) => {
                if let Some(floor) = self.store.retention(&key).await? {
                    if position.offset < floor.first && (floor.first as u64) < source.next_sequence
                    {
                        return Err(ActorStreamRecoveryError::Gap {
                            requested_from: offset,
                            available_from: Some(floor.first as u64),
                        });
                    }
                }
                return Err(DurableError::Conflict.into());
            }
            result => result?,
        };
        let available_from = page
            .events
            .first()
            .map(|record| {
                let sequence = event_sequence(&key, record).ok_or(DurableError::Conflict)?;
                if record.run_id != key || record.event_id != format!("{key}-{sequence}") {
                    return Err(DurableError::Conflict);
                }
                Ok(sequence)
            })
            .transpose()?;
        if available_from.is_none_or(|sequence| sequence > offset) {
            return Err(ActorStreamRecoveryError::Gap {
                requested_from: offset,
                available_from,
            });
        }
        if page.events.len() != count
            || (page.next.is_none() && (count as u64) < source.next_sequence - offset)
            || (page.next.is_some()
                && source.summary.is_some()
                && (count as u64) == source.next_sequence - offset)
            || page.next.as_ref().is_some_and(|c| {
                c.run_id != key || Some(c.offset) != position.offset.checked_add(count)
            })
        {
            return Err(DurableError::Conflict.into());
        }
        // A sink may perform an irreversible action. Check the entire bounded
        // page before its first send, including the terminal summary.
        for (sequence, record) in (offset..).zip(&page.events) {
            let last = sequence + 1 == source.next_sequence && source.summary.is_some();
            let content = record.payload.as_ref().ok_or(DurableError::Conflict)?;
            if *record != event(&key, sequence, content.clone(), last)
                || (last && source.summary.as_ref() != Some(content))
            {
                return Err(DurableError::Conflict.into());
            }
        }
        for record in page.events {
            let sequence = progress.next_sequence;
            let last = sequence + 1 == source.next_sequence && source.summary.is_some();
            let content = record.payload.ok_or(DurableError::Conflict)?;
            sink.send(StreamChunk {
                request_id: id.operation_id.clone(),
                sequence,
                content,
                is_final: last,
            })
            .await?;
            if last {
                sink.close().await?;
                progress.summary = source.summary.clone();
            }
            self.commit(
                id,
                &subscription,
                sequence,
                progress.summary.clone(),
                None,
                Vec::new(),
            )
            .await?;
            progress.next_sequence += 1;
        }
        Ok(progress)
    }
}

struct Delivery {
    next: u64,
    final_value: Option<Value>,
    closed: bool,
}

/// A receiver with a separate durable offset per subscriber. Terminal delivery
/// is acknowledged only after both send and close succeed.
/// Cancellation interrupts pending delivery. A cursor commit already submitted
/// to storage must be reconciled by replaying the same subscription.
pub struct JournaledStreamSink {
    cancellation: CancellationHandle,
    journal: ActorStreamJournal,
    id: ActorStreamId,
    key: String,
    sink: Arc<dyn StreamSink>,
    delivery: Mutex<Delivery>,
}

impl JournaledStreamSink {
    fn cancelled() -> StreamSinkError {
        StreamSinkError::Rejected("stream delivery cancelled".into())
    }

    async fn deliver(
        &self,
        delivery: impl std::future::Future<Output = Result<(), StreamSinkError>>,
    ) -> Result<(), StreamSinkError> {
        tokio::select! {
            biased;
            _ = self.cancellation.cancelled() => return Err(Self::cancelled()),
            result = delivery => result?,
        }
        // A sink may have completed in the same poll that observed cancellation.
        if self.cancellation.is_cancelled() {
            return Err(Self::cancelled());
        }
        Ok(())
    }

    async fn ack(
        &self,
        next: u64,
        summary: Option<Value>,
        effect: Option<OutboxRecord>,
    ) -> Result<(), StreamSinkError> {
        if let Some(effect) = &effect {
            OutboxRecord::validate_pending(std::slice::from_ref(effect), &self.id.tenant_id, 1)
                .map_err(|error| StreamSinkError::Rejected(error.to_string()))?;
        }
        self.journal
            .commit(
                &self.id,
                &self.key,
                next,
                summary,
                None,
                effect.into_iter().collect(),
            )
            .await
            .map_err(|error| StreamSinkError::Rejected(error.to_string()))
    }
    async fn verify(&self, chunk: &StreamChunk) -> Result<(), DurableError> {
        let high = self.journal.progress(&self.id).await?;
        let key = stream_key(&self.id);
        if chunk.sequence >= high.next_sequence
            || chunk.is_final
                != (chunk.sequence + 1 == high.next_sequence && high.summary.is_some())
            || (chunk.is_final && high.summary.as_ref() != Some(&chunk.content))
        {
            return Err(DurableError::Conflict);
        }
        let offset = usize::try_from(chunk.sequence).map_err(|_| DurableError::Conflict)?;
        let cursor = EventCursor {
            run_id: key.clone(),
            offset,
        };
        let page = self.journal.store.read_from(&key, Some(&cursor), 1).await?;
        if page.events
            != [event(
                &key,
                chunk.sequence,
                chunk.content.clone(),
                chunk.is_final,
            )]
            || (chunk.is_final && page.next.is_some())
            || self
                .journal
                .load(&self.id, &self.key)
                .await?
                .map_or(0, |row| row.checkpoint_version)
                != chunk.sequence
        {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }
}

#[async_trait]
impl StreamSink for JournaledStreamSink {
    async fn send(&self, chunk: StreamChunk) -> Result<(), StreamSinkError> {
        self.send_inner(chunk, None).await
    }

    async fn close(&self) -> Result<(), StreamSinkError> {
        self.close_inner(None).await
    }

    async fn cancel(&self, reason: &str) {
        self.cancellation.cancel();
        self.sink.cancel(reason).await;
    }
}

impl JournaledStreamSink {
    async fn send_inner(
        &self,
        chunk: StreamChunk,
        effect: Option<OutboxRecord>,
    ) -> Result<(), StreamSinkError> {
        let mut delivery = self.delivery.lock().await;
        if delivery.closed
            || self.cancellation.is_cancelled()
            || delivery.final_value.is_some()
            || chunk.request_id != self.id.operation_id
            || chunk.sequence != delivery.next
        {
            return Err(StreamSinkError::Rejected("stream cursor mismatch".into()));
        }
        let final_value = chunk.is_final.then(|| chunk.content.clone());
        self.deliver(async {
            self.verify(&chunk)
                .await
                .map_err(|error| StreamSinkError::Rejected(error.to_string()))?;
            if self.cancellation.is_cancelled() {
                return Err(Self::cancelled());
            }
            self.sink.send(chunk).await
        })
        .await?;
        if final_value.is_some() {
            if effect.is_some() {
                return Err(StreamSinkError::Rejected(
                    "terminal frame effect must be committed with close_with_outbox".into(),
                ));
            }
            delivery.final_value = final_value;
        } else {
            self.ack(delivery.next, None, effect).await?;
            delivery.next += 1;
        }
        Ok(())
    }

    async fn close_inner(&self, effect: Option<OutboxRecord>) -> Result<(), StreamSinkError> {
        let mut delivery = self.delivery.lock().await;
        let summary = delivery
            .final_value
            .as_ref()
            .filter(|_| !delivery.closed)
            .ok_or_else(|| StreamSinkError::Rejected("missing terminal frame".into()))?;
        self.deliver(self.sink.close()).await?;
        self.ack(delivery.next, Some(summary.clone()), effect)
            .await?;
        delivery.closed = true;
        Ok(())
    }

    /// Deliver a non-terminal frame and atomically advance the consumer
    /// cursor with a pending outbox effect.
    pub async fn send_with_outbox(
        &self,
        chunk: StreamChunk,
        effect: OutboxRecord,
    ) -> Result<(), StreamSinkError> {
        self.send_inner(chunk, Some(effect)).await
    }

    /// Close a stream and atomically acknowledge its terminal summary with a
    /// pending outbox effect.
    pub async fn close_with_outbox(&self, effect: OutboxRecord) -> Result<(), StreamSinkError> {
        self.close_inner(Some(effect)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parrot_orchestration_runtime::MemoryAtomicDurableStore;
    use std::sync::atomic::{AtomicBool, Ordering};

    pub(super) fn id() -> ActorStreamId {
        ActorStreamId {
            tenant_id: "tenant".into(),
            application_id: "app".into(),
            operation_id: "run:step".into(),
            attempt: 1,
            nonce: [3; 16],
        }
    }

    fn chunk(seq: u64) -> StreamChunk {
        StreamChunk {
            request_id: "run:step".into(),
            sequence: seq,
            content: Value::Integer(42),
            is_final: false,
        }
    }

    #[derive(Default)]
    struct Sink(Mutex<Vec<StreamChunk>>);

    #[async_trait]
    impl StreamSink for Sink {
        async fn send(&self, chunk: StreamChunk) -> Result<(), StreamSinkError> {
            self.0.lock().await.push(chunk);
            Ok(())
        }
    }

    struct GapStore {
        inner: MemoryAtomicDurableStore,
        corrupt: Option<usize>,
    }

    #[async_trait]
    impl AtomicDurableStore for GapStore {
        async fn commit(&self, request: DurableCommitRequest) -> Result<(), DurableError> {
            self.inner.commit(request).await
        }

        async fn commit_with_validity(
            &self,
            request: DurableCommitRequest,
            validity: Option<std::ops::Range<u64>>,
        ) -> Result<(), DurableError> {
            self.inner.commit_with_validity(request, validity).await
        }
    }

    #[async_trait]
    impl CheckpointStore for GapStore {
        async fn load(&self, run_id: &str) -> Result<Option<RunCheckpoint>, DurableError> {
            self.inner.load(run_id).await
        }

        async fn save(&self, checkpoint: RunCheckpoint) -> Result<(), DurableError> {
            self.inner.save(checkpoint).await
        }
    }

    #[async_trait]
    impl EventStore for GapStore {
        async fn append(&self, event: OrchestrationEvent) -> Result<(), DurableError> {
            self.inner.append(event).await
        }

        async fn read(&self, run_id: &str) -> Result<Vec<OrchestrationEvent>, DurableError> {
            let mut events = self.inner.read(run_id).await?;
            if let Some(index) = self.corrupt {
                if let Some(record) = events.get_mut(index) {
                    record.event_id = "corrupt".into();
                }
            } else if !events.is_empty() {
                events.remove(0);
            }
            Ok(events)
        }
    }

    #[tokio::test]
    async fn retention_loop_stops_on_cancellation_or_terminal_window() {
        let store = Arc::new(MemoryAtomicDurableStore::default());
        let journal = ActorStreamJournal::new(store.clone());
        let id = id();
        let key = stream_key(&id);
        let policy = ActorStreamRetention::new(&["consumer"], 2, 1).unwrap();
        journal.begin(&id, u64::MAX).await.unwrap();
        for n in 0..5 {
            journal.append(&id, n, Value::Null, n == 4).await.unwrap();
        }
        let stop = CancellationHandle::new();
        let interval = std::time::Duration::from_millis(1);
        let stopped = journal.run_retention(&id, &policy, interval, &stop);
        let (result, ()) = tokio::join!(stopped, async {
            tokio::task::yield_now().await;
            stop.cancel();
        });
        result.unwrap();
        assert_eq!(store.events(&key).await.len(), 5);
        journal
            .replay(&id, "consumer", Arc::new(Sink::default()), 5)
            .await
            .unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            journal.run_retention(&id, &policy, interval, &CancellationHandle::new()),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(store.events(&key).await.len(), 2);
        assert_eq!(store.retention(&key).await.unwrap().unwrap().first, 3);
    }

    #[tokio::test]
    async fn retention_protects_slow_consumer_and_preserves_absolute_offsets() {
        let store = Arc::new(MemoryAtomicDurableStore::default());
        let journal = ActorStreamJournal::new(store.clone());
        let id = id();
        let key = stream_key(&id);
        let policy = ActorStreamRetention::new(&["fast", "slow"], 1, 2).unwrap();
        for invalid in [
            ActorStreamRetention::new(&[], 1, 1),
            ActorStreamRetention::new(&["a", "a"], 1, 1),
            ActorStreamRetention::new(&["a"], 0, 1),
            ActorStreamRetention::new(&["a"], 1, 257),
        ] {
            assert!(invalid.is_err());
        }
        journal.begin(&id, u64::MAX).await.unwrap();
        for n in 0..5 {
            journal
                .append(&id, n, Value::Integer(n as i64), false)
                .await
                .unwrap();
        }
        let fast = Arc::new(Sink::default());
        journal.replay(&id, "fast", fast.clone(), 10).await.unwrap();
        assert_eq!(journal.maintain_retention(&id, &policy).await.unwrap(), 0);
        journal
            .append(&id, 5, Value::Integer(5), true)
            .await
            .unwrap();
        journal.replay(&id, "fast", fast, 10).await.unwrap();
        assert_eq!(journal.maintain_retention(&id, &policy).await.unwrap(), 0);
        let slow = Arc::new(Sink::default());
        journal.replay(&id, "slow", slow.clone(), 3).await.unwrap();
        assert_eq!(journal.maintain_retention(&id, &policy).await.unwrap(), 2);
        let changed = ActorStreamRetention::new(&["fast"], 1, 2).unwrap();
        assert!(journal.maintain_retention(&id, &changed).await.is_err());
        assert_eq!(journal.maintain_retention(&id, &policy).await.unwrap(), 1);
        assert_eq!(journal.maintain_retention(&id, &policy).await.unwrap(), 0);
        assert_eq!(store.events(&key).await.len(), 3);
        let restarted = ActorStreamJournal::new(store.clone());
        assert!(matches!(
            restarted
                .replay(&id, "late", Arc::new(Sink::default()), 1)
                .await,
            Err(ActorStreamRecoveryError::Gap {
                requested_from: 0,
                available_from: Some(3)
            })
        ));
        restarted
            .replay(&id, "slow", slow.clone(), 1)
            .await
            .unwrap();
        let done = restarted
            .replay(&id, "slow", slow.clone(), 10)
            .await
            .unwrap();
        assert_eq!(done.summary, Some(Value::Integer(5)));
        assert_eq!(
            slow.0
                .lock()
                .await
                .iter()
                .map(|c| c.sequence)
                .collect::<Vec<_>>(),
            vec![0, 1, 2, 3, 4, 5]
        );
        assert_eq!(restarted.maintain_retention(&id, &policy).await.unwrap(), 2);
        assert_eq!(
            store.events(&key).await,
            vec![event(&key, 5, Value::Integer(5), true)]
        );
        assert_eq!(restarted.replay(&id, "slow", slow, 1).await.unwrap(), done);
        assert!(store
            .append(event(&key, 6, Value::Null, false))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn replay_reports_gap_after_retention_removed_prefix() {
        let journal = ActorStreamJournal::new(Arc::new(GapStore {
            inner: MemoryAtomicDurableStore::default(),
            corrupt: None,
        }));
        let id = id();
        journal.begin(&id, u64::MAX).await.unwrap();
        journal
            .append(&id, 0, Value::Integer(42), false)
            .await
            .unwrap();
        journal
            .append(&id, 1, Value::Integer(2), false)
            .await
            .unwrap();
        assert!(matches!(
            journal
                .replay(&id, "consumer", Arc::new(Sink::default()), 2)
                .await,
            Err(ActorStreamRecoveryError::Gap {
                requested_from: 0,
                available_from: Some(1)
            })
        ));
    }

    #[tokio::test]
    async fn reject_corrupt_page_before_any_delivery_or_ack() {
        for index in [1, 0] {
            let store = Arc::new(GapStore {
                inner: MemoryAtomicDurableStore::default(),
                corrupt: Some(index),
            });
            let journal = ActorStreamJournal::new(store.clone());
            let id = id();
            journal.begin(&id, u64::MAX).await.unwrap();
            journal
                .append(&id, 0, Value::Integer(42), false)
                .await
                .unwrap();
            journal
                .append(&id, 1, Value::Integer(43), true)
                .await
                .unwrap();
            let sink = Arc::new(Sink::default());
            let result = journal.replay(&id, "consumer", sink.clone(), 2).await;
            assert!(
                matches!(
                    result,
                    Err(ActorStreamRecoveryError::Durable(DurableError::Conflict))
                ),
                "{result:?}"
            );
            assert!(sink.0.lock().await.is_empty());
            assert!(store
                .load(&key_for(&id, "consumer").unwrap())
                .await
                .unwrap()
                .is_none());
        }
    }

    #[tokio::test]
    async fn consumer_cursor_and_outbox_effect_share_one_commit() {
        let store = Arc::new(MemoryAtomicDurableStore::default());
        let journal = ActorStreamJournal::new(store.clone());
        let id = id();
        journal.begin(&id, u64::MAX).await.unwrap();
        journal
            .append(&id, 0, Value::Integer(42), false)
            .await
            .unwrap();
        let sink = Arc::new(Sink::default());
        let receiver = journal
            .subscribe(id.clone(), "consumer", sink.clone())
            .unwrap();
        assert!(store
            .checkpoint(&key_for(&id, "consumer").unwrap())
            .await
            .is_none());
        let effect = OutboxRecord {
            outbox_id: "stream-effect-consumer".into(),
            tenant_id: id.tenant_id.clone(),
            operation_id: id.operation_id.clone(),
            payload: Value::Text("apply".into()),
            attempts: 0,
            delivered: false,
        };
        OutboxRecord::validate_pending(std::slice::from_ref(&effect), &id.tenant_id, 1).unwrap();
        receiver
            .send_with_outbox(chunk(0), effect.clone())
            .await
            .unwrap();
        let pending =
            parrot_orchestration_runtime::OutboxStore::pending(store.as_ref(), &id.tenant_id, 8)
                .await
                .unwrap();
        assert_eq!(pending, vec![effect]);
        let cursor = store
            .load(&key_for(&id, "consumer").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cursor.checkpoint_version, 1);
        assert_eq!(*sink.0.lock().await, vec![chunk(0)]);
    }

    #[tokio::test]
    async fn terminal_summary_and_outbox_effect_share_one_commit() {
        let store = Arc::new(MemoryAtomicDurableStore::default());
        let journal = ActorStreamJournal::new(store.clone());
        let id = id();
        journal.begin(&id, u64::MAX).await.unwrap();
        journal
            .append(&id, 0, Value::Integer(42), true)
            .await
            .unwrap();
        let sink = Arc::new(Sink::default());
        let receiver = journal
            .subscribe(id.clone(), "consumer", sink.clone())
            .unwrap();
        receiver
            .send(StreamChunk {
                is_final: true,
                ..chunk(0)
            })
            .await
            .unwrap();
        let effect = OutboxRecord {
            outbox_id: "stream-terminal-effect".into(),
            tenant_id: id.tenant_id.clone(),
            operation_id: id.operation_id.clone(),
            payload: Value::Text("apply-terminal".into()),
            attempts: 0,
            delivered: false,
        };
        receiver.close_with_outbox(effect.clone()).await.unwrap();
        assert_eq!(
            parrot_orchestration_runtime::OutboxStore::pending(store.as_ref(), &id.tenant_id, 8)
                .await
                .unwrap(),
            vec![effect]
        );
        let cursor = store
            .load(&key_for(&id, "consumer").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cursor.checkpoint_version, 1);
        assert_eq!(cursor.output, Some(Value::Integer(42)));
        assert_eq!(sink.0.lock().await.len(), 1);
    }

    #[derive(Default)]
    pub(super) struct LoseReply {
        inner: MemoryAtomicDurableStore,
        pub(super) lose: AtomicBool,
    }

    #[async_trait]
    impl AtomicDurableStore for LoseReply {
        async fn commit(&self, request: DurableCommitRequest) -> Result<(), DurableError> {
            self.commit_with_validity(request, None).await
        }

        async fn commit_with_validity(
            &self,
            request: DurableCommitRequest,
            validity: Option<std::ops::Range<u64>>,
        ) -> Result<(), DurableError> {
            self.inner.commit_with_validity(request, validity).await?;
            if self.lose.swap(false, Ordering::SeqCst) {
                return Err(DurableError::Unknown {
                    operation_id: "commit".into(),
                    reason: "lost receipt".into(),
                });
            }
            Ok(())
        }
    }

    #[async_trait]
    impl CheckpointStore for LoseReply {
        async fn save(&self, row: RunCheckpoint) -> Result<(), DurableError> {
            self.inner.save(row).await
        }
        async fn load(&self, key: &str) -> Result<Option<RunCheckpoint>, DurableError> {
            self.inner.load(key).await
        }
    }

    #[async_trait]
    impl EventStore for LoseReply {
        async fn append(&self, e: OrchestrationEvent) -> Result<(), DurableError> {
            self.inner.append(e).await
        }
        async fn read(&self, key: &str) -> Result<Vec<OrchestrationEvent>, DurableError> {
            self.inner.read(key).await
        }
    }

    #[tokio::test]
    async fn stream_credit_rejected_replay_does_not_ack_or_skip_the_frame() {
        let journal = ActorStreamJournal::new(Arc::new(LoseReply::default()));
        let id = id();
        journal.begin(&id, u64::MAX).await.unwrap();
        journal
            .append(&id, 0, Value::Integer(42), false)
            .await
            .unwrap();
        let sink = Arc::new(Sink::default());
        let checked = Arc::new(crate::stream::CheckedSink {
            inner: sink.clone(),
            limits: parrot_orchestration_core::ValueLimits {
                max_encoded_bytes: 1,
                ..Default::default()
            },
        });
        assert!(matches!(
            journal.replay(&id, "consumer", checked, 1).await,
            Err(ActorStreamRecoveryError::Sink(StreamSinkError::Rejected(_)))
        ));
        assert!(sink.0.lock().await.is_empty());
        let progress = journal
            .replay(&id, "consumer", sink.clone(), 1)
            .await
            .unwrap();
        assert_eq!(progress.next_sequence, 1);
        assert_eq!(*sink.0.lock().await, vec![chunk(0)]);
    }

    #[tokio::test]
    async fn lost_publication_and_consumer_receipts_reconcile_without_duplicate_delivery() {
        let store = Arc::new(LoseReply::default());
        let journal = ActorStreamJournal::new(store.clone());
        let id = id();
        journal.begin(&id, u64::MAX).await.unwrap();
        store.lose.store(true, Ordering::SeqCst);
        assert!(matches!(
            journal.append(&id, 0, Value::Integer(42), false).await,
            Err(DurableError::Unknown { .. })
        ));
        let sink = Arc::new(Sink::default());
        store.lose.store(true, Ordering::SeqCst);
        assert!(matches!(journal.replay(&id, "c", sink.clone(), 2).await,
            Err(ActorStreamRecoveryError::Durable(DurableError::Unknown{operation_id,..})) if operation_id=="commit"));
        let fresh = ActorStreamJournal::new(store);
        let partial = fresh.replay(&id, "c", sink.clone(), 2).await.unwrap();
        assert_eq!(
            partial,
            ActorStreamProgress {
                next_sequence: 1,
                summary: None
            }
        );
        assert_eq!(*sink.0.lock().await, vec![chunk(0)]);
        fresh.append(&id, 1, Value::Null, true).await.unwrap();
        assert!(fresh.append(&id, 2, Value::Null, true).await.is_err());
        let end = fresh.replay(&id, "c", sink.clone(), 1).await.unwrap();
        assert_eq!(
            end,
            ActorStreamProgress {
                next_sequence: 2,
                summary: Some(Value::Null)
            }
        );
        assert_eq!(sink.0.lock().await.len(), 2);
    }

    #[tokio::test]
    async fn cancellation_during_send_keeps_data_unacknowledged() {
        cancel_in_flight(false).await;
    }

    #[tokio::test]
    async fn cancellation_during_close_keeps_summary_unacknowledged() {
        cancel_in_flight(true).await;
    }

    async fn cancel_in_flight(terminal: bool) {
        struct Blocked(tokio::sync::Notify);

        #[async_trait]
        impl StreamSink for Blocked {
            async fn send(&self, chunk: StreamChunk) -> Result<(), StreamSinkError> {
                if !chunk.is_final {
                    self.0.notified().await;
                }
                Ok(())
            }
            async fn close(&self) -> Result<(), StreamSinkError> {
                self.0.notified().await;
                Ok(())
            }
            async fn cancel(&self, _: &str) {
                self.0.notify_one();
            }
        }

        let db = Arc::new(MemoryAtomicDurableStore::default());
        let journal = ActorStreamJournal::new(db.clone());
        let id = id();
        journal.begin(&id, u64::MAX).await.unwrap();
        journal
            .append(&id, 0, Value::Integer(42), terminal)
            .await
            .unwrap();
        let receiver = journal
            .subscribe(id.clone(), "c", Arc::new(Blocked(Default::default())))
            .unwrap();
        let frame = StreamChunk {
            is_final: terminal,
            ..chunk(0)
        };
        let mut delivery = Box::pin(async {
            receiver.send(frame.clone()).await?;
            if terminal {
                receiver.close().await?;
            }
            Ok::<_, StreamSinkError>(())
        });
        assert!(futures::poll!(&mut delivery).is_pending());
        receiver.cancel("lease revoked").await;
        let result = delivery.await;
        assert!(result.is_err(), "cancelled delivery was acknowledged");
        assert!(db
            .load(&key_for(&id, "c").unwrap())
            .await
            .unwrap()
            .is_none());
        let sink = Arc::new(Sink::default());
        let progress = journal.replay(&id, "c", sink.clone(), 1).await.unwrap();
        assert_eq!(progress.next_sequence, 1);
        assert_eq!(progress.summary.is_some(), terminal);
        assert_eq!(*sink.0.lock().await, vec![frame]);
    }

    #[tokio::test]
    async fn concurrent_invocations_and_forged_frames_cannot_replace_confirmed_output() {
        let db = Arc::new(MemoryAtomicDurableStore::default());
        let journal = ActorStreamJournal::new(db.clone());
        let id = id();
        let (left, right) =
            tokio::join!(journal.begin(&id, u64::MAX), journal.begin(&id, u64::MAX));
        assert_ne!(left.is_ok(), right.is_ok());
        assert!(journal
            .append(&id, 1, Value::Integer(42), false)
            .await
            .is_err());
        journal
            .append(&id, 0, Value::Integer(42), false)
            .await
            .unwrap();
        let mut other = id.clone();
        other.attempt += 1;
        assert!(journal.progress(&other).await.is_err());
        assert!(journal.append(&other, 1, Value::Null, true).await.is_err());
        let sink = Arc::new(Sink::default());
        assert!(journal
            .subscribe(id.clone(), "../escape", sink.clone())
            .is_err());
        let receiver = journal.subscribe(id.clone(), "c", sink.clone()).unwrap();
        for forged in [
            StreamChunk {
                is_final: true,
                ..chunk(0)
            },
            StreamChunk {
                content: Value::Null,
                ..chunk(0)
            },
            chunk(1),
        ] {
            assert!(receiver.send(forged).await.is_err());
        }
        assert!(sink.0.lock().await.is_empty());
        receiver.send(chunk(0)).await.unwrap();
        assert!(receiver.close().await.is_err());
        assert!(journal
            .subscribe(id.clone(), "c", sink.clone())
            .unwrap()
            .send(chunk(0))
            .await
            .is_err());
        assert_eq!(*sink.0.lock().await, vec![chunk(0)]);
        let key = key_for(&id, "c").unwrap();
        db.save(snapshot(&id, &key, 4, None)).await.unwrap();
        assert!(journal.replay(&id, "c", sink.clone(), 8).await.is_err());
        let key = stream_key(&id);
        db.save(snapshot(&id, &key, 4, None)).await.unwrap();
        assert!(journal.replay(&id, "other", sink.clone(), 8).await.is_err());
        assert_eq!(sink.0.lock().await.len(), 1);
    }
}
