//! Bind a logical operation before Open. Lost replies cannot authorize a second producer.
use super::*;
use crate::{ActorNodeAdapter, NodeContext, NodeSpec, ResolutionProof};
use crate::{NodeError, NodeExecutor, NodeOutcome, ResourceCost, RuntimeError};
use parrot_orchestration_runtime::ResolutionStop;
use sha2::{Digest, Sha256};

#[derive(Clone)]
pub(crate) struct Subscription {
    journal: ActorStreamJournal,
    consumer: String,
}

fn invalid() -> DurableError {
    DurableError::Conflict
}

fn identity(ctx: &NodeContext, nonce: [u8; 16]) -> ActorStreamId {
    ActorStreamId {
        tenant_id: ctx.tenant_id.clone(),
        application_id: ctx.application_id.clone(),
        operation_id: format!("{}:{}", ctx.run_id, ctx.step_id),
        attempt: ctx.attempt,
        nonce,
    }
}

fn key(ctx: &NodeContext) -> Result<String, DurableError> {
    let parts = [
        &ctx.tenant_id,
        &ctx.application_id,
        &ctx.runtime_id,
        &ctx.run_id,
        &ctx.step_id,
    ];
    if parts.iter().any(|s| s.trim().is_empty()) || ctx.attempt == 0 {
        return Err(invalid());
    }
    let bytes = serde_json::to_vec(&parts).map_err(|_| invalid())?;
    Ok(format!("actor-op-v1-{:x}", Sha256::digest(bytes)))
}

impl Subscription {
    fn binding(
        &self,
        actor: &str,
        node: &NodeSpec,
        ctx: &NodeContext,
        id: &ActorStreamId,
    ) -> Result<RunCheckpoint, DurableError> {
        if node.id != ctx.node_id || actor.is_empty() {
            return Err(invalid());
        }
        let mut record = snapshot(id, &key(ctx)?, 1, None);
        record.flow_id = "actor-stream-operation".into();
        let payload = serde_json::to_vec(&(
            &record.run_id,
            id,
            &self.consumer,
            actor,
            node,
            ctx.flow_version,
            &ctx.input,
            &ctx.state,
            &ctx.metadata,
            &ctx.capabilities,
        ))
        .map_err(|_| invalid())?;
        record.input = Some(Value::Bytes(Sha256::digest(payload).to_vec()));
        Ok(record)
    }

    async fn lookup(
        &self,
        actor: &str,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<ActorStreamId>, DurableError> {
        let Some(row) = self.journal.store.load(&key(ctx)?).await? else {
            return Ok(None);
        };
        let Value::List(fields) = &row.state.value else {
            return Err(invalid());
        };
        let Some(Value::Bytes(bytes)) = fields.last() else {
            return Err(invalid());
        };
        let id = identity(ctx, bytes.as_slice().try_into().map_err(|_| invalid())?);
        if row != self.binding(actor, node, ctx, &id)? {
            return Err(invalid());
        }
        Ok(Some(id))
    }

    pub(crate) async fn admit(
        &self,
        actor: &str,
        node: &NodeSpec,
        ctx: &NodeContext,
        nonce: [u8; 16],
    ) -> Result<Option<ResolutionProof>, DurableError> {
        let id = identity(ctx, nonce);
        let checkpoint = self.binding(actor, node, ctx, &id)?;
        let result = self
            .journal
            .store
            .commit(DurableCommitRequest {
                checkpoint,
                expected_checkpoint_version: 0,
                expected_event_sequence: 0,
                events: vec![],
                effects: vec![],
                fencing_token: 1,
            })
            .await;
        match result {
            Ok(()) => Ok(None),
            Err(DurableError::Conflict) => self.proof(actor, node, ctx).await.map(Some),
            Err(error) => Err(error),
        }
    }

    pub(crate) fn subscribe(
        &self,
        id: &ActorStreamId,
        sink: Arc<dyn StreamSink>,
    ) -> Result<Arc<dyn StreamSink>, DurableError> {
        Ok(self.journal.subscribe(id.clone(), &self.consumer, sink)?)
    }

    pub(crate) async fn proof(
        &self,
        actor: &str,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<ResolutionProof, DurableError> {
        let Some(id) = self.lookup(actor, node, ctx).await? else {
            return Ok(ResolutionProof::Pending);
        };
        let source = match self.journal.producer(&id).await? {
            Some(Producer::Stopped(cause)) => {
                return Ok(ResolutionProof::Stopped {
                    cause,
                    metering: None,
                })
            }
            Some(Producer::Frames(source)) => source,
            None => return Ok(ResolutionProof::Pending),
        };
        let Some(ack) = self
            .journal
            .load(&id, &key_for(&id, &self.consumer)?)
            .await?
        else {
            return Ok(ResolutionProof::Pending);
        };
        let Some(summary) = ack.output else {
            return Ok(ResolutionProof::Pending);
        };
        if source.next_sequence != ack.checkpoint_version
            || source.summary.as_ref() != Some(&summary)
        {
            return Err(invalid());
        }
        let last = source.next_sequence.checked_sub(1).ok_or_else(invalid)?;
        let key = stream_key(&id);
        let cursor = EventCursor {
            run_id: key.clone(),
            offset: last.try_into().map_err(|_| invalid())?,
        };
        let page = self.journal.store.read_from(&key, Some(&cursor), 1).await?;
        if page.next.is_some() || page.events != [event(&key, last, summary.clone(), true)] {
            return Err(invalid());
        }
        let last = last.try_into().map_err(|_| invalid())?;
        Ok(ResolutionProof::Ready(super::super::stream_output(
            summary, last,
        )))
    }
}

impl ActorNodeAdapter {
    /// Bind before Open. The producer must share this tenant-scoped journal.
    /// The caller authorizes access to the journal and the consumer.
    pub fn with_durable_stream(
        self,
        journal: ActorStreamJournal,
        consumer: &str,
        factory: impl Fn(&ActorStreamId) -> Arc<dyn StreamSink> + Send + Sync + 'static,
    ) -> Result<Self, DurableError> {
        super::validate_consumer(consumer)?;
        let mut adapter = self.with_incremental_stream(factory);
        adapter.durable = Some(Subscription {
            journal,
            consumer: consumer.into(),
        });
        Ok(adapter)
    }

    /// Redeliver only unacknowledged frames, without contacting the actor.
    /// Use the authorized original context from the checkpoint.
    pub async fn replay_stream(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        limit: usize,
    ) -> Result<ActorStreamProgress, ActorStreamRecoveryError> {
        let sub = self.durable.as_ref().ok_or_else(invalid)?;
        let factory = self.incremental.as_ref().ok_or_else(invalid)?;
        ActorStreamRecovery {
            actor: self.actor.path(),
            subscription: sub.clone(),
        }
        .replay_stream(node, ctx, limit, |id| factory(id))
        .await
    }
}

/// Recovery-only replacement for a durable stream node. It has
/// no ActorRef and cannot open a producer, even if the peer becomes reachable.
#[derive(Clone)]
pub struct ActorStreamRecovery {
    pub(crate) actor: String,
    pub(crate) subscription: Subscription,
}

impl ActorStreamRecovery {
    /// Supply the original actor path and consumer from a trusted deployment.
    pub fn new(
        actor: String,
        journal: ActorStreamJournal,
        consumer: &str,
    ) -> Result<Self, DurableError> {
        super::validate_consumer(consumer)?;
        if actor.trim().is_empty() {
            return Err(invalid());
        }
        Ok(Self {
            actor,
            subscription: Subscription {
                journal,
                consumer: consumer.into(),
            },
        })
    }

    /// Look up the original invocation for an authenticated ledger query.
    pub async fn invocation(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<ActorStreamId, DurableError> {
        self.subscription
            .lookup(&self.actor, node, ctx)
            .await?
            .ok_or_else(invalid)
    }

    /// Import a trusted business decision without opening the producer.
    /// Successful output still requires consumer replay and acknowledgement.
    pub async fn reconcile(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        receipt: &ActorStreamReceipt,
    ) -> Result<(), DurableError> {
        let id = self.invocation(node, ctx).await?;
        self.subscription.journal.reconcile(&id, receipt).await
    }

    /// Replay a bounded page after current authorization has been checked.
    pub async fn replay_stream(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        limit: usize,
        factory: impl FnOnce(&ActorStreamId) -> Arc<dyn StreamSink>,
    ) -> Result<ActorStreamProgress, ActorStreamRecoveryError> {
        let sub = &self.subscription;
        let id = self.invocation(node, ctx).await?;
        sub.journal
            .replay(&id, &sub.consumer, factory(&id), limit)
            .await
    }
}

#[async_trait]
impl NodeExecutor for ActorStreamRecovery {
    async fn resolution_proof(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        if operation != format!("{}:{}", ctx.run_id, ctx.step_id) {
            return Err(RuntimeError::InvalidInput(
                "actor operation mismatch".into(),
            ));
        }
        self.subscription
            .proof(&self.actor, node, ctx)
            .await
            .map_err(|_| RuntimeError::Unknown {
                node: node.id.clone(),
                operation_id: operation.into(),
                reason: "actor stream receipt unavailable or inconsistent".into(),
            })
    }

    async fn recover_attempt(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        let operation = format!("{}:{}", ctx.run_id, ctx.step_id);
        Ok(match self.resolution_proof(node, ctx, &operation).await? {
            ResolutionProof::Ready(output) => Some(NodeOutcome::Completed {
                output,
                state_patch: None,
            }),
            ResolutionProof::Stopped {
                cause: ResolutionStop::Cancelled,
                ..
            } => Some(NodeOutcome::Cancelled),
            ResolutionProof::Stopped {
                cause: ResolutionStop::Failed(code),
                ..
            } => Some(NodeOutcome::Failed(crate::NodeFailure {
                message: code.clone(),
                code,
                retryable: false,
            })),
            _ => None,
        })
    }

    fn reservation(&self, _node: &NodeSpec, _context: &NodeContext) -> ResourceCost {
        ResourceCost {
            external_calls: 1,
            ..Default::default()
        }
    }

    fn interrupted_operation_id(&self, _node: &NodeSpec, context: &NodeContext) -> Option<String> {
        Some(format!("{}:{}", context.run_id, context.step_id))
    }
    async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
        Err(NodeError::NonRetryable(
            "actor stream recovery cannot dispatch".into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::LoseReply;
    use super::*;
    use parrot_orchestration_core::{ExecutionProfile, SchemaDescriptor, SchemaKind, SchemaSource};
    use std::sync::atomic::Ordering;

    #[tokio::test]
    async fn lost_admission_reply_and_damaged_identity_never_allow_second_open() {
        let store = Arc::new(LoseReply::default());
        let reader = ActorStreamRecovery::new(
            "target".into(),
            ActorStreamJournal::new(store.clone()),
            "primary",
        )
        .unwrap();
        let sub = &reader.subscription;
        let schema = SchemaDescriptor {
            id: "bytes".into(),
            version: 1,
            kind: SchemaKind::Bytes,
            source: SchemaSource::Native,
        };
        let node = NodeSpec {
            id: "node".into(),
            kind: "stream".into(),
            version: "1".into(),
            execution: ExecutionProfile::Inline,
            config: Value::Null,
            input_schema: schema.clone(),
            output_schema: schema,
            timeout_ms: None,
            max_attempts: 1,
            metadata: Default::default(),
            required_capabilities: Default::default(),
        };
        let ctx = NodeContext {
            application_id: "app".into(),
            tenant_id: "tenant".into(),
            runtime_id: "runtime".into(),
            flow_version: 1,
            run_id: "run".into(),
            node_id: node.id.clone(),
            step_id: "step".into(),
            attempt: 1,
            metadata: Default::default(),
            capabilities: Default::default(),
            deadline_unix_ms: None,
            trace: Default::default(),
            budget: Default::default(),
            input: Value::Bytes(vec![0, 255]),
            state: RunState::new(Value::Null),
        };
        store.lose.store(true, Ordering::SeqCst);
        assert!(matches!(
            sub.admit("target", &node, &ctx, [1; 16]).await,
            Err(DurableError::Unknown { .. })
        ));
        assert_eq!(
            sub.admit("target", &node, &ctx, [2; 16]).await.unwrap(),
            Some(ResolutionProof::Pending)
        );
        let mut row = store.load(&key(&ctx).unwrap()).await.unwrap().unwrap();
        row.input = None;
        store.save(row).await.unwrap();
        assert!(sub.admit("target", &node, &ctx, [3; 16]).await.is_err());
        assert!(reader.recover_attempt(&node, &ctx).await.is_err());
    }
}
