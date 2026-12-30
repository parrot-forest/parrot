//! Durable tell admission and reconciliation. Only a trusted business handler
//! may claim a request. Transport acknowledgement alone never settles a tell.
use super::*;
use parrot_orchestration_core::{
    EventKind, OrchestrationEvent, OrchestrationValue as Value, RunState,
};
use parrot_orchestration_runtime::{
    AtomicDurableStore, CheckpointStatus, CheckpointStore, DurableCommitRequest, DurableError,
    EventStore, ResolutionStop, RunCheckpoint,
};
use sha2::{Digest, Sha256};

trait Store: AtomicDurableStore + CheckpointStore + EventStore {}
impl<T: AtomicDurableStore + CheckpointStore + EventStore> Store for T {}

#[derive(Clone)]
pub struct ActorTellJournal {
    store: Arc<dyn Store>,
    tenant: String,
    application: String,
    runtime: String,
    actor: String,
}

/// A business decision, including a confirmed stop. A missing response is
/// never a decision. Failure codes are short public identifiers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ActorTellOutcome {
    Completed,
    Cancelled,
    Failed { code: String },
}

/// Store this with the business transaction. Only accept receipts retrieved
/// from an authenticated ledger. The binding detects mixups, not forgery.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActorTellReceipt {
    binding: [u8; 32],
    reference: String,
    outcome: ActorTellOutcome,
}

impl ActorTellReceipt {
    pub fn reference(&self) -> &str {
        &self.reference
    }
    pub fn outcome(&self) -> &ActorTellOutcome {
        &self.outcome
    }

    fn validate(&self, binding: &Binding, nonce: [u8; 16]) -> Result<(), DurableError> {
        if digest(&(binding, nonce, &self.reference, &self.outcome))? != self.binding
            || !valid(&self.reference)
            || matches!(&self.outcome, ActorTellOutcome::Failed { code }
                if code.is_empty() || code.len()>64 || !code.bytes().all(|c|c.is_ascii_alphanumeric() || matches!(c,b'-'|b'_'|b'.')))
        {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }
}

fn valid(text: &str) -> bool {
    !text.trim().is_empty() && text.len() <= 256 && !text.chars().any(char::is_control)
}

fn digest(value: &impl Serialize) -> Result<[u8; 32], DurableError> {
    let bytes = serde_json::to_vec(value).map_err(|_| DurableError::Conflict)?;
    Ok(Sha256::digest(bytes).into())
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    key: String,
    intent: [u8; 32],
    request: [u8; 32],
}

pub(super) enum Admission {
    Dispatch(Binding),
    Replay(NodeOutcome),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
enum Phase {
    Offered,
    Withdrawn,
    Claimed([u8; 16]),
    Settled([u8; 16], ActorTellReceipt),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    binding: Binding,
    phase: Phase,
}

impl Record {
    fn version(&self) -> u64 {
        match self.phase {
            Phase::Offered => 1,
            Phase::Claimed(_) | Phase::Withdrawn => 2,
            Phase::Settled(..) => 3,
        }
    }

    fn event(&self) -> Result<OrchestrationEvent, DurableError> {
        let key = &self.binding.key;
        Ok(OrchestrationEvent {
            event_id: format!("{key}-{}", self.version()),
            run_id: key.clone(),
            step_id: None,
            node_id: None,
            kind: match self.phase {
                Phase::Offered => EventKind::NodeScheduled,
                Phase::Claimed(_) => EventKind::CommandClaimed,
                Phase::Withdrawn => EventKind::RunCancelled,
                Phase::Settled(..) => EventKind::CommandSettled,
            },
            payload: Some(Value::Bytes(digest(self)?.to_vec())),
        })
    }

    fn checkpoint(&self) -> Result<RunCheckpoint, DurableError> {
        let completed = matches!(self.phase, Phase::Withdrawn | Phase::Settled(..));
        Ok(RunCheckpoint {
            admission: None,
            run_id: self.binding.key.clone(),
            flow_id: "actor-tell".into(),
            flow_version: 1,
            state: RunState::new(Value::Bytes(
                serde_json::to_vec(self).map_err(|_| DurableError::Conflict)?,
            )),
            checkpoint_version: self.version(),
            fencing_token: self.version(),
            completed,
            output: None,
            steps: 0,
            input: None,
            pending: Default::default(),
            completed_nodes: Default::default(),
            terminal: vec![],
            events: vec![],
            active_nodes: vec![],
            status: if completed {
                CheckpointStatus::Completed
            } else {
                CheckpointStatus::InProgress
            },
        })
    }

    fn terminal(&self) -> Option<ActorTellOutcome> {
        match &self.phase {
            Phase::Settled(_, receipt) => Some(receipt.outcome.clone()),
            Phase::Withdrawn => Some(ActorTellOutcome::Cancelled),
            _ => None,
        }
    }
}

impl ActorTellOutcome {
    pub(super) fn node(self) -> NodeOutcome {
        match self {
            Self::Completed => NodeOutcome::Completed {
                output: Value::Null,
                state_patch: None,
            },
            Self::Cancelled => NodeOutcome::Cancelled,
            Self::Failed { code } => NodeOutcome::Failed(NodeFailure {
                message: code.clone(),
                code,
                retryable: false,
            }),
        }
    }
}

/// Exclusive proof of target-side admission. A dropped claim never permits
/// automatic redispatch. Persist its receipt alongside the business result.
pub struct ActorTellClaim {
    journal: ActorTellJournal,
    binding: Binding,
    nonce: [u8; 16],
}

impl ActorTellClaim {
    pub fn receipt(
        &self,
        reference: impl Into<String>,
        outcome: ActorTellOutcome,
    ) -> Result<ActorTellReceipt, DurableError> {
        let reference = reference.into();
        let receipt = ActorTellReceipt {
            binding: digest(&(&self.binding, self.nonce, &reference, &outcome))?,
            reference,
            outcome,
        };
        receipt.validate(&self.binding, self.nonce)?;
        Ok(receipt)
    }

    /// Only after business commit. A lost acknowledgement may be retried
    /// with the identical receipt, including from another process.
    pub async fn settle(&self, receipt: &ActorTellReceipt) -> Result<(), DurableError> {
        self.journal
            .settle(&self.binding, self.nonce, receipt)
            .await
    }
}

impl ActorTellJournal {
    /// Use a dedicated, tenant-scoped atomic store shared by sender and target.
    /// The actor path is the original address as seen by the sender.
    pub fn new<S: AtomicDurableStore + CheckpointStore + EventStore + 'static>(
        store: Arc<S>,
        tenant: &str,
        application: &str,
        runtime: &str,
        actor: &str,
    ) -> Result<Self, DurableError> {
        if ![tenant, application, runtime, actor].into_iter().all(valid) {
            return Err(DurableError::Conflict);
        }
        Ok(Self {
            store,
            tenant: tenant.into(),
            application: application.into(),
            runtime: runtime.into(),
            actor: actor.into(),
        })
    }

    fn key(&self, run: &str, step: &str) -> Result<String, DurableError> {
        if !valid(run) || !valid(step) {
            return Err(DurableError::Conflict);
        }
        let parts = [&self.tenant, &self.application, &self.runtime, run, step];
        let bytes = serde_json::to_vec(&parts).map_err(|_| DurableError::Conflict)?;
        Ok(format!("actor-tell-v1-{:x}", Sha256::digest(bytes)))
    }

    pub(super) fn intent(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<[u8; 32], DurableError> {
        if ctx.tenant_id != self.tenant
            || ctx.application_id != self.application
            || ctx.runtime_id != self.runtime
            || ctx.node_id != node.id
            || ctx.attempt == 0
        {
            return Err(DurableError::Conflict);
        }
        digest(&(
            &self.actor,
            self.key(&ctx.run_id, &ctx.step_id)?,
            node,
            ctx.flow_version,
            ctx.attempt,
            &ctx.input,
            &ctx.state,
            &ctx.metadata,
            &ctx.capabilities,
        ))
    }

    async fn commit(&self, record: &Record, deadline: Option<u64>) -> Result<(), DurableError> {
        let version = record.version();
        // Only admission grants new work. A withdrawal or business receipt
        // must remain recordable after the original deadline.
        let validity = match record.phase {
            Phase::Offered | Phase::Claimed(_) => Some(0..deadline.ok_or(DurableError::Conflict)?),
            Phase::Withdrawn | Phase::Settled(..) => None,
        };
        self.store
            .commit_with_validity(
                DurableCommitRequest {
                    checkpoint: record.checkpoint()?,
                    expected_checkpoint_version: version - 1,
                    expected_event_sequence: version - 1,
                    events: vec![record.event()?],
                    effects: vec![],
                    fencing_token: version,
                },
                validity,
            )
            .await
    }

    async fn load(&self, key: &str) -> Result<Option<Record>, DurableError> {
        let Some(row) = self.store.load(key).await? else {
            return Ok(None);
        };
        let Value::Bytes(bytes) = &row.state.value else {
            return Err(DurableError::Conflict);
        };
        if bytes.len() > 8192 {
            return Err(DurableError::Conflict);
        }
        let record: Record = serde_json::from_slice(bytes).map_err(|_| DurableError::Conflict)?;
        if record.binding.key != key || record.checkpoint()? != row {
            return Err(DurableError::Conflict);
        }
        let mut history = vec![Record {
            binding: record.binding.clone(),
            phase: Phase::Offered,
        }
        .event()?];
        if let Phase::Settled(nonce, receipt) = &record.phase {
            receipt.validate(&record.binding, *nonce)?;
            history.push(
                Record {
                    binding: record.binding.clone(),
                    phase: Phase::Claimed(*nonce),
                }
                .event()?,
            );
        }
        if record.version() > 1 {
            history.push(record.event()?);
        }
        let page = self.store.read_from(key, None, 4).await?;
        // A concurrent transition can extend a pending prefix. It cannot
        // extend a terminal one. Never promote a stale prefix to success.
        if !page.events.starts_with(&history)
            || page.next.is_some()
            || page.events.len() > 3
            || (record.terminal().is_some() && page.events != history)
        {
            return Err(DurableError::Conflict);
        }
        Ok(Some(record))
    }

    async fn original(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<Record>, DurableError> {
        let intent = self.intent(node, ctx)?;
        let row = self.load(&self.key(&ctx.run_id, &ctx.step_id)?).await?;
        if row.as_ref().is_some_and(|r| r.binding.intent != intent) {
            return Err(DurableError::Conflict);
        }
        Ok(row)
    }

    /// Only the successful CAS owner can dispatch. A conflicting call can
    /// return a recorded decision, never a second delivery permit.
    pub(super) async fn offer(
        &self,
        request: &mut ActorNodeRequest,
        intent: [u8; 32],
    ) -> Result<Admission, DurableError> {
        let key = self.key(&request.run_id, &request.step_id)?;
        request.idempotency_key = key.clone();
        let binding = Binding {
            key: key.clone(),
            intent,
            request: digest(&(&self.actor, &*request))?,
        };
        let row = Record {
            binding,
            phase: Phase::Offered,
        };
        match self.commit(&row, request.deadline_unix_ms).await {
            Ok(()) => Ok(Admission::Dispatch(row.binding)),
            Err(DurableError::Conflict | DurableError::Fenced) => {
                let current = self.load(&key).await?.ok_or(DurableError::Conflict)?;
                if current.binding.intent != intent {
                    return Err(DurableError::Conflict);
                }
                Ok(Admission::Replay(
                    current
                        .terminal()
                        .map(ActorTellOutcome::node)
                        .unwrap_or_else(|| unknown(&request.operation_id)),
                ))
            }
            Err(error) => Err(error),
        }
    }

    pub(super) async fn decision(&self, binding: &Binding) -> Option<NodeOutcome> {
        let row = self.load(&binding.key).await.ok()??;
        if row.binding != *binding {
            return None;
        }
        row.terminal().map(ActorTellOutcome::node)
    }

    /// Call after authenticating the sender and checking live authorization.
    /// Only Some(claim) permits business execution. None includes an expired,
    /// withdrawn or previously claimed invocation. No claim is ever recycled.
    pub async fn claim(
        &self,
        request: &ActorNodeRequest,
    ) -> Result<Option<ActorTellClaim>, DurableError> {
        let key = self.key(&request.run_id, &request.step_id)?;
        if request.tenant_id != self.tenant
            || request.application_id != self.application
            || request.operation_id != format!("{}:{}", request.run_id, request.step_id)
            || request.idempotency_key != key
        {
            return Err(DurableError::Conflict);
        }
        request
            .input
            .validate(Default::default())
            .map_err(|_| DurableError::Conflict)?;
        let row = self.load(&key).await?.ok_or(DurableError::Conflict)?;
        if row.binding.request != digest(&(&self.actor, request))? {
            return Err(DurableError::Conflict);
        }
        let deadline = request.deadline_unix_ms.ok_or(DurableError::Conflict)?;
        if !matches!(row.phase, Phase::Offered) || now_unix_ms() >= deadline {
            return Ok(None);
        }
        let nonce = *parrot_api::message::MessageId::new_v4().as_bytes();
        let claimed = Record {
            binding: row.binding.clone(),
            phase: Phase::Claimed(nonce),
        };
        match self.commit(&claimed, Some(deadline)).await {
            Ok(()) => {
                let claim = ActorTellClaim {
                    journal: self.clone(),
                    binding: row.binding,
                    nonce,
                };
                if now_unix_ms() >= deadline {
                    // The exclusive owner has not handed the operation to the handler.
                    claim
                        .settle(
                            &claim
                                .receipt("expired-before-dispatch", ActorTellOutcome::Cancelled)?,
                        )
                        .await?;
                    return Ok(None);
                }
                Ok(Some(claim))
            }
            Err(DurableError::Conflict | DurableError::Fenced) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// A request that lost the race with a claim remains uncertain until
    /// the handler supplies its terminal business receipt.
    pub async fn withdraw_unclaimed(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<bool, DurableError> {
        let Some(row) = self.original(node, ctx).await? else {
            return Ok(false);
        };
        match row.phase {
            Phase::Withdrawn => return Ok(true),
            Phase::Offered => (),
            _ => return Ok(false),
        }
        self.withdraw(row.binding).await
    }

    pub(super) async fn withdraw(&self, binding: Binding) -> Result<bool, DurableError> {
        let withdrawn = Record {
            binding,
            phase: Phase::Withdrawn,
        };
        match self.commit(&withdrawn, None).await {
            Ok(()) => Ok(true),
            Err(DurableError::Conflict | DurableError::Fenced) => {
                Ok(self.load(&withdrawn.binding.key).await? == Some(withdrawn))
            }
            Err(e) => Err(e),
        }
    }

    async fn settle(
        &self,
        binding: &Binding,
        nonce: [u8; 16],
        receipt: &ActorTellReceipt,
    ) -> Result<(), DurableError> {
        receipt.validate(binding, nonce)?;
        let expected = Record {
            binding: binding.clone(),
            phase: Phase::Settled(nonce, receipt.clone()),
        };
        let current = self
            .load(&binding.key)
            .await?
            .ok_or(DurableError::Conflict)?;
        if current == expected {
            return Ok(());
        }
        if current.binding != *binding || current.phase != Phase::Claimed(nonce) {
            return Err(DurableError::Conflict);
        }
        if let Err(error) = self.commit(&expected, None).await {
            if self.load(&binding.key).await?.as_ref() != Some(&expected) {
                return Err(error);
            }
        }
        Ok(())
    }

    /// Import a receipt read from the authoritative business transaction.
    /// This path has no access to the actor or its original execution logic.
    pub async fn reconcile(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        receipt: &ActorTellReceipt,
    ) -> Result<(), DurableError> {
        let row = self
            .original(node, ctx)
            .await?
            .ok_or(DurableError::Conflict)?;
        let nonce = match row.phase {
            Phase::Claimed(nonce) | Phase::Settled(nonce, _) => nonce,
            _ => return Err(DurableError::Conflict),
        };
        self.settle(&row.binding, nonce, receipt).await
    }

    /// Read-only operation key for a trusted external ledger lookup.
    pub fn ledger_key(&self, node: &NodeSpec, ctx: &NodeContext) -> Result<String, DurableError> {
        self.intent(node, ctx)?;
        self.key(&ctx.run_id, &ctx.step_id)
    }

    pub(super) async fn outcome(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<ActorTellOutcome>, RuntimeError> {
        self.original(node, ctx)
            .await
            .map(|row| row.and_then(|r| r.terminal()))
            .map_err(|_| RuntimeError::Unknown {
                node: node.id.clone(),
                operation_id: format!("{}:{}", ctx.run_id, ctx.step_id),
                reason: "actor tell evidence unavailable or inconsistent".into(),
            })
    }
}

pub(super) fn unknown(operation: &str) -> NodeOutcome {
    NodeOutcome::Unknown {
        operation_id: operation.into(),
        reason: "actor tell has no confirmed business receipt".into(),
    }
}

/// The same journal can replace the sender when recovering a checkpoint
/// without an actor connection. It cannot start any new operations.
#[async_trait]
impl NodeExecutor for ActorTellJournal {
    fn reservation(&self, _: &NodeSpec, _: &NodeContext) -> ResourceCost {
        ResourceCost {
            external_calls: 1,
            ..Default::default()
        }
    }

    fn interrupted_operation_id(&self, _: &NodeSpec, ctx: &NodeContext) -> Option<String> {
        Some(format!("{}:{}", ctx.run_id, ctx.step_id))
    }

    async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
        Err(NodeError::NonRetryable(
            "actor tell recovery cannot dispatch".into(),
        ))
    }

    async fn resolution_proof(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        if operation != format!("{}:{}", ctx.run_id, ctx.step_id) {
            return Err(RuntimeError::InvalidInput(
                "actor tell operation mismatch".into(),
            ));
        }
        Ok(match self.outcome(node, ctx).await? {
            None => ResolutionProof::Pending,
            Some(ActorTellOutcome::Completed) => ResolutionProof::Ready(Value::Null),
            Some(ActorTellOutcome::Cancelled) => ResolutionProof::Stopped {
                cause: ResolutionStop::Cancelled,
                metering: None,
            },
            Some(ActorTellOutcome::Failed { code }) => ResolutionProof::Stopped {
                cause: ResolutionStop::Failed(code),
                metering: None,
            },
        })
    }

    async fn recover_attempt(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        Ok(self.outcome(node, ctx).await?.map(ActorTellOutcome::node))
    }
}

impl ActorNodeAdapter {
    /// Require a durable business decision even when the transport reports
    /// handler completion. Configure the identical journal at the target.
    pub fn with_durable_tell(self, journal: ActorTellJournal) -> Result<Self, DurableError> {
        if self.actor.path() != journal.actor {
            return Err(DurableError::Conflict);
        }
        let mut adapter = self.with_tell();
        adapter.tell_journal = Some(journal);
        Ok(adapter)
    }
}
