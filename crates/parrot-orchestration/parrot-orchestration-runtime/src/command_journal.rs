//! Two conditional appends per command. A claim alone never authorizes a retry.
use super::*;
use sha2::{Digest, Sha256};

pub(super) struct CommandJournal {
    store: Arc<dyn AtomicEventStore>,
    policy: [u8; 32],
}

impl MemoryControlPlane {
    /// Persist command ownership and receipts. Use a trusted revision for the
    /// deployment's authorization policy and an append-only, tenant-safe store.
    /// All replicas accepting this command namespace must use the same store.
    pub fn with_command_journal(
        mut self,
        store: Arc<dyn AtomicEventStore>,
        revision: &str,
    ) -> Result<Self, ControlPlaneError> {
        if revision.trim().is_empty() || self.journal.is_some() {
            return Err(ControlPlaneError::Rejected(
                "invalid command journal revision".into(),
            ));
        }
        let policy = digest(&(revision, self.runtime.flow(), self.runtime.capabilities()))?;
        self.journal = Some(Arc::new(CommandJournal { store, policy }));
        Ok(self)
    }
}

fn digest(data: &impl serde::Serialize) -> Result<[u8; 32], ControlPlaneError> {
    let bytes = serde_json::to_vec(data)
        .map_err(|_| ControlPlaneError::Rejected("invalid command identity".into()))?;
    Ok(Sha256::digest(bytes).into())
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Claim {
    owner: String,
    principal: [u8; 32],
    intent: [u8; 32],
    policy: [u8; 32],
}

#[derive(serde::Serialize, serde::Deserialize)]
enum Receipt {
    Success(CommandResult),
    Rejected,
    Deadline,
    Missing,
    Conflict,
}

fn journal_error() -> ControlPlaneError {
    ControlPlaneError::Durable("invalid command journal".into())
}

fn record(
    stream: &str,
    parent: &str,
    kind: EventKind,
    value: &impl serde::Serialize,
) -> Result<OrchestrationEvent, ControlPlaneError> {
    let bytes = serde_json::to_vec(value).map_err(|_| journal_error())?;
    let mut hash = Sha256::new();
    hash.update(stream.as_bytes());
    hash.update(parent.as_bytes());
    hash.update(&bytes);
    Ok(OrchestrationEvent {
        event_id: format!("command-{:x}", hash.finalize()),
        run_id: stream.into(),
        step_id: None,
        node_id: None,
        kind,
        payload: Some(OrchestrationValue::Bytes(bytes)),
    })
}

fn decode<T: serde::de::DeserializeOwned + serde::Serialize>(
    event: &OrchestrationEvent,
    stream: &str,
    parent: &str,
    kind: EventKind,
) -> Result<T, ControlPlaneError> {
    let Some(OrchestrationValue::Bytes(bytes)) = event.payload.as_ref() else {
        return Err(journal_error());
    };
    let value = serde_json::from_slice(bytes).map_err(|_| journal_error())?;
    if record(stream, parent, kind, &value)? != *event {
        return Err(journal_error());
    }
    Ok(value)
}

impl CommandJournal {
    pub(super) async fn submit(
        &self,
        plane: &MemoryControlPlane,
        envelope: CommandEnvelope,
    ) -> Result<CommandResult, ControlPlaneError> {
        if envelope.actor_id.trim().is_empty() {
            return Err(ControlPlaneError::Rejected("actor is required".into()));
        }
        let id = &envelope.command_id;
        let scope = digest(&(
            "parrot.command.v1",
            plane.runtime.application_id(),
            plane.runtime.runtime_id(),
            &envelope.tenant_id,
            id,
        ))?;
        let stream = format!("cmd-v1-{:x}", Sha256::digest(scope));
        let claim = Claim {
            // Conditional appends allow identical batch replay. Each contender
            // must submit distinct bytes, even for the same command.
            owner: uuid::Uuid::new_v4().to_string(),
            principal: digest(&(&envelope.tenant_id, &envelope.actor_id))?,
            intent: digest(&envelope.command)?,
            policy: self.policy,
        };
        let unknown = || ControlPlaneError::OutcomeUnknown(id.clone());
        let first = record(&stream, "", EventKind::CommandClaimed, &claim)?;
        if self
            .store
            .append_batch_if(&stream, 0, vec![first.clone()])
            .await
            .is_err()
        {
            let records = self.store.read(&stream).await.map_err(|_| unknown())?;
            let head = records.first().ok_or_else(unknown)?;
            let previous: Claim = decode(head, &stream, "", EventKind::CommandClaimed)?;
            if previous.principal != claim.principal || previous.policy != claim.policy {
                return Err(ControlPlaneError::Rejected(
                    "command principal or policy changed".into(),
                ));
            }
            if previous.intent != claim.intent {
                return Err(ControlPlaneError::IdempotencyConflict(id.clone()));
            }
            match records.as_slice() {
                [_, receipt] => {
                    let receipt =
                        decode(receipt, &stream, &head.event_id, EventKind::CommandSettled)?;
                    if envelope
                        .deadline_unix_ms
                        .is_some_and(|d| d <= now_unix_ms())
                    {
                        return Err(ControlPlaneError::DeadlineExceeded);
                    }
                    return match receipt {
                        Receipt::Success(result) if result.command_id == *id => {
                            if !matches!(&envelope.command, RunCommand::Cancel { .. }) {
                                plane.check_live_tenant(&envelope.tenant_id).await?;
                            }
                            plane
                                .ensure_run_tenant(&envelope.tenant_id, &result.run_id)
                                .await?;
                            Ok(result)
                        }
                        Receipt::Success(_) => Err(journal_error()),
                        Receipt::Rejected => {
                            Err(ControlPlaneError::Rejected("command rejected".into()))
                        }
                        Receipt::Deadline => Err(ControlPlaneError::DeadlineExceeded),
                        Receipt::Missing => {
                            Err(ControlPlaneError::Rejected("run unavailable".into()))
                        }
                        Receipt::Conflict => {
                            Err(ControlPlaneError::IdempotencyConflict(id.clone()))
                        }
                    };
                }
                // A lost write acknowledgement is safe to recover only within
                // the exact invocation that generated this fresh owner token.
                [_] if head == &first => {}
                [_] => return Err(unknown()),
                _ => return Err(journal_error()),
            }
        }
        let outcome = plane.execute_command(envelope.clone()).await;
        let receipt = match &outcome {
            Ok(result) => Receipt::Success(result.clone()),
            Err(ControlPlaneError::Rejected(_)) => Receipt::Rejected,
            Err(ControlPlaneError::RunNotFound(_)) => Receipt::Missing,
            Err(ControlPlaneError::DeadlineExceeded) => Receipt::Deadline,
            Err(ControlPlaneError::IdempotencyConflict(_)) => Receipt::Conflict,
            Err(ControlPlaneError::OutcomeUnknown(_) | ControlPlaneError::Durable(_)) => {
                return Err(unknown())
            }
        };
        let last = record(
            &stream,
            &first.event_id,
            EventKind::CommandSettled,
            &receipt,
        )?;
        if self
            .store
            .append_batch_if(&stream, 1, vec![last.clone()])
            .await
            .is_err()
        {
            let proof = self.store.read(&stream).await.map_err(|_| unknown())?;
            if proof != [first, last] {
                return Err(unknown());
            }
        }
        outcome
    }
}
