//! Versioned state for cooldowns and counters shared by Decision workers.
use super::durable_audit::{state_checkpoint, storage_key};
use async_trait::async_trait;
use parrot_decision_core::{AsyncTemporalStateStore, DecisionError, TemporalState};
use parrot_orchestration_core::OrchestrationValue;
use parrot_orchestration_runtime::{
    AtomicDurableStore, CheckpointStore, DurableCommitRequest, DurableError, RunCheckpoint,
};
use std::sync::Arc;

const FLOW: &str = "decision-temporal";

/// The backing store must be scoped to the application's runtime and tenant,
/// allowing multiple run IDs. Keep scope stable across worker restarts.
pub struct DurableTemporalStateStore<S> {
    store: Arc<S>,
    tenant: String,
    scope: String,
}

fn invalid(error: impl std::fmt::Display) -> DecisionError {
    DecisionError::Temporal(error.to_string())
}

fn durable(error: DurableError) -> DecisionError {
    match error {
        DurableError::Unknown {
            operation_id,
            reason,
        } => DecisionError::OutcomeUnknown {
            reason,
            operation_id: Some(operation_id),
            retryable: false,
        },
        other => invalid(other),
    }
}

fn check_id(id: &str) -> Result<(), DecisionError> {
    if id.trim().is_empty() || id.contains('\0') {
        return Err(invalid("invalid temporal identifier"));
    }
    Ok(())
}

fn checkpoint(key: &str, state: &TemporalState) -> Result<RunCheckpoint, DecisionError> {
    if state.sequence == 0 || state.sequence > i64::MAX as u64 {
        return Err(invalid("unsupported temporal revision"));
    }
    let payload = serde_json::to_string(state).map_err(invalid)?;
    Ok(state_checkpoint(FLOW, key, state.sequence, payload))
}

impl<S: AtomicDurableStore + CheckpointStore> DurableTemporalStateStore<S> {
    pub fn new(
        store: Arc<S>,
        tenant: impl Into<String>,
        scope: impl Into<String>,
    ) -> Result<Self, DecisionError> {
        let tenant = tenant.into();
        let scope = scope.into();
        check_id(&tenant)?;
        check_id(&scope)?;
        Ok(Self {
            store,
            tenant,
            scope,
        })
    }

    fn key(&self, key: &str) -> Result<String, DecisionError> {
        check_id(key)?;
        storage_key(FLOW, &[&self.tenant, &self.scope, key]).map_err(invalid)
    }

    async fn current(&self, id: &str) -> Result<Option<TemporalState>, DecisionError> {
        let Some(row) = self.store.load(id).await.map_err(durable)? else {
            return Ok(None);
        };
        let OrchestrationValue::Text(payload) = &row.state.value else {
            return Err(invalid("invalid temporal payload"));
        };
        let state = serde_json::from_str(payload).map_err(invalid)?;
        if row != checkpoint(id, &state)? {
            return Err(invalid("invalid temporal checkpoint"));
        }
        Ok(Some(state))
    }
}

#[async_trait]
impl<S: AtomicDurableStore + CheckpointStore> AsyncTemporalStateStore
    for DurableTemporalStateStore<S>
{
    async fn load(&self, key: &str) -> Result<Option<TemporalState>, DecisionError> {
        self.current(&self.key(key)?).await
    }

    async fn compare_and_set(
        &self,
        key: &str,
        expected_sequence: u64,
        state: TemporalState,
    ) -> Result<bool, DecisionError> {
        let id = self.key(key)?;
        if expected_sequence.checked_add(1) != Some(state.sequence) {
            return Ok(false);
        }
        let checkpoint = checkpoint(&id, &state)?;
        // Validate the persisted envelope before allowing a replacement.
        // Only the store's atomic commit decides which concurrent writer wins.
        if self.current(&id).await?.map_or(0, |s| s.sequence) != expected_sequence {
            return Ok(false);
        }
        match self
            .store
            .commit(DurableCommitRequest {
                checkpoint,
                expected_checkpoint_version: expected_sequence,
                expected_event_sequence: 0,
                fencing_token: state.sequence,
                events: Vec::new(),
                effects: Vec::new(),
            })
            .await
        {
            Ok(()) => Ok(true),
            Err(DurableError::Conflict | DurableError::Fenced) => Ok(false),
            Err(other) => Err(durable(other)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parrot_orchestration_runtime::MemoryAtomicDurableStore;

    #[tokio::test]
    async fn only_one_worker_advances_and_unrelated_scopes_remain_empty() {
        let db = Arc::new(MemoryAtomicDurableStore::default());
        let open =
            |tenant: &str, scope: &str| DurableTemporalStateStore::new(db.clone(), tenant, scope);
        assert!(open("", "policy").is_err());
        assert!(open("a", "bad\0id").is_err());
        let store = Arc::new(open("a", "b:c").unwrap());
        assert!(store.load(" ").await.is_err());
        let mut jobs = Vec::new();
        for i in 1..=16 {
            let worker = store.clone();
            jobs.push(tokio::spawn(async move {
                let next = TemporalState {
                    sequence: 1,
                    count: 1,
                    last_event_at: Some(i),
                };
                worker
                    .compare_and_set("d", 0, next.clone())
                    .await
                    .unwrap()
                    .then_some(next)
            }));
        }
        let mut winners = Vec::new();
        for job in jobs {
            winners.extend(job.await.unwrap());
        }
        assert_eq!(winners.len(), 1);
        assert_eq!(
            open("a", "b:c").unwrap().load("d").await.unwrap(),
            winners.pop()
        );
        assert_eq!(open("a:b", "c").unwrap().load("d").await.unwrap(), None);
        assert_eq!(open("a", "b").unwrap().load("c:d").await.unwrap(), None);
        let mut next = TemporalState {
            sequence: 3,
            ..Default::default()
        };
        assert!(!store.compare_and_set("d", 1, next.clone()).await.unwrap());
        next.sequence = i64::MAX as u64 + 1;
        assert!(store
            .compare_and_set("d", next.sequence - 1, next)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn malformed_checkpoint_is_not_an_empty_window() {
        let db = Arc::new(MemoryAtomicDurableStore::default());
        let store = DurableTemporalStateStore::new(db.clone(), "a", "b").unwrap();
        let key = store.key("c").unwrap();
        let mut state = TemporalState {
            sequence: 1,
            ..Default::default()
        };
        let mut row = checkpoint(&key, &state).unwrap();
        row.flow_id = "wrong".into();
        db.commit(DurableCommitRequest {
            checkpoint: row,
            expected_checkpoint_version: 0,
            expected_event_sequence: 0,
            events: vec![],
            effects: vec![],
            fencing_token: 1,
        })
        .await
        .unwrap();
        assert!(store.load("c").await.is_err());
        state.sequence += 1;
        assert!(store.compare_and_set("c", 1, state).await.is_err());
    }
}
