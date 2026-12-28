//! Durable state transitions for long-running workflow activities.
use async_trait::async_trait;
use parrot_orchestration_core::{OrchestrationValue as Value, ValueLimits};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ActivityEffect {
    Pure,
    Idempotent,
    ExternalWrite,
}

/// Stable for the lifetime of a logical step, including its retries.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ActivityKey {
    pub application_id: String,
    pub runtime_id: String,
    pub tenant_id: String,
    pub run_id: String,
    pub flow_version: u64,
    pub activity_id: String,
    pub step_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ActivityStatus {
    Started,
    Completed {
        output: Value,
        output_digest: [u8; 32],
    },
    Failed {
        code: String,
        retryable: bool,
    },
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActivityRecord {
    pub key: ActivityKey,
    pub operation_id: String,
    pub input_digest: [u8; 32],
    pub effect: ActivityEffect,
    pub worker: String,
    pub attempt: u32,
    pub revision: u64,
    pub heartbeat_timeout_ms: u64,
    pub deadline_unix_ms: u64,
    pub last_heartbeat_unix_ms: u64,
    pub expires_unix_ms: u64,
    pub heartbeat_count: u64,
    pub details: Option<Value>,
    pub status: ActivityStatus,
}

#[derive(Debug, Clone)]
pub enum ActivityUpdate {
    Start {
        operation_id: String,
        input_digest: [u8; 32],
        effect: ActivityEffect,
        worker: String,
        attempt: u32,
        heartbeat_timeout_ms: u64,
        deadline_unix_ms: u64,
    },
    Heartbeat(Value),
    Finish(ActivityStatus),
    /// Only the storage clock can expire a live attempt.
    Expire,
    /// A confirmed result retrieved by the deployment's read-only reconciler.
    Reconcile {
        operation_id: String,
        output: Value,
        output_digest: [u8; 32],
    },
}

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum ActivityError {
    #[error("invalid activity data")]
    Invalid,
    #[error("stale activity revision or invalid transition")]
    Conflict,
    #[error("activity heartbeat or parent deadline expired")]
    Expired,
    #[error("activity cancelled")]
    Cancelled,
    #[error("activity outcome unconfirmed")]
    Unknown,
    #[error("activity storage unavailable")]
    Storage,
    /// A definitive failure. Only repeatable activities may retry.
    #[error("activity failed: {code}")]
    Failed { code: String, retryable: bool },
}

fn valid_id(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
}

impl ActivityRecord {
    /// Reject inconsistent persisted records before either replay or mutation.
    pub fn validate(&self, key: &ActivityKey) -> Result<(), ActivityError> {
        use ActivityError::{Conflict, Invalid};
        if &self.key != key || self.revision == 0 {
            return Err(Conflict);
        }
        let minimum = u64::from(self.attempt)
            .checked_mul(2)
            .and_then(|n| n.checked_sub(u64::from(self.status == ActivityStatus::Started)))
            .and_then(|n| n.checked_add(self.heartbeat_count))
            .ok_or(Invalid)?;
        if key.flow_version == 0
            || [
                &key.application_id,
                &key.runtime_id,
                &key.tenant_id,
                &key.run_id,
                &key.step_id,
                &key.activity_id,
                &self.operation_id,
                &self.worker,
            ]
            .iter()
            .any(|id| !valid_id(id))
            || self.attempt == 0
            || self.revision < minimum
            || self.heartbeat_timeout_ms == 0
            || self.last_heartbeat_unix_ms >= self.deadline_unix_ms
            || self.expires_unix_ms
                != self
                    .last_heartbeat_unix_ms
                    .saturating_add(self.heartbeat_timeout_ms)
                    .min(self.deadline_unix_ms)
            || self.details.is_some() != (self.heartbeat_count > 0)
            || (self.effect == ActivityEffect::ExternalWrite && self.attempt != 1)
        {
            return Err(Invalid);
        }
        if let Some(details) = &self.details {
            details
                .validate(ValueLimits {
                    max_depth: 16,
                    max_nodes: 4096,
                    max_encoded_bytes: 64 * 1024,
                })
                .map_err(|_| Invalid)?;
        }
        match &self.status {
            ActivityStatus::Completed {
                output,
                output_digest,
            } if output
                .validated_digest(Default::default())
                .map_err(|_| Invalid)?
                != *output_digest =>
            {
                Err(Invalid)
            }
            ActivityStatus::Failed { code, retryable }
                if !valid_id(code)
                    || (*retryable && self.effect == ActivityEffect::ExternalWrite) =>
            {
                Err(Invalid)
            }
            _ => Ok(()),
        }
    }

    /// Apply while holding exclusive ownership of this key. Never trust a
    /// caller-supplied timestamp for expiry or a read followed by a blind write.
    pub fn transition(
        key: &ActivityKey,
        previous: Option<Self>,
        expected: u64,
        update: ActivityUpdate,
        now: u64,
    ) -> Result<Self, ActivityError> {
        use ActivityError::{Conflict, Expired, Invalid};
        if previous.as_ref().map_or(0, |old| old.revision) != expected {
            return Err(Conflict);
        }
        if let Some(old) = &previous {
            old.validate(key)?;
            if now < old.last_heartbeat_unix_ms {
                return Err(Conflict);
            }
        }
        let revision = expected.checked_add(1).ok_or(Conflict)?;
        if let ActivityUpdate::Start {
            operation_id,
            input_digest,
            effect,
            worker,
            attempt,
            heartbeat_timeout_ms,
            deadline_unix_ms,
        } = update
        {
            if attempt == 0 {
                return Err(Invalid);
            }
            if now >= deadline_unix_ms {
                return Err(Expired);
            }
            match previous {
                None if attempt == 1 => {}
                Some(old)
                    if old.operation_id == operation_id
                        && old.input_digest == input_digest
                        && old.effect == effect
                        && old.attempt.checked_add(1) == Some(attempt)
                        && old.deadline_unix_ms >= deadline_unix_ms
                        && matches!(
                            old.status,
                            ActivityStatus::Failed {
                                retryable: true,
                                ..
                            }
                        )
                        && effect != ActivityEffect::ExternalWrite => {}
                _ => return Err(Conflict),
            }
            let next = Self {
                key: key.clone(),
                operation_id,
                input_digest,
                effect,
                worker,
                attempt,
                revision,
                heartbeat_timeout_ms,
                deadline_unix_ms,
                last_heartbeat_unix_ms: now,
                expires_unix_ms: now
                    .saturating_add(heartbeat_timeout_ms)
                    .min(deadline_unix_ms),
                heartbeat_count: 0,
                details: None,
                status: ActivityStatus::Started,
            };
            next.validate(key)?;
            return Ok(next);
        }
        let mut current = previous.ok_or(Conflict)?;
        let live = matches!(current.status, ActivityStatus::Started);
        let expired = now >= current.expires_unix_ms;
        match update {
            ActivityUpdate::Expire if live && expired => current.status = ActivityStatus::Unknown,
            ActivityUpdate::Reconcile {
                operation_id,
                output,
                output_digest,
            } if current.operation_id == operation_id
                && (matches!(current.status, ActivityStatus::Unknown) || (live && expired)) =>
            {
                current.status = ActivityStatus::Completed {
                    output,
                    output_digest,
                };
            }
            ActivityUpdate::Heartbeat(_) | ActivityUpdate::Finish(_) if live && expired => {
                return Err(Expired)
            }
            ActivityUpdate::Heartbeat(details) if live => {
                current.heartbeat_count = current.heartbeat_count.checked_add(1).ok_or(Conflict)?;
                current.last_heartbeat_unix_ms = now;
                current.expires_unix_ms = now
                    .saturating_add(current.heartbeat_timeout_ms)
                    .min(current.deadline_unix_ms);
                current.details = Some(details);
            }
            ActivityUpdate::Finish(status) if live => {
                if status == ActivityStatus::Started {
                    return Err(Conflict);
                }
                current.status = status;
            }
            _ => return Err(Conflict),
        }
        current.revision = revision;
        current.validate(key)?;
        Ok(current)
    }
}

#[async_trait]
pub trait ActivityStore: Send + Sync {
    async fn load_activity(
        &self,
        key: &ActivityKey,
    ) -> Result<Option<ActivityRecord>, ActivityError>;
    async fn update_activity(
        &self,
        key: &ActivityKey,
        expected: u64,
        update: ActivityUpdate,
    ) -> Result<ActivityRecord, ActivityError>;
}

#[derive(Clone, Default)]
pub struct MemoryActivityStore(
    Arc<tokio_orchestration::sync::Mutex<BTreeMap<ActivityKey, ActivityRecord>>>,
);

#[async_trait]
impl ActivityStore for MemoryActivityStore {
    async fn load_activity(
        &self,
        key: &ActivityKey,
    ) -> Result<Option<ActivityRecord>, ActivityError> {
        Ok(self.0.lock().await.get(key).cloned())
    }
    async fn update_activity(
        &self,
        key: &ActivityKey,
        expected: u64,
        update: ActivityUpdate,
    ) -> Result<ActivityRecord, ActivityError> {
        let mut records = self.0.lock().await;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| ActivityError::Storage)?
            .as_millis() as u64;
        let next =
            ActivityRecord::transition(key, records.get(key).cloned(), expected, update, now)?;
        records.insert(key.clone(), next.clone());
        Ok(next)
    }
}
