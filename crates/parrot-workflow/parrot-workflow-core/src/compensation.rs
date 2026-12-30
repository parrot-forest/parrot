//! One atomic record for the LIFO stack and its dispatch receipts.
use super::{CompensationEntry, CompensationRegistration};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompensationFailurePolicy {
    Stop,
    Continue,
    ManualIntervention,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompensationScope {
    pub application_id: String,
    pub runtime_id: String,
    pub tenant_id: String,
    pub run_id: String,
    pub flow_version: u64,
    pub policy: CompensationFailurePolicy,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompensationFailure {
    pub compensation_node_id: String,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CompensationClaim {
    pub scope: CompensationScope,
    pub attempt: u32,
    pub entry: CompensationEntry,
    pub pending: Option<(String, String)>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompensationReceipt {
    Completed,
    Failed(String),
    Pending {
        operation_id: String,
        reason: String,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum CompensationAction {
    Dispatch(CompensationClaim),
    Reconcile(CompensationClaim),
    Finished,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CompensationProgress {
    pub action: CompensationAction,
    pub attempted: u32,
    pub failures: Vec<CompensationFailure>,
}

/// Read legacy arrays until the first claim. After dispatch an old reader
/// must reject the record rather than pop an in-flight operation.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CompensationLedger {
    Open(Vec<CompensationRegistration>),
    Running {
        scope: CompensationScope,
        entries: Vec<CompensationRegistration>,
        confirmed: u32,
        failures: Vec<CompensationFailure>,
        #[serde(deserialize_with = "Deserialize::deserialize")]
        active: Option<Box<CompensationClaim>>,
    },
}

impl Default for CompensationLedger {
    fn default() -> Self {
        Self::Open(Vec::new())
    }
}

impl CompensationLedger {
    fn verify_history(&self) -> Result<(), String> {
        let Self::Running {
            scope,
            entries,
            confirmed,
            failures,
            active,
        } = self
        else {
            return Ok(());
        };
        let count = *confirmed as usize;
        if count > entries.len() || failures.len() > count {
            return Err("invalid compensation progress".into());
        }
        if failures.is_empty() {
            return Ok(());
        }
        // Only failures are persisted. Successful entries can occur between
        // them when the policy allows continuing after a failure.
        let valid = if scope.policy == CompensationFailurePolicy::Continue {
            let mut completed = entries.iter().rev().take(count);
            failures
                .iter()
                .all(|f| completed.any(|r| r.entry.compensation_node_id == f.compensation_node_id))
        } else {
            failures.len() == 1
                && active.is_none()
                && failures[0].compensation_node_id
                    == entries[entries.len() - count].entry.compensation_node_id
        };
        if !valid {
            return Err("compensation failure history does not match dispatch order".into());
        }
        Ok(())
    }

    /// Read the verified receipt details from the same ledger snapshot.
    pub fn terminal_failures(
        &self,
        scope: &CompensationScope,
        record: &super::CompensationRunRecord,
    ) -> Result<Vec<CompensationFailure>, String> {
        self.verify_terminal(scope, record)?;
        Ok(match self {
            Self::Running { failures, .. } => failures.clone(),
            Self::Open(_) => record.legacy_failures(),
        })
    }

    pub fn verify_terminal(
        &self,
        scope: &CompensationScope,
        record: &super::CompensationRunRecord,
    ) -> Result<(), String> {
        use super::CompensationRunStatus;
        if record.run_id != scope.run_id {
            return Err("wrong compensation run".into());
        }
        self.verify_history()?;
        match self {
            Self::Open(_) if record.status == CompensationRunStatus::ManualIntervention => Ok(()),
            Self::Running {
                scope: saved,
                entries,
                confirmed,
                failures,
                active: None,
            } if saved == scope
                && record.attempted == *confirmed
                && *confirmed as usize <= entries.len()
                && record
                    .failures
                    .iter()
                    .eq(failures.iter().map(|failure| &failure.reason))
                && match record.status {
                    CompensationRunStatus::Completed => {
                        *confirmed as usize == entries.len() && failures.is_empty()
                    }
                    CompensationRunStatus::ManualIntervention => {
                        scope.policy == CompensationFailurePolicy::ManualIntervention
                            && !failures.is_empty()
                    }
                    CompensationRunStatus::Failed => {
                        !failures.is_empty()
                            && (scope.policy == CompensationFailurePolicy::Stop
                                || (scope.policy == CompensationFailurePolicy::Continue
                                    && *confirmed as usize == entries.len()))
                    }
                    _ => false,
                } =>
            {
                Ok(())
            }
            _ => Err("compensation terminal record does not match sealed stack".into()),
        }
    }

    pub fn entries(&self) -> &[CompensationRegistration] {
        match self {
            Self::Open(entries) | Self::Running { entries, .. } => entries,
        }
    }

    pub fn insert(
        &mut self,
        run: &str,
        registration: CompensationRegistration,
    ) -> Result<(), String> {
        match self {
            Self::Open(entries) => registration.insert(run, entries),
            Self::Running { scope, entries, .. }
                if run == scope.run_id
                    && registration.step.is_some()
                    && entries.contains(&registration) =>
            {
                Ok(())
            }
            _ => Err("compensation stack sealed".into()),
        }
    }

    pub fn pop(&mut self) -> Result<Option<CompensationEntry>, String> {
        match self {
            Self::Open(entries) => Ok(entries.pop().map(|r| r.entry)),
            Self::Running {
                entries,
                confirmed,
                active: None,
                ..
            } if *confirmed as usize == entries.len() => Ok(None),
            _ => Err("compensation stack sealed".into()),
        }
    }

    pub fn claim(
        &mut self,
        requested: &CompensationScope,
        allow_start: bool,
    ) -> Result<CompensationProgress, String> {
        self.verify_history()?;
        if let Self::Open(entries) = self {
            if !allow_start {
                return Err("legacy compensation run requires reconciliation".into());
            }
            if requested.run_id.trim().is_empty()
                || requested.tenant_id.trim().is_empty()
                || requested.application_id.trim().is_empty()
                || requested.runtime_id.trim().is_empty()
                || requested.flow_version == 0
                || entries.len() > u32::MAX as usize
                || entries.iter().any(|r| {
                    r.step.as_ref().is_some_and(|s| {
                        s.application_id != requested.application_id
                            || s.runtime_id != requested.runtime_id
                            || s.tenant_id != requested.tenant_id
                            || s.run_id != requested.run_id
                            || s.flow_version != requested.flow_version
                            || s.activity_id != r.entry.source_activity_id
                    })
                })
            {
                return Err("invalid compensation registration scope".into());
            }
            *self = Self::Running {
                scope: requested.clone(),
                entries: std::mem::take(entries),
                confirmed: 0,
                failures: vec![],
                active: None,
            };
        }
        let Self::Running {
            scope,
            entries,
            confirmed,
            failures,
            active,
        } = self
        else {
            unreachable!()
        };
        if scope != requested {
            return Err("compensation scope or progress conflict".into());
        }
        let stopped = !failures.is_empty() && scope.policy != CompensationFailurePolicy::Continue;
        let action = if stopped || *confirmed as usize == entries.len() {
            if active.is_some() {
                return Err("terminal compensation has an active claim".into());
            }
            CompensationAction::Finished
        } else {
            let entry = &entries[entries.len() - 1 - *confirmed as usize].entry;
            let attempt = *confirmed + 1;
            if let Some(claim) = active {
                if claim.scope != *scope || claim.attempt != attempt || &claim.entry != entry {
                    return Err("corrupt compensation claim".into());
                }
                CompensationAction::Reconcile((**claim).clone())
            } else {
                let claim = CompensationClaim {
                    scope: scope.clone(),
                    attempt,
                    entry: entry.clone(),
                    pending: None,
                };
                *active = Some(Box::new(claim.clone()));
                CompensationAction::Dispatch(claim)
            }
        };
        Ok(CompensationProgress {
            action,
            attempted: *confirmed + u32::from(active.is_some()),
            failures: failures.clone(),
        })
    }

    pub fn record(
        &mut self,
        expected: &CompensationClaim,
        receipt: CompensationReceipt,
    ) -> Result<(), String> {
        self.verify_history()?;
        let Self::Running {
            scope,
            entries,
            confirmed,
            failures,
            active: Some(active),
        } = self
        else {
            return Err("no active compensation claim".into());
        };
        if expected != active.as_ref()
            || &expected.scope != scope
            || confirmed.checked_add(1) != Some(expected.attempt)
            || entries
                .iter()
                .rev()
                .nth(*confirmed as usize)
                .map(|r| &r.entry)
                != Some(&expected.entry)
        {
            return Err("stale compensation claim".into());
        }
        match receipt {
            CompensationReceipt::Pending {
                operation_id,
                reason,
            } => {
                if operation_id.trim().is_empty() || active.pending.is_some() {
                    return Err("invalid pending compensation receipt".into());
                }
                active.pending = Some((operation_id, reason));
                return Ok(());
            }
            CompensationReceipt::Failed(reason) => failures.push(CompensationFailure {
                compensation_node_id: expected.entry.compensation_node_id.clone(),
                reason,
            }),
            CompensationReceipt::Completed => {}
        }
        *confirmed = expected.attempt;
        if let Self::Running { active, .. } = self {
            *active = None;
        }
        Ok(())
    }
}
