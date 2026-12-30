//! Workflow admission and the current approval state travel in one storage record.
use super::{HumanTaskDecision, HumanTaskRecord, HumanTaskStatus};
use parrot_orchestration_core::{NodeContext, SchemaDescriptor, SchemaRegistry};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HumanTaskAdmission {
    application_id: String,
    runtime_id: String,
    node_id: String,
    step_id: String,
    flow_version: u64,
    initial_status: HumanTaskStatus,
    initial_version: u64,
    output: SchemaDescriptor,
}

/// A direct task keeps its legacy representation. A workflow task is wrapped
/// so an older reader cannot silently overwrite its schema and identity.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum StoredHumanTask {
    Workflow {
        task: HumanTaskRecord,
        admission: Box<HumanTaskAdmission>,
    },
    Direct(HumanTaskRecord),
}

impl StoredHumanTask {
    pub fn workflow(
        task: HumanTaskRecord,
        ctx: &NodeContext,
        output: &SchemaDescriptor,
        schemas: &SchemaRegistry,
    ) -> Result<Self, String> {
        if task.run_id != ctx.run_id
            || task.tenant_id != ctx.tenant_id
            || task.input != ctx.input
            || task.due_unix_ms != ctx.deadline_unix_ms
            || ctx.flow_version == 0
            || [
                &ctx.application_id,
                &ctx.runtime_id,
                &ctx.node_id,
                &ctx.step_id,
                &task.task_id,
                &task.tenant_id,
                &task.run_id,
            ]
            .iter()
            .any(|id| id.trim().is_empty())
            || task.result.is_some()
            || !matches!(
                task.status,
                HumanTaskStatus::Created | HumanTaskStatus::Assigned | HumanTaskStatus::InProgress
            )
        {
            return Err("invalid workflow task context".into());
        }
        schemas.admit(output).map_err(|e| e.to_string())?;
        let admission = HumanTaskAdmission {
            application_id: ctx.application_id.clone(),
            runtime_id: ctx.runtime_id.clone(),
            node_id: ctx.node_id.clone(),
            step_id: ctx.step_id.clone(),
            flow_version: ctx.flow_version,
            initial_status: task.status.clone(),
            initial_version: task.version,
            output: output.clone(),
        };
        Ok(Self::Workflow {
            task,
            admission: Box::new(admission),
        })
    }

    pub fn record(&self) -> &HumanTaskRecord {
        match self {
            Self::Direct(task) | Self::Workflow { task, .. } => task,
        }
    }

    pub fn workflow_owner(&self) -> Option<(&str, &str)> {
        match self {
            Self::Workflow { admission, .. } => {
                Some((&admission.application_id, &admission.runtime_id))
            }
            Self::Direct(_) => None,
        }
    }

    pub fn reopen(
        &self,
        expected: &Self,
        schemas: &SchemaRegistry,
    ) -> Result<HumanTaskRecord, String> {
        match (self, expected) {
            (Self::Direct(a), Self::Direct(b)) if a == b => Ok(a.clone()),
            (
                Self::Workflow { task, admission },
                Self::Workflow {
                    task: initial,
                    admission: wanted,
                },
            ) if admission == wanted => {
                let original = HumanTaskRecord {
                    status: admission.initial_status.clone(),
                    version: admission.initial_version,
                    result: None,
                    ..task.clone()
                };
                if &original != initial {
                    return Err("approval admission changed".into());
                }
                if task == initial {
                    return Ok(task.clone());
                }
                if admission.initial_version.checked_add(1) != Some(task.version) {
                    return Err("approval version mismatch".into());
                }
                match (&task.status, &task.result) {
                    (HumanTaskStatus::Approved | HumanTaskStatus::Rejected, Some(value)) => schemas
                        .validate(&admission.output, value)
                        .map_err(|e| e.to_string())?,
                    (HumanTaskStatus::Cancelled, None) => {}
                    _ => return Err("inconsistent approval receipt".into()),
                }
                Ok(task.clone())
            }
            _ => Err("approval admission changed or missing".into()),
        }
    }

    pub fn complete(
        &mut self,
        tenant: &str,
        actor: &str,
        version: u64,
        decision: HumanTaskDecision,
        now: u64,
        schemas: &SchemaRegistry,
    ) -> Result<(), String> {
        match self {
            Self::Direct(task) => task.apply_decision(tenant, actor, version, decision, now),
            Self::Workflow { task, admission } => {
                if task.status != admission.initial_status
                    || task.version != admission.initial_version
                {
                    return Err("approval is terminal or has changed".into());
                }
                let mut next = task.clone();
                next.apply_decision(tenant, actor, version, decision, now)?;
                if let Some(value) = &next.result {
                    schemas
                        .validate(&admission.output, value)
                        .map_err(|e| e.to_string())?;
                }
                *task = next;
                Ok(())
            }
        }
    }
}
