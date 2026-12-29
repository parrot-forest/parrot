//! Collect independently delivered business and billing receipts before
//! publishing the immutable child result. Only trusted host adapters call this.
use super::*;
use parrot_orchestration_core::{OrchestrationValue, ResourceCost};
use parrot_orchestration_runtime::{ActiveNodeOutcome, CheckpointStatus};

pub mod signed;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalSubflowKey {
    pub namespace: DurableNamespace,
    pub child_run_id: String,
    pub parent_step_id: String,
    pub parent_budget_version: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ExternalSubflowResult {
    Completed(OrchestrationValue),
    Failed(String),
    Cancelled(String),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ExternalSubflowPart {
    Result(ExternalSubflowResult),
    Charge { usage: ResourceCost, steps: u32 },
}

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Settlement {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    signed: Option<signed::Policy>,
    step: Option<String>,
    result: Option<ExternalSubflowResult>,
    charge: Option<(ResourceCost, u32)>,
}

impl Settlement {
    fn merge(&mut self, key: &ExternalSubflowKey, part: ExternalSubflowPart) -> Result<(), String> {
        if self.step.get_or_insert_with(|| key.parent_step_id.clone()) != &key.parent_step_id {
            return Err("external child step mismatch".into());
        }
        let accepted = match part {
            ExternalSubflowPart::Result(result) => {
                *self.result.get_or_insert_with(|| result.clone()) == result
            }
            ExternalSubflowPart::Charge { usage, steps } => {
                *self.charge.get_or_insert((usage, steps)) == (usage, steps)
            }
        };
        if !accepted {
            return Err("conflicting external child receipt".into());
        }
        Ok(())
    }
}

impl PostgresWorkflowStore {
    /// Reserve the canonical child operation before starting the parent.
    /// This API does not authorize dispatch. Use the committed parent step
    /// and the original child operation ID for the downstream request.
    pub async fn register_external_subflow(
        &self,
        parent_node_id: &str,
        parent_budget_version: u64,
    ) -> Result<SubflowRecord, DurableError> {
        self.register_external(parent_node_id, parent_budget_version, None)
            .await
    }

    async fn register_external(
        &self,
        parent_node_id: &str,
        parent_budget_version: u64,
        policy: Option<signed::Policy>,
    ) -> Result<SubflowRecord, DurableError> {
        let run = &self.store.namespace().run_id;
        let id = format!("{run}/subflow/{parent_node_id}");
        let record = SubflowRecord {
            parent_run_id: run.clone(),
            parent_node_id: parent_node_id.into(),
            parent_budget_version,
            child_run_id: id.clone(),
            status: SubflowStatus::Running,
            error: None,
            result: None,
            usage: None,
            child_steps: None,
        };
        self.check_child(&id, &record, None)
            .map_err(DurableError::Store)?;
        let mut tx = self.store.pool.begin().await.map_err(sql_error)?;
        self.store.lock_run(&mut tx, run).await?;
        let (child, revision) = self
            .change_locked::<Child, _>(&mut tx, "subflow", &id, |row, receipt, _| {
                if let Some(old) = row {
                    self.check_child(&id, &old.record, receipt.as_ref())?;
                    same_parent(&old.record, &record)?;
                    if !old
                        .external
                        .as_ref()
                        .is_some_and(|x| signed::same_binding(x.signed.as_ref(), policy.as_ref()))
                        || old.start.is_some()
                    {
                        return Err("child already has another execution mode".into());
                    }
                    return Ok(old.record.clone());
                }
                *row = Some(Child {
                    record: record.clone(),
                    start: None,
                    external: Some(Settlement {
                        signed: policy,
                        ..Default::default()
                    }),
                });
                Ok(record)
            })
            .await
            .map_err(DurableError::Store)?;
        if let Some(version) = revision {
            self.store.finish_write(tx, "subflow", &id, version).await?;
        }
        Ok(child)
    }

    /// The host authenticates the service and verifies the original receipt
    /// before calling. Either part may arrive first. An exact repeat is safe
    /// even after the parent advanced or a commit acknowledgement was lost.
    pub async fn accept_external_subflow_part(
        &self,
        key: &ExternalSubflowKey,
        part: ExternalSubflowPart,
    ) -> Result<SubflowRecord, DurableError> {
        self.accept_part(key, part, None).await
    }

    async fn accept_part(
        &self,
        key: &ExternalSubflowKey,
        part: ExternalSubflowPart,
        proof: Option<signed::Proof>,
    ) -> Result<SubflowRecord, DurableError> {
        let ns = self.store.namespace();
        if &key.namespace != ns
            || key.parent_step_id.trim().is_empty()
            || key.child_run_id.trim().is_empty()
        {
            return Err(DurableError::Conflict);
        }
        let mut tx = self.store.pool.begin().await.map_err(sql_error)?;
        self.store.lock_run(&mut tx, &ns.run_id).await?;
        let cp = self
            .store
            .prior_input_checkpoint(&mut tx, &ns.run_id)
            .await?;
        let id = &key.child_run_id;
        let ((record, validity), revision) = self
            .change_locked::<Child, _>(&mut tx, "subflow", id, |row, receipt, now| {
                let child = row.as_mut().ok_or("external child not registered")?;
                let evidence = child.external.as_mut().ok_or("not an external child")?;
                let validity = match (&mut evidence.signed, proof) {
                    (Some(policy), Some(proof)) => {
                        Some(policy.verify(key, &part, proof, now, receipt.is_some())?)
                    }
                    (None, None) => None,
                    _ => return Err("external receipt mode mismatch".into()),
                };
                let record = self.merge_external(child, receipt, &cp, key, part, now)?;
                Ok((record, validity))
            })
            .await
            .map_err(DurableError::Store)?;
        if let Some(version) = revision {
            // The record upsert and immutable receipt insert can both wait on locks.
            if let Some(window) = validity {
                let now: i64 = sqlx::query_scalar(
                    "select floor(extract(epoch from clock_timestamp())*1000)::bigint",
                )
                .fetch_one(&mut *tx)
                .await
                .map_err(sql_error)?;
                if !u64::try_from(now).is_ok_and(|ms| window.contains(&ms)) {
                    return Err(DurableError::Conflict);
                }
            }
            self.store.finish_write(tx, "subflow", id, version).await?;
        }
        Ok(record)
    }

    fn merge_external(
        &self,
        child: &mut Child,
        receipt: &mut Option<WorkflowReceipt>,
        cp: &RunCheckpoint,
        key: &ExternalSubflowKey,
        part: ExternalSubflowPart,
        now: u64,
    ) -> Result<SubflowRecord, String> {
        let ns = self.store.namespace();
        let id = &key.child_run_id;
        let record = &mut child.record;
        self.check_child(id, record, receipt.as_ref())?;
        if child.start.is_some()
            || record.parent_budget_version != key.parent_budget_version
            || record.child_run_id != format!("{}/subflow/{}", ns.run_id, record.parent_node_id)
        {
            return Err("wrong external child binding".into());
        }
        let evidence = child.external.as_mut().ok_or("not an external child")?;
        evidence.merge(key, part)?;
        if receipt.is_some() {
            return Ok(record.clone());
        }
        let active = cp
            .active_nodes
            .iter()
            .find(|a| a.context.step_id == key.parent_step_id)
            .ok_or("no matching parent step")?;
        let ctx = &active.context;
        self.validate_parent(ctx)?;
        if cp.completed
            || cp.run_id != ns.run_id
            || !matches!(
                cp.status,
                CheckpointStatus::Unknown { .. } | CheckpointStatus::Waiting { .. }
            )
            || active.node.kind != parrot_workflow_core::SUBFLOW
            || ctx.node_id != record.parent_node_id
            || active.node.id != ctx.node_id
            || ctx.state.version != key.parent_budget_version
            || !matches!(&active.outcome,ActiveNodeOutcome::Unknown{ operation_id, .. } if operation_id == id)
        {
            return Err("external child is not pending".into());
        }
        let (limit, held) = cp
            .admission
            .as_ref()
            .and_then(|a| a.child_reservations.get(&ctx.step_id))
            .ok_or("missing child reservation")?;
        if let Some((used, steps)) = evidence.charge {
            if steps == 0
                || steps > *held
                || used.bytes > limit.bytes
                || used.external_calls > limit.external_calls
                || used.cost_micros > limit.cost_micros
            {
                return Err("invalid external charge".into());
            }
        }
        if let Some(outcome) = &evidence.result {
            if let Some(policy) = &evidence.signed {
                policy.check_result(outcome)?;
            }
            match outcome {
                ExternalSubflowResult::Completed(output) => {
                    output.validate(Default::default()).map_err(db)?;
                    self.schemas
                        .validate(&active.node.output_schema, output)
                        .map_err(db)?;
                }
                ExternalSubflowResult::Failed(reason)
                | ExternalSubflowResult::Cancelled(reason)
                    if reason.trim().is_empty() || reason.len() > 4096 =>
                {
                    return Err("invalid external failure".into())
                }
                _ => {}
            }
        }
        if evidence
            .signed
            .as_ref()
            .is_some_and(|policy| !policy.complete(now))
        {
            return Ok(record.clone());
        }
        if let (Some(outcome), Some((used, steps))) = (&evidence.result, evidence.charge) {
            match outcome {
                ExternalSubflowResult::Completed(output) => {
                    record.status = SubflowStatus::Completed;
                    record.result = Some(output.clone());
                }
                ExternalSubflowResult::Failed(reason) => {
                    record.status = SubflowStatus::Failed;
                    record.error = Some(reason.clone());
                }
                ExternalSubflowResult::Cancelled(reason) => {
                    record.status = SubflowStatus::Cancelled;
                    record.error = Some(reason.clone());
                }
            }
            record.usage = Some(used);
            record.child_steps = Some(steps);
            *receipt = Some(WorkflowReceipt::Subflow(record.clone()));
            self.check_child(id, record, receipt.as_ref())?;
        }
        Ok(record.clone())
    }
}
