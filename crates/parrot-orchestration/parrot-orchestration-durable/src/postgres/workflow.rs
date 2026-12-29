//! Run-scoped workflow records. The runtime and the workflow must use the
//! same application, runtime, tenant and parent run.
use super::*;
use parrot_orchestration_core::{NodeContext, SchemaDescriptor, SchemaRegistry};
use parrot_workflow_core::SubflowStart;
use parrot_workflow_core::{
    activity::ActivityKey, compensation::*, CompensationEntry, CompensationRegistration,
    CompensationRunRecord, CompensationRunStatus, CompensationStack, CompensationStateStore,
    HumanTaskDecision, HumanTaskRecord, HumanTaskStatus, HumanTaskStore, SubflowRecord,
    SubflowStatus, SubflowStore,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;

pub(super) mod external;
pub(super) mod waits;

#[derive(Clone)]
pub struct PostgresWorkflowStore {
    store: PostgresAtomicDurableStore,
    schemas: Arc<SchemaRegistry>,
}

/// Terminal evidence committed before any parent or approval node can resume.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum WorkflowReceipt {
    HumanTask {
        operation_id: String,
        actor: String,
        expected_version: u64,
        decision: HumanTaskDecision,
        task: Box<HumanTaskRecord>,
    },
    Subflow(SubflowRecord),
    Compensation(CompensationRunRecord),
    RunCancelledTask {
        operation_id: String,
        command_id: String,
    },
}

impl WorkflowReceipt {
    fn resumable(&self) -> bool {
        match self {
            Self::HumanTask { task, .. } => task.result.is_some(),
            Self::RunCancelledTask { .. } => true,
            Self::Compensation(_) => true,
            Self::Subflow(child) => child.status != SubflowStatus::Running,
        }
    }
    fn operation(&self) -> &str {
        match self {
            Self::HumanTask { operation_id, .. } => operation_id,
            Self::RunCancelledTask { operation_id, .. } => operation_id,
            Self::Compensation(record) => &record.run_id,
            Self::Subflow(child) => &child.child_run_id,
        }
    }
}

fn db(error: impl std::fmt::Display) -> String {
    error.to_string()
}

impl PostgresWorkflowStore {
    pub fn new(store: PostgresAtomicDurableStore) -> Result<Self, DurableError> {
        let ns = store.namespace();
        store.check_run(&ns.run_id)?;
        if [
            &ns.application_id,
            &ns.runtime_id,
            &ns.tenant_id,
            &ns.run_id,
        ]
        .iter()
        .any(|s| s.trim().is_empty())
        {
            return Err(DurableError::Conflict);
        }
        Ok(Self {
            store,
            schemas: Default::default(),
        })
    }

    pub fn with_schemas(mut self, schemas: Arc<SchemaRegistry>) -> Self {
        self.schemas = schemas;
        self
    }

    fn scope(&self, app: &str, runtime: &str, tenant: &str, run: &str) -> Result<(), String> {
        let ns = self.store.namespace();
        if ns.application_id != app
            || ns.runtime_id != runtime
            || ns.tenant_id != tenant
            || ns.run_id != run
        {
            return Err("workflow namespace mismatch".into());
        }
        Ok(())
    }

    // A missing row also participates in the run lock. Use the server clock
    // after acquiring the lock so queueing never extends an approval deadline.
    async fn change<T, R>(
        &self,
        kind: &str,
        id: &str,
        apply: impl FnOnce(&mut Option<T>, &mut Option<WorkflowReceipt>, u64) -> Result<R, String>
            + Send,
    ) -> Result<R, String>
    where
        T: Serialize + DeserializeOwned + Send,
        R: Send,
    {
        if id.trim().is_empty() {
            return Err("empty workflow object id".into());
        }
        let ns = self.store.namespace();
        let mut tx = self.store.pool.begin().await.map_err(db)?;
        self.store.lock_run(&mut tx, &ns.run_id).await.map_err(db)?;
        let (result, revision) = self.change_locked(&mut tx, kind, id, apply).await?;
        if let Some(revision) = revision {
            self.store
                .finish_write(tx, kind, id, revision)
                .await
                .map_err(db)?;
        }
        Ok(result)
    }

    // The caller owns the run lock and commits the command and receipts together.
    async fn change_locked<T, R>(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        kind: &str,
        id: &str,
        apply: impl FnOnce(&mut Option<T>, &mut Option<WorkflowReceipt>, u64) -> Result<R, String>
            + Send,
    ) -> Result<(R, Option<u64>), String>
    where
        T: Serialize + DeserializeOwned + Send,
        R: Send,
    {
        let ns = self.store.namespace();
        let row = sqlx::query(
            "select r.revision,r.body,e.body,r.digest,e.operation_id,floor(extract(epoch from clock_timestamp())*1000)::bigint
             from (values (1)) x(n)
             left join orchestration_workflow_records r on
             r.application_id=$1 and r.runtime_id=$2 and r.tenant_id=$3 and r.run_id=$4 and r.kind=$5 and r.object_id=$6
             left join orchestration_workflow_receipts e on
             e.application_id=$1 and e.runtime_id=$2 and e.tenant_id=$3 and e.run_id=$4 and e.kind=$5 and e.object_id=$6")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(&ns.run_id)
            .bind(kind).bind(id).fetch_one(&mut **tx).await.map_err(db)?;
        let revision: Option<i64> = row.try_get(0).map_err(db)?;
        let old: Option<Vec<u8>> = row.try_get(1).map_err(db)?;
        let event: Option<Vec<u8>> = row.try_get(2).map_err(db)?;
        let stored: Option<Vec<u8>> = row.try_get(3).map_err(db)?;
        let operation: Option<String> = row.try_get(4).map_err(db)?;
        let now: i64 = row.try_get(5).map_err(db)?;
        let digest = |rev: i64, data: &[u8], proof: Option<&[u8]>| {
            let mut hash = Sha256::new();
            for value in [
                &ns.application_id,
                &ns.runtime_id,
                &ns.tenant_id,
                &ns.run_id,
                kind,
                id,
            ] {
                hash.update((value.len() as u64).to_be_bytes());
                hash.update(value.as_bytes());
            }
            hash.update(rev.to_be_bytes());
            hash.update((data.len() as u64).to_be_bytes());
            hash.update(data);
            if let Some(proof) = proof {
                hash.update(proof);
            }
            hash.finalize().to_vec()
        };
        if let Some(data) = &old {
            let computed = digest(revision.ok_or("missing revision")?, data, event.as_deref());
            if stored.as_ref() != Some(&computed) {
                return Err("workflow record or receipt is corrupt".into());
            }
        }
        let mut body: Option<T> = old
            .as_deref()
            .map(serde_json::from_slice)
            .transpose()
            .map_err(db)?;
        let mut receipt: Option<WorkflowReceipt> = event
            .as_deref()
            .map(serde_json::from_slice)
            .transpose()
            .map_err(db)?;
        if receipt.as_ref().map(WorkflowReceipt::operation) != operation.as_deref()
            || (receipt.is_some() && body.is_none())
        {
            return Err("orphan workflow receipt".into());
        }
        let result = apply(&mut body, &mut receipt, now as u64)?;
        let encoded = body
            .as_ref()
            .map(serde_json::to_vec)
            .transpose()
            .map_err(db)?;
        let evidence = receipt
            .as_ref()
            .map(serde_json::to_vec)
            .transpose()
            .map_err(db)?;
        if encoded == old && evidence == event {
            return Ok((result, None));
        }
        if event.is_some() {
            return Err("terminal workflow receipt is immutable".into());
        }
        let revision = revision
            .unwrap_or(0)
            .checked_add(1)
            .ok_or("workflow revision overflow")?;
        let encoded = encoded.ok_or("missing workflow record")?;
        let checksum = digest(revision, &encoded, evidence.as_deref());
        sqlx::query(
            "insert into orchestration_workflow_records
            (application_id,runtime_id,tenant_id,run_id,kind,object_id,revision,body,digest)
            values($1,$2,$3,$4,$5,$6,$7,$8,$9)
            on conflict(application_id,runtime_id,tenant_id,run_id,kind,object_id)
            do update set revision=excluded.revision,body=excluded.body,digest=excluded.digest",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(&ns.run_id)
        .bind(kind)
        .bind(id)
        .bind(revision)
        .bind(&encoded)
        .bind(checksum)
        .execute(&mut **tx)
        .await
        .map_err(db)?;
        let mut notifications = Vec::new();
        if kind == "approval" && old.is_none() {
            notifications.push(EventType::HumanTaskCreated);
        }
        if kind == "compensation" {
            let was_running = old
                .as_deref()
                .map(serde_json::from_slice::<Compensation>)
                .transpose()
                .map_err(db)?
                .is_some_and(|c| matches!(c.ledger, CompensationLedger::Running { .. }));
            let current: Compensation = serde_json::from_slice(&encoded).map_err(db)?;
            if !was_running && matches!(current.ledger, CompensationLedger::Running { .. }) {
                notifications.push(EventType::CompensationStarted);
            }
        }
        if let Some(receipt) = receipt {
            match &receipt {
                WorkflowReceipt::HumanTask {
                    decision: HumanTaskDecision::Cancel,
                    ..
                }
                | WorkflowReceipt::RunCancelledTask { .. } => {
                    notifications.push(EventType::HumanTaskCancelled)
                }
                WorkflowReceipt::HumanTask { .. } => {
                    notifications.push(EventType::HumanTaskCompleted)
                }
                WorkflowReceipt::Compensation(record) => notifications.push(match record.status {
                    CompensationRunStatus::Completed => EventType::CompensationCompleted,
                    CompensationRunStatus::ManualIntervention => {
                        EventType::CompensationManualIntervention
                    }
                    CompensationRunStatus::Failed => EventType::CompensationFailed,
                    _ => return Err("invalid terminal compensation".into()),
                }),
                WorkflowReceipt::Subflow(_) => {}
            }
            sqlx::query(
                "insert into orchestration_workflow_receipts
                (application_id,runtime_id,tenant_id,run_id,kind,object_id,operation_id,body,resumable)
                values($1,$2,$3,$4,$5,$6,$7,$8,$9)",
            )
            .bind(&ns.application_id)
            .bind(&ns.runtime_id)
            .bind(&ns.tenant_id)
            .bind(&ns.run_id)
            .bind(kind)
            .bind(id)
            .bind(receipt.operation())
            .bind(evidence)
            .bind(receipt.resumable())
            .execute(&mut **tx)
            .await
            .map_err(db)?;
        }
        let batch = notifications
            .into_iter()
            .map(|event_type| {
                let mut e = self.store.observation(&ns.run_id, event_type, id);
                e.payload_digest = Sha256::digest(&encoded).into();
                e
            })
            .collect::<Vec<_>>();
        self.store.publish_feed(tx, &batch).await.map_err(db)?;
        Ok((result, Some(revision as u64)))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Approval {
    initial: HumanTaskRecord,
    node: Option<(String, u64)>,
    output: SchemaDescriptor,
}

impl PostgresWorkflowStore {
    fn task_state(
        &self,
        id: &str,
        approval: &Approval,
        receipt: Option<&WorkflowReceipt>,
    ) -> Result<HumanTaskRecord, String> {
        let mut task = approval.initial.clone();
        let ns = self.store.namespace();
        if task.run_id != ns.run_id
            || task.tenant_id != ns.tenant_id
            || task.task_id != id
            || task.result.is_some()
            || task.assignee.trim().is_empty()
            || !matches!(
                task.status,
                HumanTaskStatus::Created | HumanTaskStatus::Assigned | HumanTaskStatus::InProgress
            )
        {
            return Err("invalid initial human task".into());
        }
        self.schemas.admit(&approval.output).map_err(db)?;
        let Some(receipt) = receipt else {
            return Ok(task);
        };
        if let WorkflowReceipt::RunCancelledTask {
            operation_id,
            command_id,
        } = receipt
        {
            if command_id.trim().is_empty() || operation_id != &cancel_operation(command_id, id) {
                return Err("invalid run cancellation receipt".into());
            }
            self.decide(&mut task, &approval.output, &HumanTaskDecision::Cancel)?;
            return Ok(task);
        }
        let WorkflowReceipt::HumanTask {
            operation_id,
            actor,
            expected_version,
            decision,
            task: saved,
        } = receipt
        else {
            return Err("wrong task receipt".into());
        };
        if operation_id.trim().is_empty()
            || actor.trim().is_empty()
            || task.version != *expected_version
            || (task.assignee != *actor && !task.candidate_groups.contains(actor))
        {
            return Err("invalid approval authorization or version".into());
        }
        self.decide(&mut task, &approval.output, decision)?;
        if task != **saved {
            return Err("approval receipt mismatch".into());
        }
        Ok(task)
    }

    fn decide(
        &self,
        task: &mut HumanTaskRecord,
        schema: &SchemaDescriptor,
        decision: &HumanTaskDecision,
    ) -> Result<(), String> {
        task.version = task
            .version
            .checked_add(1)
            .ok_or("approval version overflow")?;
        task.status = match decision {
            HumanTaskDecision::Approve { output } | HumanTaskDecision::Reject { output } => {
                self.schemas.validate(schema, output).map_err(db)?;
                task.result = Some(output.clone());
                if matches!(decision, HumanTaskDecision::Approve { .. }) {
                    HumanTaskStatus::Approved
                } else {
                    HumanTaskStatus::Rejected
                }
            }
            HumanTaskDecision::Cancel => HumanTaskStatus::Cancelled,
        };
        Ok(())
    }

    async fn admit_task(&self, incoming: Approval) -> Result<HumanTaskRecord, String> {
        let id = incoming.initial.task_id.clone();
        self.change("approval", &id, |row, receipt, _| {
            let saved = row.get_or_insert_with(|| incoming.clone());
            if *saved != incoming {
                return Err("approval admission changed".into());
            }
            self.task_state(&id, saved, receipt.as_ref())
        })
        .await
    }

    /// The caller must authenticate the principal. Replaying the same operation
    /// returns the committed result, including after its original deadline.
    pub async fn complete_once(
        &self,
        task_id: &str,
        tenant_id: &str,
        actor: &str,
        expected_version: u64,
        decision: HumanTaskDecision,
        operation_id: &str,
    ) -> Result<HumanTaskRecord, String> {
        if self.store.namespace().tenant_id != tenant_id
            || actor.trim().is_empty()
            || operation_id.trim().is_empty()
        {
            return Err("invalid approval identity".into());
        }
        self.change::<Approval, _>("approval", task_id, |row, receipt, now| {
            let saved = row.as_ref().ok_or("missing approval")?;
            let mut task = self.task_state(task_id, saved, None)?;
            if task.version != expected_version
                || (task.assignee != actor && !task.candidate_groups.iter().any(|v| v == actor))
            {
                return Err("approval version or actor mismatch".into());
            }
            if receipt.is_none() && task.due_unix_ms.is_some_and(|due| due <= now) {
                return Err("approval expired".into());
            }
            self.decide(&mut task, &saved.output, &decision)?;
            let event = WorkflowReceipt::HumanTask {
                operation_id: operation_id.into(),
                actor: actor.into(),
                expected_version,
                decision,
                task: Box::new(task.clone()),
            };
            if receipt.as_ref().is_some_and(|old| old != &event) {
                return Err("approval receipt conflict".into());
            }
            *receipt = Some(event);
            Ok(task)
        })
        .await
    }

    pub async fn approval_receipt(&self, id: &str) -> Result<Option<WorkflowReceipt>, String> {
        self.change::<Approval, _>("approval", id, |row, receipt, _| {
            if let Some(saved) = row {
                self.task_state(id, saved, receipt.as_ref())?;
            }
            Ok(receipt.clone())
        })
        .await
    }
}

impl PostgresWorkflowStore {
    fn bound_task(
        &self,
        task: HumanTaskRecord,
        ctx: &NodeContext,
        output: &SchemaDescriptor,
    ) -> Result<Approval, String> {
        self.scope(
            &ctx.application_id,
            &ctx.runtime_id,
            &ctx.tenant_id,
            &ctx.run_id,
        )?;
        if ctx.flow_version == 0
            || ctx.node_id.trim().is_empty()
            || ctx.input != task.input
            || task.due_unix_ms != ctx.deadline_unix_ms
        {
            return Err("invalid workflow task context".into());
        }
        Ok(Approval {
            initial: task,
            node: Some((ctx.node_id.clone(), ctx.flow_version)),
            output: output.clone(),
        })
    }
}

#[async_trait]
impl HumanTaskStore for PostgresWorkflowStore {
    async fn run_cancelled(&self, id: &str) -> Result<bool, String> {
        Ok(matches!(
            self.approval_receipt(id).await?,
            Some(WorkflowReceipt::RunCancelledTask { .. })
        ))
    }
    async fn open_task(
        &self,
        task: HumanTaskRecord,
        ctx: &NodeContext,
        output: &SchemaDescriptor,
    ) -> Result<HumanTaskRecord, String> {
        self.admit_task(self.bound_task(task, ctx, output)?).await
    }
    async fn read_task(
        &self,
        task: &HumanTaskRecord,
        ctx: &NodeContext,
        output: &SchemaDescriptor,
    ) -> Result<Option<HumanTaskRecord>, String> {
        let expected = self.bound_task(task.clone(), ctx, output)?;
        self.change::<Approval, _>("approval", &task.task_id, |row, event, _| {
            let Some(saved) = row else { return Ok(None) };
            if *saved != expected {
                return Err("approval admission changed".into());
            }
            self.task_state(&task.task_id, saved, event.as_ref())
                .map(Some)
        })
        .await
    }

    async fn create(&self, task: HumanTaskRecord) -> Result<HumanTaskRecord, String> {
        use parrot_orchestration_core::{SchemaKind, SchemaSource};
        self.admit_task(Approval {
            initial: task,
            node: None,
            output: SchemaDescriptor {
                id: "workflow.untyped".into(),
                version: 1,
                kind: SchemaKind::Any,
                source: SchemaSource::Native,
            },
        })
        .await
    }

    async fn get(&self, id: &str) -> Result<Option<HumanTaskRecord>, String> {
        self.change::<Approval, _>("approval", id, |row, receipt, _| {
            row.as_ref()
                .map(|saved| self.task_state(id, saved, receipt.as_ref()))
                .transpose()
        })
        .await
    }

    async fn complete(
        &self,
        id: &str,
        tenant: &str,
        actor: &str,
        version: u64,
        decision: HumanTaskDecision,
    ) -> Result<HumanTaskRecord, String> {
        self.complete_once(
            id,
            tenant,
            actor,
            version,
            decision,
            &format!("task:{version}:{id}"),
        )
        .await
    }
}

impl PostgresWorkflowStore {
    fn check_child(
        &self,
        id: &str,
        child: &SubflowRecord,
        receipt: Option<&WorkflowReceipt>,
    ) -> Result<(), String> {
        if child.parent_run_id != self.store.namespace().run_id
            || id != child.child_run_id
            || child.parent_node_id.trim().is_empty()
        {
            return Err("invalid subflow scope".into());
        }
        let valid = match child.status {
            SubflowStatus::Running => {
                child.error.is_none()
                    && child.result.is_none()
                    && child.usage.is_none()
                    && child.child_steps.is_none()
                    && receipt.is_none()
            }
            SubflowStatus::Completed => {
                child.result.is_some()
                    && child.error.is_none()
                    && (child.child_steps.is_none() || child.usage.is_some())
            }
            SubflowStatus::Failed | SubflowStatus::Cancelled => {
                child.error.as_ref().is_some_and(|s| !s.trim().is_empty())
                    && child.result.is_none()
                    && child.usage.is_some() == child.child_steps.is_some()
                    && (child.child_steps != Some(0)
                        || (child.status == SubflowStatus::Cancelled
                            && child.usage
                                == Some(parrot_orchestration_core::ResourceCost::default())))
            }
        };
        if !valid
            || (child.status != SubflowStatus::Running
                && !matches!(receipt,Some(WorkflowReceipt::Subflow(stored)) if stored==child))
        {
            return Err("invalid subflow record or completion receipt".into());
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct Child {
    #[serde(flatten)]
    record: SubflowRecord,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    start: Option<SubflowStart>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    external: Option<external::Settlement>,
}

fn cancel_operation(command: &str, id: &str) -> String {
    let mut hash = Sha256::new();
    hash.update((command.len() as u64).to_be_bytes());
    hash.update(command.as_bytes());
    hash.update(id.as_bytes());
    format!("cancel-task:{:x}", hash.finalize())
}

impl PostgresWorkflowStore {
    /// Only a durable, bound application wait can be cancelled by its parent.
    pub(super) async fn cancel_waits(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cp: &RunCheckpoint,
        command: &str,
    ) -> Result<Vec<(String, SubflowStart)>, DurableError> {
        use parrot_orchestration_runtime::ActiveNodeOutcome;
        use parrot_workflow_core::{HUMAN_TASK, SUBFLOW, TIMER, WAIT_EVENT};
        let mut children = Vec::new();
        if cp.active_nodes.is_empty() {
            return Err(DurableError::Conflict);
        }
        for active in &cp.active_nodes {
            let ctx = &active.context;
            self.scope(
                &ctx.application_id,
                &ctx.runtime_id,
                &ctx.tenant_id,
                &ctx.run_id,
            )
            .map_err(DurableError::Store)?;
            if ctx.node_id != active.node.id
                || ctx.flow_version != cp.flow_version
                || cp.run_id != ctx.run_id
            {
                return Err(DurableError::Conflict);
            }
            let wait = match &active.outcome {
                ActiveNodeOutcome::Unknown { .. } => continue,
                ActiveNodeOutcome::Waiting { wait } => wait,
                _ => return Err(DurableError::Conflict),
            };
            let id = &wait.key;
            match active.node.kind.as_str() {
                _ if self.store.passive(active) => {
                    self.store.cancel_passive_wait(tx, active, command).await?
                }
                TIMER | WAIT_EVENT => self.store.cancel_passive_wait(tx, active, command).await?,
                HUMAN_TASK => {
                    self.change_locked::<Approval, _>(tx, "approval", id, |row, receipt, _| {
                        let saved = row.as_ref().ok_or("missing approval")?;
                        if saved.node.as_ref() != Some(&(ctx.node_id.clone(), ctx.flow_version))
                            || saved.initial.run_id != ctx.run_id
                            || saved.initial.tenant_id != ctx.tenant_id
                            || saved.initial.task_id != *id
                            || saved.initial.input != ctx.input
                            || saved.output != active.node.output_schema
                        {
                            return Err("approval cancellation scope mismatch".into());
                        }
                        // Preserve a committed approval, even when its acknowledgement was lost.
                        match receipt {
                            None => {
                                *receipt = Some(WorkflowReceipt::RunCancelledTask {
                                    operation_id: cancel_operation(command, id),
                                    command_id: command.into(),
                                })
                            }
                            Some(WorkflowReceipt::HumanTask { task, .. })
                                if task.result.is_some() => {}
                            Some(WorkflowReceipt::RunCancelledTask { command_id, .. })
                                if command_id == command => {}
                            _ => return Err("conflicting approval cancellation".into()),
                        }
                        Ok(())
                    })
                    .await
                    .map_err(DurableError::Store)?;
                }
                SUBFLOW => {
                    let (start, _) = self
                        .change_locked::<Child, _>(tx, "subflow", id, |row, receipt, _| {
                            let child = row.as_ref().ok_or("missing subflow")?;
                            self.check_child(id, &child.record, receipt.as_ref())?;
                            let start = child
                                .start
                                .as_ref()
                                .ok_or("child not independently managed")?;
                            if start.parent != *ctx
                                || child.record.parent_node_id != ctx.node_id
                                || child.record.parent_budget_version != ctx.state.version
                                || id != &format!("{}/subflow/{}", ctx.run_id, ctx.node_id)
                            {
                                return Err("subflow cancellation scope mismatch".into());
                            }
                            Ok(receipt.is_none().then(|| start.clone()))
                        })
                        .await
                        .map_err(DurableError::Store)?;
                    if let Some(start) = start {
                        children.push((id.clone(), start));
                    }
                }
                _ => return Err(DurableError::Conflict),
            }
        }
        children.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(children)
    }
}

fn same_parent(a: &SubflowRecord, b: &SubflowRecord) -> Result<(), String> {
    if a.parent_node_id != b.parent_node_id
        || a.parent_run_id != b.parent_run_id
        || a.parent_budget_version != b.parent_budget_version
    {
        return Err("subflow parent identity conflict".into());
    }
    Ok(())
}

#[async_trait]
impl SubflowStore for PostgresWorkflowStore {
    async fn schedule(
        &self,
        record: SubflowRecord,
        start: SubflowStart,
    ) -> Result<SubflowRecord, String> {
        self.validate_parent(&start.parent)?;
        let id = record.child_run_id.clone();
        self.check_child(&id, &record, None)?;
        if start.parent.node_id != record.parent_node_id
            || start.parent.state.version != record.parent_budget_version
            || id != format!("{}/subflow/{}", start.parent.run_id, start.parent.node_id)
            || start.parent.step_id.is_empty()
            || start.parent.deadline_unix_ms.is_none()
            || start.budget().max_steps == 0
        {
            return Err("invalid child start".into());
        }
        start.flow.validate().map_err(db)?;
        self.change::<Child, _>("subflow", &id, |row, receipt, _| {
            if let Some(old) = row {
                self.check_child(&id, &old.record, receipt.as_ref())?;
                same_parent(&old.record, &record)?;
                if old.start.as_ref() != Some(&start) {
                    return Err("child start conflict".into());
                }
                return Ok(old.record.clone());
            }
            *row = Some(Child {
                record: record.clone(),
                start: Some(start),
                external: None,
            });
            Ok(record)
        })
        .await
    }
    fn validate_parent(&self, ctx: &NodeContext) -> Result<(), String> {
        self.scope(
            &ctx.application_id,
            &ctx.runtime_id,
            &ctx.tenant_id,
            &ctx.run_id,
        )
    }
    async fn claim_start(&self, record: SubflowRecord) -> Result<(SubflowRecord, bool), String> {
        let id = record.child_run_id.clone();
        self.check_child(&id, &record, None)?;
        self.change::<Child, _>("subflow", &id, |row, receipt, _| {
            if let Some(old) = row {
                self.check_child(&id, &old.record, receipt.as_ref())?;
                same_parent(&old.record, &record)?;
                return Ok((old.record.clone(), false));
            }
            *row = Some(Child {
                record: record.clone(),
                start: None,
                external: None,
            });
            Ok((record, true))
        })
        .await
    }
    async fn update(&self, record: SubflowRecord) -> Result<(), String> {
        self.finish_child(record, None).await
    }

    async fn get(&self, id: &str) -> Result<Option<SubflowRecord>, String> {
        Ok(self.child(id).await?.map(|(record, _)| record))
    }
}

impl PostgresWorkflowStore {
    pub(super) async fn finish_child(
        &self,
        record: SubflowRecord,
        start: Option<&SubflowStart>,
    ) -> Result<(), String> {
        let id = record.child_run_id.clone();
        self.change::<Child, _>("subflow", &id, |row, receipt, _| {
            let child = row.as_mut().ok_or("subflow child not admitted")?;
            if child.external.is_some() || child.start.as_ref() != start {
                return Err("child start receipt mismatch".into());
            }
            let old = &child.record;
            self.check_child(&id, old, receipt.as_ref())?;
            same_parent(old, &record)?;
            if old == &record {
                return Ok(());
            }
            if old.status != SubflowStatus::Running {
                return Err("terminal subflow conflict".into());
            }
            *receipt = Some(WorkflowReceipt::Subflow(record.clone()));
            self.check_child(&id, &record, receipt.as_ref())?;
            child.record = record;
            Ok(())
        })
        .await
    }
    pub(super) async fn child(
        &self,
        id: &str,
    ) -> Result<Option<(SubflowRecord, Option<SubflowStart>)>, String> {
        self.change::<Child, _>("subflow", id, |row, receipt, _| {
            if let Some(child) = row {
                self.check_child(id, &child.record, receipt.as_ref())?;
            }
            Ok(row.as_ref().map(|c| (c.record.clone(), c.start.clone())))
        })
        .await
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Compensation {
    ledger: CompensationLedger,
    state: Option<CompensationRunRecord>,
}

impl PostgresWorkflowStore {
    async fn compensation<R: Send>(
        &self,
        run: &str,
        apply: impl FnOnce(&mut Compensation) -> Result<R, String> + Send,
    ) -> Result<R, String> {
        self.store.check_run(run).map_err(db)?;
        self.change::<Compensation, _>("compensation", run, |row, receipt, _| {
            let data = row.get_or_insert_with(Compensation::default);
            if receipt.is_some() && !matches!(receipt,Some(WorkflowReceipt::Compensation(saved)) if data.state.as_ref()==Some(saved)){
                return Err("compensation receipt mismatch".into());
            }
            if data.state.as_ref().is_some_and(|s| s.run_id != run) {
                return Err("wrong compensation run".into());
            }
            if let CompensationLedger::Running { scope, .. } = &data.ledger {
                self.check_scope(scope)?;
            }
            let result=apply(data)?;
            if let Some(saved)=&data.state {
                if matches!(saved.status,CompensationRunStatus::Completed|CompensationRunStatus::Failed|CompensationRunStatus::ManualIntervention){
                    if let CompensationLedger::Running{scope,..}=&data.ledger{
                        data.ledger.verify_terminal(scope,saved)?;
                        *receipt=Some(WorkflowReceipt::Compensation(saved.clone()));
                    }
                }
            }
            Ok(result)
        })
        .await
    }
    fn check_scope(&self, scope: &CompensationScope) -> Result<(), String> {
        self.scope(
            &scope.application_id,
            &scope.runtime_id,
            &scope.tenant_id,
            &scope.run_id,
        )
    }
    fn check_key(&self, key: &ActivityKey) -> Result<(), String> {
        self.scope(
            &key.application_id,
            &key.runtime_id,
            &key.tenant_id,
            &key.run_id,
        )?;
        if key.flow_version == 0
            || key.activity_id.trim().is_empty()
            || key.step_id.trim().is_empty()
        {
            return Err("invalid compensation activity".into());
        }
        Ok(())
    }
}

#[async_trait]
impl CompensationStack for PostgresWorkflowStore {
    fn state_store(&self) -> Option<Arc<dyn CompensationStateStore>> {
        Some(Arc::new(self.clone()))
    }

    async fn verify_terminal(
        &self,
        scope: &CompensationScope,
        record: &CompensationRunRecord,
    ) -> Result<(), String> {
        self.check_scope(scope)?;
        self.compensation(&scope.run_id, |data| {
            if data.state.as_ref() != Some(record) {
                return Err("compensation projection mismatch".into());
            }
            data.ledger.verify_terminal(scope, record)
        })
        .await
    }
    async fn claim(
        &self,
        scope: &CompensationScope,
        allow_start: bool,
    ) -> Result<CompensationProgress, String> {
        self.check_scope(scope)?;
        self.compensation(&scope.run_id, |data| data.ledger.claim(scope, allow_start))
            .await
    }
    async fn record(
        &self,
        expected: &CompensationClaim,
        receipt: CompensationReceipt,
    ) -> Result<(), String> {
        self.check_scope(&expected.scope)?;
        self.compensation(&expected.scope.run_id, |data| {
            data.ledger.record(expected, receipt)
        })
        .await
    }
    async fn register(&self, key: ActivityKey, entry: CompensationEntry) -> Result<(), String> {
        self.check_key(&key)?;
        let run = key.run_id.clone();
        self.compensation(&run, |data| {
            data.ledger.insert(
                &run,
                CompensationRegistration {
                    step: Some(key),
                    entry,
                },
            )
        })
        .await
    }
    async fn registered(
        &self,
        key: &ActivityKey,
        entry: &CompensationEntry,
    ) -> Result<bool, String> {
        self.check_key(key)?;
        self.compensation(&key.run_id, |data| {
            Ok(data
                .ledger
                .entries()
                .iter()
                .any(|r| r.step.as_ref() == Some(key) && &r.entry == entry))
        })
        .await
    }
    async fn push(&self, run: &str, entry: CompensationEntry) -> Result<(), String> {
        self.compensation(run, |data| {
            data.ledger
                .insert(run, CompensationRegistration { step: None, entry })
        })
        .await
    }
    async fn pop(&self, run: &str) -> Result<Option<CompensationEntry>, String> {
        self.compensation(run, |data| data.ledger.pop()).await
    }
    async fn clear(&self, run: &str) -> Result<(), String> {
        self.compensation(run, |data| match &mut data.ledger {
            CompensationLedger::Open(entries) => {
                entries.clear();
                Ok(())
            }
            _ => Err("compensation stack sealed".into()),
        })
        .await
    }
}

#[async_trait]
impl CompensationStateStore for PostgresWorkflowStore {
    async fn get(&self, run: &str) -> Result<Option<CompensationRunRecord>, String> {
        self.compensation(run, |data| Ok(data.state.clone())).await
    }
    async fn save(&self, record: CompensationRunRecord) -> Result<(), String> {
        use CompensationRunStatus::*;
        let run = record.run_id.clone();
        self.compensation(&run, |data| {
            if let Some(old) = &data.state {
                if old.original_error != record.original_error
                    || old.attempted > record.attempted
                    || !record.failures.starts_with(&old.failures)
                {
                    return Err("compensation projection regression".into());
                }
                if matches!(old.status, Completed | Failed | ManualIntervention) {
                    return if old.status == record.status
                        && old.attempted == record.attempted
                        && old.failures == record.failures
                    {
                        Ok(())
                    } else {
                        Err("compensation projection is terminal".into())
                    };
                }
            }
            match &data.ledger {
                CompensationLedger::Open(_)
                    if record.status == Pending
                        && record.attempted == 0
                        && record.failures.is_empty() => {}
                CompensationLedger::Running {
                    scope,
                    confirmed,
                    active,
                    entries,
                    failures,
                    ..
                } => {
                    if record.attempted
                        != confirmed
                            .checked_add(u32::from(active.is_some()))
                            .ok_or("attempt overflow")?
                        || !record
                            .failures
                            .iter()
                            .eq(failures.iter().map(|f| &f.reason))
                    {
                        return Err("compensation projection differs from ledger".into());
                    }
                    match record.status {
                        Completed | ManualIntervention => {
                            data.ledger.verify_terminal(scope, &record)?
                        }
                        Running if active.is_some() => {}
                        Failed
                            if active.is_none()
                                && !failures.is_empty()
                                && (scope.policy == CompensationFailurePolicy::Stop
                                    || (scope.policy == CompensationFailurePolicy::Continue
                                        && *confirmed as usize == entries.len())) => {}
                        _ => return Err("invalid compensation projection".into()),
                    }
                }
                _ => return Err("missing compensation claims".into()),
            }
            data.state = Some(record);
            Ok(())
        })
        .await
    }
}
