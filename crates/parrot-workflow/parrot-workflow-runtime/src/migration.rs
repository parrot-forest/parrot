use super::{WorkflowCheckpointMigration, WorkflowRuntime, WorkflowVersionRegistry};
use parrot_orchestration_core::{EventKind, OrchestrationEvent, OrchestrationValue as Value};
use parrot_orchestration_runtime::{
    ActiveNodeOutcome, AtomicDurableStore, CheckpointStatus, CheckpointStore, DurableCommitRequest,
    DurableError, EventStore, LeaseStore, RunCheckpoint,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationPlan {
    pub workflow_id: String,
    pub versions: Vec<u64>,
    pub state_schema_versions: Vec<u64>,
    pub digest: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowMigrationRequest {
    pub tenant_id: String,
    pub run_id: String,
    pub migration_id: String,
    pub expected_revision: u64,
    pub plan: MigrationPlan,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationReceipt {
    pub event_id: String,
    pub checkpoint_version: u64,
    pub flow_version: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum DurableMigrationError {
    #[error("migration rejected: {0}")]
    Rejected(String),
    #[error(transparent)]
    Store(#[from] DurableError),
    #[error("migration committed at {receipt:?}, lease release failed: {source}")]
    Release {
        receipt: MigrationReceipt,
        source: DurableError,
    },
}

type Result<T> = std::result::Result<T, DurableMigrationError>;

fn reject(message: &str) -> DurableMigrationError {
    DurableMigrationError::Rejected(message.to_owned())
}

impl WorkflowMigrationRequest {
    fn audit(&self) -> Result<(MigrationReceipt, OrchestrationEvent)> {
        if self.plan.versions.len() < 2
            || self.expected_revision == 0
            || [
                &self.tenant_id,
                &self.run_id,
                &self.migration_id,
                &self.plan.workflow_id,
            ]
            .into_iter()
            .any(|s| s.trim().is_empty() || s.contains('\0'))
        {
            return Err(reject("invalid migration identity"));
        }
        let receipt = MigrationReceipt {
            event_id: format!(
                "{}:{}:migration:{}",
                self.run_id.len(),
                self.run_id,
                self.migration_id
            ),
            checkpoint_version: self
                .expected_revision
                .checked_add(1)
                .ok_or_else(|| reject("checkpoint revision exhausted"))?,
            flow_version: *self.plan.versions.last().unwrap(),
        };
        let versions =
            |items: &[u64]| Value::List(items.iter().map(|v| Value::text(v.to_string())).collect());
        let event = OrchestrationEvent {
            event_id: receipt.event_id.clone(),
            run_id: self.run_id.clone(),
            step_id: None,
            node_id: None,
            kind: EventKind::MigrationApplied,
            payload: Some(Value::Map(BTreeMap::from([
                ("migration_id".into(), Value::text(&self.migration_id)),
                ("tenant".into(), Value::text(&self.tenant_id)),
                ("workflow".into(), Value::text(&self.plan.workflow_id)),
                ("versions".into(), versions(&self.plan.versions)),
                (
                    "state_schemas".into(),
                    versions(&self.plan.state_schema_versions),
                ),
                ("digest".into(), Value::Bytes(self.plan.digest.to_vec())),
                (
                    "revision".into(),
                    Value::text(receipt.checkpoint_version.to_string()),
                ),
            ]))),
        };
        Ok((receipt, event))
    }

    async fn load<S: CheckpointStore + EventStore + ?Sized>(
        &self,
        store: &S,
        audit: &OrchestrationEvent,
    ) -> Result<Option<RunCheckpoint>> {
        if store.run_tenant(&self.run_id).await?.as_ref() != Some(&self.tenant_id) {
            return Err(reject("run tenant mismatch"));
        }
        let cp = store
            .load(&self.run_id)
            .await?
            .ok_or_else(|| reject("missing run"))?;
        if cp.run_id != self.run_id || cp.flow_id != self.plan.workflow_id {
            return Err(reject("run or workflow mismatch"));
        }
        if let Some(existing) = cp.events.iter().find(|e| e.event_id == audit.event_id) {
            if existing != audit
                || cp.checkpoint_version <= self.expected_revision
                || !store.read(&self.run_id).await?.contains(audit)
            {
                return Err(DurableError::Conflict.into());
            }
            return Ok(None);
        }
        if cp.checkpoint_version != self.expected_revision
            || cp.flow_version != self.plan.versions[0]
        {
            return Err(DurableError::Conflict.into());
        }
        if cp.status != CheckpointStatus::Paused
            || cp.completed
            || cp.output.is_some()
            || cp.active_nodes.iter().any(|active| {
                active.context.tenant_id != self.tenant_id
                    || matches!(
                        active.outcome,
                        ActiveNodeOutcome::InFlight | ActiveNodeOutcome::RetryScheduled { .. }
                    )
            })
        {
            return Err(reject(
                "migration requires a paused run without in-flight work",
            ));
        }
        Ok(Some(cp))
    }
}

struct Step {
    migration: Arc<dyn WorkflowCheckpointMigration>,
    target: Arc<WorkflowRuntime>,
    mapping: BTreeMap<String, String>,
}

impl Step {
    fn apply(&self, before: RunCheckpoint) -> Result<RunCheckpoint> {
        let after = self
            .migration
            .migrate(before.clone())
            .map_err(DurableMigrationError::Rejected)?;
        let mapped = |id: &String| self.mapping.get(id).unwrap_or(id).clone();
        let completed: BTreeSet<_> = before.completed_nodes.iter().map(mapped).collect();
        let pending: BTreeMap<_, _> = before
            .pending
            .iter()
            .map(|(id, inputs)| (mapped(id), inputs.len()))
            .collect();
        if before.run_id != after.run_id
            || before.admission != after.admission
            || before.flow_id != after.flow_id
            || before.checkpoint_version != after.checkpoint_version
            || before.fencing_token != after.fencing_token
            || before.events != after.events
            || before.steps != after.steps
            || before.completed != after.completed
            || before.status != after.status
            || before.output != after.output
            || completed.len() != before.completed_nodes.len()
            || completed != after.completed_nodes
            || pending.len() != before.pending.len()
            || pending.len() != after.pending.len()
            || after
                .pending
                .iter()
                .any(|(id, inputs)| pending.get(id) != Some(&inputs.len()))
            || before.active_nodes.len() != after.active_nodes.len()
            || !before
                .terminal
                .iter()
                .map(|(id, _)| mapped(id))
                .eq(after.terminal.iter().map(|(id, _)| id.clone()))
        {
            return Err(reject(
                "migration changed execution history, identity or node mapping",
            ));
        }
        for (old, new) in before.active_nodes.iter().zip(&after.active_nodes) {
            let mut context = old.context.clone();
            context.node_id = mapped(&old.node.id);
            context.flow_version = after.flow_version;
            context.state = new.context.state.clone();
            context.input = new.context.input.clone();
            let valid_outcome = match (&old.outcome, &new.outcome) {
                (ActiveNodeOutcome::Waiting { .. }, ActiveNodeOutcome::Waiting { wait }) => {
                    !wait.key.trim().is_empty()
                }
                (ActiveNodeOutcome::Unknown { .. }, _) => old.outcome == new.outcome,
                _ => false,
            };
            if !valid_outcome || new.context != context || new.node.id != context.node_id {
                return Err(reject(
                    "migration changed operation identity or invocation scope",
                ));
            }
        }
        self.target
            .inline_runtime()
            .validate_checkpoint(&after)
            .map_err(|error| reject(&error.to_string()))?;
        Ok(after)
    }
}

impl WorkflowVersionRegistry {
    /// Migrate an already paused run under a new mandatory run lease. The
    /// resulting checkpoint stays paused until a new worker takes ownership.
    /// Retry the same request on an uncertain commit, including after restart.
    pub async fn migrate_paused<S>(
        &self,
        store: &S,
        request: &WorkflowMigrationRequest,
        worker_id: &str,
        ttl_ms: u64,
    ) -> Result<MigrationReceipt>
    where
        S: AtomicDurableStore + CheckpointStore + EventStore + LeaseStore + ?Sized,
    {
        if worker_id.trim().is_empty() || ttl_ms == 0 {
            return Err(reject("invalid migration lease"));
        }
        let (receipt, audit) = request.audit()?;
        if request.load(store, &audit).await?.is_none() {
            return Ok(receipt);
        }
        let (plan, steps) = self
            .pin_path(&request.plan.workflow_id, &request.plan.versions)
            .await?;
        if plan != request.plan {
            return Err(reject("deployed migration plan has changed"));
        }
        let source = self
            .resolve(&plan.workflow_id, plan.versions[0])
            .await
            .ok_or_else(|| reject("unknown source deployment"))?;
        let lease = store
            .acquire_run_lease(&request.run_id, worker_id, ttl_ms)
            .await?;
        let result: Result<()> = async {
            let Some(mut cp) = request.load(store, &audit).await? else {
                return Ok(());
            };
            if lease.fencing_token <= cp.fencing_token {
                return Err(DurableError::Fenced.into());
            }
            source
                .inline_runtime()
                .validate_checkpoint(&cp)
                .map_err(|e| reject(&e.to_string()))?;
            let stored_events = store.read(&request.run_id).await?;
            let mut ids = BTreeSet::new();
            if !cp.events.starts_with(&stored_events)
                || cp
                    .events
                    .iter()
                    .any(|e| e.run_id != cp.run_id || !ids.insert(&e.event_id))
            {
                return Err(DurableError::Conflict.into());
            }
            // Migrations are pure CPU work. Never occupy a scheduler thread
            // that might be processing another worker's lease renewal.
            cp = tokio_orchestration::task::spawn_blocking(move || {
                steps.iter().try_fold(cp, |state, step| step.apply(state))
            })
            .await
            .map_err(|_| reject("migration worker aborted"))??;
            cp.fencing_token = lease.fencing_token;
            cp.events.push(audit);
            // Backfill an unjournaled snapshot suffix and append the migration
            // in the same transaction. Divergent event histories fail closed.
            store
                .commit(DurableCommitRequest {
                    expected_checkpoint_version: request.expected_revision,
                    expected_event_sequence: stored_events.len() as u64,
                    events: cp.events[stored_events.len()..].to_vec(),
                    effects: Vec::new(),
                    fencing_token: lease.fencing_token,
                    checkpoint: cp,
                })
                .await?;
            Ok(())
        }
        .await;
        let release = store.release_fenced(&lease).await;
        result?;
        if let Err(source) = release {
            return Err(DurableMigrationError::Release { receipt, source });
        }
        Ok(receipt)
    }

    /// Pin the exact deployed graphs and trusted transformation artifacts.
    pub async fn migration_plan(
        &self,
        workflow_id: &str,
        versions: &[u64],
    ) -> Result<MigrationPlan> {
        Ok(self.pin_path(workflow_id, versions).await?.0)
    }

    async fn pin_path(&self, id: &str, path: &[u64]) -> Result<(MigrationPlan, Vec<Step>)> {
        if id.trim().is_empty()
            || path.len() < 2
            || path.iter().collect::<BTreeSet<_>>().len() != path.len()
        {
            return Err(reject("expected a non-cyclic deployed migration path"));
        }
        let versions = self.versions.read().await;
        let maps = self.migrations.read().await;
        let edges = maps
            .get(id)
            .ok_or_else(|| reject("unknown workflow migration"))?;
        let deployments = path
            .iter()
            .map(|version| {
                versions
                    .get(&(id.to_owned(), *version))
                    .cloned()
                    .filter(|w| {
                        w.definition().flow.id == id && w.definition().flow.version == *version
                    })
                    .ok_or_else(|| reject("deployment identity or version mismatch"))
            })
            .collect::<Result<Vec<_>>>()?;
        let transforms = path
            .windows(2)
            .map(|pair| {
                edges
                    .get(&(pair[0], pair[1]))
                    .cloned()
                    .ok_or_else(|| reject("undeployed edge"))
            })
            .collect::<Result<Vec<_>>>()?;
        drop(maps);
        drop(versions);
        let mut hash = Sha256::new();
        hash.update(b"parrot.workflow.migration.v1");
        let mut steps = Vec::new();
        for workflow in &deployments {
            hash.update(Sha256::digest(
                serde_json::to_vec(&workflow.definition().flow)
                    .map_err(|e| reject(&e.to_string()))?,
            ));
        }
        for (i, migration) in transforms.into_iter().enumerate() {
            let source = &deployments[i].definition().flow;
            let target = deployments[i + 1].clone();
            let mapping = migration.node_mapping();
            let mut destinations = BTreeSet::new();
            if migration.source_version() != source.version
                || migration.target_version() != path[i + 1]
                || mapping.keys().any(|id| source.node(id).is_none())
                || mapping
                    .values()
                    .any(|id| target.definition().flow.node(id).is_none())
                || source
                    .nodes
                    .iter()
                    .any(|node| !destinations.insert(mapping.get(&node.id).unwrap_or(&node.id)))
            {
                return Err(reject("invalid deployment edge or ambiguous node mapping"));
            }
            hash.update(
                migration
                    .artifact_digest()
                    .filter(|v| *v != [0; 32])
                    .ok_or_else(|| reject("missing trusted artifact digest"))?,
            );
            hash.update(Sha256::digest(
                serde_json::to_vec(&mapping).map_err(|e| reject(&e.to_string()))?,
            ));
            steps.push(Step {
                migration,
                target,
                mapping,
            });
        }
        Ok((
            MigrationPlan {
                workflow_id: id.to_owned(),
                versions: path.to_vec(),
                state_schema_versions: deployments
                    .iter()
                    .map(|w| w.definition().flow.state_schema.version)
                    .collect(),
                digest: hash.finalize().into(),
            },
            steps,
        ))
    }
}
