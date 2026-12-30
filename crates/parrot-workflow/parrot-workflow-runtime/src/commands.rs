use super::{now_unix_ms, HumanTaskNode, WaitEventNode};
use async_trait::async_trait;
use parrot_orchestration_core::{NodeSpec, OrchestrationValue as Value};
use parrot_orchestration_runtime::{
    ActiveNode, ActiveNodeOutcome, ApplicationCommandHandler, CommandEnvelope,
    ControlPlaneError as Error, HumanTaskDecision as Decision, InlineRuntime, ResolutionReceipt,
    RunCheckpoint, RunCommand, RuntimeError,
};
use parrot_workflow_core::{
    ExternalEvent, ExternalEventClaim, ExternalEventInbox, HumanTaskDecision, HumanTaskRecord,
    HumanTaskStatus, HumanTaskStore, HUMAN_TASK, WAIT_EVENT,
};
use std::sync::Arc;

pub(super) struct WorkflowCommands {
    pub inbox: Arc<dyn ExternalEventInbox>,
    pub tasks: Arc<dyn HumanTaskStore>,
}

pub(super) const EVENT_ROUTE_PREFIX: &str = "parrot.workflow.input.v1:";

fn text<'a>(node: &'a NodeSpec, field: &str, fallback: &'a str) -> &'a str {
    if let Value::Map(config) = &node.config {
        if let Some(Value::Text(value)) = config.get(field) {
            return value;
        }
    }
    fallback
}

fn event_route(active: &ActiveNode) -> String {
    // Address an already waiting step. An event for another run or loop
    // iteration must not match even when business correlation keys coincide.
    let ctx = &active.context;
    let mut key = String::from(EVENT_ROUTE_PREFIX);
    for value in [
        ctx.application_id.as_str(),
        &ctx.runtime_id,
        ctx.run_id.as_str(),
        &ctx.step_id,
        &active.node.id,
        text(&active.node, "correlation_key", "default"),
    ] {
        key.push_str(&format!("{}:{value}", value.len()));
    }
    key
}

fn not_waiting() -> Error {
    Error::Rejected("no unique authorized workflow wait".into())
}

impl WorkflowCommands {
    async fn active_task(&self, active: &ActiveNode) -> Result<HumanTaskRecord, Error> {
        let node = &active.node;
        let id = HumanTaskNode::task_key(node, &active.context, "task").map_err(Error::Rejected)?;
        let expected = HumanTaskNode::initial_task(&id, node, &active.context);
        // Only use a bare lookup for routing. Both command admission and
        // resolution need the store's original workflow binding.
        self.tasks
            .read_task(&expected, &active.context, &node.output_schema)
            .await
            .map_err(Error::Durable)?
            .filter(|task| {
                task.task_id == expected.task_id
                    && task.tenant_id == expected.tenant_id
                    && task.run_id == expected.run_id
                    && task.input == expected.input
                    && task.assignee == expected.assignee
                    && task.title == expected.title
                    && task.candidate_groups == expected.candidate_groups
                    && task.due_unix_ms == expected.due_unix_ms
            })
            .ok_or_else(not_waiting)
    }
}

#[async_trait]
impl ApplicationCommandHandler for WorkflowCommands {
    async fn task_run_id(&self, tenant: &str, task_id: &str) -> Result<String, Error> {
        self.tasks
            .get(task_id)
            .await
            .map_err(Error::Durable)?
            .filter(|task| task.tenant_id == tenant && task.task_id == task_id)
            .map(|task| task.run_id)
            .ok_or_else(not_waiting)
    }

    async fn accept(
        &self,
        envelope: &CommandEnvelope,
        cp: &RunCheckpoint,
        runtime: &InlineRuntime,
    ) -> Result<(), Error> {
        let actor = &envelope.actor_id;
        let tenant = &envelope.tenant_id;
        let mut waits = cp.active_nodes.iter().filter(|active| {
            let ActiveNodeOutcome::Waiting { wait } = &active.outcome else {
                return false;
            };
            if &active.context.tenant_id != tenant || active.context.node_id != active.node.id {
                return false;
            }
            let node = &active.node;
            match &envelope.command {
                RunCommand::AcceptExternalEvent { event, .. } => {
                    node.kind == WAIT_EVENT
                        && event.event_type == text(node, "event_type", "event")
                        && event.correlation_key == text(node, "correlation_key", "default")
                        && wait.key
                            == WaitEventNode::wait_key(
                                &node.id,
                                &event.event_type,
                                &event.correlation_key,
                            )
                }
                RunCommand::CompleteHumanTask { task_id, .. }
                | RunCommand::CompleteHumanTaskAtVersion { task_id, .. } => {
                    node.kind == HUMAN_TASK
                        && &wait.key == task_id
                        && HumanTaskNode::task_key(node, &active.context, "task")
                            .is_ok_and(|key| key == *task_id)
                }
                _ => false,
            }
        });
        let active = waits.next().ok_or_else(not_waiting)?;
        if waits.next().is_some() {
            return Err(not_waiting());
        }
        let check_deadline = |due: Option<u64>| {
            if [
                due,
                envelope.deadline_unix_ms,
                active.context.deadline_unix_ms,
            ]
            .into_iter()
            .flatten()
            .any(|limit| limit <= now_unix_ms())
            {
                return Err(Error::DeadlineExceeded);
            }
            Ok(())
        };
        let validate = |output| {
            runtime
                .validate_resolution_output(&active.node, output)
                .map_err(|e| Error::Rejected(e.to_string()))
        };
        let (task_id, version, decision) = match &envelope.command {
            RunCommand::AcceptExternalEvent { event, .. } => {
                if event.event_id.trim().is_empty()
                    || event.event_type.trim().is_empty()
                    || event.correlation_key.trim().is_empty()
                    || event.correlation_key.starts_with(EVENT_ROUTE_PREFIX)
                {
                    return Err(Error::Rejected("invalid event identity".into()));
                }
                validate(&event.payload)?;
                check_deadline(None)?;
                return self
                    .inbox
                    .publish(ExternalEvent {
                        event_id: event.event_id.clone(),
                        tenant_id: tenant.clone(),
                        event_type: event.event_type.clone(),
                        correlation_key: event_route(active),
                        payload: event.payload.clone(),
                        // The command protocol does not carry a source timestamp.
                        // Replays must preserve the full event identity.
                        occurred_unix_ms: 0,
                        source: actor.clone(),
                    })
                    .await
                    .map_err(Error::Durable);
            }
            RunCommand::CompleteHumanTask { task_id, decision } => (task_id, 0, decision),
            RunCommand::CompleteHumanTaskAtVersion {
                task_id,
                expected_version,
                decision,
                ..
            } => (task_id, *expected_version, decision),
            _ => return Err(not_waiting()),
        };
        let task = self.active_task(active).await?;
        if task.version != version
            || version == u64::MAX
            || task.result.is_some()
            || !matches!(
                task.status,
                HumanTaskStatus::Created | HumanTaskStatus::Assigned | HumanTaskStatus::InProgress
            )
            || (&task.assignee != actor && !task.candidate_groups.contains(actor))
        {
            return Err(not_waiting());
        }
        let decision = match decision {
            Decision::Approve { output } => {
                validate(output)?;
                HumanTaskDecision::Approve {
                    output: output.clone(),
                }
            }
            Decision::Reject { output } => {
                validate(output)?;
                HumanTaskDecision::Reject {
                    output: output.clone(),
                }
            }
            Decision::Cancel => HumanTaskDecision::Cancel,
        };
        check_deadline(task.due_unix_ms)?;
        self.tasks
            .complete(task_id, tenant, actor, version, decision)
            .await
            .map_err(Error::Durable)?;
        Ok(())
    }

    async fn prepare_resolution(
        &self,
        active: &ActiveNode,
        output: &Value,
    ) -> Result<Option<Box<dyn ResolutionReceipt>>, RuntimeError> {
        let node = &active.node;
        let fail = |message| RuntimeError::NodeFailed {
            node: node.id.clone(),
            message,
        };
        let mismatch = || fail("resolution has no matching stored workflow input".into());
        let tenant = &active.context.tenant_id;
        match node.kind.as_str() {
            HUMAN_TASK => {
                let task = self
                    .active_task(active)
                    .await
                    .map_err(|e| fail(e.to_string()))?;
                if task.result.as_ref() != Some(output)
                    || !matches!(
                        task.status,
                        HumanTaskStatus::Approved | HumanTaskStatus::Rejected
                    )
                {
                    return Err(mismatch());
                }
                Ok(None)
            }
            WAIT_EVENT => {
                let kind = text(node, "event_type", "event");
                let key = event_route(active);
                let claim = self
                    .inbox
                    .claim_for_step(&active.context, kind, &key)
                    .await
                    .map_err(fail)?
                    .ok_or_else(mismatch)?;
                if &claim.event.tenant_id != tenant
                    || claim.event.event_type != kind
                    || claim.event.correlation_key != key
                    || claim.expires_unix_ms <= now_unix_ms()
                {
                    return Err(mismatch());
                }
                if &claim.event.payload != output {
                    self.inbox.nack(&claim).await.map_err(fail)?;
                    return Err(mismatch());
                }
                Ok(Some(Box::new(EventReceipt {
                    inbox: self.inbox.clone(),
                    claim,
                })))
            }
            _ => Ok(None),
        }
    }
}

struct EventReceipt {
    inbox: Arc<dyn ExternalEventInbox>,
    claim: ExternalEventClaim,
}

#[async_trait]
impl ResolutionReceipt for EventReceipt {
    fn input_event_type(&self) -> Option<&str> {
        Some(&self.claim.event.event_type)
    }

    fn input_receipt_id(&self) -> Option<String> {
        self.inbox.receipt_id(&self.claim)
    }

    async fn acknowledge(self: Box<Self>) -> Result<(), RuntimeError> {
        self.inbox
            .ack(&self.claim)
            .await
            .map_err(|reason| RuntimeError::Unknown {
                node: WAIT_EVENT.into(),
                operation_id: self.claim.event.event_id,
                reason,
            })
    }
}
