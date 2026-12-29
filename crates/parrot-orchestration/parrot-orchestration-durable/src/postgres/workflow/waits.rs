//! PostgreSQL wake selection for Workflow nodes. No application-provided SQL.
use parrot_orchestration_core::FlowDefinition;
use parrot_workflow_core::{COMPENSATE_STACK, HUMAN_TASK, SUBFLOW, TIMER, WAIT_EVENT};
use sqlx::{Postgres, QueryBuilder};

pub(in crate::postgres) fn reserved(kind: &str) -> bool {
    kind.starts_with("workflow.")
}

pub(in crate::postgres) fn cancellable(kind: &str) -> bool {
    matches!(kind, HUMAN_TASK | SUBFLOW | TIMER | WAIT_EVENT)
}

pub(in crate::postgres) fn add_candidates(
    query: &mut QueryBuilder<'_, Postgres>,
    flow: &FlowDefinition,
    external_lookup: bool,
) {
    let has = |kind: &str| flow.nodes.iter().any(|n| n.kind == kind);
    if !flow.nodes.iter().any(|n| reserved(&n.kind)) {
        return;
    }

    if external_lookup && has(SUBFLOW) {
        query
            .push(
                " or exists(select from jsonb_array_elements(r.checkpoint->'active_nodes') a
             where a->'outcome' ? 'Unknown' and a#>>'{node,kind}'=",
            )
            .push_bind(SUBFLOW)
            .push(")");
    }
    if has(HUMAN_TASK) || has(SUBFLOW) || has(COMPENSATE_STACK) {
        query
            .push(
                " or exists(select from jsonb_array_elements(r.checkpoint->'active_nodes') a
             join orchestration_workflow_receipts e on e.application_id=r.application_id
               and e.runtime_id=r.runtime_id and e.tenant_id=r.tenant_id and e.run_id=r.run_id
               and ((e.kind='approval' and e.resumable and a#>>'{node,kind}'=",
            )
            .push_bind(HUMAN_TASK)
            .push(
                " and e.object_id=a#>>'{outcome,Waiting,wait,key}')
                 or (e.kind='compensation' and e.resumable and e.object_id=r.run_id
                     and a->'outcome' ? 'Unknown' and a#>>'{node,kind}'=",
            )
            .push_bind(COMPENSATE_STACK)
            .push(") or (e.kind='subflow' and a#>>'{node,kind}'=")
            .push_bind(SUBFLOW)
            .push(
                " and e.object_id=coalesce(a#>>'{outcome,Unknown,operation_id}',
                         a#>>'{outcome,Waiting,wait,key}'))))",
            );
    }
    if has(TIMER) || has(WAIT_EVENT) {
        query
            .push(
                " or (exists(select from jsonb_array_elements(r.checkpoint->'active_nodes') a
             where a->'outcome' ? 'Waiting' and a#>>'{node,kind}' in (",
            )
            .push_bind(TIMER)
            .push(",")
            .push_bind(WAIT_EVENT)
            .push(
                ")) and exists(select from orchestration_run_commands c
             where c.application_id=r.application_id and c.runtime_id=r.runtime_id
               and c.tenant_id=r.tenant_id and c.run_id=r.run_id
               and c.receipt is null and c.signal='cancel'))",
            );
    }
}
