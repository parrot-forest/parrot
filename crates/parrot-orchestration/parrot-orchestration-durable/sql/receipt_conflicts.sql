-- Read-only preflight for upgrading a stopped deployment. This query is
-- also embedded as a subquery in the checkpoint transaction.
select application_id, runtime_id, tenant_id, run_id, step_id, attempt,
       case when a.claimed_by is null then 'missing_claim'
            else 'dual_settlement' end as conflict
from orchestration_node_attempts a
join orchestration_operation_receipts
    using (application_id, runtime_id, tenant_id, run_id, step_id, attempt)
where a.claimed_by is null or a.result is not null
