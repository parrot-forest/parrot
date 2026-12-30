# SPDX-License-Identifier: AGPL-3.0-only
"""Public consumer contracts required by the release verifier."""

import argparse
from collections import Counter
import os
from pathlib import Path
import re
import subprocess


# Entries bind a standalone consumer to exact libtest names, including modules.
# An interruption can be Unknown or an exit before acknowledgement. Pure
# conversion tests have no recovery or external dispatch boundary.
SCENARIOS = {
    "actor-call": (
        "actor",
        "real_actor_checkpoint_and_task_share_trace_and_retry_without_business_fields",
        "tests::direct_tell_timeout_cancels_the_original_operation_without_redispatch",
        "tests::independent_process_restart_reconnect_preserves_operation_idempotency",
        "tests::durable_tell_reconciles_business_commit_after_target_exit_without_redispatch",
    ),
    "actor-stream": (
        "actor",
        "tests::bound_stream_concurrent_open_and_completed_retry_invoke_producer_once",
        "tests::partial_stream_business_receipt_resumes_success_failure_and_cancel",
        "tests::bound_stream_recovery_uses_only_runtime_checkpoint_and_journal",
        "tests::durable_stream_replays_only_unconfirmed_tail_in_an_independent_process",
    ),
    "durable": (
        "durable-service",
        "tests::company_service_process_preserves_atomic_replay_and_namespace_contract",
        "tests::service_restart_keeps_token_ownership_across_legacy_calls",
        "tests::company_service_reconnects_after_restart_and_fences_idempotency_and_timers",
        "tests::lost_commit_reply_is_unknown_and_reconciled_after_process_restart",
    ),
    "feed": (
        "durable-service",
        "restart_after_lost_ack_keeps_monitor_and_business_positions_separate",
        "dedicated_endpoint_denies_wrong_scope_private_history_and_consumer",
        "impossible_snapshot_is_not_installed_or_acknowledged",
        "corrupt_or_unrelated_responses_are_unknown",
    ),
    "decision-audit": (
        "durable-service",
        "tests::audit_cursor_resumes_incremental_signed_export_after_restart",
        "tests::signed_audit_survives_restart_and_rejects_key_or_record_replacement",
        "tests::signed_export_handoff_after_lost_cursor_ack",
        "tests::audit_cursor_serializes_two_clients_and_recovers_lost_ack",
    ),
    "runtime-join": (
        "durable-service",
        "join_payment_then_approval_replays_terminal_once",
        "join_rejects_unrelated_resolution_without_advancing",
        "join_older_snapshot_cannot_replace_a_committed_sibling",
        "join_approval_keeps_unknown_payment_until_receipt",
    ),
    "workflow-compensation": (
        "durable-service",
        "compensation_reverses_order_and_replays_without_effects",
        "compensation_manual_replay_preserves_the_failed_node",
        "compensation_resumes_after_merchant_confirmation",
        "compensation_missing_receipt_never_reissues_or_crosses_tenants",
    ),
    "workflow": (
        "durable-service",
        "order_survives_lost_ack_and_process_restart",
        "file_task_rejects_bypass_and_only_one_controller_can_commit",
        "old_task_files_remain_direct_only_after_reopen",
        "declared_approval_is_independent_for_concurrent_orders",
        "declared_approval_reentry_needs_a_fresh_receipt",
        "declared_timer_reentry_before_ack_keeps_both_deliveries_separate",
        "journal_replays_original_event_and_resolution_after_process_exit",
        "checkpointed_payment_survives_exit_before_ack_and_claim_expiry",
    ),
    "fsm": (
        "fsm",
        "tests::orchestration_node_reaches_real_thread_actor_over_json_and_datum",
        "tests::temporal_actor_one_winner_per_tenant_and_key",
        "tests::temporal_actor_load_and_cas",
        "tests::temporal_actor_lost_receipt_never_refires_during_lookup",
    ),
    "decision-fsm": (
        "fsm-process",
        "tests::decision_recomputes_exact_distribution_after_actor_restart",
        "tests::temporal_process_reads_committed_revisions",
        "tests::independent_fsm_process_restart_reconnect_preserves_event_idempotency",
        "tests::decision_recovers_lost_receipt_without_reexecuting_after_target_exit",
    ),
    "mcp-fact": (
        "mcp",
        "remote_http_mcp_fact_preserves_structured_values",
        "recovery::json_rpc_restart_queries_status_then_replays_offline",
        "recovery::restart_queries_status_then_replays_offline",
        "remote_http_disconnect_after_dispatch_is_unknown",
    ),
    "mcp-session": (
        "mcp",
        "ledger::ledger_stdio_closes_once_and_account_restores",
        "ledger::ledger_competing_owners_fencing_and_policy_drift",
        "ledger::ledger_process_exit_preserves_unsettled_usage_and_remaining_quota",
        "ledger::ledger_cancel_after_send_holds_reservation",
    ),
    "scheme-datum": (
        "scheme-rust",
        "canonical_datum_roundtrip_preserves_tagged_values",
        "projection::duplicate_map_keys_never_collapse",
    ),
    "scheme-schema": (
        "scheme-rust",
        "schemas::portable_schema_vm_multimedia_contract_round_trip",
        "schemas::invalid_scheme_source_and_record_spoofing_are_rejected",
        "schemas::migration_uses_only_its_own_workflow_and_target_scheme_schema",
    ),
    "scheme-approval": (
        "scheme-rust",
        "schemas::approval::approved_records_use_deployment_schema_snapshot",
        "schemas::approval::file_approval_restarts_with_a_new_vm",
    ),
    "scheme-runtime": (
        "scheme-rust",
        "control::scheme_composes_and_runs_a_tenant_scoped_graph",
        "control::step::scheme_step_control_requires_the_inspected_revision_and_grant",
        "control::scheme_pause_at_node_boundary_and_resume_once",
        "control::scheme_cancel_preserves_unknown_until_authorized_resolution",
    ),
    "scheme-node": (
        "scheme-rust",
        "rust_runtime_executes_a_scheme_node_through_shared_host",
        "projection::native_scheme_node_rejects_ambiguous_results",
        "interrupt::dropped_scheme_dispatch_recovers_original_operation",
        "interrupt::outer_timeout_does_not_reissue_scheme_call",
    ),
    "scheme-control": (
        "scheme-rust",
        "control::scheme_drives_workflow_agent_and_decision_without_cross_tenant_access",
        "control::durable_catalog_concurrent_replicas_bind_once_and_reject_policy_drift",
        "control::durable_catalog_restart_replays_completed_order_without_redeploy",
        "control::durable_catalog_lost_ack_corruption_and_revocation",
    ),
    "scheme-feed": (
        "scheme-rust",
        "control::subscription::subscription_maximum_batch_requires_all_pages_before_ack",
        "control::subscription::subscription_inconsistent_cursor_never_replays_or_advances",
        "control::subscription::subscription_process_restart_replays_only_without_ack",
        "control::subscription::subscription_reconciles_source_loss_during_poll_and_ack",
    ),
    "scheme-dispatch": (
        "scheme-rust",
        "durable::federation::live::restart::dispatch_once_allows_one_worker_and_replays_into_a_new_vm",
        "durable::federation::live::restart::faults::cancel_during_live_check_prevents_submission",
        "durable::federation::live::restart::persisted_route_recovers_without_caller_credentials_or_vm_state",
        "durable::federation::live::restart::faults::dispatch_once_lost_claim_ack_and_revocation_do_not_authorize_a_callback",
    ),
    "scheme-resolution": (
        "scheme-rust",
        "durable::federation::live::restart::settlement::reconcile_dispatch_two_readers_only_commit_once",
        "durable::federation::live::restart::settlement::reconcile_dispatch_rejects_wrong_scope_request_and_non_final_receipts",
        "durable::federation::live::restart::settlement::reconcile_dispatch_lost_ack_reloads_the_winner_without_a_lookup",
        "durable::federation::live::restart::settlement::reconcile_dispatch_lookup_timeout_keeps_original_claim_and_wait",
    ),
    "scheme-mtls": (
        "scheme-rust",
        "durable::federation::live::mtls::only_bound_certificate_scope_and_operation_reach_the_journal",
        "durable::federation::live::mtls::rejects_plaintext_missing_client_certificate_and_missing_or_wrong_alpn",
        "durable::federation::live::mtls::certificate_rotation_after_commit_requires_lookup_and_exact_vm_replay",
        "durable::federation::live::mtls::restart_tls::commit_boundary",
    ),
}


# The PostgreSQL job and the release rehearsal use the same exact test names.
POSTGRES_SCENARIOS = {
    "decision-archive-postgres": (
        "durable-service",
        "tests::archive::receipt_survives_lost_commit_ack_service_restart_and_later_pages",
    ),
    "scheme-schema-postgres": (
        "scheme-rust",
        "schemas::deployment::signed::concurrent_publishers_choose_one_digest_and_one_authority",
        "schemas::deployment::signed::damaged_snapshot_or_signature_never_reaches_the_scheme_compiler",
        "schemas::deployment::signed::invalid_releases_never_replace_the_registry",
        "schemas::deployment::signed::new_revision_during_compilation_fences_old_read",
        "schemas::deployment::signed::restart_rebuilds_the_signed_scheme_registry_and_runs_the_flow",
        "schemas::deployment::signed::revocation_and_regrant_do_not_reset_the_revision_floor",
        "schemas::deployment::signed::revocation_during_compilation_fences_both_install_and_restore",
        "schemas::deployment::signed::signed_release_is_bound_to_every_namespace_component_and_scope",
    ),
    "scheme-approval-postgres": (
        "scheme-rust",
        "schemas::approval::postgres_approval_restarts_with_a_new_pool_and_vm",
    ),
    "provider-settlement": (
        "mcp",
        "provider_report_settles_once_and_replays_offline",
        "provider_rejects_another_tenants_invoice",
        "provider_timeout_recovers_by_lookup_after_reopen",
        "provider_missing_bill_keeps_pending_and_prevents_redispatch",
    ),
}


def requirements(consumer):
    names = {name for case, *tests in SCENARIOS.values() if case == consumer
             for name in tests}
    if not names:
        raise ValueError(f"unmapped orchestration consumer: {consumer}")
    return names


def verify_scenarios(consumer, passed):
    counts = Counter(passed)
    invalid = sorted(name for name in requirements(consumer) if counts[name] != 1)
    if invalid:
        raise ValueError(f"{consumer}: missing or ambiguous release scenarios: {invalid}")


def run(topic, *, staged_root=None, env=None):
    postgres = topic in POSTGRES_SCENARIOS
    if env is None:
        env = os.environ
    if postgres and not env.get("PARROT_ORCHESTRATION_DATABASE_URL", "").strip():
        raise ValueError(f"{topic} requires PARROT_ORCHESTRATION_DATABASE_URL")
    consumer, *names = (POSTGRES_SCENARIOS if postgres else SCENARIOS)[topic]
    root = Path(__file__).resolve().parents[1] if staged_root is None else staged_root
    manifest = f"integration/parrot-{consumer}-orchestration/Cargo.toml"
    lock_mode = "--locked" if staged_root is None else "--frozen"
    args = ["cargo", "test", lock_mode, "--manifest-path", manifest]
    if postgres:
        args.extend(["--features", "postgres-contracts"])
    args.extend(["--all-targets", "--no-fail-fast", "--color", "never", "--"])
    if topic == "decision-archive-postgres":
        args.append("--ignored")
    args.extend(["--exact", *names])
    result = subprocess.run(args, cwd=root, env=env, stdout=subprocess.PIPE, text=True)
    print(result.stdout, end="", flush=True)
    result.check_returncode()
    passed = re.findall(r"^test ([\w:]+) \.\.\. ok$", result.stdout, re.MULTILINE)
    if sorted(passed) != sorted(names):
        raise ValueError(f"{topic}: expected {names}, observed {passed}")
    return result.stdout


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    topics = SCENARIOS | POSTGRES_SCENARIOS
    parser.add_argument("topic", nargs="?", choices=sorted(topics))
    args = parser.parse_args()
    if args.topic:
        run(args.topic)
        return
    for name, (consumer, *tests) in topics.items():
        suffix = "  [PostgreSQL]" if name in POSTGRES_SCENARIOS else ""
        print(f"{name}  integration/parrot-{consumer}-orchestration{suffix}")
        for phase, test in zip(("success", "boundary", "recovery", "interruption"), tests):
            print(f"  {phase}  {test}")


if __name__ == "__main__":
    main()
