#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Run every Scheme adapter test binary, binding exact case names to both source revisions."""
import argparse
import json
import os
from pathlib import Path
import platform
import re
import subprocess

from check_scheme_consumer import ROOT, BRIDGE
from release_registry import digest

VM = ROOT.parent / "parrot-scheme-rust"
REQUIRED = """acknowledged_refusal_and_timed_out_write_remain_distinct
actix_hosts_and_views
actor_and_service_reuse_a_procedure_without_owning_the_host
alias_does_not_expose_real_key_or_other_targets
allowlist_mode_and_version_checks_precede_dispatch
async_service_progress_and_blocking_panic_are_isolated
borrowed_thread_and_owned_failure_paths
both_hosts_cross_three_boundaries_and_record_one_trace
bounded_values_and_expired_deadlines
cancelled_waiter_releases_the_only_permit
committed_write_with_lost_reply_can_be_queried_without_replay
cycles_are_bounded
detached_blocking_worker_keeps_its_quota_and_drain_lease
detached_grandchild_is_woken_when_ancestor_returns
direct_indirect_and_aliased_wait_cycles_are_refused_before_dispatch
draining_or_cancelling_a_waiting_vm_retires_only_its_generation
eight_frames_are_allowed_nine_are_refused
first_reply_wins_and_retired_tokens_cannot_resume_replacement_vm
full_rejected_evicted_and_stopped_are_distinct
grant_cannot_cross_tenant_generation_or_deadline
integrity_version_exports_and_initialization_are_separate
leaf_service_has_no_ambient_grants
neither_grant_alone_is_enough
no_ambient_file_network_or_component_authority
no_partial_or_ambiguous_contracts
nonportable_values_do_not_enter_the_handler
only_registered_procedures_are_callable_and_exceptions_are_isolated
ordinary_rust_and_nested_scheme
owner_retires_on_cancellation_and_preserves_both_failures
records_validate_order_limits_and_return_types_across_vm
registered_modules_are_scoped_to_one_host_generation
registration_failure_cannot_replace_or_poison_a_binding
revoked_inflight_work_and_stale_context
runaway_and_exception_do_not_poison_later_vm
same_grants_and_results_on_actix
self_ask_refused_then_separate_turn_accepts_one_current_continuation
siblings_compete_for_one_remaining_unit
staged_upgrade_and_rollback_require_fresh_grants
stale_child_context_has_no_authority_after_parent_returns
tell_then_ask_real_actor
tenant_grants_and_injected_source_stay_local
thread_hosts_and_views""".splitlines()


def run(cwd, *args):
    return subprocess.check_output(args, cwd=cwd, text=True).strip()


def snapshot():
    data = {}
    for label, root in (("source", ROOT), ("vm", VM)):
        if run(root, "git", "status", "--porcelain", "--ignore-submodules=all"):
            raise ValueError(f"dirty checkout: {label}")
        data[label] = run(root, "git", "rev-parse", "HEAD")
    if os.environ.get("PARROT_SCHEME_REVISION", data["vm"]) != data["vm"]:
        raise ValueError("wrong Scheme checkout")
    data["bridge_lock"] = digest(BRIDGE / "Cargo.lock")
    data["vm_lock"] = digest(VM / "Cargo.lock")
    return data


def check_names(actual):
    if sorted(actual) != REQUIRED or len(set(actual)) != len(REQUIRED):
        raise ValueError(f"incorrect test selection: missing={set(REQUIRED) - set(actual)} "
                         f"unexpected={set(actual) - set(REQUIRED)} count={len(actual)}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile", required=True, choices=["debug", "release"])
    parser.add_argument("--features", required=True, choices=["default", "legacy"])
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    output = args.output.resolve()
    if output.exists() or any(output.is_relative_to(base) for base in (ROOT, VM)):
        parser.error("use a new external report")
    inputs = snapshot()
    cmd = ["cargo", "test", "--tests", "--locked", "--no-run",
           "--message-format=json-render-diagnostics"]
    if args.profile == "release":
        cmd.append("--release")
    if args.features == "legacy":
        cmd.extend(["--features", "parrot-actor/parrot_envelope_legacy"])
    artifacts = [json.loads(line) for line in run(BRIDGE, *cmd).splitlines()]
    actor, = [a for a in artifacts if a.get("target", {}).get("name") == "parrot"
              and a["reason"] == "compiler-artifact" and "lib" in a["target"]["kind"]]
    if (("parrot_envelope_legacy" in actor["features"]) != (args.features == "legacy")
            or "actor-macros" not in actor["features"]):
        raise ValueError("compiled actor features differ from requested matrix cell")
    results = []
    names = []
    for artifact in artifacts:
        if not artifact.get("executable") or not artifact["profile"]["test"]:
            continue
        exe = Path(artifact["executable"])
        sha = digest(exe)
        log = subprocess.check_output([exe, "--test-threads=2", "--color=never", "--format=pretty"],
                                      cwd=BRIDGE, text=True, timeout=180)
        print(log, flush=True)
        cases = re.findall(r"^test (\S+) \.\.\. ok$", log, re.M)
        summary = re.findall(r"^test result: ok\. (\d+) passed; 0 failed; 0 ignored; 0 measured; "
                             r"0 filtered out;", log, re.M)
        if (summary != [str(len(cases))] or digest(exe) != sha or
                (not cases and "lib" not in artifact["target"]["kind"])):
            raise ValueError(f"incomplete test program: {exe.name}")
        names.extend(cases)
        results.append(dict(binary=exe.name, sha256=sha, tests=sorted(cases)))
    check_names(names)
    if snapshot() != inputs:
        raise ValueError("sources changed during test")
    report = dict(**inputs, command=cmd, rust=run(ROOT, "rustc", "-Vv"),
                  platform=platform.system(), arch=platform.machine(), profile=args.profile,
                  features=args.features, actor=actor["features"], results=results, passed=True)
    with output.open("x") as stream:
        json.dump(report, stream, sort_keys=True, indent=2)
    print("FLOW_SCHEME_MATRIX", digest(output), json.dumps(report))


if __name__ == "__main__":
    main()
