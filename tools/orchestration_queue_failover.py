"""Recover queued nodes, subscriptions and Decision caches after PostgreSQL promotion."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import uuid

from orchestration_agent_failover import connect, failover_with_probe, interrupt_commit, promote_after_stop, replica
from orchestration_handoff import SCHEME, build as build_external
from orchestration_postgres_failover import build, instance, sql, wait_until
from orchestration_postgres_handoff import APP, invocation, remote, ssh


SNAPSHOT = """select jsonb_build_object(
    'checkpoint', (select checkpoint from orchestration_runs where run_id='run-1'),
    'lease', (select jsonb_build_object('slots',reserved_slots,'classes',reserved_classes,
                                        'fence',fencing_token) from orchestration_leases),
    'receipts', (select jsonb_agg(to_jsonb(r) order by step_id, attempt)
                 from orchestration_operation_receipts r),
    'attempts', (select jsonb_agg(to_jsonb(a) order by step_id, attempt)
                 from orchestration_node_attempts a),
    'effects', (select jsonb_agg(node order by node) from dispatch_test_effects),
    'events', (select jsonb_agg(to_jsonb(e) order by sequence) from orchestration_events e))"""


FEED_SNAPSHOT = """select jsonb_build_object(
    'feed', (select jsonb_agg(to_jsonb(f) order by sequence) from orchestration_feed f),
    'head', (select last_sequence from orchestration_feed_heads),
    'cursor', (select sequence from orchestration_feed_acks where consumer='billing'))"""


SCHEME_SNAPSHOT = """select jsonb_build_object(
    'cursor', (select checkpoint from orchestration_runs where application_id='scheme-subscriber'),
    'source', (select checkpoint from orchestration_runs where application_id<>'scheme-subscriber'),
    'log', (select jsonb_agg(to_jsonb(e) order by sequence) from orchestration_events e))"""

DECISION_SNAPSHOT = """select jsonb_build_object(
    'head', (select revision from decision_policy_heads),
    'plans', (select jsonb_agg(to_jsonb(d) order by revision) from decision_policy_deployments d),
    'packages', (select jsonb_agg(to_jsonb(p) order by version) from decision_policy_packages p),
    'fixed', (select to_jsonb(s) from decision_policy_selected s where run_id='fixed'),
    'fresh', (select revision from decision_policy_selected where run_id='fresh'),
    'facts', (select jsonb_agg(to_jsonb(f) order by snapshot_id) from decision_fact_snapshots f),
    'access', (select jsonb_agg(to_jsonb(a) order by revision,access_key) from decision_cache_access a),
    'cache', (select coalesce(jsonb_agg(to_jsonb(c) order by access_key),'[]'::jsonb)
              from decision_shared_cache c))"""


def run_role(args, env, role, payload=""):
    sockets = []
    try:
        cmd, child_env = invocation(args, env, args.exe, role, sockets, args.remote_owner)
        if args.case == "feed" and role == "owner" and args.fault == "commit":
            output, _ = interrupt_commit("feed", lambda _: (cmd, child_env), env, Path(env["PGHOST"]))
            return output
        result = subprocess.run(cmd, env=child_env, input=payload + "\n", timeout=40,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        if args.case in ("scheme-subscription", "decision-cache"):
            if result.returncode or result.stdout.count("test result: ok. 1 passed; 0 failed; 0 ignored") != 1:
                raise RuntimeError(f"{role} failed: {result.stdout}")
            prefix = "DECISION_CACHE " if args.case == "decision-cache" else "SUBSCRIPTION "
            report, = [json.loads(line.removeprefix(prefix)) for line in result.stdout.splitlines()
                       if line.startswith(prefix)]
            if report["role"] != role:
                raise RuntimeError("unexpected worker phase")
            if args.case == "scheme-subscription":
                if report["calls"] != int(role == "owner"):
                    raise RuntimeError("scheme subscriber repeated workflow execution")
            elif report["revoked"] != (args.fault == "revoked") or report["calls"] != int(
                    role in ("owner", "renew", "replay")):
                raise RuntimeError("unexpected fact read count or access state")
            return report
        if role == "owner":
            if result.returncode != args.crash:
                raise RuntimeError(f"owner missed exit {args.crash}: {result.stdout}")
            return result.stdout
        if args.case == "feed":
            marker = ("FEED_RECOVERED " if role == "takeover" else "FEED_STALE ") + args.fault
        else:
            marker = ("QUEUE_RECOVERED " if role == "takeover" else "QUEUE_FENCED ") + str(args.crash)
        if (result.returncode or result.stdout.splitlines().count(marker) != 1
                or result.stdout.count("test result: ok. 1 passed; 0 failed; 0 ignored") != 1):
            raise RuntimeError(f"{role} failed: {result.stdout}")
        if role == "takeover" and args.case in ("queue", "classes"):
            initial, = [line.removeprefix("QUEUE_INITIAL ") for line in result.stdout.splitlines()
                        if line.startswith("QUEUE_INITIAL ")]
            return initial
    finally:
        for link in sockets:
            subprocess.run(ssh(args, "unlink", link + "/.s.PGSQL.55433"), timeout=10,
                           stderr=subprocess.DEVNULL)
            remote(args, "rmdir", link)


def verify_subscription(snapshot, report, version):
    cursor = snapshot["cursor"]
    if (cursor["checkpoint_version"] != version or cursor["fencing_token"] != version
            or not snapshot["source"]["completed"] or len(snapshot["log"]) != report["events"]
            or report["events"] < 3):
        raise RuntimeError("inconsistent subscription checkpoint or event history")


def recover_subscription(args, env, saved, owner):
    second = run_role(args, env, "successor", json.dumps(owner["tokens"]))
    pending = json.loads(sql(env, 55434, SCHEME_SNAPSHOT))
    verify_subscription(pending, second, 3)
    final = run_role(args, env, "stale", json.dumps(second["tokens"]))
    drained = json.loads(sql(env, 55434, SCHEME_SNAPSHOT))
    verify_subscription(drained, final, 2 * owner["events"])
    for state in (pending, drained):
        if state["source"] != saved["source"] or state["log"] != saved["log"]:
            raise RuntimeError("subscription recovery modified workflow history")
    if (len(owner["tokens"]) != 1 or len(second["tokens"]) != 2
            or second["tokens"][0] != owner["tokens"][0]
            or second["tokens"][1] == second["tokens"][0] or final["tokens"]):
        raise RuntimeError("subscription replay lost receipt identity")
    return dict(owner="remote" if args.remote_owner else "local",
                takeover="local" if args.local_only or args.remote_owner else "remote",
                events=owner["events"], calls=[owner["calls"], second["calls"], final["calls"]],
                revisions=[s["cursor"]["checkpoint_version"] for s in (saved, pending, drained)],
                stale_rejected=True, standby=sql(env, 55434, "show server_version"))


def verify_decision(snapshot, revision, head, deployed):
    access = snapshot["access"]
    enabled = revision != 2
    active = {a["access_key"] for a in access if a["revision"] == revision}
    if (snapshot["head"] != head or len(snapshot["plans"]) != head
            or len(snapshot["packages"]) != 2 or len(snapshot["facts"]) != 1
            or snapshot["fixed"]["revision"] != 1 or len(active) != 2
            or len(access) != 2 * revision):
        raise RuntimeError("inconsistent Decision deployment or access history")
    for index in range(1, revision + 1):
        if {a["access_key"] for a in access if a["revision"] == index and
                a["enabled"] == (index != 2)} != active:
            raise RuntimeError("missing Decision cache grant or revocation")
    rows = snapshot["cache"]
    if (len(rows) != (2 if enabled else 0)
            or {r["access_key"] for r in rows} != (active if enabled else set())
            or any(r["revision"] != revision or r["deployment"] != deployed for r in rows)
            or snapshot["fresh"] != (2 if deployed == 2 else None)):
        raise RuntimeError("unexpected cache contents or new run revision")


def recover_decision(args, env, saved, owner):
    previous = saved
    calls = [owner["calls"]]
    for role, revision, head, deployed in (
            ("takeover", 2, 1, 1), ("stale", 2, 1, 1), ("renew", 3, 2, 1), ("replay", 3, 2, 2)):
        calls.append(run_role(args, env, role)["calls"])
        current = json.loads(sql(env, 55434, DECISION_SNAPSHOT))
        verify_decision(current, revision, head, deployed)
        if (any(current[k] != saved[k] for k in ("fixed", "facts", "packages"))
                or any(current[k][:len(previous[k])] != previous[k] for k in ("plans", "access"))
                or (role == "stale" and current != previous)):
            raise RuntimeError("Decision recovery modified committed history")
        previous = current
    return dict(owner="remote" if args.remote_owner else "local", fault=args.fault,
                takeover="local" if args.local_only or args.remote_owner else "remote",
                calls=calls, stale_rejected=True, fixed=previous["fixed"]["revision"],
                fresh=previous["fresh"], access_revision=previous["access"][-1]["revision"],
                standby=sql(env, 55434, "show server_version"))


def cycle(args, env, primary, standby):
    wait_until(lambda: sql(env, 55433, "select count(*) from pg_stat_replication "
                           "where state='streaming' and sync_state='sync'") == "1",
               "standby did not reach synchronous streaming")
    if sql(env, 55433, "show synchronous_commit") != "remote_apply":
        raise RuntimeError("owner must wait for standby replay")
    output = run_role(args, env, "owner")
    query = {"feed": FEED_SNAPSHOT, "scheme-subscription": SCHEME_SNAPSHOT,
             "decision-cache": DECISION_SNAPSHOT}.get(args.case, SNAPSHOT)
    before = sql(env, 55433, query)
    saved = json.loads(before)
    if args.case == "decision-cache":
        verify_decision(saved, 2 if args.fault == "revoked" else 1, 1, 1)
    elif args.case == "scheme-subscription":
        verify_subscription(saved, output, 1)
    elif args.case == "feed":
        delivered, = [line.split(" ", 1)[1] for line in output.splitlines() if line.startswith("FEED_DELIVERY ")]
        if (saved["head"] != 3 or saved["cursor"] != (1 if args.fault == "unacked" else 2)
                or len(saved["feed"]) != 3 or saved["feed"][1]["event_id"] != delivered):
            raise RuntimeError("subscription and delivery identity diverged")
    else:
        expected = ["step"] if args.crash == 81 else ["step", "step-b"]
        classes = {"cpu": 1, "provider-call": 1} if args.case == "classes" else {"cpu": 1}
        reserved = saved["checkpoint"]["admission"]["budget"]["consumed_cost_micros"]
        finished = sum(row["result"] is not None for row in saved["attempts"])
        if (saved["effects"] != expected or len(saved["attempts"]) != 2
                or saved["lease"]["classes"] != classes or saved["lease"]["slots"] != len(classes)
                or saved["lease"]["fence"] != saved["checkpoint"]["fencing_token"]
                or saved["receipts"] or reserved != 8
                or finished != {81: 0, 82: 2, 86: 1, 87: 2}[args.crash]
                or saved["checkpoint"]["run_id"] != "run-1"):
            raise RuntimeError("incomplete dispatch snapshot")
    wait_until(lambda: before == sql(env, 55434, query), "standby did not replay the owner transaction")
    if args.local_only:
        subprocess.run([*primary, "-m", "immediate", "stop"], env=env, check=True, timeout=30)
        promote_after_stop(env, primary, lambda: subprocess.run(
            [*standby, "promote"], env=env, check=True, timeout=30))
        connect(env, 55434)
    else:
        failover_with_probe(env, primary, *standby, query, before)
    if sql(env, 55434, "select pg_is_in_recovery()") != "f" or sql(env, 55434, query) != before:
        raise RuntimeError("standby promotion lost committed state")
    if args.case == "decision-cache":
        return recover_decision(args, env, saved, output)
    if args.case == "scheme-subscription":
        return recover_subscription(args, env, saved, output)
    if args.case == "feed":
        run_role(args, env, "takeover", delivered)
        final = json.loads(sql(env, 55434, query))
        if final != {**saved, "cursor": 3}:
            raise RuntimeError("consumer skipped a delivery or mutated feed history")
        run_role(args, env, "stale")
        if final != json.loads(sql(env, 55434, query)):
            raise RuntimeError("stale acknowledgements changed the cursor")
        return dict(owner="remote" if args.remote_owner else "local", fault=args.fault,
                    takeover="local" if args.local_only or args.remote_owner else "remote",
                    cursor_before=saved["cursor"], cursor_after=final["cursor"], stale_rejected=True,
                    standby=sql(env, 55434, "show server_version"), event_id=delivered)
    initial = run_role(args, env, "takeover")
    loaded = json.loads(initial)
    for key in ("run_id", "checkpoint_version", "fencing_token"):
        if loaded[key] != saved["checkpoint"][key]:
            raise RuntimeError("worker loaded a different checkpoint")
    completed = sql(env, 55434, SNAPSHOT)
    final = json.loads(completed)
    settled = final["checkpoint"]["admission"]["budget"]["consumed_cost_micros"]
    receipts = final["receipts"] or []
    if (final["attempts"] or final["effects"] != ["step", "step-b"] or not final["checkpoint"]["completed"]
            or settled != 2 or final["lease"]["slots"] != 0 or final["lease"]["classes"] != {}
            or final["lease"]["fence"] <= saved["lease"]["fence"]
            or len(receipts) != int(args.crash in (81, 86))
            or any(r["operation_id"] != "payment-step" or not r["result"] or not r["charge"] for r in receipts)):
        raise RuntimeError("unsettled queue or repeated effect")
    run_role(args, env, "stale", initial)
    if sql(env, 55434, SNAPSHOT) != completed:
        raise RuntimeError("stale owner changed promoted state")
    return dict(owner="remote" if args.remote_owner else "local", exit=args.crash,
                takeover="local" if args.local_only or args.remote_owner else "remote",
                standby=sql(env, 55434, "show server_version"), stale_rejected=True,
                reserved=reserved, settled=settled, effects=final["effects"],
                classes=saved["lease"]["classes"], released=final["lease"]["classes"],
                finished_before=finished, reconciled=len(receipts),
                checkpoint_digest=hashlib.sha256(completed.encode()).hexdigest())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=["queue", "feed", "classes", "scheme-subscription", "decision-cache"],
                        default="queue")
    parser.add_argument("--local-only", action="store_true")
    parser.add_argument("--host")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--image")
    parser.add_argument("--standby-image", default="postgres:17")
    parser.add_argument("--local-bin", type=Path)
    parser.add_argument("--remote-bin")
    args = parser.parse_args()
    metadata = dict(local=os.uname().sysname, arch=os.uname().machine,
                    postgres=subprocess.check_output(["pg_ctl", "--version"], text=True).strip())
    if not args.local_only:
        if not (args.host and args.image and args.remote_bin and args.remote_bin.startswith("/")
                and "," not in args.remote_bin):
            parser.error("supply --host --image --remote-bin or use --local-only")
        args.uid = remote(args, "id", "-u")
        if not args.uid.isdecimal() or int(args.uid) == 0:
            parser.error("run standby as a non-root user")
        args.image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}", args.image)
        args.standby_image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}", args.standby_image)
        metadata.update(remote=remote(args, "uname", "-sm"), image=args.image, standby=args.standby_image,
                        remote_binary=remote(args, "sha256sum", args.remote_bin).split()[0])
    if args.local_bin:
        args.exe = args.local_bin
    elif args.case == "decision-cache":
        args.exe = build_external("crates/parrot-decision/parrot-decision-runtime/Cargo.toml",
                                  "--features", "postgres", "--test", "compiled_policy")
    elif args.case == "scheme-subscription":
        args.exe = build_external(SCHEME, "--features", "postgres-contracts", "--lib")
    else:
        args.exe = build()
    metadata.update(local_binary=hashlib.sha256(args.exe.read_bytes()).hexdigest())
    print(json.dumps(metadata), flush=True)
    for index in range(2 if args.local_only else 4):
        fault_index = index if args.local_only else index // 2
        if args.case == "decision-cache":
            args.fault = ("warm", "revoked")[fault_index]
        elif args.case != "scheme-subscription":
            args.crash = {"feed": 91, "queue": 81, "classes": 86}[args.case] + fault_index
            args.fault = ("unacked", "commit")[fault_index]
        args.remote_owner = not args.local_only and index % 2 == 1
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("PG", "PARROT_")) and k != "DATABASE_URL"}
        with tempfile.TemporaryDirectory(dir="/tmp", prefix="parrot-queue-ha-") as tmp:
            env.update(PGHOST=tmp, PGUSER="fixture", PGDATABASE="postgres")
            env[APP] = "parrot-handoff-" + uuid.uuid4().hex
            connect(env, 55433)
            with instance(env, "primary", 55433) as primary, (
                    instance(env, "standby", 55434) if args.local_only else replica(args, env)) as standby:
                result = cycle(args, env, primary, standby)
            if not args.local_only and metadata["remote_binary"] != remote(
                    args, "sha256sum", args.remote_bin).split()[0]:
                raise RuntimeError("worker changed during promotion")
            print(json.dumps(dict(cycle=index+1, **result)), flush=True)


if __name__ == "__main__":
    main()
