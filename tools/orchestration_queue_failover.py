"""Recover queued nodes and metered effects after synchronous PostgreSQL promotion."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import uuid

from orchestration_agent_failover import connect, failover_with_probe, promote_after_stop, replica
from orchestration_postgres_failover import build, instance, sql, wait_until
from orchestration_postgres_handoff import APP, invocation, remote, ssh


SNAPSHOT = """select jsonb_build_object(
    'checkpoint', (select checkpoint from orchestration_runs where run_id='run-1'),
    'attempts', (select jsonb_agg(to_jsonb(a) order by step_id, attempt)
                 from orchestration_node_attempts a),
    'effects', (select jsonb_agg(node order by node) from dispatch_test_effects),
    'events', (select jsonb_agg(to_jsonb(e) order by sequence) from orchestration_events e))"""


def run_role(args, env, role, payload=""):
    sockets = []
    try:
        cmd, child_env = invocation(args, env, args.exe, role, sockets, args.remote_owner)
        result = subprocess.run(cmd, env=child_env, input=payload + "\n", timeout=40,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        if role == "owner":
            if result.returncode != args.crash:
                raise RuntimeError(f"owner missed exit {args.crash}: {result.stdout}")
            return
        marker = "QUEUE_RECOVERED" if role == "takeover" else "QUEUE_FENCED"
        if (result.returncode or result.stdout.splitlines().count(f"{marker} {args.crash}") != 1
                or result.stdout.count("test result: ok. 1 passed; 0 failed; 0 ignored") != 1):
            raise RuntimeError(f"{role} failed: {result.stdout}")
        if role == "takeover":
            initial, = [line.removeprefix("QUEUE_INITIAL ") for line in result.stdout.splitlines()
                        if line.startswith("QUEUE_INITIAL ")]
            return initial
    finally:
        for link in sockets:
            subprocess.run(ssh(args, "unlink", link + "/.s.PGSQL.55433"), timeout=10,
                           stderr=subprocess.DEVNULL)
            remote(args, "rmdir", link)


def cycle(args, env, primary, standby):
    wait_until(lambda: sql(env, 55433, "select count(*) from pg_stat_replication "
                           "where state='streaming' and sync_state='sync'") == "1",
               "standby did not reach synchronous streaming")
    if sql(env, 55433, "show synchronous_commit") != "remote_apply":
        raise RuntimeError("owner must wait for standby replay")
    run_role(args, env, "owner")
    before = sql(env, 55433, SNAPSHOT)
    saved = json.loads(before)
    expected = ["step"] if args.crash == 81 else ["step", "step-b"]
    if (saved["effects"] != expected or len(saved["attempts"]) != 2
            or saved["checkpoint"]["run_id"] != "run-1" or before != sql(env, 55434, SNAPSHOT)):
        raise RuntimeError("incomplete or divergent dispatch snapshot")
    if args.local_only:
        subprocess.run([*primary, "-m", "immediate", "stop"], env=env, check=True, timeout=30)
        promote_after_stop(env, primary, lambda: subprocess.run(
            [*standby, "promote"], env=env, check=True, timeout=30))
        connect(env, 55434)
    else:
        failover_with_probe(env, primary, *standby, SNAPSHOT, before)
    if sql(env, 55434, "select pg_is_in_recovery()") != "f" or sql(env, 55434, SNAPSHOT) != before:
        raise RuntimeError("standby promotion lost dispatch state")
    initial = run_role(args, env, "takeover")
    loaded = json.loads(initial)
    for key in ("run_id", "checkpoint_version", "fencing_token"):
        if loaded[key] != saved["checkpoint"][key]:
            raise RuntimeError("worker loaded a different checkpoint")
    completed = sql(env, 55434, SNAPSHOT)
    final = json.loads(completed)
    if final["attempts"] or final["effects"] != ["step", "step-b"] or not final["checkpoint"]["completed"]:
        raise RuntimeError("unsettled queue or repeated effect")
    run_role(args, env, "stale", initial)
    if sql(env, 55434, SNAPSHOT) != completed:
        raise RuntimeError("stale owner changed promoted state")
    return dict(owner="remote" if args.remote_owner else "local", exit=args.crash,
                takeover="local" if args.local_only or args.remote_owner else "remote",
                standby=sql(env, 55434, "show server_version"), stale_rejected=True,
                reserved=8, settled=2, effects=final["effects"],
                checkpoint_digest=hashlib.sha256(completed.encode()).hexdigest())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local-only", action="store_true")
    parser.add_argument("--host")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--image")
    parser.add_argument("--standby-image", default="postgres:17")
    parser.add_argument("--local-bin", type=Path)
    parser.add_argument("--remote-bin")
    args = parser.parse_args()
    args.case = "queue"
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
    args.exe = args.local_bin or build()
    metadata.update(local_binary=hashlib.sha256(args.exe.read_bytes()).hexdigest())
    print(json.dumps(metadata), flush=True)
    for index in range(2 if args.local_only else 4):
        args.crash = 81 + (index if args.local_only else index // 2)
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
