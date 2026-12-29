"""Prove that an independent PostgreSQL row lock outlives a signed receipt."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
from urllib.parse import quote

from orchestration_postgres_failover import build, instance, sql, wait_until
from orchestration_postgres_handoff import APP, URL, agent_binary, invocation, remote, ssh

CASES = {
    "provider": ("expired_provider_invoice_cannot_release_reservation_after_lock_wait",
                 "parrot_provider_budgets", "scope"),
    "mcp": ("expired_mcp_invoice_cannot_release_reservation_after_lock_wait",
            "orchestration_runs", "application_id"),
    "node": ("production::operation_receipts::expired_fact_does_not_fill_a_slot_after_a_blocked_upsert",
             "orchestration_operation_receipts", "application_id"),
}


@contextmanager
def worker(args, env, exe, role, log, away):
    sockets = []
    try:
        cmd, child_env = invocation(args, env, exe, role, sockets, away)
        with log.open("wb") as out, subprocess.Popen(
                cmd, env=child_env, stdin=subprocess.PIPE, stdout=out, stderr=subprocess.STDOUT,
                text=True) as child:
            try:
                yield child
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=5)
    finally:
        for sock in sockets:
            subprocess.run(ssh(args, "unlink", sock + "/.s.PGSQL.55433"), timeout=10,
                           stderr=subprocess.DEVNULL)
            remote(args, "rmdir", sock)


def marker(child, log, field):
    def ready():
        if child.poll() is not None:
            raise RuntimeError(log.read_text())
        return re.search(r"^" + field + r" (\S+)$", log.read_text(), re.M)
    wait_until(ready, f"missing {field}")
    return ready().group(1)


def send(child, data):
    child.stdin.write(data + "\n")
    child.stdin.flush()


def verify_times(blocked, expiry, released):
    if not 0 < blocked < expiry <= released:
        raise RuntimeError("write did not block across the receipt expiry")
    return dict(blocked_ms=blocked, expires_ms=expiry, release_ms=released)


def cycle(args, env, root, exe, case, away):
    test, table, column = CASES[case]
    args.settlement_test = ["--exact", test, "--nocapture"]
    if case != "node":
        args.settlement_test.append("--ignored")
    log, hold = root / "writer.log", root / "holder.log"
    with worker(args, env, exe, "settlement-writer", log, away) as writer:
        scope = marker(writer, log, "SETTLEMENT_READY")
        if not re.fullmatch(r"(?:orchestration-test-)?[a-f0-9-]{36}", scope):
            raise RuntimeError("invalid test namespace")
        with worker(args, env, exe, "settlement-holder", hold, away) as holder:
            send(holder, "begin; set local idle_in_transaction_session_timeout='15s';")
            send(holder, f"select 'LOCKED '||pg_backend_pid() from {table} "
                         f"where {column}='{scope}' for update;")
            pid = int(marker(holder, hold, "LOCKED"))
            send(writer, "locked")
            expiry = int(marker(writer, log, "SETTLEMENT_EXPIRY"))
            observed = []

            def waiting():
                if writer.poll() is not None:
                    raise RuntimeError(log.read_text())
                stamp = sql(env, 55433, f"""
                    select floor(extract(epoch from clock_timestamp())*1000)::bigint
                    from pg_stat_activity where application_name='settlement-writer'
                    and {pid}=any(pg_blocking_pids(pid)) and wait_event_type='Lock'""")
                if stamp:
                    observed.append(int(stamp))
                return bool(stamp)

            wait_until(waiting, "writer did not wait for the independent lock")
            if not 0 < expiry - observed[0] <= 5000:
                raise RuntimeError("invalid receipt deadline at lock wait")
            send(holder, f"select pg_sleep(greatest(0, {expiry}/1000.0 - "
                         "extract(epoch from clock_timestamp())) + 0.01);")
            send(holder, "select 'RELEASE '||floor(extract(epoch from clock_timestamp())*1000)::bigint;")
            released = int(marker(holder, hold, "RELEASE"))
            if not waiting():
                raise RuntimeError("writer left lock wait before release")
            times = verify_times(observed[0], expiry, released)
            send(holder, "rollback;")
            holder.stdin.close()
            if holder.wait(timeout=10):
                raise RuntimeError(hold.read_text())
        if writer.wait(timeout=15) or log.read_text().count("1 passed; 0 failed; 0 ignored") != 1:
            raise RuntimeError(log.read_text())
    return dict(case=case, writer="remote" if away else "local",
                holder="local" if args.local_only or away else "remote", **times)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local-only", action="store_true")
    parser.add_argument("--host")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--image")
    parser.add_argument("--pg-image", default="postgres:17")
    parser.add_argument("--agent-bin")
    parser.add_argument("--durable-bin")
    args = parser.parse_args()
    args.case = "settlement"
    paths = {"agent": args.agent_bin, "durable": args.durable_bin}
    if args.local_only:
        if any([args.host, args.image, *paths.values()]):
            parser.error("local mode does not use remote workers")
    elif not (args.host and args.image and all(p and p.startswith("/") and "," not in p for p in paths.values())):
        parser.error("provide host, image and absolute agent and durable worker paths")
    exe = {"agent": agent_binary(True), "durable": build()}
    meta = dict(local=os.uname().sysname, arch=os.uname().machine,
                binaries={k: hashlib.sha256(v.read_bytes()).hexdigest() for k, v in exe.items()})
    if not args.local_only:
        args.uid = remote(args, "id", "-u")
        args.pg_image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}", args.pg_image)
        args.image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}", args.image)
        meta.update(remote=remote(args, "uname", "-sm"), image=args.image, pg_image=args.pg_image,
                    workers={k: remote(args, "sha256sum", v).split()[0] for k, v in paths.items()})
    print(json.dumps(meta), flush=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith(("PG", "PARROT_"))}
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="parrot-expiry-") as tmp:
        env.update(PGHOST=tmp, PGUSER="fixture", PGDATABASE="postgres", PGPORT="55433")
        env[URL] = "postgresql://fixture@localhost:55433/postgres?host=" + quote(tmp, safe="")
        env[APP] = "settlement-test"
        with instance(env, "primary", 55433, hold_ack=True):
            for away in ([False] if args.local_only else [False, True]):
                for case in CASES:
                    kind = "durable" if case == "node" else "agent"
                    args.remote_bin = paths[kind]
                    print(json.dumps(cycle(args, env, Path(tmp), exe[kind], case, away)), flush=True)


if __name__ == "__main__":
    main()
