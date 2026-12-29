"""Recover Scheme operations on a promoted, synchronous PostgreSQL standby."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

from orchestration_agent_failover import connect, failover_with_probe, promote_after_stop, replica
from orchestration_handoff import (ENDPOINT, LEDGER, PARTITION_CASES, SCHEME, SETTLEMENT_CASES,
                                   build, scheme_dispatch, service)
from orchestration_postgres_failover import build as build_pg, instance, sql, wait_until
from orchestration_postgres_handoff import URL, remote
from orchestration_scheme_commit import cycle as interrupt_cycle

SNAPSHOT = """select jsonb_agg(to_jsonb(e) order by run_id,sequence)
              from orchestration_events e"""
RECONCILE = ("exit", "business-after", "journal-before")


def verify(raw, fault, final=False):
    rows = json.loads(raw)
    versions = {}
    seen = set()
    pending = fault in ("claim-ack", "business-before")
    expected = 1 if pending or (fault in RECONCILE and not final) else 2
    counts = {"ready": 2, "scheme-route": 1, "scheme-dispatch": 1, "scheme-continuation": expected}
    if not pending:
        counts["effect"] = 1
    if fault.startswith("journal-"):
        counts["lost"] = 1
    for row in rows:
        if (row["application_id"], row["runtime_id"], row["tenant_id"]) != (
                "scheme-consumer", "runtime-a", "tenant-a"):
            raise RuntimeError("wrong Scheme namespace")
        key = row["run_id"]
        event = row["event"]
        if event["run_id"] != key or event["event_id"] != row["event_id"]:
            raise RuntimeError("inconsistent event identity")
        if key == "effect" and event["step_id"] != "run-1:scheme:step-1":
            raise RuntimeError("business receipt does not match the operation")
        group, _, suffix = key.partition(":v1:")
        stream, ids = versions.setdefault(group, (key, []))
        if stream != key or (group.startswith("scheme-") and not suffix):
            raise RuntimeError("unexpected stream identity")
        if row["sequence"] != len(ids) or row["event_id"] in seen:
            raise RuntimeError("duplicate or discontinuous Scheme history")
        seen.add(row["event_id"])
        ids.append(row["sequence"])
    actual = {name: len(entry[1]) for name, entry in versions.items()}
    if actual != counts:
        raise RuntimeError(f"unexpected Scheme history: {actual} vs {counts}")
    return dict(version=expected, events=len(rows), effects=actual.get("effect", 0),
                digest=hashlib.sha256(raw.encode()).hexdigest())


def check_recovery(before, after, fault):
    previous = verify(before, fault)
    final = verify(after, fault, True)
    current = json.loads(after)
    if any(row not in current for row in json.loads(before)):
        raise RuntimeError("recovery modified an existing event")
    if fault not in RECONCILE and previous != final:
        raise RuntimeError("recovery wrote an unexpected event")
    return final


@contextmanager
def standby(args, db):
    if args.local_only:
        with instance(db, "standby", 55434) as ctl:
            wait_until(lambda: sql(db, 55433, "select count(*) from pg_stat_replication "
                                   "where state='streaming' and sync_state='sync'") == "1",
                       "no synchronous replica")
            if sql(db, 55433, "show synchronous_commit") != "remote_apply":
                raise RuntimeError("expected remote_apply")
            yield None, lambda: subprocess.run([*ctl, "promote"], env=db, timeout=30, check=True)
    else:
        with replica(args, db) as pair:
            yield pair


def cycle(args, index):
    fault = SETTLEMENT_CASES[index % len(SETTLEMENT_CASES)]
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("PG", "PARROT_")) and k != "DATABASE_URL"}
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="parrot-scheme-ha-") as tmp:
        root = Path(tmp)
        db = {**env, "PGHOST": tmp, "PGUSER": "fixture", "PGDATABASE": "postgres"}
        connect(db, 55433)
        with instance(db, "primary", 55433) as primary, standby(args, db) as (link, promote):
            if args.interrupt_commit:
                return interrupt_cycle(args, env, root, index, db, primary, link, promote, check_recovery)
            before = None
            info = {"primary": sql(db, 55433, "show server_version")}

            @contextmanager
            def backend(phase):
                nonlocal before
                if phase == "restart":
                    before = sql(db, 55433, SNAPSHOT)
                    info["replicated"] = verify(before, fault)
                    if sql(db, 55434, SNAPSHOT) != before or sql(db, 55434, "select pg_is_in_recovery()") != "t":
                        raise RuntimeError("standby diverged before promotion")
                    if link is not None:
                        failover_with_probe(db, primary, link, promote, SNAPSHOT, before)
                        info["blocked_write"] = "SyncRep"
                    else:
                        subprocess.run([*primary, "-m", "immediate", "stop"], env=db, check=True, timeout=30)
                        promote_after_stop(db, primary, promote)
                        connect(db, 55434)
                    if sql(db, 55434, "select pg_is_in_recovery()") != "f" or sql(db, 55434, SNAPSHOT) != before:
                        raise RuntimeError("promotion lost a confirmed Scheme event")
                    info.update(old_primary_stopped=True, promoted=sql(db, 55434, "show server_version"))
                cmd = [args.server, "--ignored", "--exact", "handoff::scheme_continuation_service", "--nocapture"]
                settings = {**env, "PARROT_TEST_SCHEME_PG_URL": db[URL]}
                with service(cmd, settings, root / f"journal-{phase}.log", "STORE_READY") as journal:
                    with service(cmd, settings, root / f"business-{phase}.log", "STORE_READY") as ledger:
                        yield {ENDPOINT: journal, LEDGER: ledger}

            result = scheme_dispatch(args, env, root, index, backend=backend)
            info["final"] = check_recovery(before, sql(db, 55434, SNAPSHOT), fault)
            return dict(**result, **info)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local-only", action="store_true")
    parser.add_argument("--interrupt-commit", action="store_true",
                        help="stop a primary during an actual ledger or journal COMMIT")
    parser.add_argument("--host")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--image")
    parser.add_argument("--standby-image", default="postgres:17")
    parser.add_argument("--remote-bin")
    args = parser.parse_args()
    args.case = "scheme-postgres"
    metadata = dict(local=os.uname().sysname, arch=os.uname().machine)
    if not args.local_only:
        if not (args.host and args.image and args.remote_bin and args.remote_bin.startswith("/")
                and "," not in args.remote_bin):
            parser.error("supply --host --image --remote-bin or use --local-only")
        args.uid = remote(args, "id", "-u")
        if not args.uid.isdecimal() or int(args.uid) == 0:
            parser.error("standby requires an unprivileged user")
        args.digest = remote(args, "sha256sum", args.remote_bin).split()[0]
        args.image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}", args.image)
        args.standby_image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}", args.standby_image)
        metadata.update(remote=remote(args, "uname", "-sm"), image=args.image,
                        standby_image=args.standby_image, remote_binary=args.digest)
    args.server = build_pg()
    args.exe = build(SCHEME, "--lib")
    metadata.update(server_binary=hashlib.sha256(args.server.read_bytes()).hexdigest(),
                    local_binary=hashlib.sha256(args.exe.read_bytes()).hexdigest())
    print(json.dumps(metadata), flush=True)
    cases = PARTITION_CASES if args.interrupt_commit else SETTLEMENT_CASES
    for i in range(len(cases) * (1 if args.local_only else 2)):
        print(json.dumps(dict(cycle=i + 1, **cycle(args, i))), flush=True)


if __name__ == "__main__":
    main()
