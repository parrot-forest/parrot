"""Exercise durable tell and partial stream recovery across PostgreSQL promotion."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
from urllib.parse import quote

from orchestration_handoff import ACTOR, ACTOR_CASES, ACTOR_TELLS, actor_receipt, build, service
from orchestration_postgres_failover import build as build_postgres, instance, sql, wait_until
from orchestration_postgres_handoff import remote


def snapshot(env, port):
    # Include complete payloads for comparison. Only digests leave this process.
    return sql(env, port, """select jsonb_build_object(
        'runs', (select jsonb_agg(to_jsonb(r) order by run_id) from orchestration_runs r),
        'events', (select jsonb_agg(to_jsonb(e) order by run_id,sequence) from orchestration_events e),
        'outbox', (select jsonb_agg(to_jsonb(o) order by outbox_id) from orchestration_outbox o))""")


def verify_state(raw, resolved):
    data = json.loads(raw)
    rows = {r["run_id"]: r for r in data["runs"]}
    main, = [key for key in rows if not key.startswith("actor-")]
    if any((r["application_id"], r["runtime_id"], r["tenant_id"]) !=
           ("actor-federation", "remote-runtime", "tenant-a") for r in rows.values()):
        raise RuntimeError("unexpected namespace")
    if main not in ACTOR_CASES:
        raise RuntimeError("unexpected actor operation")
    completed = main in ACTOR_TELLS or main == "partial-success"
    version = (5 if completed else 4) if resolved else 3
    if rows[main]["checkpoint_version"] != version:
        raise RuntimeError("runtime checkpoint revision changed")
    if main in ACTOR_TELLS:
        key, = [k for k in rows if k.startswith("actor-tell-v1-")]
        revisions = {key: 3 if resolved else 2}
    else:
        op, = [k for k in rows if k.startswith("actor-op-v1-")]
        key, = [k for k in rows if k.startswith("actor-stream-v1-") and "-ack-" not in k]
        ack = key + "-ack-primary"
        revisions = {op: 1, key: 3 if resolved else 2,
                     ack: 2 if resolved and main == "partial-success" else 1}
    if set(rows) != {main, *revisions}:
        raise RuntimeError("missing or extra operation records")
    for rid, revision in revisions.items():
        row = rows[rid]
        if (row["checkpoint_version"], row["fencing_token"]) != (revision, revision):
            raise RuntimeError("operation or consumption cursor regressed")
    events = [e for e in data["events"] if e["run_id"] == key]
    count = revisions[key] - int(main not in ACTOR_TELLS)
    if len(events) != count or len({e["event_id"] for e in events}) != count:
        raise RuntimeError("lost or duplicated business events")
    return {"checkpoint": version, "business_events": count,
            "digest": hashlib.sha256(raw.encode()).hexdigest()}


def cycle(args, env, index):
    # Every business case runs on both sides of promotion.
    width = 1 if args.local_only else 2
    after = index >= len(ACTOR_CASES) * width
    case_index = index * 2 if args.local_only else index
    stage = "verify" if after else "restart"
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="parrot-actor-ha-") as tmp:
        root = Path(tmp)
        db = {k: v for k, v in env.items() if not k.startswith("PG") and k != "DATABASE_URL"}
        db.update(PGHOST=tmp, PGUSER="fixture", PGDATABASE="postgres", PGPORT="55433")
        with instance(db, "primary", 55433) as primary, instance(db, "standby", 55434) as standby:
            wait_until(lambda: sql(db, 55433, "select count(*) from pg_stat_replication "
                                   "where state='streaming' and sync_state='sync'") == "1",
                       "standby did not reach synchronous streaming")
            if sql(db, 55433, "show synchronous_commit") != "remote_apply":
                raise RuntimeError("requires synchronous replay")
            evidence = {}
            port = 55433

            @contextmanager
            def journal(name):
                nonlocal port
                if name == stage:
                    before = snapshot(db, 55433)
                    if before != snapshot(db, 55434):
                        raise RuntimeError("primary and standby records differ")
                    evidence["replicated"] = verify_state(before, after)
                    subprocess.run([*primary, "-m", "immediate", "stop"], env=db, check=True)
                    subprocess.run([*standby, "promote"], env=db, check=True)
                    port = 55434
                    if sql(db, port, "select pg_is_in_recovery()") != "f" or before != snapshot(db, port):
                        raise RuntimeError("standby promotion lost committed state")
                url = f"postgresql://fixture@localhost:{port}/postgres?host={quote(tmp, safe='')}"
                cmd = [args.server, "--ignored", "--exact", "handoff::actor_receipt_service", "--nocapture"]
                with service(cmd, {**db, "PARROT_TEST_ACTOR_PG_URL": url},
                             root / f"{name}.log", "STORE_READY") as address:
                    yield address

            result = actor_receipt(args, env, root, case_index, backend=journal, local_only=args.local_only)
            final = verify_state(snapshot(db, 55434), True)
            if after and evidence["replicated"] != final:
                raise RuntimeError("stale writer modified the promoted journal")
            return dict(**result, **evidence, final=final,
                        promotion="after-recovery" if after else "before-recovery")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local-only", action="store_true")
    parser.add_argument("--host")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--image")
    parser.add_argument("--remote-bin")
    parser.add_argument("--local-bin", type=Path)
    parser.add_argument("--service-bin", type=Path)
    args = parser.parse_args()
    metadata = {"local": os.uname().sysname, "arch": os.uname().machine}
    if not args.local_only:
        if not (args.host and args.image and args.remote_bin and args.remote_bin.startswith("/")
                and "," not in args.remote_bin):
            parser.error("supply --host --image --remote-bin or use --local-only")
        args.uid = remote(args, "id", "-u")
        args.digest = remote(args, "sha256sum", args.remote_bin).split()[0]
        args.image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}", args.image)
        metadata.update(remote=remote(args, "uname", "-sm"), image=args.image, remote_binary=args.digest)
    args.server = args.service_bin or build_postgres()
    args.exe = args.local_bin or build(ACTOR, "--lib")
    metadata.update(server_binary=hashlib.sha256(args.server.read_bytes()).hexdigest(),
                    local_binary=hashlib.sha256(args.exe.read_bytes()).hexdigest(),
                    postgres=subprocess.check_output(["pg_ctl", "--version"], text=True).strip())
    print(json.dumps(metadata), flush=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith("PARROT_")}
    for index in range(len(ACTOR_CASES) * (2 if args.local_only else 4)):
        print(json.dumps(dict(cycle=index + 1, **cycle(args, env, index))), flush=True)


if __name__ == "__main__":
    main()
