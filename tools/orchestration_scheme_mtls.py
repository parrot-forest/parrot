"""Exercise authenticated Scheme clients across synchronous PostgreSQL promotion."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

from orchestration_agent_failover import connect, failover_with_probe, promote_after_stop
from orchestration_handoff import ENDPOINT, SCHEME, build, check_result, on_remote, service
from orchestration_postgres_failover import instance, sql
from orchestration_postgres_handoff import remote
from orchestration_scheme_failover import standby

PREFIX = "durable::federation::live::mtls::promotion::"
PHASE = "PARROT_MTLS_PHASE"
CASES = ("pending", "complete", "revoke", "reissue")
SNAPSHOT = """select jsonb_build_object(
    'events', (select jsonb_agg(to_jsonb(e) order by run_id,sequence) from orchestration_events e),
    'feed', (select jsonb_agg(to_jsonb(f) order by run_id,sequence) from orchestration_feed f),
    'heads', (select jsonb_agg(to_jsonb(h) order by run_id) from orchestration_feed_heads h),
    'policies', (select jsonb_agg(to_jsonb(p) order by revision) from orchestration_policy_history p))"""


def verify(raw, case):
    state = json.loads(raw)
    if case not in CASES:
        raise ValueError("unknown scenario")
    for table in ("events", "feed", "heads", "policies"):
        if not state[table] or any((r["application_id"], r["runtime_id"], r["tenant_id"]) !=
                                   ("scheme-consumer", "runtime-a", "tenant-a") for r in state[table]):
            raise ValueError("unexpected scope or empty " + table)
    versions = ["p1"]
    if case in ("revoke", "reissue"):
        versions.append(None)
    if case == "reissue":
        versions.append("p2")
    actual = [(p["revision"], p["version"], (p["policy"] or {}).get("policy_version"))
              for p in state["policies"]]
    if actual != [(i, v, v) for i, v in enumerate(versions, 1)]:
        raise ValueError("unexpected policy history")
    version = 1 if case == "pending" else 2
    expected = {"scheme-route": 1, "scheme-continuation": version}
    heads = {h["run_id"]: h["last_sequence"] for h in state["heads"]}
    streams = {name.partition(":v1:")[0]: size for name, size in heads.items()}
    if len(state["heads"]) != 2 or streams != expected or any(
            not key.partition(":v1:")[2] for key in heads):
        raise ValueError("unexpected subscription heads")
    for table, base in (("events", 0), ("feed", 1)):
        rows = state[table]
        if len(rows) != version + 1 or len({r["event_id"] for r in rows}) != len(rows):
            raise ValueError("unexpected history length or duplicate id")
        for key, size in heads.items():
            sequence = [row["sequence"] for row in rows if row["run_id"] == key]
            if sequence != list(range(base, base + size)):
                raise ValueError("inconsistent " + table + " sequence")
    for row in state["events"]:
        event = row["event"]
        if (event["event_id"], event["run_id"]) != (row["event_id"], row["run_id"]):
            raise ValueError("event identity changed")
    return dict(version=version, revision=len(versions), events=version + 1,
                digest=hashlib.sha256(raw.encode()).hexdigest())


def test(name):
    return ["--ignored", "--exact", PREFIX + name, "--nocapture"]


def worker(args, db, endpoint, phase, material, away):
    marker = {"owner": "unknown", "complete": "recovered 2/3", "pending": "pending"}[phase]
    if away:
        result = on_remote(args, {ENDPOINT: endpoint}, {PHASE: phase}, test("worker"),
                           stdin_material=material)
    else:
        result = subprocess.run([args.exe, *test("worker")], input=json.dumps(material),
                                env={**db, ENDPOINT: endpoint, PHASE: phase}, timeout=30,
                                text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    check_result(result, "MTLS_OUTCOME " + marker)
    return marker


def policy(args, db, phase):
    result = subprocess.run([args.exe, *test("server")], env={**db, PHASE: phase},
                            stdin=subprocess.DEVNULL, timeout=20, text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    check_result(result, "MTLS_POLICY " + phase)


def cycle(args, case, away):
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="parrot-auth-ha-") as tmp:
        root = Path(tmp)
        db = {k: v for k, v in os.environ.items()
              if not k.startswith(("PG", "PARROT_")) and k != "DATABASE_URL"}
        db.update(PGHOST=tmp, PGUSER="fixture", PGDATABASE="postgres")
        connect(db, 55433)

        def serve(phase, fault="", exit_code=None):
            path = root / (phase + ".client")
            settings = {**db, PHASE: phase, "PARROT_MTLS_CLIENT": str(path),
                        "PARROT_SCHEME_SERVICE_CRASH_AT": fault}
            return service([args.exe, *test("server")], settings, root / (phase + ".log"),
                           "MTLS_READY", exit_code)

        def credentials(phase):
            path = root / (phase + ".client")
            material = json.loads(path.read_bytes())
            path.unlink()
            return material

        with instance(db, "primary", 55433) as primary, standby(args, db) as (link, promote):
            fault, code = ("journal-before", 87) if case == "pending" else ("journal-after", 88)
            with serve("owner", fault, code) as endpoint:
                original = credentials("owner")
                worker(args, db, endpoint, "owner", original, away)
            denied = case in ("revoke", "reissue")
            if denied:
                policy(args, db, case)
            before = sql(db, 55433, SNAPSHOT)
            info = verify(before, case)
            if sql(db, 55434, SNAPSHOT) != before or sql(db, 55434, "select pg_is_in_recovery()") != "t":
                raise RuntimeError("unconfirmed standby snapshot")
            if link is not None:
                failover_with_probe(db, primary, link, promote, SNAPSHOT, before)
            else:
                subprocess.run([*primary, "-m", "immediate", "stop"], check=True, env=db, timeout=30)
                promote_after_stop(db, primary, promote)
                connect(db, 55434)
            if sql(db, 55434, "select pg_is_in_recovery()") != "f" or sql(db, 55434, SNAPSHOT) != before:
                raise RuntimeError("promotion changed the confirmed snapshot")
            if denied:
                policy(args, db, "denied")
                outcome = "denied"
            else:
                with serve("restore") as endpoint:
                    current = credentials("restore")
                    if current[0] == original[0] or current[1] == original[1]:
                        raise RuntimeError("reused client identity")
                    current[3] = original[3]
                    outcome = worker(args, db, endpoint, case, current, not args.local_only and not away)
            if sql(db, 55434, SNAPSHOT) != before:
                raise RuntimeError("recovery changed event, feed or policy history")
            return dict(case=case, owner="remote" if away else "local", exit=code,
                        original="unknown", outcome=outcome, partition=link is not None, **info)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local-only", action="store_true")
    parser.add_argument("--host")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--image")
    parser.add_argument("--standby-image", default="postgres:17")
    parser.add_argument("--remote-bin")
    args = parser.parse_args()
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
        args.standby_image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}",
                                    args.standby_image)
        metadata.update(remote=remote(args, "uname", "-sm"), image=args.image,
                        standby_image=args.standby_image, remote_binary=args.digest)
    args.exe = build(SCHEME, "--features", "postgres-contracts", "--lib")
    metadata.update(local_binary=hashlib.sha256(args.exe.read_bytes()).hexdigest())
    print(json.dumps(metadata), flush=True)
    for away in ([False] if args.local_only else [False, True]):
        for case in CASES:
            print(json.dumps(cycle(args, case, away)), flush=True)


if __name__ == "__main__":
    main()
