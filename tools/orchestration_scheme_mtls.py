"""Exercise authenticated Scheme clients across synchronous PostgreSQL promotion."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import tempfile

from orchestration_agent_failover import (connect, failover_with_probe, promote_after_stop,
                                           replica_with_socket, stop)
from orchestration_handoff import ENDPOINT, SCHEME, build, check_result, on_remote, service
from orchestration_postgres_failover import instance, sql, wait_until
from orchestration_postgres_handoff import remote, ssh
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
    if phase.startswith("expiry-"):
        marker = {"before": "fenced", "after": "unknown"}[phase.split("-")[1]]
    else:
        marker = {"owner": "unknown", "complete": "recovered 2/3", "pending": "pending",
                  "retired": "retired-rejected"}[phase]
    if away:
        result = on_remote(args, {ENDPOINT: endpoint}, {PHASE: phase}, test("worker"),
                           stdin_material=material)
    else:
        result = subprocess.run([args.exe, *test("worker")], input=json.dumps(material),
                                env={**db, ENDPOINT: endpoint, PHASE: phase}, timeout=30,
                                text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    check_result(result, "MTLS_OUTCOME " + marker)
    return marker


def expiry_cycle(args, operation, when, away):
    phase = f"expiry-{when}-{operation}"
    server = "durable::federation::live::mtls::policy::read_expiry::server"
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="scheme-expiry-") as tmp:
        db = {k: v for k, v in os.environ.items()
              if not k.startswith(("PG", "PARROT_")) and k != "DATABASE_URL"}
        path, log = Path(tmp) / "worker.client", Path(tmp) / "server.log"
        db.update(PGHOST=tmp, PGUSER="fixture", PGDATABASE="postgres")
        connect(db, 55433)
        settings = {**db, PHASE: phase, "PARROT_MTLS_CLIENT": str(path)}
        cmd = [args.exe, "--ignored", "--exact", server, "--nocapture"]
        with instance(db, "primary", 55433, hold_ack=True):
            with service(cmd, settings, log, "MTLS_READY", 0) as endpoint:
                material = json.loads(path.read_bytes())
                path.unlink()
                result = worker(args, db, endpoint, phase, material, away)
                path.with_suffix(".done").touch(exist_ok=False)
        output = log.read_text()
    expected = (1 if operation == "create" else 2) + int(when == "after")
    if (output.splitlines().count(f"MTLS_JOURNAL {phase} {expected}") != 1 or
            output.count("test result: ok. 1 passed; 0 failed; 0 ignored") != 1):
        raise RuntimeError("missing committed history proof")
    pattern = (r"^read expiry: blocked=(\d+) expires=(\d+) release=(\d+)$"
               if when == "before" else
               rf"^committed rows={expected} observed=(\d+) expires=(\d+) ack=(\d+)$")
    times, = re.findall(pattern, output, re.M)
    start, expiry, end = map(int, times)
    if not 0 < start < expiry <= end:
        raise RuntimeError("read did not expire during the observed operation")
    return dict(case=phase, client="remote" if away else "local", outcome=result,
                events=expected, start_ms=start, expires_ms=expiry, end_ms=end)


def policy(args, db, phase):
    result = subprocess.run([args.exe, *test("server")], env={**db, PHASE: phase},
                            stdin=subprocess.DEVNULL, timeout=20, text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    check_result(result, "MTLS_POLICY " + phase)


@contextmanager
def target(args, db):
    if args.migrate_service:
        with replica_with_socket(args, db) as triple:
            yield triple
    else:
        with standby(args, db) as (link, promote):
            yield link, promote, None


@contextmanager
def forward_service(args, path):
    with socket.socket() as port:
        port.bind(("127.0.0.1", 0))
        endpoint = "127.0.0.1:" + str(port.getsockname()[1])
    cmd = ssh(args, "sleep", "90")
    cmd[1:1] = ["-o", "ExitOnForwardFailure=yes", "-o", "ControlMaster=no",
                "-o", "ControlPath=none", "-L", endpoint + ":" + path]
    with subprocess.Popen(cmd, stdin=subprocess.DEVNULL) as child:
        try:
            def ready():
                if child.poll() is not None:
                    raise RuntimeError("private mTLS tunnel exited")
                with socket.socket() as probe:
                    return probe.connect_ex(("127.0.0.1", int(endpoint.split(":")[1]))) == 0
            wait_until(ready, "mTLS tunnel did not open")
            yield endpoint
        finally:
            stop(child)


BACKEND = "MTLS_BACKEND linux promoted unix"


def verify_backend(output):
    if output.splitlines().count(BACKEND) != 1:
        raise RuntimeError("missing direct Linux promotion evidence")


@contextmanager
def migrated(args, database, denied):
    # Only the RPC socket and temporary client identity are writable.
    rpc = remote(args, "mktemp", "-d", "/tmp/parrot-mtls.XXXXXXXX")
    if not re.fullmatch(r"/tmp/parrot-mtls\.[a-zA-Z0-9]{8}", rpc):
        raise RuntimeError("unexpected private service directory")
    container = None
    try:
        launch = ["docker", "run", "--network", "none", "--user", args.uid,
                  "--read-only", "--cap-drop=ALL",
                  "--mount", f"type=bind,source={database},target=/db,readonly",
                  "--mount", f"type=bind,source={rpc},target=/rpc",
                  "--mount", f"type=bind,source={args.remote_bin},target=/worker,readonly",
                  "-e", "PARROT_ORCHESTRATION_DATABASE_URL=postgresql://fixture@localhost:55434/postgres?host=%2Fdb",
                  "-e", PHASE + ("=denied" if denied else "=restore"),
                  "-e", "PARROT_MTLS_SOCKET=/rpc/mtls.sock", "-e", "PARROT_MTLS_CLIENT=/rpc/client",
                  "-e", "PARROT_SCHEME_SERVICE_CRASH_AT=", "--entrypoint", "python3"]
        check = ("import hashlib,os,sys; from pathlib import Path\n"
                 "if hashlib.sha256(Path('/worker').read_bytes()).hexdigest()!=sys.argv[1]: "
                 "raise RuntimeError('worker digest changed')\n"
                 "os.execv('/worker', ['/worker', *sys.argv[2:]])")
        command = [args.image, "-B", "-c", check, args.digest, *test("server")]
        if denied:
            result = subprocess.run(ssh(args, *launch, "--rm", *command),
                                    stdin=subprocess.DEVNULL, timeout=30, text=True,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            check_result(result, "MTLS_POLICY denied")
            verify_backend(result.stdout)
            yield None
            return
        container = remote(args, *launch, "-d", *command)

        def ready():
            log = remote(args, "docker", "logs", container)
            if "MTLS_READY " in log:
                verify_backend(log)
                return True
            if remote(args, "docker", "inspect", "-f", "{{.State.Running}}", container) != "true":
                raise RuntimeError("remote service exited before binding the route")
            return False
        wait_until(ready, "remote service did not restore the journal")
        material = json.loads(remote(args, "cat", rpc + "/client"))
        remote(args, "rm", "-f", rpc + "/client")
        with forward_service(args, rpc + "/mtls.sock") as endpoint:
            yield endpoint, material
    finally:
        if container:
            remote(args, "docker", "rm", "-f", container)
        remote(args, "rm", "-f", rpc + "/mtls.sock", rpc + "/client")
        remote(args, "rmdir", rpc)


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

        with instance(db, "primary", 55433) as primary, target(args, db) as (link, promote, database):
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
            @contextmanager
            def replacement():
                if database is not None:
                    with migrated(args, database, denied) as remote_route:
                        yield remote_route
                elif denied:
                    policy(args, db, "denied")
                    yield None
                else:
                    with serve("restore") as address:
                        yield address, credentials("restore")

            with replacement() as route:
                if denied:
                    outcome = "denied"
                else:
                    endpoint, current = route
                    if current[0] == original[0] or current[1] == original[1]:
                        raise RuntimeError("reused client identity")
                    current[3] = original[3]
                    info["old_identity"] = worker(args, db, endpoint, "retired",
                                                  [current[0], *original[1:]], False)
                    outcome = worker(args, db, endpoint, case, current,
                                     database is None and not args.local_only and not away)
            if sql(db, 55434, SNAPSHOT) != before:
                raise RuntimeError("recovery changed event, feed or policy history")
            return dict(case=case, owner="remote" if away else "local", exit=code,
                        restored_service=BACKEND if database else "controller",
                        original="unknown", outcome=outcome, partition=link is not None, **info)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local-only", action="store_true")
    parser.add_argument("--read-expiry", action="store_true",
                        help="check independent read expiry before and after PostgreSQL commit")
    parser.add_argument("--migrate-service", action="store_true",
                        help="restore the service on the promoted Linux database host")
    parser.add_argument("--host")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--image")
    parser.add_argument("--standby-image", default="postgres:17")
    parser.add_argument("--remote-bin")
    args = parser.parse_args()
    if args.read_expiry and args.migrate_service:
        parser.error("read expiry runs against a single database")
    if args.local_only and args.migrate_service:
        parser.error("--migrate-service requires a remote standby")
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
        if not args.read_expiry:
            args.standby_image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}",
                                        args.standby_image)
            metadata.update(standby_image=args.standby_image)
        metadata.update(remote=remote(args, "uname", "-sm"), image=args.image, remote_binary=args.digest)
    args.exe = build(SCHEME, "--features", "postgres-contracts", "--lib")
    metadata.update(local_binary=hashlib.sha256(args.exe.read_bytes()).hexdigest())
    print(json.dumps(metadata), flush=True)
    for away in ([False] if args.local_only else [False, True]):
        if args.read_expiry:
            for operation in ("create", "resolve", "cancel"):
                for when in ("before", "after"):
                    print(json.dumps(expiry_cycle(args, operation, when, away)), flush=True)
            continue
        for case in CASES:
            print(json.dumps(cycle(args, case, away)), flush=True)


if __name__ == "__main__":
    main()
