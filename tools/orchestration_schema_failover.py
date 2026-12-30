"""Check signed schema recovery after promotion of a synchronous standby."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
import platform
import re
import subprocess
import tempfile

from orchestration_agent_failover import connect, promote_after_stop, replica_with_socket
from orchestration_handoff import SCHEME, build, check_result
from orchestration_postgres_failover import instance, sql
from orchestration_postgres_handoff import URL, remote, ssh
from orchestration_scheme_failover import standby


TEST = "schemas::deployment::signed::promotion::participant"
STATE = """select jsonb_build_array(a.application_id, a.runtime_id, a.tenant_id, a.scope,
    a.epoch, a.public_key is not null, d.epoch, d.revision, encode(d.digest,'hex'),
    encode(sha256(d.snapshot),'hex'), encode(sha256(d.signature),'hex'))
    from orchestration_schema_authorities a full join orchestration_schema_deployments d
    using(application_id,runtime_id,tenant_id,scope)"""
CASES = {"active": (1, True, 1), "revoked": (2, False, 1), "rotated": (3, True, 3)}


@contextmanager
def database(args, db):
    if args.remote_bin:
        with replica_with_socket(args, db) as (_, promote, link):
            yield promote, link
    else:
        with standby(args, db) as (_, promote):
            yield promote, None


def recovery_command(args, link, case, test):
    check = ("import hashlib,os,sys; from pathlib import Path\n"
             "if hashlib.sha256(Path('/worker').read_bytes()).hexdigest()!=sys.argv[1]: "
             "raise RuntimeError('unexpected schema worker digest')\n"
             "os.execv('/worker', ['/worker', *sys.argv[2:]])")
    return ssh(args, "docker", "run", "--rm", "-i", "--user", args.uid, "--network", "none",
               "--read-only", "--cap-drop=ALL",
               "--mount", f"type=bind,source={link},target=/db,readonly",
               "--mount", f"type=bind,source={args.remote_bin},target=/worker,readonly",
               "-e", f"{URL}=postgresql://schema_reader@localhost:55434/postgres?host=%2Fdb",
               "-e", "PARROT_SCHEMA_PHASE=recover", "-e", f"PARROT_SCHEMA_CASE={case}",
               "--entrypoint", "python3", args.image, "-B", "-c", check, args.worker_sha256, *test)


def participant(args, db, case, phase, bootstrap=None, link=None):
    test = ["--ignored", "--exact", TEST, "--nocapture"]
    if bool(link) != bool(phase == "recover" and args.remote_bin):
        raise RuntimeError("unexpected recovery socket location")
    if link:
        command = recovery_command(args, link, case, test)
    else:
        command = [args.exe, *test]
    result = subprocess.run(
        command,
        env={**db, "PARROT_SCHEMA_CASE": case, "PARROT_SCHEMA_PHASE": phase},
        text=True, input=json.dumps(bootstrap), stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, timeout=45)
    marker = f"SCHEMA_PHASE {phase} {case}"
    check_result(result, marker)
    lines = result.stdout.splitlines()
    if [line for line in lines if line.startswith("SCHEMA_PHASE ")] != [marker]:
        raise RuntimeError("unexpected schema phase")
    if phase == "deploy":
        line, = (s for s in result.stdout.splitlines() if s.startswith("SCHEMA_BOOTSTRAP "))
        return json.loads(line.split(" ", 1)[1])
    worker_os = "linux" if link else {"Darwin": "macos", "Linux": "linux"}[platform.system()]
    backend = f"SCHEMA_BACKEND {worker_os} promoted unix reader"
    if [line for line in lines if line.startswith("SCHEMA_BACKEND ")] != [backend]:
        raise RuntimeError("unexpected recovery backend")
    expected = [] if case == "revoked" else ["SCHEMA_VM validated 5 6"]
    if [line for line in lines if line.startswith("SCHEMA_VM ")] != expected:
        raise RuntimeError("unexpected Scheme execution after promotion")
    return worker_os


def cycle(args, case):
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("PG", "PARROT_")) and k != "DATABASE_URL"}
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="schema-ha-") as tmp:
        db = dict(env, PGHOST=tmp, PGUSER="fixture", PGDATABASE="postgres")
        connect(db, 55433)
        with instance(db, "primary", 55433) as primary, database(args, db) as (promote, link):
            if sql(db, 55433, "show synchronous_commit") != "remote_apply":
                raise RuntimeError("synchronous replay is required")
            bootstrap = participant(args, db, case, "deploy")
            sql(db, 55433, "create role schema_reader login")
            sql(db, 55433, "grant select on orchestration_schema_authorities, "
                           "orchestration_schema_deployments to schema_reader")
            app, previous, current, digest = bootstrap
            if (previous != current) != (case == "rotated"):
                raise RuntimeError("unexpected issuer transition")
            before = sql(db, 55433, STATE)
            expected = [app, "consumer", "tenant-a", "billing/tenant-a", *CASES[case],
                        21, bytes(digest).hex(), bytes(digest).hex()]
            if json.loads(before)[:-1] != expected or sql(db, 55434, STATE) != before:
                raise RuntimeError("signed registry was not fully replicated")
            if sql(db, 55434, "select pg_is_in_recovery()") != "t":
                raise RuntimeError("standby already writable")
            subprocess.run([*primary, "-m", "immediate", "stop"], env=db, timeout=30, check=True)
            promote_after_stop(db, primary, promote)
            connect(db, 55434)
            if sql(db, 55434, "select pg_is_in_recovery()") != "f" or sql(db, 55434, STATE) != before:
                raise RuntimeError("promotion changed the registry")
            reader = {**db, URL: db[URL].replace("fixture@", "schema_reader@")}
            worker = participant(args, reader, case, "recover", bootstrap, link)
            if sql(db, 55434, STATE) != before:
                raise RuntimeError("read-only recovery modified the registry")
            return dict(case=case, postgres=sql(db, 55434, "show server_version"),
                        worker_os=worker, remote_worker=bool(link), role="schema_reader",
                        vm_results=[] if case == "revoked" else [6],
                        outcome="fenced" if case == "revoked" else "restored",
                        epoch=CASES[case][0], digest=bytes(digest).hex(), old_primary_stopped=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    location = parser.add_mutually_exclusive_group(required=True)
    location.add_argument("--local-only", action="store_true")
    location.add_argument("--host")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--standby-image", default="postgres:17")
    parser.add_argument("--remote-bin", help="run the recovery process beside the promoted standby")
    parser.add_argument("--worker-sha256")
    parser.add_argument("--image")
    args = parser.parse_args()
    if any(v is not None for v in (args.remote_bin, args.image, args.worker_sha256)):
        if (args.local_only or not args.image or not args.remote_bin or not args.remote_bin.startswith("/")
                or "," in args.remote_bin or not re.fullmatch("[a-f0-9]{64}", args.worker_sha256 or "")):
            parser.error("remote recovery requires --host, --image, absolute --remote-bin and --worker-sha256")
        args.image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}", args.image)
    if not args.local_only:
        args.uid = remote(args, "id", "-u")
        if not args.uid.isdecimal() or int(args.uid) == 0:
            parser.error("expected unprivileged standby user")
        args.standby_image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}",
                                    args.standby_image)
    args.exe = build(SCHEME, "--features", "postgres-contracts", "--lib")
    print(json.dumps(dict(binary=hashlib.sha256(args.exe.read_bytes()).hexdigest(),
                          recovery_binary=args.worker_sha256, recovery_image=args.image,
                          standby="local" if args.local_only else args.standby_image)), flush=True)
    for case in CASES:
        print(json.dumps(cycle(args, case)), flush=True)


if __name__ == "__main__":
    main()
