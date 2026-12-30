"""Check signed schema recovery after promotion of a synchronous standby."""
import argparse
import hashlib
import json
import os
import subprocess
import tempfile

from orchestration_agent_failover import connect, promote_after_stop
from orchestration_handoff import SCHEME, build, check_result
from orchestration_postgres_failover import instance, sql
from orchestration_postgres_handoff import remote
from orchestration_scheme_failover import standby


TEST = "schemas::deployment::signed::promotion::participant"
STATE = """select jsonb_build_array(a.application_id, a.runtime_id, a.tenant_id, a.scope,
    a.epoch, a.public_key is not null, d.epoch, d.revision, encode(d.digest,'hex'),
    encode(sha256(d.snapshot),'hex'), encode(sha256(d.signature),'hex'))
    from orchestration_schema_authorities a full join orchestration_schema_deployments d
    using(application_id,runtime_id,tenant_id,scope)"""
CASES = {"active": (1, True, 1), "revoked": (2, False, 1), "rotated": (3, True, 3)}


def participant(exe, db, case, phase, bootstrap=None):
    result = subprocess.run(
        [exe, "--ignored", "--exact", TEST, "--nocapture"],
        env={**db, "PARROT_SCHEMA_CASE": case, "PARROT_SCHEMA_PHASE": phase},
        text=True, input=json.dumps(bootstrap), stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, timeout=45)
    check_result(result, f"SCHEMA_PHASE {phase} {case}")
    if phase == "deploy":
        line, = (s for s in result.stdout.splitlines() if s.startswith("SCHEMA_BOOTSTRAP "))
        return json.loads(line.split(" ", 1)[1])


def cycle(args, case):
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("PG", "PARROT_")) and k != "DATABASE_URL"}
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="schema-ha-") as tmp:
        db = dict(env, PGHOST=tmp, PGUSER="fixture", PGDATABASE="postgres")
        connect(db, 55433)
        with instance(db, "primary", 55433) as primary, standby(args, db) as (_, promote):
            if sql(db, 55433, "show synchronous_commit") != "remote_apply":
                raise RuntimeError("synchronous replay is required")
            bootstrap = participant(args.exe, db, case, "deploy")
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
            participant(args.exe, db, case, "recover", bootstrap)
            if sql(db, 55434, STATE) != before:
                raise RuntimeError("read-only recovery modified the registry")
            return dict(case=case, postgres=sql(db, 55434, "show server_version"),
                        outcome="fenced" if case == "revoked" else "restored",
                        epoch=CASES[case][0], digest=bytes(digest).hex(), old_primary_stopped=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    location = parser.add_mutually_exclusive_group(required=True)
    location.add_argument("--local-only", action="store_true")
    location.add_argument("--host")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--standby-image", default="postgres:17")
    args = parser.parse_args()
    if not args.local_only:
        args.uid = remote(args, "id", "-u")
        if not args.uid.isdecimal() or int(args.uid) == 0:
            parser.error("expected unprivileged standby user")
        args.standby_image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}",
                                    args.standby_image)
    args.exe = build(SCHEME, "--features", "postgres-contracts", "--lib")
    print(json.dumps(dict(binary=hashlib.sha256(args.exe.read_bytes()).hexdigest(),
                          standby="local" if args.local_only else args.standby_image)), flush=True)
    for case in CASES:
        print(json.dumps(cycle(args, case)), flush=True)


if __name__ == "__main__":
    main()
