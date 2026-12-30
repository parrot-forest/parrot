"""Exercise Decision archives across loss of a synchronous PostgreSQL primary."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

from orchestration_agent_failover import connect, promote_after_stop, stop
from orchestration_payment_failover import Contract, interrupt, ledger_standby
from orchestration_postgres_failover import ROOT, instance, sql, wait_until
from orchestration_postgres_handoff import URL, remote

COUNTS = """select
    (select count(*) from decision_audit_archive_v1),
    (select count(*) from orchestration_events where run_id='source'),
    (select count(*) from orchestration_events where run_id<>'source'),
    (select coalesce(sum(checkpoint_version),0) from orchestration_runs where run_id<>'source'),
    (select coalesce(sum(fencing_token),0) from orchestration_runs where run_id<>'source')"""
CONTRACTS = (
    Contract("archive", "ARCHIVE", "archive-writer", COUNTS, "0|1|0|0|0", "1|1|0|0|0"),
    Contract("ack", "ARCHIVE", "archive-writer", COUNTS, "1|1|0|0|0", "1|1|1|1|1"),
)
CASE = ["--ignored", "--exact", "archive_promotion", "--nocapture"]
PASSED = "1 passed; 0 failed; 0 ignored"


def build():
    cmd = ["cargo", "test", "--locked", "--manifest-path",
           "integration/parrot-durable-service-orchestration/Cargo.toml", "--features",
           "postgres-archive", "--test", "archive_promotion", "--no-run", "--message-format=json"]
    out = subprocess.check_output(cmd, cwd=ROOT, text=True)
    exe, = [obj["executable"] for obj in map(json.loads, out.splitlines())
            if obj.get("executable") and obj["profile"]["test"]]
    return Path(exe)


def owner(exe, db, primary, link, contract, retained):
    env = dict(db, PARROT_TEST_ARCHIVE_ROLE="owner", PARROT_TEST_ARCHIVE_PHASE=contract.case)
    env[URL] += "&application_name=" + contract.application
    log = Path(db["PGHOST"]) / "archive.log"
    with log.open("wb") as stream, subprocess.Popen(
            [exe, *CASE], env=env, stdin=subprocess.PIPE, stdout=stream,
            stderr=subprocess.STDOUT, text=True) as worker:
        def ready():
            if worker.poll() is not None:
                raise RuntimeError(log.read_text())
            return "ARCHIVE_READY " in log.read_text()

        def send(command):
            worker.stdin.write(command + "\n")
            worker.stdin.flush()

        try:
            wait_until(ready, "owner did not reach the archive write")
            interrupt(db, primary, retained, send, link, contract)
            status = worker.wait(timeout=30)
        finally:
            stop(worker)
    raw = log.read_text()
    if status or PASSED not in raw or raw.splitlines().count("ARCHIVE_UNKNOWN " + contract.case) != 1:
        raise RuntimeError(raw)
    original, = [line.removeprefix("ARCHIVE_READY ") for line in raw.splitlines()
                 if line.startswith("ARCHIVE_READY ")]
    start, staged = json.loads(original)
    if start["position"] is not None or (staged is not None) != (contract.case == "ack"):
        raise RuntimeError("unexpected original archive snapshot")
    return original


def cycle(exe, args, contract, retained):
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="parrot-archive-") as root:
        db = {k: v for k, v in os.environ.items()
              if not k.startswith(("PG", "PARROT_TEST_")) and k not in ("DATABASE_URL", URL)}
        db.update(PGHOST=root, PGDATABASE="postgres", PGUSER="fixture")
        connect(db, 55433)
        with instance(db, "primary", 55433) as primary, ledger_standby(args, db) as (link, promote):
            if sql(db, 55433, "show synchronous_commit") != "remote_apply":
                raise RuntimeError("primary must wait for standby replay")
            if sql(db, 55434, "select pg_is_in_recovery()") != "t":
                raise RuntimeError("expected a standby")
            original = owner(exe, db, primary, link, contract, retained)
            expected = contract.settled if retained else contract.before
            if sql(db, 55434, COUNTS) != expected:
                raise RuntimeError("unexpected standby inventory")
            promote_after_stop(db, primary, promote)
            if sql(db, 55434, "select pg_is_in_recovery()") != "f" or sql(db, 55434, COUNTS) != expected:
                raise RuntimeError("unexpected inventory after promotion")
            connect(db, 55434)
            mode = "retained" if retained else "absent"
            env = dict(db, PARROT_TEST_ARCHIVE_ROLE="recover", PARROT_TEST_ARCHIVE_PHASE=contract.case,
                       PARROT_TEST_ARCHIVE_MODE=mode)
            result = subprocess.run([exe, *CASE], env=env, input=original, timeout=35, text=True,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            observed = "ARCHIVE_OBSERVED " + str(retained or contract.case == "ack").lower()
            observed += " " + str(retained and contract.case == "ack").lower()
            if (result.returncode or PASSED not in result.stdout or observed not in result.stdout.splitlines()
                    or "ARCHIVE_RECOVERED 2" not in result.stdout.splitlines()):
                raise RuntimeError(result.stdout)
            final = sql(db, 55434, COUNTS)
            if final != "2|2|2|2|2":
                raise RuntimeError(f"unexpected final archive state {final}")
            return dict(phase=contract.case, mode=mode, commit="Unknown", wait="SyncRep",
                        stopped=True, promoted=expected, observed=observed, final=final,
                        remote=bool(args.host), postgres=sql(db, 55434, "show server_version"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", help="optional test host for a Linux standby")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--standby-image", default="postgres:17")
    parser.add_argument("--cycles", type=int, default=1)
    args = parser.parse_args()
    if args.cycles < 1:
        parser.error("need at least one cycle")
    if args.host:
        args.uid = remote(args, "id", "-u")
        if not args.uid.isdecimal() or int(args.uid) == 0:
            parser.error("standby requires an unprivileged user")
        args.standby_image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}",
                                    args.standby_image)
    exe = build()
    print(json.dumps(dict(worker=hashlib.sha256(exe.read_bytes()).hexdigest(),
                          standby_image=args.standby_image if args.host else None)), flush=True)
    for _ in range(args.cycles):
        for contract in CONTRACTS:
            for retained in (True, False):
                print(json.dumps(cycle(exe, args, contract, retained)), flush=True)


if __name__ == "__main__":
    main()
