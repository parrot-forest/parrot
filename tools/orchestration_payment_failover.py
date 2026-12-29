"""Exercise a refund COMMIT with a separate Workflow database and synchronous replica."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

from orchestration_agent_failover import connect, promote_after_stop, replica
from orchestration_postgres_failover import build, instance, sql, wait_until
from orchestration_postgres_handoff import URL, remote
from orchestration_scheme_commit import cut_replication

CASE = "workflow::external::signed::payment::ledger::refund_commit_across_promotion"
SNAPSHOT = """select count(*),sum(refunded_minor),
              (select count(*) from merchant_refunds),
              (select coalesce(sum(amount),0) from merchant_refunds)
              from parrot_payment_journal_v1"""
COMMIT = """select count(*) from pg_stat_activity where application_name='refund-merchant'
            and state='active' and upper(trim(query))='COMMIT' and wait_event='SyncRep'"""


@contextmanager
def merchant_standby(args, db):
    if args.host:
        with replica(args, db) as pair:
            yield pair
    else:
        with instance(db, "standby", 55434) as standby:
            wait_until(lambda: sql(db, 55433, """select count(*) from pg_stat_replication
                       where state='streaming' and sync_state='sync'""") == "1",
                       "merchant replica not synchronous")
            yield None, lambda: subprocess.run(
                [*standby, "promote"], env=db, check=True, timeout=25)


def interrupt(db, primary, retained, send, replication):
    if sql(db, 55434, SNAPSHOT) != "1|0|0|0":
        raise RuntimeError("replica lacks original capture")
    if retained:
        sql(db, 55434, "select pg_wal_replay_pause()")
        wait_until(lambda: sql(db, 55434, "select pg_get_wal_replay_pause_state()") == "paused",
                   "standby replay did not pause")
    else:
        cut_replication(db, replication)
    send("post")
    wait_until(lambda: sql(db, 55433, COMMIT) == "1", "merchant did not wait for SyncRep")
    if retained:
        wait_until(lambda: sql(db, 55433, """select count(*) from pg_stat_replication
                   where flush_lsn >= pg_current_wal_flush_lsn() and replay_lsn < flush_lsn""") == "1",
                   "standby did not flush merchant commit")
    if sql(db, 55434, SNAPSHOT) != "1|0|0|0" or sql(db, 55433, COMMIT) != "1":
        raise RuntimeError("refund escaped the controlled commit interval")
    subprocess.run([*primary, "-m", "immediate", "stop"], check=True, env=db, timeout=25)
    if retained:
        sql(db, 55434, "select pg_wal_replay_resume()")
        wait_until(lambda: sql(db, 55434, "select pg_last_wal_replay_lsn() >= pg_last_wal_receive_lsn()") == "t",
                   "merchant WAL not replayed")


def exercise(exe, root, db, workflow, primary, standby, retained):
    replication, promote = standby
    peer = dict(db)
    connect(peer, 55434)
    primary_version = sql(db, 55433, "show server_version")
    if sql(db, 55434, "select pg_is_in_recovery()") != "t":
        raise RuntimeError("merchant standby is writable before promotion")
    mode = "retained" if retained else "absent"
    expected = "2|3000|1|3000" if retained else "1|0|0|0"
    terminal = "PAYMENT_SETTLED" if retained else "PAYMENT_UNRESOLVED"
    env = dict(workflow, PARROT_TEST_MERCHANT_URL=db[URL] + "&application_name=refund-merchant",
               PARROT_TEST_STANDBY_URL=peer[URL], PARROT_TEST_REFUND=mode)
    log = root / "payment.log"
    with log.open("wb") as output, subprocess.Popen(
            [exe, "--ignored", "--exact", CASE, "--nocapture"], env=env,
            stdin=subprocess.PIPE, stdout=output, stderr=subprocess.STDOUT, text=True) as child:
        def send(command):
            child.stdin.write(command + "\n")
            child.stdin.flush()

        def observed(marker):
            if child.poll() is not None:
                raise RuntimeError(log.read_text())
            return marker in log.read_text()

        try:
            wait_until(lambda: observed("PAYMENT_READY"), "merchant did not initialize")
            interrupt(db, primary, retained, send, replication)
            wait_until(lambda: observed("PAYMENT_UNKNOWN"), "missing ambiguous commit outcome")
            if sql(db, 55434, SNAPSHOT) != expected:
                raise RuntimeError("unexpected replica refund or business row")
            promote_after_stop(db, primary, promote)
            if sql(db, 55434, "select pg_is_in_recovery()") != "f" or sql(db, 55434, SNAPSHOT) != expected:
                raise RuntimeError("promotion did not preserve the expected merchant state")
            send("recover")
            status = child.wait(timeout=35)
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()
    text = log.read_text()
    if status or terminal not in text or "1 passed; 0 failed; 0 ignored" not in text:
        raise RuntimeError(text)
    after = sql(db, 55434, SNAPSHOT)
    if after != expected:
        raise RuntimeError("recovery changed the merchant ledger")
    return dict(mode=mode, before="SyncRep", commit="Unknown", workflow=terminal,
                primary=primary_version, old_primary_stopped=True, remote=replication is not None,
                merchant=after, postgres=sql(db, 55434, "show server_version"))


def cycle(exe, retained, args):
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="parrot-pay-") as tmp:
        root = Path(tmp)
        db = {k: v for k, v in os.environ.items()
              if not k.startswith(("PG", "PARROT_TEST_")) and k not in ("DATABASE_URL", URL)}
        db.update(PGHOST=tmp, PGUSER="fixture", PGDATABASE="postgres")
        connect(db, 55433)
        (root / "workflow").mkdir(mode=0o700)
        workflow = dict(db, PGHOST=str(root / "workflow"))
        connect(workflow, 55435)
        with instance(workflow, "primary", 55435, hold_ack=True), \
                instance(db, "primary", 55433) as primary, merchant_standby(args, db) as standby:
            if sql(db, 55433, "show synchronous_commit") != "remote_apply":
                raise RuntimeError("merchant database requires remote_apply")
            return exercise(exe, root, db, workflow, primary, standby, retained)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", help="optional SSH test host for the standby")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--standby-image", default="postgres:17")
    parser.add_argument("--cycles", type=int, default=1)
    args = parser.parse_args()
    if args.cycles < 1:
        parser.error("need at least one cycle")
    meta = dict(local=os.uname().sysname, local_arch=os.uname().machine)
    if args.host:
        args.uid = remote(args, "id", "-u")
        if not args.uid.isdecimal() or int(args.uid) == 0:
            parser.error("standby requires an unprivileged user")
        args.standby_image = remote(args, "docker", "image", "inspect",
                                    "--format", "{{.Id}}", args.standby_image)
        meta.update(remote=remote(args, "uname", "-sm"), standby_image=args.standby_image)
    binary = build()
    print(json.dumps(dict(binary=hashlib.sha256(binary.read_bytes()).hexdigest(), **meta)), flush=True)
    for number in range(1, args.cycles + 1):
        for keep in (True, False):
            print(json.dumps(dict(cycle=number, **cycle(binary, keep, args))), flush=True)


if __name__ == "__main__":
    main()
