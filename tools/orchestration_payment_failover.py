"""Exercise a refund COMMIT with a separate Workflow database and synchronous replica."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

from orchestration_agent_failover import connect, promote_after_stop
from orchestration_postgres_failover import build, instance, sql, wait_until
from orchestration_postgres_handoff import URL
from orchestration_scheme_commit import cut_replication

CASE = "workflow::external::signed::payment::ledger::refund_commit_across_promotion"
SNAPSHOT = """select count(*),sum(refunded_minor),
              (select count(*) from merchant_refunds),
              (select coalesce(sum(amount),0) from merchant_refunds)
              from parrot_payment_journal_v1"""
COMMIT = """select count(*) from pg_stat_activity where application_name='refund-merchant'
            and state='active' and upper(trim(query))='COMMIT' and wait_event='SyncRep'"""


def interrupt(db, primary, retained, send):
    if sql(db, 55434, SNAPSHOT) != "1|0|0|0":
        raise RuntimeError("replica lacks original capture")
    if retained:
        sql(db, 55434, "select pg_wal_replay_pause()")
        wait_until(lambda: sql(db, 55434, "select pg_get_wal_replay_pause_state()") == "paused",
                   "standby replay did not pause")
    else:
        cut_replication(db, None)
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
    replica = dict(db)
    connect(replica, 55434)
    mode = "retained" if retained else "absent"
    expected = "2|3000|1|3000" if retained else "1|0|0|0"
    terminal = "PAYMENT_SETTLED" if retained else "PAYMENT_UNRESOLVED"
    env = dict(workflow, PARROT_TEST_MERCHANT_URL=db[URL] + "&application_name=refund-merchant",
               PARROT_TEST_STANDBY_URL=replica[URL], PARROT_TEST_REFUND=mode)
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
            interrupt(db, primary, retained, send)
            wait_until(lambda: observed("PAYMENT_UNKNOWN"), "missing ambiguous commit outcome")
            if sql(db, 55434, SNAPSHOT) != expected:
                raise RuntimeError("unexpected replica refund or business row")
            promote_after_stop(db, primary, lambda: subprocess.run(
                [*standby, "promote"], env=db, check=True, timeout=25))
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
                merchant=after, postgres=sql(db, 55434, "show server_version"))


def cycle(exe, retained):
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
                instance(db, "primary", 55433) as primary, instance(db, "standby", 55434) as standby:
            wait_until(lambda: sql(db, 55433, """select count(*) from pg_stat_replication
                       where state='streaming' and sync_state='sync'""") == "1",
                       "merchant replica not synchronous")
            if sql(db, 55433, "show synchronous_commit") != "remote_apply":
                raise RuntimeError("merchant database requires remote_apply")
            return exercise(exe, root, db, workflow, primary, standby, retained)


if __name__ == "__main__":
    binary = build()
    print(json.dumps(dict(binary=hashlib.sha256(binary.read_bytes()).hexdigest())), flush=True)
    for keep in (True, False):
        print(json.dumps(cycle(binary, keep)), flush=True)
