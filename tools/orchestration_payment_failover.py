"""Interrupt a refund or provider settlement COMMIT on a synchronous replica."""
import argparse
from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

from orchestration_agent_failover import connect, promote_after_stop, replica
from orchestration_postgres_failover import build, instance, sql, wait_until
from orchestration_postgres_handoff import URL, agent_binary, remote
from orchestration_scheme_commit import cut_replication

@dataclass(frozen=True)
class Contract:
    case: str
    marker: str
    application: str
    snapshot: str
    before: str
    settled: str


REFUND = Contract(
    "workflow::external::signed::payment::ledger::refund_commit_across_promotion",
    "PAYMENT", "refund-merchant",
    """select count(*),sum(refunded_minor),
              (select count(*) from merchant_refunds),
              (select coalesce(sum(amount),0) from merchant_refunds)
              from parrot_payment_journal_v1""", "1|0|0|0", "2|3000|1|3000")
PROVIDER = Contract(
    "dispatch::successful_inference_holds_budget_until_independent_confirmation",
    "PROVIDER", "provider-billing",
    """select allocated->>'calls',allocated->>'cost_micros',
              (select count(*) from parrot_provider_attempts),
              (select count(receipt) from parrot_provider_attempts),
              (select record->'state' from parrot_provider_attempts)
              from parrot_provider_budgets""",
    '1|100|1|0|"Pending"', '1|42|1|1|{"Verified": {"receipt": "paid"}}')


@contextmanager
def ledger_standby(args, db):
    if args.host:
        with replica(args, db) as pair:
            yield pair
    else:
        with instance(db, "standby", 55434) as standby:
            wait_until(lambda: sql(db, 55433, """select count(*) from pg_stat_replication
                       where state='streaming' and sync_state='sync'""") == "1",
                       "ledger replica not synchronous")
            yield None, lambda: subprocess.run(
                [*standby, "promote"], env=db, check=True, timeout=25)


def interrupt(db, primary, retained, send, replication, contract):
    commit = f"""select count(*) from pg_stat_activity where application_name='{contract.application}'
            and state='active' and upper(trim(query))='COMMIT' and wait_event='SyncRep'"""
    if sql(db, 55434, contract.snapshot) != contract.before:
        raise RuntimeError("replica lacks original ledger state")
    if retained:
        sql(db, 55434, "select pg_wal_replay_pause()")
        wait_until(lambda: sql(db, 55434, "select pg_get_wal_replay_pause_state()") == "paused",
                   "standby replay did not pause")
    else:
        cut_replication(db, replication)
    send("post")
    wait_until(lambda: sql(db, 55433, commit) == "1", "settlement did not wait for SyncRep")
    if retained:
        wait_until(lambda: sql(db, 55433, """select count(*) from pg_stat_replication
                   where flush_lsn >= pg_current_wal_flush_lsn() and replay_lsn < flush_lsn""") == "1",
                   "standby did not flush settlement commit")
    if sql(db, 55434, contract.snapshot) != contract.before or sql(db, 55433, commit) != "1":
        raise RuntimeError("settlement escaped the controlled commit interval")
    subprocess.run([*primary, "-m", "immediate", "stop"], check=True, env=db, timeout=25)
    if retained:
        sql(db, 55434, "select pg_wal_replay_resume()")
        wait_until(lambda: sql(db, 55434, "select pg_last_wal_replay_lsn() >= pg_last_wal_receive_lsn()") == "t",
                   "settlement WAL not replayed")


def exercise(exe, root, db, workflow, primary, standby, retained, contract):
    replication, promote = standby
    peer = dict(db)
    connect(peer, 55434)
    primary_version = sql(db, 55433, "show server_version")
    if sql(db, 55434, "select pg_is_in_recovery()") != "t":
        raise RuntimeError("ledger standby is writable before promotion")
    mode = "retained" if retained else "absent"
    expected = contract.settled if retained else contract.before
    ledger_url = db[URL] + "&application_name=" + contract.application
    if contract is PROVIDER:
        env = dict(db, PARROT_TEST_PROVIDER_PROMOTION=mode)
        env[URL] = ledger_url
        terminal = "PROVIDER_SETTLED"
    else:
        env = dict(workflow, PARROT_TEST_MERCHANT_URL=ledger_url, PARROT_TEST_REFUND=mode)
        terminal = "PAYMENT_SETTLED" if retained else "PAYMENT_UNRESOLVED"
    env["PARROT_TEST_STANDBY_URL"] = peer[URL]
    log = root / "payment.log"
    with log.open("wb") as output, subprocess.Popen(
            [exe, "--ignored", "--exact", contract.case, "--nocapture"], env=env,
            stdin=subprocess.PIPE, stdout=output, stderr=subprocess.STDOUT, text=True) as child:
        def send(command):
            child.stdin.write(command + "\n")
            child.stdin.flush()

        def observed(marker):
            if child.poll() is not None:
                raise RuntimeError(log.read_text())
            return marker in log.read_text()

        try:
            wait_until(lambda: observed(contract.marker + "_READY"), "ledger did not initialize")
            interrupt(db, primary, retained, send, replication, contract)
            wait_until(lambda: observed(contract.marker + "_UNKNOWN"), "missing ambiguous commit outcome")
            if sql(db, 55434, contract.snapshot) != expected:
                raise RuntimeError("unexpected replica ledger state")
            promote_after_stop(db, primary, promote)
            if sql(db, 55434, "select pg_is_in_recovery()") != "f" or sql(db, 55434, contract.snapshot) != expected:
                raise RuntimeError("promotion did not preserve the expected ledger state")
            send("recover")
            status = child.wait(timeout=35)
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()
    text = log.read_text()
    if status or terminal not in text or "1 passed; 0 failed; 0 ignored" not in text:
        raise RuntimeError(text)
    after = sql(db, 55434, contract.snapshot)
    if contract is PROVIDER:
        if after != contract.settled:
            raise RuntimeError("recovery did not settle exactly one provider bill")
        return dict(mode=mode, before="SyncRep", commit="Unknown", promoted=expected,
                    primary=primary_version, old_primary_stopped=True, remote=replication is not None,
                    provider=after, postgres=sql(db, 55434, "show server_version"))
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
        with instance(db, "primary", 55433) as primary, ledger_standby(args, db) as standby:
            if sql(db, 55433, "show synchronous_commit") != "remote_apply":
                raise RuntimeError("ledger database requires remote_apply")
            if args.case == "provider":
                return exercise(exe, root, db, None, primary, standby, retained, PROVIDER)
            (root / "workflow").mkdir(mode=0o700)
            workflow = dict(db, PGHOST=str(root / "workflow"))
            connect(workflow, 55435)
            with instance(workflow, "primary", 55435, hold_ack=True):
                return exercise(exe, root, db, workflow, primary, standby, retained, REFUND)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=("refund", "provider"), default="refund")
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
    binary = agent_binary(True) if args.case == "provider" else build()
    print(json.dumps(dict(binary=hashlib.sha256(binary.read_bytes()).hexdigest(), **meta)), flush=True)
    for number in range(1, args.cycles + 1):
        for keep in (True, False):
            print(json.dumps(dict(cycle=number, **cycle(binary, keep, args))), flush=True)


if __name__ == "__main__":
    main()
