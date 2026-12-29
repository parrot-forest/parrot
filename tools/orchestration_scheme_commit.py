"""Interrupt a Scheme ledger or journal COMMIT, leaving the other database live."""
from contextlib import contextmanager
import json
from pathlib import Path
import subprocess

from orchestration_agent_failover import connect, promote_after_stop, stop
from orchestration_handoff import ENDPOINT, LEDGER, PARTITION_CASES, scheme_dispatch, service
from orchestration_postgres_failover import instance, sql, wait_until
from orchestration_postgres_handoff import URL

SNAPSHOT = """select coalesce(jsonb_agg(to_jsonb(e) order by run_id,sequence), '[]')
              from orchestration_events e"""
LOCK = """select pid from pg_locks where locktype='advisory'
          and classid=721 and objid=92 and objsubid=2"""


@contextmanager
def gate(db, target):
    predicate = ("new.run_id='effect'" if target == "business" else
                 "new.run_id like 'scheme-continuation:v1:%' and new.sequence=1")
    sql(db, 55433, f"""
        create function block_insert() returns trigger language plpgsql as $$
        begin
            perform pg_advisory_xact_lock(721,92);
            return new;
        end $$;
        create trigger hold_insert before insert on orchestration_events
        for each row when ({predicate}) execute function block_insert()""")
    with subprocess.Popen(["psql", "-XAtq", "-v", "ON_ERROR_STOP=1"], env=db, text=True,
                          stdin=subprocess.PIPE, stdout=subprocess.DEVNULL) as holder:
        holder.stdin.write("select pg_advisory_lock(721,92);\n")
        holder.stdin.flush()
        wait_until(lambda: sql(db, 55433, LOCK + " and granted").isdecimal(),
                   "test did not acquire the insert barrier")
        try:
            yield holder
        finally:
            if holder.poll() is None:
                holder.communicate(timeout=5)


def cut_replication(db, link):
    if link:
        stop(link)
    else:
        sql(db, 55434, "alter system set primary_conninfo = ''")
        sql(db, 55434, "select pg_reload_conf()")
    wait_until(lambda: sql(db, 55433, "select count(*) from pg_stat_replication") == "0",
               "replication still active")


def interrupt_commit(db, peer, primary, link, holder, target, retained):
    pid = None

    def waiting():
        nonlocal pid
        pid = sql(db, 55433, LOCK + " and not granted")
        return pid.isdecimal()

    wait_until(waiting, "target insert never reached its barrier")
    previous = json.loads(sql(db, 55434, SNAPSHOT))
    unaffected = sql(peer, 55435, SNAPSHOT)
    if retained:
        sql(db, 55434, "select pg_wal_replay_pause()")
        wait_until(lambda: sql(db, 55434, "select pg_get_wal_replay_pause_state()") == "paused",
                   "replica replay did not pause")
    else:
        cut_replication(db, link)
    holder.communicate(timeout=5)
    if holder.returncode:
        raise RuntimeError("insert barrier failed")
    committing = f"""select count(*) from pg_stat_activity where pid={pid}
                     and application_name='scheme-{target}' and state='active'
                     and upper(trim(query))='COMMIT' and wait_event='SyncRep'"""
    wait_until(lambda: sql(db, 55433, committing) == "1", "target COMMIT did not enter SyncRep")
    if retained:
        wait_until(lambda: sql(db, 55433, """select count(*) from pg_stat_replication
                     where flush_lsn >= pg_current_wal_flush_lsn() and replay_lsn < flush_lsn""") == "1",
                   "standby did not flush the withheld commit")
    if json.loads(sql(db, 55434, SNAPSHOT)) != previous or sql(db, 55433, committing) != "1":
        raise RuntimeError("target COMMIT was not still awaiting replica replay")
    subprocess.run([*primary, "-m", "immediate", "stop"], check=True, env=db, timeout=20)
    if retained:
        sql(db, 55434, "select pg_wal_replay_resume()")
        wait_until(lambda: sql(db, 55434, "select pg_last_wal_replay_lsn() >= pg_last_wal_receive_lsn()") == "t",
                   "standby did not replay received WAL")
    return previous, unaffected


def check_target(previous, promoted, target, retained):
    if target not in ("business", "journal"):
        raise ValueError("unknown replica target")
    if any(row not in promoted for row in previous):
        raise RuntimeError("promotion lost a confirmed row")
    added = [row for row in promoted if row not in previous]
    if len(added) != int(retained) or len(promoted) != len(previous) + int(retained):
        raise RuntimeError("wrong number of unconfirmed commits recovered")
    if added:
        row = added[0]
        if target == "business":
            match = row["run_id"] == "effect" and row["sequence"] == 0
        else:
            match = row["run_id"].startswith("scheme-continuation:v1:") and row["sequence"] == 1
        if not match:
            raise RuntimeError("wrong event was recovered")


def history(journal, business):
    if any(row["run_id"] in ("effect", "lost") for row in journal):
        raise RuntimeError("business event in journal")
    if any(row["run_id"] not in ("effect", "lost") for row in business):
        raise RuntimeError("journal event in business ledger")
    return json.dumps(journal + business, sort_keys=True)


def cycle(args, env, root, index, db, primary, link, promote, check_recovery):
    fault = PARTITION_CASES[index % len(PARTITION_CASES)]
    target, _, boundary = fault.partition("-")
    retained = boundary == "after"
    directory = Path(root, "independent")
    directory.mkdir(mode=0o700)
    peer = {**db, "PGHOST": str(directory)}
    connect(peer, 55435)
    journal, business = (peer, db) if target == "business" else (db, peer)
    info = {"target": target, "primary": sql(db, 55433, "show server_version")}
    cmd = [args.server, "--ignored", "--exact", "handoff::scheme_continuation_service", "--nocapture"]
    previous = unaffected = before = holder = None

    def snapshot():
        return history(*(json.loads(sql(store, int(store["PGPORT"]), SNAPSHOT))
                         for store in (journal, business)))

    def interrupt():
        nonlocal previous, unaffected
        previous, unaffected = interrupt_commit(db, peer, primary, link, holder, target, retained)
        info.update(blocked_write="SyncRep", operation="append", outcome="Unknown",
                    received_before_stop=retained, old_primary_stopped=True)

    @contextmanager
    def backend(phase):
        nonlocal before, holder
        if phase == "restart":
            unpromoted = sql(db, 55434, SNAPSHOT)
            check_target(previous, json.loads(unpromoted), target, retained)
            promote_after_stop(db, primary, promote)
            connect(db, 55434)
            if sql(db, 55434, "select pg_is_in_recovery()") != "f" or sql(db, 55434, SNAPSHOT) != unpromoted:
                raise RuntimeError("promotion changed the recovered history")
            if sql(peer, 55435, SNAPSHOT) != unaffected:
                raise RuntimeError("unaffected store changed during failover")
            before = snapshot()
            info.update(promoted=sql(db, 55434, "show server_version"),
                        independent_events_preserved=len(json.loads(unaffected)),
                        events_before_reconciliation=len(json.loads(before)))

        def start(name, store):
            settings = {**env, "PARROT_TEST_SCHEME_PG_URL": store[URL] + "&application_name=scheme-" + name}
            return service(cmd, settings, root / f"{name}-{phase}.log", "STORE_READY")

        with start("journal", journal) as journal_addr, start("business", business) as ledger_addr:
            endpoints = {ENDPOINT: journal_addr, LEDGER: ledger_addr}
            if phase == "race":
                with gate(db, target) as holder:
                    yield endpoints
            else:
                yield endpoints

    with instance(peer, "primary", 55435, hold_ack=True):
        result = scheme_dispatch(args, env, root, index, backend=backend, interrupt=interrupt)
        info["final"] = check_recovery(before, snapshot(), fault)
        return dict(**result, **info)
