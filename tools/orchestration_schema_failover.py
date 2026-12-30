"""Check signed schema recovery after promotion of a synchronous standby."""
import argparse
from contextlib import ExitStack, contextmanager
import hashlib
import json
import os
import platform
import re
import subprocess
import tempfile

from orchestration_agent_failover import connect, promote_after_stop, replica_with_socket, tunnel
from orchestration_handoff import SCHEME, build, check_result
from orchestration_postgres_failover import instance, sql
from orchestration_postgres_handoff import URL, remote, ssh
from orchestration_scheme_failover import standby


TEST = "schemas::deployment::signed::promotion::participant"
STATE = """select jsonb_build_array(a.application_id, a.runtime_id, a.tenant_id, a.scope,
    a.epoch, a.public_key is not null, d.epoch, d.revision, encode(d.digest,'hex'),
    encode(sha256(d.snapshot),'hex'), encode(sha256(d.signature),'hex'),
    encode(sha256(convert_to(to_jsonb(g)::text,'UTF8')),'hex'))
    from orchestration_schema_authorities a full join orchestration_schema_deployments d
    using(application_id,runtime_id,tenant_id,scope)
    join orchestration_schema_grants g on g.application_id=a.application_id
    and g.runtime_id=a.runtime_id and g.tenant_id=a.tenant_id and g.scope=a.scope and g.epoch=a.epoch"""
CASES = {"active": (1, True, 1), "revoked": (2, False, 1), "rotated": (3, True, 3),
         "root-rotated": (2, True, 2)}
FAULTS = {"posted": 87, "unposted": 86}
MODES = ("direct", "resident", "restartable")
INVOICE_MODE = "PARROT_INVOICE_MODE"
INVOICE_URL = "PARROT_INVOICE_DATABASE_URL"
STORAGE = "PARROT_INVOICE_STORAGE"
LEDGER_PORT = 55435
CLUSTER = "select system_identifier from pg_control_system()"
POSTINGS = """select jsonb_build_array(count(*),max(amount),
    max(encode(sha256(convert_to(identity::text,'UTF8')),'hex'))) from postings"""
APPROVAL_URL = "PARROT_APPROVAL_DATABASE_URL"
APPROVAL = """select jsonb_build_object(
    'application',r.application_id,'runtime',r.runtime_id,'tenant',r.tenant_id,'run',r.run_id,
    'version',r.checkpoint_version,'completed',r.checkpoint->'completed',
    'waiting',r.checkpoint->'status' ? 'Waiting',
    'in_flight',r.checkpoint->'status' ? 'InFlight',
    'terminal',r.checkpoint->>'status' = 'Completed',
    'checkpoint',encode(sha256(convert_to(r.checkpoint::text,'UTF8')),'hex'),
    'receipt',encode(sha256(convert_to(to_jsonb(w)::text,'UTF8')),'hex'),
    'task',w.object_id,'kind',w.kind,'resumable',w.resumable)
    from orchestration_runs r full join orchestration_workflow_receipts w
    using(application_id,runtime_id,tenant_id,run_id)"""


def verify_pending(before, app, markers):
    if ([before[k] for k in ("application", "runtime", "tenant", "run", "task", "kind")] !=
            [app, "consumer", "tenant-a", "pending-invoice", "approve-price", "approval"]
            or before["waiting"] is not True or before["completed"] is not False
            or before["terminal"] is not False or before["in_flight"] is not False
            or before["resumable"] is not True
            or before["version"] < 1 or not before["receipt"] or not before["checkpoint"]
            or markers != [f"SCHEMA_APPROVAL waiting {before['version']}"]):
        raise RuntimeError("missing approved waiting run")


def verify_approval(before, after, case, markers):
    if case in ("revoked", "unposted"):
        expected = [] if case == "revoked" else [f"SCHEMA_LEDGER unknown {before['version']}"]
        if before != after or markers != expected:
            raise RuntimeError("unconfirmed recovery changed the pending run")
        return
    expected = f"SCHEMA_APPROVAL completed {before['version']} {after['version']} 7 8 1"
    if case == "posted":
        expected = f"SCHEMA_LEDGER committed {before['version']} {after['version']} 8"
    if (markers != [expected] or after["completed"] is not True or after["waiting"] is not False
            or after["in_flight"] is not False or after["terminal"] is not True
            or after["version"] <= before["version"]
            or not after["checkpoint"] or after["checkpoint"] == before["checkpoint"]
            or any(after[k] != v for k, v in before.items()
                   if k not in ("version", "completed", "waiting", "terminal", "in_flight", "checkpoint"))):
        raise RuntimeError("missing terminal checkpoint or changed approval")


def invoice_url(db, role):
    return db[URL].replace("fixture@", role + "@").replace("/postgres?", "/invoices?")


def inject_failure(args, db, case, bootstrap, original, mode, ledger):
    port = int(ledger["PGPORT"])
    sql(ledger, port, "create database invoices")
    sql(dict(ledger, PGDATABASE="invoices"), port, """create role invoice_writer login;
        create role invoice_reader login;
        create table postings(identity jsonb primary key, amount bigint not null);
        grant insert on postings to invoice_writer;
        grant select on postings to invoice_reader""")
    participant(args, {**db, INVOICE_URL: invoice_url(ledger, "invoice_writer")},
                case, "dispatch", bootstrap, mode=mode)
    current = json.loads(sql(db, 55433, APPROVAL))
    if (current["in_flight"] is not True or current["waiting"] or current["completed"]
            or current["version"] <= original["version"] or current["receipt"] != original["receipt"]):
        raise RuntimeError("missing unresolved dispatch")
    posted = postings(ledger)
    if case == "posted":
        if posted[:2] != [1, 8] or not posted[2]:
            raise RuntimeError("expected one committed invoice")
    elif posted != [0, None, None]:
        raise RuntimeError("uncommitted invoice survived exit")
    if ledger is db and postings(dict(db, PGPORT="55434")) != posted:
        raise RuntimeError("invoice ledger not replicated")
    return current, posted


def postings(ledger):
    return json.loads(sql(dict(ledger, PGDATABASE="invoices"), int(ledger["PGPORT"]), POSTINGS))


def independent_ledger(stack, args, db, link):
    root = stack.enter_context(tempfile.TemporaryDirectory(dir="/tmp", prefix="invoice-"))
    ledger = dict(db, PGHOST=root)
    connect(ledger, LEDGER_PORT)
    ctl = stack.enter_context(instance(ledger, "primary", LEDGER_PORT, hold_ack=True))
    identity = sql(ledger, LEDGER_PORT, CLUSTER)
    if not identity.isdecimal() or identity == sql(db, 55433, CLUSTER):
        raise RuntimeError("expected different PostgreSQL clusters")
    if link:
        suffix = f"/.s.PGSQL.{LEDGER_PORT}"
        stack.callback(remote, args, "rm", "-f", link + suffix)
        stack.enter_context(tunnel(args, "-R", link + suffix, root + suffix))
    return ledger, ctl, identity


def ledger_outage(args, reader, ledger, ctl, identity, case, bootstrap, link, mode, pending, posted):
    subprocess.run([*ctl, "-m", "immediate", "stop"], env=ledger, timeout=30, check=True)
    state = subprocess.run([*ctl, "status"], env=ledger, timeout=10, stdout=subprocess.DEVNULL)
    if state.returncode != 3:
        raise RuntimeError("cannot confirm invoice server stopped")
    _, markers = participant(args, reader, case, "offline", bootstrap, link, mode)
    version = json.loads(pending)["version"]
    if markers != [f"SCHEMA_LEDGER unavailable {version}"] or sql(reader, 55434, APPROVAL) != pending:
        raise RuntimeError("offline recovery lost the original checkpoint")
    root = ledger["PGHOST"]
    opts = f"-c listen_addresses='' -k {root} -p {LEDGER_PORT} -c synchronous_commit=local"
    subprocess.run([*ctl, "-o", opts, "-l", root + "/primary.log", "start"],
                   env=ledger, timeout=30, check=True)
    if sql(ledger, LEDGER_PORT, CLUSTER) != identity or postings(ledger) != posted:
        raise RuntimeError("ledger restart changed cluster or transaction")
    return markers[0]


@contextmanager
def database(args, db):
    if args.remote_bin:
        with replica_with_socket(args, db) as (_, promote, link):
            yield promote, link
    else:
        with standby(args, db) as (_, promote):
            yield promote, None


def recovery_command(args, link, case, test, mode, phase, storage):
    port = LEDGER_PORT if storage == "independent" else 55434
    check = ("import hashlib,os,sys; from pathlib import Path\n"
             "if hashlib.sha256(Path('/worker').read_bytes()).hexdigest()!=sys.argv[1]: "
             "raise RuntimeError('unexpected schema worker digest')\n"
             "os.execv('/worker', ['/worker', *sys.argv[2:]])")
    return ssh(args, "docker", "run", "--rm", "-i", "--user", args.uid, "--network", "none",
               "--read-only", "--cap-drop=ALL",
               "--mount", f"type=bind,source={link},target=/db,readonly",
               "--mount", f"type=bind,source={args.remote_bin},target=/worker,readonly",
               "-e", f"{URL}=postgresql://schema_reader@localhost:55434/postgres?host=%2Fdb",
               "-e", f"{APPROVAL_URL}=postgresql://workflow_resumer@localhost:55434/postgres?host=%2Fdb",
               "-e", f"{INVOICE_URL}=postgresql://invoice_reader@localhost:{port}/invoices?host=%2Fdb",
               "-e", f"{STORAGE}={storage}",
               "-e", f"PARROT_SCHEMA_PHASE={phase}", "-e", f"PARROT_SCHEMA_CASE={case}",
               "-e", f"{INVOICE_MODE}={mode}",
               "--entrypoint", "python3", args.image, "-B", "-c", check, args.worker_sha256, *test)


def participant(args, db, case, phase, bootstrap=None, link=None, mode="direct"):
    test = ["--ignored", "--exact", TEST, "--nocapture"]
    reading = phase in ("recover", "offline")
    if bool(link) != bool(reading and args.remote_bin):
        raise RuntimeError("unexpected recovery socket location")
    if link:
        command = recovery_command(args, link, case, test, mode, phase, db.get(STORAGE, "shared"))
    else:
        command = [args.exe, *test]
    result = subprocess.run(
        command,
        env={**db, "PARROT_SCHEMA_CASE": case, "PARROT_SCHEMA_PHASE": phase, INVOICE_MODE: mode},
        text=True, input=json.dumps(bootstrap), stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, timeout=45)
    signals = [s for s in result.stdout.splitlines() if s.startswith("INVOICE_")]
    if phase == "dispatch":
        if result.returncode != FAULTS[case]:
            raise RuntimeError(f"unexpected dispatch exit {result.returncode}: {result.stdout}")
        if signals != [f"INVOICE_DISPATCH {mode} {result.returncode}"]:
            raise RuntimeError("unexpected invoice dispatch mode")
        return
    expected = [f"INVOICE_RECOVERY {mode}"] if reading and case in FAULTS else []
    if signals != expected:
        raise RuntimeError("unexpected invoice recovery mode")
    marker = f"SCHEMA_PHASE {phase} {case}"
    check_result(result, marker)
    lines = result.stdout.splitlines()
    transition = ["SCHEMA_ROOT transitioned 1 2"] if phase == "deploy" and case == "root-rotated" else []
    if [line for line in lines if line.startswith("SCHEMA_ROOT ")] != transition:
        raise RuntimeError("unexpected root transition")
    if [line for line in lines if line.startswith("SCHEMA_PHASE ")] != [marker]:
        raise RuntimeError("unexpected schema phase")
    approval = [line for line in lines if line.startswith(("SCHEMA_APPROVAL ", "SCHEMA_LEDGER "))]
    if phase == "deploy":
        line, = (s for s in result.stdout.splitlines() if s.startswith("SCHEMA_BOOTSTRAP "))
        return json.loads(line.split(" ", 1)[1]), approval
    worker_os = "linux" if link else {"Darwin": "macos", "Linux": "linux"}[platform.system()]
    backend = f"SCHEMA_BACKEND {worker_os} promoted unix reader"
    if [line for line in lines if line.startswith("SCHEMA_BACKEND ")] != [backend]:
        raise RuntimeError("unexpected recovery backend")
    epoch, active, _ = CASES["active" if case in FAULTS else case]
    if [s for s in lines if s.startswith("SCHEMA_AUTHORITY ")] != [
            f"SCHEMA_AUTHORITY {epoch} {str(active).lower()}"]:
        raise RuntimeError("missing or stale signed schema authority")
    expected = [] if case == "revoked" or phase == "offline" else ["SCHEMA_VM validated 5 6"]
    if [line for line in lines if line.startswith("SCHEMA_VM ")] != expected:
        raise RuntimeError("unexpected Scheme execution after promotion")
    return worker_os, approval


def cycle(args, case, mode="direct", independent=False):
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("PG", "PARROT_")) and k != "DATABASE_URL"}
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="schema-ha-") as tmp:
        db = dict(env, PGHOST=tmp, PGUSER="fixture", PGDATABASE="postgres")
        connect(db, 55433)
        with instance(db, "primary", 55433) as primary, database(args, db) as (promote, link), ExitStack() as stack:
            if sql(db, 55433, "show synchronous_commit") != "remote_apply":
                raise RuntimeError("synchronous replay is required")
            bootstrap, waiting = participant(args, db, case, "deploy", mode=mode)
            sql(db, 55433, "create role schema_reader login")
            sql(db, 55433, "grant select on orchestration_schema_authorities, orchestration_schema_grants, "
                           "orchestration_schema_deployments to schema_reader")
            sql(db, 55433, "create role workflow_resumer login")
            sql(db, 55433, """grant select on orchestration_workflow_records,
                orchestration_workflow_receipts, orchestration_run_commands, orchestration_production,
                orchestration_event_retention, orchestration_operation_receipts,
                orchestration_runs, orchestration_application_wakes, orchestration_leases
                to workflow_resumer""")
            sql(db, 55433, "grant select,insert on orchestration_events, orchestration_feed, "
                           "orchestration_feed_heads to workflow_resumer")
            sql(db, 55433, "grant update(last_sequence) on orchestration_feed_heads to workflow_resumer")
            sql(db, 55433, "grant insert,update on orchestration_runs to workflow_resumer")
            sql(db, 55433, "grant update(expires_unix_ms) on orchestration_leases to workflow_resumer")
            sql(db, 55433, "grant delete on orchestration_application_wakes to workflow_resumer")
            app, root, current, digest = bootstrap
            epoch = CASES["active" if case in FAULTS else case]
            if current != epoch[0] or len(bytes(root)) != 32 or not any(root):
                raise RuntimeError("unexpected trust root or epoch")
            before = sql(db, 55433, STATE)
            pending = sql(db, 55433, APPROVAL)
            original = json.loads(pending)
            verify_pending(original, app, waiting)
            posted = None
            ledger, ctl, identity = independent_ledger(stack, args, db, link) if independent else (db, None, None)
            if case in FAULTS:
                original, posted = inject_failure(args, db, case, bootstrap, original, mode, ledger)
                pending = sql(db, 55433, APPROVAL)
            if sql(db, 55434, APPROVAL) != pending:
                raise RuntimeError("standby missing approval")
            expected = [app, "consumer", "tenant-a", "billing/tenant-a", *epoch,
                        21, bytes(digest).hex(), bytes(digest).hex()]
            if json.loads(before)[:-2] != expected or sql(db, 55434, STATE) != before:
                raise RuntimeError("signed registry was not fully replicated")
            if sql(db, 55434, "select pg_is_in_recovery()") != "t":
                raise RuntimeError("standby already writable")
            subprocess.run([*primary, "-m", "immediate", "stop"], env=db, timeout=30, check=True)
            if independent and postings(ledger) != posted:
                raise RuntimeError("ledger changed during orchestration outage")
            promote_after_stop(db, primary, promote)
            connect(db, 55434)
            if sql(db, 55434, "select pg_is_in_recovery()") != "f" or sql(db, 55434, STATE) != before:
                raise RuntimeError("promotion changed the registry")
            if sql(db, 55434, APPROVAL) != pending:
                raise RuntimeError("promotion changed approval")
            reader = {**db, URL: db[URL].replace("fixture@", "schema_reader@"),
                      INVOICE_URL: invoice_url(ledger, "invoice_reader"),
                      STORAGE: "independent" if independent else "shared",
                      APPROVAL_URL: db[URL].replace("fixture@", "workflow_resumer@")}
            outage = None
            if independent:
                outage = ledger_outage(args, reader, ledger, ctl, identity, case, bootstrap,
                                        link, mode, pending, posted)
            worker, markers = participant(args, reader, case, "recover", bootstrap, link, mode)
            final = json.loads(sql(db, 55434, APPROVAL))
            verify_approval(original, final, case, markers)
            if posted is not None and postings(ledger) != posted:
                raise RuntimeError("recovery modified business ledger")
            if sql(db, 55434, STATE) != before:
                raise RuntimeError("read-only recovery modified the registry")
            return dict(case=case, postgres=sql(db, 55434, "show server_version"),
                        worker_os=worker, remote_worker=bool(link), role="schema_reader",
                        checkpoint_before=original["version"], checkpoint_after=final["version"],
                        approval_completed=final["completed"], receipt=final["receipt"],
                        approval_results=markers, approval_role="workflow_resumer" if markers else None,
                        vm_results=[] if case == "revoked" else [6],
                        invoice=posted, dispatch_exit=FAULTS.get(case), invoice_mode=mode if posted else None,
                        storage=reader[STORAGE], ledger_outage=outage,
                        outcome={"revoked": "fenced", "unposted": "unknown"}.get(case, "restored"),
                        epoch=epoch[0], grant_digest=json.loads(before)[-1],
                        digest=bytes(digest).hex(), old_primary_stopped=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    location = parser.add_mutually_exclusive_group(required=True)
    location.add_argument("--local-only", action="store_true")
    location.add_argument("--host")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--standby-image", default="postgres:17")
    parser.add_argument("--remote-bin", help="run the recovery process beside the promoted standby")
    parser.add_argument("--worker-sha256")
    parser.add_argument("--independent-ledger", action="store_true",
                        help="run the six fault cases with an independently stopped and restarted ledger")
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
    if not args.independent_ledger:
        for case in CASES:
            print(json.dumps(cycle(args, case)), flush=True)
    for mode in MODES:
        for case in FAULTS:
            print(json.dumps(cycle(args, case, mode, args.independent_ledger)), flush=True)


if __name__ == "__main__":
    main()
