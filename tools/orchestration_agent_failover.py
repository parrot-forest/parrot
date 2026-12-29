"""Recover Agent work on a synchronous PostgreSQL standby on another host."""
import argparse
from contextlib import contextmanager, ExitStack
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
from urllib.parse import quote

from orchestration_postgres_failover import instance, sql, wait_until
from orchestration_postgres_handoff import APP, URL, agent_binary, cycle, remote, ssh


def connect(env, port):
    env["PGPORT"] = str(port)
    env[URL] = f"postgresql://fixture@localhost:{port}/postgres?host=" + quote(env["PGHOST"], safe="")


def stop(child):
    if child.poll() is None:
        child.terminate()
        try:
            child.wait(timeout=5)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()


@contextmanager
def tunnel(args, flag, source, dest):
    cmd = ssh(args, "sleep", "180")
    cmd[1:1] = ["-o", "ExitOnForwardFailure=yes", "-o", "ControlMaster=no",
                "-o", "ControlPath=none", flag, f"{source}:{dest}"]
    with subprocess.Popen(cmd, stdin=subprocess.DEVNULL) as child:
        try:
            def ready():
                if child.poll() is not None:
                    raise RuntimeError("private database tunnel exited")
                if flag == "-L":
                    return Path(source).is_socket()
                return subprocess.run(ssh(args, "test", "-S", source), timeout=10).returncode == 0

            wait_until(ready, "database tunnel was not established")
            yield child
        finally:
            stop(child)


@contextmanager
def replica(args, env):
    with replica_with_socket(args, env) as (replication, promote, _):
        yield replication, promote


@contextmanager
def replica_with_socket(args, env):
    link = remote(args, "mktemp", "-d", "/tmp/parrot-standby.XXXXXXXX")
    if not re.fullmatch(r"/tmp/parrot-standby\.[a-zA-Z0-9]{8}", link):
        raise RuntimeError("unexpected remote socket path")
    container = None
    try:
        container = remote(args, "docker", "run", "--network", "none", "--user", args.uid,
                           "--mount", f"type=bind,source={link},target=/link", "-d",
                           "--entrypoint", "sleep", args.standby_image, "240")

        def execute(*cmd):
            return subprocess.check_output(ssh(args, "docker", "exec", container, *cmd),
                                           timeout=60, text=True).strip()

        primary = "/.s.PGSQL.55433"
        standby = "/.s.PGSQL.55434"
        with tunnel(args, "-R", link + primary, env["PGHOST"] + primary) as replication:
            execute("pg_basebackup", "-h", "/link", "-p", "55433", "-U", "fixture",
                    "-D", "/tmp/db", "-R", "--checkpoint=fast", "-X", "stream")
            ctl = ("pg_ctl", "-D", "/tmp/db", "-s", "-w", "-t", "25")
            try:
                execute(*ctl, "-o", "-c listen_addresses='' -k /link -p 55434",
                        "-l", "/tmp/server.log", "start")
                with tunnel(args, "-L", env["PGHOST"] + standby, link + standby):
                    wait_until(lambda: sql(env, 55433, "select count(*) from pg_stat_replication "
                                            "where state='streaming' and sync_state='sync'") == "1",
                               "no synchronous replica")
                    if sql(env, 55433, "show synchronous_commit") != "remote_apply":
                        raise RuntimeError("primary must wait for replica replay")
                    if sql(env, 55434, "select pg_is_in_recovery()") != "t":
                        raise RuntimeError("standby already writable")
                    yield replication, lambda: execute(*ctl, "promote"), link
            except Exception:
                print(execute("tail", "-30", "/tmp/server.log"))
                raise
    finally:
        if container:
            remote(args, "docker", "rm", "-f", container)
        remote(args, "rm", "-f", *(link + "/.s.PGSQL." + suffix
                                    for suffix in ("55433", "55434", "55434.lock")))
        remote(args, "rmdir", link)


def promote_after_stop(env, primary, promote_standby):
    # Only pg_ctl status 3 confirms that the server is not running.
    stopped = subprocess.run([*primary, "status"], env=env, timeout=10,
                             stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
    if stopped.returncode != 3:
        raise RuntimeError("old primary has not stopped")
    promote_standby()


def disconnect_commit(env, phase):
    name, statement = {
        "journal": ("agent-owner-journal", "COMMIT"),
        "feed": ("parrot-feed-owner", "COMMIT"),
        "charge": ("agent-billing", "INSERT INTO AGENT_TEST_CHARGES(APP) VALUES($1)"),
    }[phase]
    result = sql(env, 55433, f"""with target as materialized (
        select pid, application_name, wait_event, upper(trim(query)) as statement
        from pg_stat_activity where datname = current_database()
        and application_name = '{name}' and state = 'active'
        and wait_event = 'SyncRep' and upper(trim(query)) = '{statement}')
        select application_name, wait_event, statement, pg_terminate_backend(pid, 5000)
        from target where (select count(*) from target) = 1""")
    if not result:
        return False
    if result != f"{name}|SyncRep|{statement}|t":
        raise RuntimeError(f"unexpected termination result: {result}")
    print("Disconnected:", result, flush=True)
    return True


def interrupt_commit(phase, command, env, root):
    """Drop the worker connection while its own write awaits standby replay."""
    if phase == "feed":
        ready_line, lost_line, exit_code = "FEED_BEFORE_COMMIT", "FEED_ACK_LOST", 92
        cmd, settings = command("owner")
    else:
        ready_line, lost_line, exit_code = f"AGENT_BEFORE_COMMIT {phase}", f"AGENT_ACK_LOST {phase}", 78
        cmd, settings = command(f"owner-{phase}")
    log = root / "worker.log"
    with log.open("wb") as stream, subprocess.Popen(
            cmd, env=settings, stdin=subprocess.PIPE, stdout=stream, stderr=subprocess.STDOUT,
            text=True) as worker:
        try:
            def ready():
                if worker.poll() is not None:
                    raise RuntimeError(log.read_text())
                return ready_line in log.read_text().splitlines()

            wait_until(ready, "worker missed the requested write")
            started = time.monotonic()
            sql(env, 55434, "select pg_wal_replay_pause()")
            try:
                wait_until(lambda: sql(env, 55434, "select pg_get_wal_replay_pause_state()") == "paused",
                           "standby did not pause")
                worker.stdin.write("commit\n")
                worker.stdin.close()
                print(f"Replay paused, write released after {time.monotonic() - started:.3f}s", flush=True)

                def disconnect():
                    if worker.poll() is not None:
                        raise RuntimeError(log.read_text())
                    return disconnect_commit(env, phase)

                wait_until(disconnect, f"no uniquely identified {phase} commit waiting for replay")
            finally:
                sql(env, 55434, "select pg_wal_replay_resume()")
            try:
                status = worker.wait(timeout=10)
            except subprocess.TimeoutExpired as error:
                raise RuntimeError(f"worker did not exit: {log.read_text()}") from error
            result = log.read_text()
            if status != exit_code or result.splitlines().count(lost_line) != 1:
                raise RuntimeError(result)
        finally:
            stop(worker)
    return result, status


def promote(env, primary, replication, promote_standby):
    app = env[APP]
    snapshot = f"""select r.checkpoint_version, md5(r.checkpoint::text),
        (select count(*) from agent_test_charges where app=r.application_id),
        (select md5(journal) from parrot_agent_journals where application_id=r.application_id),
        (select fence from orchestration_work where application_id=r.application_id)
        from orchestration_runs r where r.application_id='{app}' and r.run_id='parent'"""
    before = sql(env, 55433, snapshot)
    if (not re.fullmatch(r"[1-9]\d*\|[0-9a-f]{32}\|1\|[0-9a-f]{32}\|[1-9]\d*", before)
            or sql(env, 55434, snapshot) != before):
        raise RuntimeError(f"incomplete synchronous Agent checkpoint: {before}")
    failover_with_probe(env, primary, replication, promote_standby, snapshot, before)
    return dict(standby_version=sql(env, 55434, "show server_version"),
                sync_commit="remote_apply", blocked_write="SyncRep", old_primary_stopped=True,
                checkpoint_version=int(before.split("|")[0]), confirmed_state_preserved=True,
                unacknowledged_rows=0)


def disconnect_replica(env, replication):
    stop(replication)
    wait_until(lambda: sql(env, 55433, "select count(*) from pg_stat_replication") == "0",
               "replication link is still active")


def failover_with_probe(env, primary, replication, promote_standby, snapshot, before):
    """Prove that a partitioned write was not acknowledged or replayed."""
    sql(env, 55433, "create table ack_probe (id integer primary key)")
    disconnect_replica(env, replication)
    probe = ["psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-c", "insert into ack_probe values (1)"]
    with subprocess.Popen(probe, env={**env, "PGAPPNAME": "agent-ack-probe"},
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as child:
        try:
            def blocked():
                if child.poll() is not None:
                    raise RuntimeError("partitioned write did not wait for confirmation")
                return sql(env, 55433, "select count(*) from pg_stat_activity where "
                           "application_name='agent-ack-probe' and wait_event='SyncRep'") == "1"

            wait_until(blocked, "partitioned probe did not enter SyncRep")
            if sql(env, 55434, "select count(*) from ack_probe") != "0":
                raise RuntimeError("partitioned write reached the standby")
            subprocess.run([*primary, "-m", "immediate", "stop"], check=True, env=env, timeout=30)
            if child.wait(timeout=10) == 0:
                raise RuntimeError("partitioned write was acknowledged")
        finally:
            stop(child)
    promote_after_stop(env, primary, promote_standby)
    wait_until(lambda: sql(env, 55434, "select pg_is_in_recovery()") == "f", "promotion failed")
    if (sql(env, 55434, snapshot) != before
            or sql(env, 55434, "select count(*) from ack_probe") != "0"):
        raise RuntimeError("promoted standby diverged from the confirmed checkpoint")
    connect(env, 55434)


def mcp_snapshot(env):
    # Compare the entire checkpoint and ordered history, not only the counters.
    query = f"""select jsonb_build_array(r.checkpoint_version, r.fencing_token,
        r.checkpoint, (select jsonb_agg(e order by e.sequence) from orchestration_events e
         where e.application_id=r.application_id))
        from orchestration_runs r where r.application_id='{env[APP]}'"""
    before = sql(env, 55433, query)
    if not before or sql(env, 55434, query) != before:
        raise RuntimeError("incomplete synchronous MCP reservation")
    version, fence, checkpoint, events = json.loads(before)
    if (version, fence) != (3, 1) or not checkpoint or not events or len(events) != 3:
        raise RuntimeError("invalid MCP reservation")
    return query, before


def check_mcp_history(before, after, retained):
    if not retained:
        if before != after:
            raise RuntimeError("promoted MCP history diverged")
        return
    _, _, _, history = json.loads(before)
    version, fence, checkpoint, events = json.loads(after)
    if ((version, fence) != (4, 1) or not checkpoint or not events
            or len(events) != 4 or events[:-1] != history):
        raise RuntimeError("promoted MCP settlement lost history or appended the wrong event count")


def promote_mcp(args, stack, env, primary, pair, command, receipt):
    replication, promote_standby, link = pair
    snapshot, before = mcp_snapshot(env)
    if args.retain_settlement:
        sql(env, 55434, "select pg_wal_replay_pause()")
        wait_until(lambda: sql(env, 55434, "select pg_get_wal_replay_pause_state()") == "paused",
                   "standby replay did not pause")
    else:
        disconnect_replica(env, replication)
    cmd, settings = command
    with subprocess.Popen(cmd, env=settings, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, text=True) as worker:
        try:
            worker.stdin.write(receipt + "\n")
            worker.stdin.close()

            def blocked():
                if worker.poll() is not None:
                    raise RuntimeError("settlement exited before the outage: " + worker.stdout.read())
                return sql(env, 55433, """select count(*) from pg_stat_activity
                    where datname=current_database() and application_name='mcp-settlement'
                    and state='active' and upper(trim(query))='COMMIT'
                    and wait_event='SyncRep'""") == "1"

            wait_until(blocked, "MCP settlement did not enter SyncRep")
            if args.retain_settlement:
                wait_until(lambda: sql(env, 55433, """select count(*) from pg_stat_replication
                    where flush_lsn >= pg_current_wal_flush_lsn() and replay_lsn < flush_lsn""") == "1",
                           "standby did not flush the interrupted MCP settlement")
            if sql(env, 55434, snapshot) != before or not blocked():
                raise RuntimeError("unconfirmed MCP settlement reached the standby")
            subprocess.run([*primary, "-m", "immediate", "stop"], check=True, env=env, timeout=30)
            status = worker.wait(timeout=10)
            output = worker.stdout.read()
            marker = "MCP_SETTLEMENT_UNKNOWN " + receipt.split()[1]
            if (status or output.splitlines().count(marker) != 1
                    or "1 passed; 0 failed; 0 ignored" not in output):
                raise RuntimeError("missing Unknown for interrupted MCP settlement: " + output)
        finally:
            stop(worker)
    if args.retain_settlement:
        sql(env, 55434, "select pg_wal_replay_resume()")
        wait_until(lambda: sql(env, 55434,
                   "select pg_last_wal_replay_lsn() >= pg_last_wal_receive_lsn()") == "t",
                   "standby did not replay the retained settlement")
    promote_after_stop(env, primary, promote_standby)
    wait_until(lambda: sql(env, 55434, "select pg_is_in_recovery()") == "f", "promotion failed")
    after = sql(env, 55434, snapshot)
    check_mcp_history(before, after, args.retain_settlement)
    # Keep the original client alive. Reconnect its private endpoint to the
    # promoted database so a dead socket cannot masquerade as stale rejection.
    endpoint = Path(env["PGHOST"]) / ".s.PGSQL.55433"
    if endpoint.is_socket():
        endpoint.unlink()
    stack.enter_context(tunnel(args, "-L", str(endpoint), link + "/.s.PGSQL.55434"))
    if sql(env, 55433, snapshot) != after:
        raise RuntimeError("original MCP endpoint did not reach the promoted database")
    connect(env, 55434)
    return dict(standby_version=sql(env, 55434, "show server_version"),
                sync_commit="remote_apply", worker_wait="SyncRep", old_primary_stopped=True,
                interrupted_settlement="Unknown", confirmed_state_preserved=True,
                retained_settlement=args.retain_settlement,
                original_endpoint_reconnected=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=["agent", "mcp"], default="agent",
                        help="mcp interrupts the settlement COMMIT during a replication outage")
    parser.add_argument("--retain-settlement", action="store_true",
                        help="flush MCP settlement WAL to the standby but delay replay until primary shutdown")
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--remote-bin", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--standby-image", default="postgres:17")
    parser.add_argument("--interrupt", choices=["charge", "journal"],
                        help="drop a worker acknowledgement before the replication outage")
    parser.add_argument("--cycles", type=int, default=2)
    args = parser.parse_args()
    if args.cycles < 1 or not args.remote_bin.startswith("/") or "," in args.remote_bin:
        parser.error("need a positive cycle count and an absolute worker path")
    if args.case == "mcp" and args.interrupt:
        parser.error("--interrupt applies to the Agent worker only")
    if args.case != "mcp" and args.retain_settlement:
        parser.error("--retain-settlement requires --case mcp")
    args.uid = remote(args, "id", "-u")
    if not args.uid.isdecimal() or int(args.uid) == 0:
        parser.error("standby must use an unprivileged user")
    exe = agent_binary(args.case == "mcp")
    digest = remote(args, "sha256sum", args.remote_bin).split()[0]
    args.standby_image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}", args.standby_image)
    args.image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}", args.image)
    print(json.dumps(dict(case=args.case, local=os.uname().sysname, local_arch=os.uname().machine,
                          remote=remote(args, "uname", "-sm"), image=args.image,
                          standby_image=args.standby_image, remote_binary=digest,
                          local_binary=hashlib.sha256(exe.read_bytes()).hexdigest())), flush=True)
    for index in range(args.cycles):
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("PG", "PARROT_")) and k != "DATABASE_URL"}
        with tempfile.TemporaryDirectory(dir="/tmp", prefix="parrot-ha-") as tmp:
            env.update(PGHOST=tmp, PGUSER="fixture", PGDATABASE="postgres")
            connect(env, 55433)
            with ExitStack() as stack:
                primary = stack.enter_context(instance(env, "primary", 55433))
                pair = stack.enter_context(replica_with_socket(args, env))
                version = sql(env, 55433, "show server_version")

                def failover(active, command=None, receipt=None):
                    if args.case == "mcp":
                        return promote_mcp(args, stack, active, primary, pair, command, receipt)
                    evidence = promote(active, primary, *pair[:2])
                    if args.interrupt:
                        evidence.update(lost_ack=args.interrupt, worker_wait="SyncRep")
                    return evidence

                def interrupt(command, active, root):
                    return interrupt_commit(args.interrupt, command, active, root)

                result = cycle(args, exe, env, Path(tmp), remote_owner=index % 2 == 0,
                               promote=failover, interrupt=interrupt if args.interrupt else None)
            if digest != remote(args, "sha256sum", args.remote_bin).split()[0]:
                raise RuntimeError("test worker changed during promotion")
            print(json.dumps(dict(cycle=index+1, primary_version=version, **result)), flush=True)


if __name__ == "__main__":
    main()
