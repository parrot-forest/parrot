"""Recover Agent work on a synchronous PostgreSQL standby on another host."""
import argparse
from contextlib import contextmanager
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


def failover_with_probe(env, primary, replication, promote_standby, snapshot, before):
    """Prove that a partitioned write was not acknowledged or replayed."""
    sql(env, 55433, "create table ack_probe (id integer primary key)")
    stop(replication)
    wait_until(lambda: sql(env, 55433, "select count(*) from pg_stat_replication") == "0",
               "replication link is still active")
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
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
    args.case = "agent"
    args.uid = remote(args, "id", "-u")
    if not args.uid.isdecimal() or int(args.uid) == 0:
        parser.error("standby must use an unprivileged user")
    exe = agent_binary()
    digest = remote(args, "sha256sum", args.remote_bin).split()[0]
    args.standby_image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}", args.standby_image)
    args.image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}", args.image)
    print(json.dumps(dict(local=os.uname().sysname, local_arch=os.uname().machine,
                          remote=remote(args, "uname", "-sm"), image=args.image,
                          standby_image=args.standby_image, remote_binary=digest,
                          local_binary=hashlib.sha256(exe.read_bytes()).hexdigest())), flush=True)
    for index in range(args.cycles):
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("PG", "PARROT_")) and k != "DATABASE_URL"}
        with tempfile.TemporaryDirectory(dir="/tmp", prefix="parrot-ha-") as tmp:
            env.update(PGHOST=tmp, PGUSER="fixture", PGDATABASE="postgres")
            connect(env, 55433)
            with instance(env, "primary", 55433) as primary, replica(args, env) as pair:
                version = sql(env, 55433, "show server_version")
                def failover(active):
                    evidence = promote(active, primary, *pair)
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
