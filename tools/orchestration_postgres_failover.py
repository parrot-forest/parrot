"""Run the Rust PostgreSQL fencing contract through synchronous standby promotion."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[1]
CASE = "postgres_reconnect_preserves_fences_events_and_outbox"


def build():
    cmd = ["cargo", "test", "--locked", "-p", "parrot-orchestration-durable",
           "--features", "postgres", "--test", "postgres", "--no-run", "--message-format=json"]
    lines = subprocess.check_output(cmd, text=True, cwd=ROOT).splitlines()
    exe, = [a["executable"] for a in map(json.loads, lines)
            if a.get("executable") and a["profile"]["test"]]
    return Path(exe)


def wait_until(condition, description):
    deadline = time.monotonic() + 20
    while not condition():
        if time.monotonic() > deadline:
            raise TimeoutError(description)
        time.sleep(0.05)


def sql(env, port, query):
    return subprocess.check_output(
        ["psql", "-p", str(port), "-XAtq", "-v", "ON_ERROR_STOP=1", "-c", query],
        text=True, env=env, timeout=10).strip()


@contextmanager
def instance(env, name, port, hold_ack=False):
    root = Path(env["PGHOST"])
    data = root / name
    ctl = ["pg_ctl", "-D", data, "-s", "-w", "-t", "20"]
    if name == "primary":
        subprocess.run(["initdb", "-D", data, "-U", "fixture", "--wal-segsize=4", "--auth-local=trust",
                        "--auth-host=reject", "--no-locale", "-E", "UTF8"],
                       check=True, stdout=subprocess.DEVNULL, env=env)
    else:
        subprocess.run(["pg_basebackup", "-D", data, "-R", "--checkpoint=fast", "-X", "stream"],
                       check=True, env=env, timeout=60)
    opts = f"-c listen_addresses='' -k {root} -p {port} -c wal_level=replica"
    if name == "primary":
        mode = "local" if hold_ack else "remote_apply"
        opts += f" -c synchronous_commit={mode} -c synchronous_standby_names='*'"
    try:
        subprocess.run([*ctl, "-o", opts, "-l", root / f"{name}.log", "start"], check=True, env=env)
        yield ctl
    finally:
        if (data / "postmaster.pid").exists():
            subprocess.run([*ctl, "-m", "immediate", "stop"], check=True, env=env)


def promote(exe, root, env, primary, standby):
    wait_until(lambda: sql(env, 55433, "select count(*) from pg_stat_replication "
                          "where state='streaming' and sync_state='sync'") == "1",
               "synchronous standby not streaming")
    if sql(env, 55433, "show synchronous_commit") != "remote_apply":
        raise RuntimeError("synchronous commit must wait for replay")
    log = root / "contract.log"
    with log.open("wb") as output, subprocess.Popen(
            [exe, "--exact", CASE, "--nocapture"], env=env, stdout=output,
            stderr=subprocess.STDOUT) as child:
        try:
            def ready():
                if child.poll() is not None:
                    raise RuntimeError(log.read_text())
                return "STANDBY_READY" in log.read_text()

            wait_until(ready, "no acknowledged commit")
            before = sql(env, 55434, "select checkpoint_version, fencing_token, "
                         "(select count(*) from orchestration_events), "
                         "(select count(*) from orchestration_outbox) from orchestration_runs")
            if before != "2|8|1|1":
                raise RuntimeError(f"standby missed committed rows: {before}")
            subprocess.run([*primary, "-m", "immediate", "stop"], check=True, env=env)
            subprocess.run([*standby, "promote"], check=True, env=env)
            status = child.wait(timeout=35)
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()
    if status or "1 passed; 0 failed; 0 ignored" not in log.read_text():
        raise RuntimeError(log.read_text())
    after = sql(env, 55434, "select pg_is_in_recovery(), checkpoint_version, fencing_token, "
                "(select count(*) from orchestration_events), "
                "(select count(*) from orchestration_outbox) from orchestration_runs")
    if after != "f|3|9|1|1":
        raise RuntimeError(f"promotion lost state: {after}")
    return dict(standby=before, promoted=after, postgres=sql(env, 55434, "show server_version"))


def lost_ack(exe, root, env):
    case = "postgres_atomic_commit_reconciles_uncertain_database_acknowledgement"
    with instance(env, "primary", 55433, hold_ack=True):
        log = root / "contract.log"
        with log.open("wb") as output, subprocess.Popen(
                [exe, "--exact", case, "--nocapture"],
                env={**env, "PARROT_TEST_LOST_DATABASE_ACK": "1"},
                stdout=output, stderr=subprocess.STDOUT) as child:
            try:
                def interrupt(statement):
                    if child.poll() is not None:
                        raise RuntimeError(log.read_text())
                    return sql(env, 55433, f"""select pg_terminate_backend(pid, 5000)
                        from pg_stat_activity where datname='postgres' and state='active'
                        and wait_event='SyncRep' and upper(trim(query)) like '{statement}'""") == "t"

                wait_until(lambda: interrupt("COMMIT"), "failed to observe COMMIT waiting for synchronous standby")
                wait_until(lambda: interrupt("UPDATE ORCHESTRATION_OUTBOX SET ATTEMPTS%"),
                           "failed to observe autocommit nack waiting for synchronous standby")
                status = child.wait(timeout=15)
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait()
        if status or "1 passed; 0 failed; 0 ignored" not in log.read_text():
            raise RuntimeError(log.read_text())
        return dict(commit="Unknown", nack="Unknown", attempts=1, reconciled=True,
                    postgres=sql(env, 55433, "show server_version"))


def cycle(exe, drop_ack):
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(("PG", "PARROT_TEST_"))
           and key not in ("DATABASE_URL", "PARROT_ORCHESTRATION_DATABASE_URL")}
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="parrot-ha-") as tmp:
        socket = quote(tmp, safe="")
        env.update(PGHOST=tmp, PGUSER="fixture", PGDATABASE="postgres", PGPORT="55433",
                   PARROT_ORCHESTRATION_DATABASE_URL=f"postgresql://fixture@localhost:55433/postgres?host={socket}",
                   PARROT_TEST_STANDBY_URL=f"postgresql://fixture@localhost:55434/postgres?host={socket}")
        try:
            if drop_ack:
                return lost_ack(exe, Path(tmp), env)
            with instance(env, "primary", 55433) as primary, instance(env, "standby", 55434) as standby:
                return promote(exe, Path(tmp), env, primary, standby)
        except Exception:
            print(f"temporary volume free bytes: {shutil.disk_usage(tmp).free}", file=sys.stderr)
            for log in Path(tmp).glob("*.log"):
                print(log.name, log.read_text(errors="replace")[-4096:], file=sys.stderr)
            raise


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--cycles", type=int, default=3)
    parser.add_argument("--lost-ack", action="store_true")
    args = parser.parse_args()
    if args.cycles < 1:
        parser.error("need at least one promotion")
    exe = build()
    print(json.dumps(dict(binary=hashlib.sha256(exe.read_bytes()).hexdigest())), flush=True)
    for index in range(args.cycles):
        print(json.dumps(dict(cycle=index + 1, **cycle(exe, args.lost_ack))), flush=True)


if __name__ == "__main__":
    main()
