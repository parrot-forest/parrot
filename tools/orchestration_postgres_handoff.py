"""Run the PostgreSQL fencing contract on two hosts over a private SSH socket."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import tempfile
from urllib.parse import quote
import uuid

from orchestration_postgres_failover import build, instance, sql, wait_until

CASE = ["--ignored", "--exact", "handoff::two_host_lease_handoff", "--nocapture"]
ROLE = "PARROT_TEST_HANDOFF_ROLE"
APP = "PARROT_TEST_HANDOFF_APP"
URL = "PARROT_ORCHESTRATION_DATABASE_URL"


def ssh(args, *cmd, forwarding=None):
    command = ["ssh", "-T", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
               "-o", "ConnectTimeout=10", "-p", str(args.port)]
    if forwarding:
        command.extend(["-o", "ExitOnForwardFailure=yes"])
        for link in [forwarding] if isinstance(forwarding, str) else forwarding:
            command.extend(["-R", link])
    return [*command, "--", args.host, shlex.join(cmd)]


def remote(args, *cmd):
    return subprocess.check_output(ssh(args, *cmd), timeout=20, text=True).strip()


def invocation(args, env, exe, role, sockets, remote_owner):
    if (role in ("owner", "stale")) != remote_owner:
        return [str(exe), *CASE], {**env, ROLE: role}
    sock = remote(args, "mktemp", "-d", "/tmp/parrot-lease.XXXXXXXX")
    if not re.fullmatch(r"/tmp/parrot-lease\.[a-zA-Z0-9]{8}", sock):
        raise RuntimeError("unexpected remote socket directory")
    sockets.append(sock)
    suffix = "/.s.PGSQL.55433"
    link = f"{sock}{suffix}:{env['PGHOST']}{suffix}"
    command = ssh(args, "docker", "run", "--rm", "--network", "none", "--read-only",
                  "--user", args.uid, "-i", "--mount", f"type=bind,source={sock},target=/db,readonly",
                  "--mount", f"type=bind,source={args.remote_bin},target=/worker,readonly",
                  "-e", f"{URL}=postgresql://fixture@localhost:55433/postgres?host=%2Fdb",
                  "-e", f"{APP}={env[APP]}", "-e", f"{ROLE}={role}",
                  "--entrypoint", "/worker", args.image, *CASE, forwarding=link)
    return command, env


def cycle(args, exe, env, root, remote_owner):
    sockets = []
    env = {**env, APP: "parrot-handoff-" + uuid.uuid4().hex}

    def run(role, receipt=""):
        cmd, child_env = invocation(args, env, exe, role, sockets, remote_owner)
        result = subprocess.run(cmd, input=receipt + "\n", text=True, timeout=30, env=child_env,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        if result.returncode or "1 passed; 0 failed; 0 ignored" not in result.stdout:
            raise RuntimeError(f"{role} failed: {result.stdout}")
        return result.stdout

    def record(output, name):
        line, = [line for line in output.splitlines() if line.startswith(name + " ")]
        return line.split(" ", 1)[1]

    try:
        cmd, child_env = invocation(args, env, exe, "owner", sockets, remote_owner)
        log = root / "owner.log"
        with log.open("wb") as stream, subprocess.Popen(
                cmd, stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.STDOUT,
                env=child_env) as owner:
            try:
                def live():
                    if owner.poll() is not None:
                        raise RuntimeError(log.read_text())
                    return "OWNER_LIVE" in log.read_text()

                wait_until(live, "remote lease holder did not start")
                run("challenge")
                if owner.wait(timeout=30) != 71:
                    raise RuntimeError(log.read_text())
            finally:
                if owner.poll() is None:
                    owner.kill()
                    owner.wait()
        old = record(log.read_text(), "CLAIMS")
        fresh = record(run("takeover", old), "REPLACEMENTS")
        run("stale", old)
        run("verify", fresh)
        state = sql(env, 55433, f"""select checkpoint_version, fencing_token,
                    (select count(*) from orchestration_events where application_id=r.application_id),
                    (select count(*) from orchestration_outbox where application_id=r.application_id),
                    (select count(*) from orchestration_timers where application_id=r.application_id)
                    from orchestration_runs r where application_id='{env[APP]}'""")
        if state != "2|2|1|1|0":
            raise RuntimeError(f"unexpected final state {state}")
        return dict(owner="remote" if remote_owner else "local",
                    owner_exit=71, stale_rejected=6, state=state)
    finally:
        for sock in sockets:
            subprocess.run(ssh(args, "unlink", sock + "/.s.PGSQL.55433"), timeout=10,
                           stderr=subprocess.DEVNULL)
            remote(args, "rmdir", sock)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--remote-bin", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--cycles", type=int, default=4,
                        help="alternate the initial owner on each cycle")
    args = parser.parse_args()
    if args.cycles < 1 or not args.remote_bin.startswith("/") or "," in args.remote_bin:
        parser.error("specify a positive cycle count and an absolute remote test executable path")
    args.uid = remote(args, "id", "-u")
    exe = build()
    print(json.dumps(dict(local=os.uname().sysname, local_arch=os.uname().machine,
                          remote=remote(args, "uname", "-sm"),
                          local_binary=hashlib.sha256(exe.read_bytes()).hexdigest(),
                          remote_binary=remote(args, "sha256sum", args.remote_bin).split()[0],
                          image=remote(args, "docker", "image", "inspect", "--format",
                                       "{{.Id}}", args.image))), flush=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith(("PG", "PARROT_TEST_"))
           and k not in ("DATABASE_URL", URL)}
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="parrot-handoff-") as tmp:
        env.update(PGHOST=tmp, PGUSER="fixture", PGDATABASE="postgres", PGPORT="55433")
        env[URL] = "postgresql://fixture@localhost:55433/postgres?host=" + quote(tmp, safe="")
        with instance(env, "primary", 55433, hold_ack=True):
            for i in range(args.cycles):
                result = cycle(args, exe, env, Path(tmp), remote_owner=i % 2 == 0)
                print(json.dumps(dict(cycle=i+1, **result)), flush=True)


if __name__ == "__main__":
    main()
