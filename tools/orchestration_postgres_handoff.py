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

from orchestration_postgres_failover import ROOT, build, instance, sql, wait_until

CASE = ["--ignored", "--exact", "handoff::two_host_lease_handoff", "--nocapture"]
AGENT = ["--ignored", "--exact", "postgres::worker::process_receipt_and_crash_recovery_settle_once",
         "--nocapture"]
MCP = ["--ignored", "--exact", "handoff::shared_mcp_session", "--nocapture"]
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
    case = {"agent": AGENT, "mcp": MCP}.get(args.case, CASE)
    tag = f"&application_name=agent-{role}" if role in ("owner-charge", "owner-journal") else ""
    if args.case == "mcp" and role == "lost-settlement":
        tag = "&application_name=mcp-settlement"
    injection = getattr(args, "interrupt", None)
    settings = {"PARROT_TEST_INTERRUPT_COMMIT": injection} if injection else {}
    if args.case in ("queue", "classes"):
        case = ["--ignored", "--exact", "production::node_queue::queue_handoff", "--nocapture"]
        settings["PARROT_EXIT_NODE"] = str(args.crash)
        if role == "owner":
            settings["PARROT_DISPATCH_QUEUE_CRASH"] = env[APP]
    elif args.case == "feed":
        case = ["--ignored", "--exact", "feed::subscription_handoff", "--nocapture"]
        tag = f"&application_name=parrot-feed-{role}"
        settings["PARROT_FEED_FAULT"] = args.fault
    holder = role == "settlement-holder"
    if args.case == "settlement":
        case = args.settlement_test
        tag = f"&application_name={role}"
    owner_side = role in ("owner", "stale", "owner-charge", "owner-journal", "stale-pending", "settlement-writer")
    if getattr(args, "local_only", False) or owner_side != remote_owner:
        if holder:
            return ["psql", "-XAtq", "-v", "ON_ERROR_STOP=1"], {**env, "PGAPPNAME": role}
        return [str(exe), *case], {**env, **settings, ROLE: role, URL: env[URL] + tag}
    sock = remote(args, "mktemp", "-d", "/tmp/parrot-lease.XXXXXXXX")
    if not re.fullmatch(r"/tmp/parrot-lease\.[a-zA-Z0-9]{8}", sock):
        raise RuntimeError("unexpected remote socket directory")
    sockets.append(sock)
    suffix = "/.s.PGSQL.55433"
    link = f"{sock}{suffix}:{env['PGHOST']}/.s.PGSQL.{env['PGPORT']}"
    if holder:
        return ssh(args, "docker", "run", "--rm", "--network", "none", "--read-only",
                   "--user", args.uid, "-i", "--mount", f"type=bind,source={sock},target=/db,readonly",
                   "-e", f"PGAPPNAME={role}", "--entrypoint", "psql", args.pg_image,
                   "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "/db", "-p", "55433",
                   "-U", "fixture", "-d", "postgres", forwarding=link), env
    command = ssh(args, "docker", "run", "--rm", "--network", "none", "--read-only",
                  "--user", args.uid, "-i", "--mount", f"type=bind,source={sock},target=/db,readonly",
                  "--mount", f"type=bind,source={args.remote_bin},target=/worker,readonly",
                  "-e", f"{URL}=postgresql://fixture@localhost:55433/postgres?host=%2Fdb{tag}",
                  "-e", f"{APP}={env[APP]}", "-e", f"{ROLE}={role}",
                  *(arg for key, value in settings.items() for arg in ("-e", f"{key}={value}")),
                  "--entrypoint", "/worker", args.image, *case, forwarding=link)
    return command, env


def agent_binary(mcp=False):
    cmd = ["cargo", "test", "--locked", "-p", "parrot-orchestration-agent-adapter",
           "--features", "receipt-http" if mcp else "postgres",
           "--test", "settlement" if mcp else "application_stack", "--no-run", "--message-format=json"]
    lines = subprocess.check_output(cmd, text=True, cwd=ROOT).splitlines()
    exe, = [a["executable"] for a in map(json.loads, lines)
            if a.get("executable") and a["profile"]["test"]]
    return Path(exe)


def agent_cycle(args, exe, env, root, remote_owner, sockets, promote=None, interrupt=None):
    def command(role):
        return invocation(args, env, exe, role, sockets, remote_owner)

    def run(role, marker, data=""):
        cmd, settings = command(role)
        result = subprocess.run(cmd, input=data, env=settings, timeout=35, text=True,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        if (result.returncode or result.stdout.splitlines().count(marker) != 1
                or "1 passed; 0 failed; 0 ignored" not in result.stdout):
            raise RuntimeError(f"{role}: {result.stdout}")

    cmd, settings = command("scheduler")
    log = root / "scheduler.log"
    with log.open("wb") as stream, subprocess.Popen(
            cmd, stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.STDOUT,
            env=settings) as parent:
        try:
            def ready():
                if parent.poll() is not None:
                    raise RuntimeError(log.read_text())
                return "AGENT_SCHEDULER_READY" in log.read_text().splitlines()

            wait_until(ready, "scheduler did not start")
            if interrupt:
                worker_log, exit_code = interrupt(command, env, root)
            else:
                cmd, settings = command("owner")
                owner = subprocess.run(cmd, env=settings, text=True, timeout=30, stdin=subprocess.DEVNULL,
                                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                if owner.returncode != 77:
                    raise RuntimeError(owner.stdout)
                worker_log, exit_code = owner.stdout, owner.returncode
            claim, = [s for s in worker_log.splitlines() if s.startswith("AGENT_CLAIM ")]
            status = parent.wait(timeout=30)
            result = log.read_text()
            if status or "AGENT_PENDING" not in result.splitlines() or "1 passed; 0 failed" not in result:
                raise RuntimeError(result)
        finally:
            if parent.poll() is None:
                parent.kill()
                parent.wait()
    database = promote(env) if promote else {}
    pending = database.get("lost_ack") == "charge"
    if pending:
        run("verify-pending", "AGENT_UNRESOLVED")
    else:
        run("recover", "AGENT_RECOVERED 1 2 32 123")
    run("stale-pending" if pending else "stale", "AGENT_STALE_REJECTED", claim.split(" ", 1)[1] + "\n")
    if pending:
        run("verify-pending", "AGENT_UNRESOLVED")
    if sql(env, int(env["PGPORT"]), f"select count(*) from agent_test_charges where app='{env[APP]}'") != "1":
        raise RuntimeError("unexpected Agent billing count after stale delivery")
    usage = dict(settlement="Unknown", reservation_retained=True) if pending else dict(
        settlement="Completed", calls=2, charged_bytes=32, cost_micros=123)
    return dict(worker="remote" if remote_owner else "local", owner_exit=exit_code,
                recovery="local" if remote_owner else "remote", stale_rejected=2,
                bills=1, **usage, **database)


def mcp_cycle(args, exe, env, root, remote_owner, sockets, run, promote=None):
    cmd, settings = invocation(args, env, exe, "owner", sockets, remote_owner)
    log = root / "mcp-owner.log"
    with log.open("wb") as output, subprocess.Popen(
            cmd, stdin=subprocess.PIPE, stdout=output, stderr=subprocess.STDOUT,
            env=settings, text=True) as owner:
        try:
            def ready():
                if owner.poll() is not None:
                    raise RuntimeError(log.read_text())
                return re.search(r"^MCP_READY ([1-9][0-9]{0,4} [a-f0-9]{64})$",
                                 log.read_text(), re.MULTILINE)

            wait_until(ready, "MCP original connection did not start")
            receipt = ready().group(1)
            database = {}
            if promote:
                command = invocation(args, env, exe, "lost-settlement", sockets, remote_owner)
                database = promote(env, command, receipt)
            takeover = run("takeover", receipt)
            replay = database.get("retained_settlement", False)
            expected = "MCP_REPLAYED_RECEIPT" if replay else "MCP_RECONCILED_RESERVATION"
            if re.findall(r"^MCP_(?:REPLAYED_RECEIPT|RECONCILED_RESERVATION)$",
                          takeover, re.MULTILINE) != [expected]:
                raise RuntimeError(f"missing or conflicting MCP settlement path: {takeover}")
            matches = re.findall(r"^MCP_RECOVERED 2 (\d+) (\d+)$", takeover, re.MULTILINE)
            if len(matches) != 1:
                raise RuntimeError(takeover)
            size, cost = map(int, matches[0])
            if not size or cost != 14 + 2 * size:
                raise RuntimeError("MCP charge mismatch")
            owner.communicate("resume\n", timeout=30)
            transcript = log.read_text()
            if (owner.returncode or transcript.splitlines().count("MCP_STALE_REJECTED") != 1
                    or "1 passed; 0 failed; 0 ignored" not in transcript):
                raise RuntimeError(transcript)
        finally:
            if owner.poll() is None:
                owner.kill()
                owner.wait()
    state = sql(env, int(env["PGPORT"]), f"""select checkpoint_version, fencing_token,
        (select count(*) from orchestration_events where application_id=r.application_id)
        from orchestration_runs r where application_id='{env[APP]}'""")
    if state != "6|5|6":
        raise RuntimeError(f"unexpected MCP ledger state {state}")
    return dict(owner="remote" if remote_owner else "local", state=state, calls=2,
                charged_bytes=size, cost_micros=cost, stale_rejected=True,
                recovery="replay" if replay else "reconcile", **database)


def cycle(args, exe, env, root, remote_owner, promote=None, interrupt=None):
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
        if args.case == "mcp":
            return mcp_cycle(args, exe, env, root, remote_owner, sockets, run, promote)
        if args.case == "agent":
            return agent_cycle(args, exe, env, root, remote_owner, sockets, promote, interrupt)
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
    parser.add_argument("--case", choices=["lease", "agent", "mcp"], default="lease")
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
    exe = agent_binary(args.case == "mcp") if args.case in ("agent", "mcp") else build()
    print(json.dumps(dict(case=args.case, local=os.uname().sysname, local_arch=os.uname().machine,
                          remote=remote(args, "uname", "-sm"),
                          local_binary=hashlib.sha256(exe.read_bytes()).hexdigest(),
                          remote_binary=remote(args, "sha256sum", args.remote_bin).split()[0],
                          image=remote(args, "docker", "image", "inspect", "--format",
                                       "{{.Id}}", args.image))), flush=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith(("PG", "PARROT_TEST_", "PARROT_WORKER_FIXTURE_"))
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
