"""Run independent orchestration consumers on two hosts over private SSH sockets."""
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

from orchestration_postgres_failover import ROOT, wait_until
from orchestration_postgres_handoff import remote, ssh

WORKER = Path(__file__).with_name("orchestration_handoff_worker.py")
SCHEME = "integration/parrot-scheme-rust-orchestration/Cargo.toml"
AUDIT = "integration/parrot-durable-service-orchestration/Cargo.toml"
TEST = "durable::federation::exact_recovery_after_lost_ack"
SERVICE = "durable::service_restart_after_lost_ack"
DEADLINE = "PARROT_SCHEME_FEDERATION_DEADLINE"
ENDPOINT = "PARROT_SCHEME_FEDERATION_ENDPOINT"
ROLE = "PARROT_SCHEME_FEDERATION_ROLE"


def build(manifest, *target):
    cmd = ["cargo", "test", "--locked", "--manifest-path", manifest, *target,
           "--no-run", "--message-format=json"]
    lines = subprocess.check_output(cmd, text=True, cwd=ROOT).splitlines()
    exe, = [a["executable"] for a in map(json.loads, lines)
            if a.get("executable") and a["profile"]["test"]]
    return Path(exe)


@contextmanager
def service(cmd, env, log, marker):
    with log.open("wb") as out, subprocess.Popen(
            cmd, env=env, stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT) as child:
        def ready():
            if child.poll() is not None:
                raise RuntimeError(log.read_text())
            return re.search(r"^" + marker + r" (127\.0\.0\.1:[0-9]+)$", log.read_text(), re.M)

        try:
            wait_until(ready, "service did not report its loopback port")
            yield ready().group(1)
            if child.poll() is not None:
                raise RuntimeError(log.read_text())
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=5)


def on_remote(args, endpoint, variable, env, test):
    link = remote(args, "mktemp", "-d", "/tmp/parrot-handoff.XXXXXXXX")
    if not re.fullmatch(r"/tmp/parrot-handoff\.[a-zA-Z0-9]{8}", link):
        raise RuntimeError("unexpected private forwarding directory")
    try:
        options = [arg for k, v in env.items() for arg in ("-e", f"{k}={v}")]
        command = ssh(
            args, "docker", "run", "--rm", "--network", "none", "--read-only",
            "--cap-drop=ALL", "--user", args.uid, "-i",
            "--mount", f"type=bind,source={link},target=/link,readonly",
            "--mount", f"type=bind,source={args.remote_bin},target=/worker,readonly",
            *options, "--entrypoint", "python3", args.image, "-B", "-",
            args.digest, variable, *test, forwarding=f"{link}/service:{endpoint}")
        return subprocess.run(command, input=WORKER.read_text(), text=True, timeout=40,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    finally:
        remote(args, "rm", "-f", link + "/service")
        remote(args, "rmdir", link)


def run(args, env, endpoint, variable, settings, case, marker, away):
    test = ["--exact", case, "--nocapture"]
    if away:
        result = on_remote(args, endpoint, variable, settings, test)
    else:
        result = subprocess.run([args.exe, *test], text=True, timeout=30,
                                env={**env, **settings, variable: endpoint},
                                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT)
    if (result.returncode or result.stdout.splitlines().count(marker) != 1
            or result.stdout.count("test result: ok. 1 passed; 0 failed; 0 ignored") != 1):
        raise RuntimeError(f"{marker} missing or test failed: {result.stdout}")
    return "remote" if away else "local"


def scheme(args, env, root, index):
    deadline = str(time.time_ns() // 1_000_000 + 60_000)
    config = {**env, DEADLINE: deadline, "PARROT_SCHEME_DURABLE_CHILD": str(root / "store")}
    cmd = [args.exe, "--exact", SERVICE, "--nocapture"]
    origin = index % 2 == 0
    cancel = index % 4 >= 2
    roles = {}

    def execute(endpoint, role, away):
        roles[role] = run(args, env, endpoint, ENDPOINT, {ROLE: role, DEADLINE: deadline},
                          TEST, "VM_FINISHED " + role, away)

    with service(cmd, config, root / "first.log", "SERVICE_READY") as address:
        execute(address, "reject", True)
        execute(address, "suspend", origin)
        execute(address, "cancel" if cancel else "compute", not origin)
    with service(cmd, config, root / "second.log", "SERVICE_READY") as address:
        execute(address, "cancelled" if cancel else "resume", not origin)
    return dict(roles=roles, result="Cancelled" if cancel else "2/3", version=2)


def audit(args, env, root, index):
    cmd = [args.server, str(root / "store"), "127.0.0.1:0",
           "company-orchestration-fixture", "runtime-a", "tenant-a", ""]
    roles = {}
    for n, role in enumerate(("publish", "recover")):
        with service(cmd, env, root / f"{role}.log", "READY") as endpoint:
            roles[role] = run(
                args, env, endpoint, "PARROT_AUDIT_ENDPOINT", {"PARROT_AUDIT_ROLE": role},
                "tests::signed_export_handoff_after_lost_cursor_ack",
                "AUDIT_FINISHED " + role, (index + n) % 2 == 0)
    return dict(roles=roles, recovered_offset=2, final_offset=3, stale_rejected=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=["scheme", "audit"], default="scheme")
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--remote-bin", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--cycles", type=int, default=4)
    args = parser.parse_args()
    if args.cycles < 1 or not args.remote_bin.startswith("/") or "," in args.remote_bin:
        parser.error("need a positive cycle count and absolute remote executable path")
    args.uid = remote(args, "id", "-u")
    args.digest = remote(args, "sha256sum", args.remote_bin).split()[0]
    args.image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}", args.image)
    if args.case == "audit":
        args.exe = build(AUDIT, "--test", "contract")
        args.server = args.exe.parents[1] / "durable_service"
        cycle = audit
    else:
        args.exe = build(SCHEME, "--lib")
        cycle = scheme
    print(json.dumps(dict(case=args.case, local=os.uname().sysname, local_arch=os.uname().machine,
                          remote=remote(args, "uname", "-sm"), image=args.image,
                          server_binary=hashlib.sha256(getattr(args, "server", args.exe).read_bytes()).hexdigest(),
                          local_binary=hashlib.sha256(args.exe.read_bytes()).hexdigest(),
                          remote_binary=args.digest)), flush=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith("PARROT_")}
    for i in range(args.cycles):
        with tempfile.TemporaryDirectory(prefix="parrot-handoff-") as tmp:
            print(json.dumps(dict(cycle=i+1, **cycle(args, env, Path(tmp), i))), flush=True)


if __name__ == "__main__":
    main()
