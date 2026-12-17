#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Run ordered delivery, completion receipts or windowed TCP on two hosts."""

import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shlex
import socket
import subprocess
import sys
import time
import uuid


def require(condition, detail):
    if not condition:
        raise RuntimeError(str(detail))


def run(command, data=None):
    result = subprocess.run(command, input=data, capture_output=True, timeout=45)
    require(result.returncode == 0, result.stderr.decode(errors="replace"))
    return result.stdout.decode().strip()


def stop(proc):
    if proc.poll() is None:
        proc.kill()
    proc.wait(timeout=10)


def wait_ready(log, proc, marker, timeout=30):
    deadline = time.monotonic() + timeout
    while True:
        # The child writes directly to a regular file. A partial line or a quiet
        # receiver must not hold the readiness deadline open.
        output = log.read_bytes()
        match = re.search(rb"^" + marker.encode() + rb" 127\.0\.0\.1:([0-9]+)\r?\n", output, re.M)
        if match:
            port = int(match[1])
            require(0 < port < 65536, match[0])
            return port
        require(proc.poll() is None and time.monotonic() < deadline,
                f"receiver failed to publish {marker}\n{output.decode(errors='replace')}")
        time.sleep(.05)


def records(lines, marker):
    return [json.loads(line[len(marker) + 1:]) for line in lines if line.startswith(marker + " ")]


def verify_completion(sender, receiver, mode):
    require(mode in ("direct", "hub"), mode)
    peer = "flow-hub" if mode == "hub" else "flow-target"
    sent = records(sender, "RECEIPT_TRIAL")
    received = records(receiver, "RECEIPT_RECEIVED")
    require(len(sent) == 3 and len(received) == 1, "expected three trials and one final audit")
    for i, row in enumerate(sent, 1):
        require(isinstance(row, dict) and type(row.get("id")) is int and row["id"] == i
                and row.get("peer") == peer and row.get("pending_before_release") is True
                and row.get("success") is (i != 2), row)
    audit = received[0]
    require(isinstance(audit, dict) and audit.get("hub") is (mode == "hub")
            and all(type(audit.get(k)) is int and audit[k] == value
                    for k, value in (("started", 3), ("released", 3), ("completed", 2))), audit)
    return {"started": 3, "completed": 2, "handler_errors": 1}


def verify(sender, receiver, mode):
    require(mode in ("window", "direct", "hub"), mode)
    window = mode == "window"
    prefix = "DIRECT" if window else "FLOW"
    sent = records(sender, prefix + "_TRIAL")
    received = records(receiver, prefix + "_RECEIVED")
    for rows in (sent, received):
        require(len(rows) == 7 and all(
            isinstance(row, dict) and type(row.get("round")) is int and row["round"] == i
            for i, row in enumerate(rows)), f"invalid round sequence: {rows}")
    peers = [f"direct-source-{i}" for i in range(4)]
    if window:
        wire = records(receiver, "DIRECT_WIRE")
        require(wire == [dict(ordered=False, peers=peers)] and wire[0]["ordered"] is False,
                "missing windowed TELL capture from all four peers")
    for tx, rx in zip(sent, received):
        count = 1000 if window else (256 if tx["round"] else 64)
        counts = rx.get("per_source" if window else "counts")
        require(counts == [count] * 4 and all(type(n) is int for n in counts), rx)
        require(type(tx.get("messages")) is int and tx["messages"] == 4 * count, tx)
        elapsed = tx.get("verified_ns")
        require(type(elapsed) is int and elapsed > 0, tx)
        p50 = tx.get("send_p50_ns" if window else "p50_ns")
        p99 = tx.get("send_p99_ns" if window else "p99_ns")
        require(type(p50) is int and type(p99) is int and 0 <= p50 <= p99 <= elapsed, tx)
        if window:
            require(rx["peers"] == peers, rx)
            for field in ("source_send_p99_ns", "source_last_send_ns"):
                samples = tx.get(field)
                require(isinstance(samples, list) and len(samples) == 4
                        and all(type(n) is int and 0 <= n <= elapsed for n in samples), tx)
            require(all(p <= last for p, last in zip(tx["source_send_p99_ns"], tx["source_last_send_ns"])), tx)
        else:
            require(tx["routed"] is (mode == "hub"), tx)
            require(tx["peer"] == ("flow-hub" if mode == "hub" else "flow-target"), tx)
    return sum(row["messages"] for row in sent)


def passed(log, code, case):
    output = log.read_bytes()
    require(code == 0, f"{case} exited with {code} in {log.name}\n{output.decode(errors='replace')}")
    subprocess.run([sys.executable, Path(__file__).with_name("require_libtest_cases.py"), "--exact", case],
                   input=output, stdout=subprocess.DEVNULL, check=True)
    return output.decode(errors="replace").splitlines()


def exercise(args):
    window = args.mode == "window"
    case = "multihost::direct_tcp" if window else "multihost::mtls_multihost"
    prefix = "PARROT_DIRECT_" if window else "PARROT_FLOW_"
    test_args = ["--ignored", "--exact", case, "--format=terse", "--nocapture", "--show-output"]
    if args.completion:
        require(not window, "completion needs direct or hub mTLS")
        case = "multihost::mtls_completion_barrier"
        test_args = ["--exact", case, "--format=terse", "--nocapture", "--show-output"]
    ssh = ["ssh", "-T", "-S", args.control, "-o", "BatchMode=yes", "-p", str(args.port)]

    def remote(*command):
        return [*ssh, "--", args.host, shlex.join(command)]

    container = "parrot-flow-" + uuid.uuid4().hex

    def inside(*command):
        return remote("docker", "exec", "-i", container, *command)

    files = []
    if not window:
        require(args.tls is not None, "--tls is required for mTLS")
        files = ["ca.pem", "flow-target.pem", "flow-target.key"]
        if args.mode == "hub":
            files.extend(["flow-hub.pem", "flow-hub.key"])
    args.output.mkdir(mode=0o700, parents=True, exist_ok=False)
    receiver_log = args.output / "receiver.log"
    sender_log = args.output / "sender.log"
    report = dict(case=case, mode=args.mode, remote_files=files, local=platform.platform(),
                  remote=run(remote("uname", "-snrm")),
                  local_sha256=hashlib.sha256(args.local_binary.read_bytes()).hexdigest())
    with ExitStack() as stack:
        run(remote("docker", "run", "--rm", "-d", "--name", container, "--network", "host",
                   "--read-only", "--tmpfs", "/flow:mode=0700",
                   "--mount", f"type=bind,source={args.linux_binary},target=/test,readonly",
                   "--entrypoint", "sleep", args.image, "360"))
        stack.callback(run, remote("docker", "rm", "-f", container))
        for filename in files:
            run(inside("sh", "-ec", 'umask 077; cat > "/flow/$1"', "upload", filename),
                (args.tls / filename).read_bytes())
        report["linux_sha256"] = run(inside("sha256sum", "/test")).split()[0]
        report["image"] = run(remote("docker", "inspect", "--format", "{{.Image}}", container))
        remote_env = [prefix + "ROLE=receiver", prefix + "ADDR=127.0.0.1:0"]
        local_env = {k: v for k, v in os.environ.items() if not k.startswith(prefix)}
        if not window:
            remote_env.extend([prefix + "TLS=/flow", prefix + "TOPOLOGY=" + args.mode])
            local_env.update(PARROT_FLOW_TOPOLOGY=args.mode, PARROT_FLOW_TLS=str(args.tls))
        recv_out = stack.enter_context(receiver_log.open("xb"))
        proc = subprocess.Popen(inside("env", *remote_env, "/test", *test_args),
                                stdout=recv_out, stderr=subprocess.STDOUT)
        stack.callback(stop, proc)
        port = wait_ready(receiver_log, proc, "DIRECT_READY" if window else "FLOW_READY")
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            local_port = sock.getsockname()[1]
        route = ["-L", f"127.0.0.1:{local_port}:127.0.0.1:{port}", "--", args.host]
        run([*ssh, "-O", "forward", *route])
        stack.callback(run, [*ssh, "-O", "cancel", *route])
        local_env.update({prefix + "ROLE": "sender", prefix + "ADDR": f"127.0.0.1:{local_port}"})
        with sender_log.open("xb") as output:
            sender = subprocess.run([args.local_binary, *test_args], env=local_env, stdout=output,
                                    stderr=subprocess.STDOUT, timeout=150)
        tx = passed(sender_log, sender.returncode, case)
        rx = passed(receiver_log, proc.wait(timeout=20), case)
        if args.completion:
            report["receipts"] = verify_completion(tx, rx, args.mode)
        else:
            report["messages"] = verify(tx, rx, args.mode)
    report["passed"] = True
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("host", "control", "image", "linux-binary"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--local-binary", type=Path, required=True)
    parser.add_argument("--tls", type=Path)
    parser.add_argument("--output", type=Path, required=True, help="new directory for both raw logs")
    parser.add_argument("--mode", choices=("direct", "hub", "window"), required=True)
    parser.add_argument("--completion", action="store_true",
                        help="use tell_completion binaries to verify handler receipts and failure recovery")
    parser.add_argument("--port", type=int, default=22)
    print(json.dumps(exercise(parser.parse_args()), indent=2))
