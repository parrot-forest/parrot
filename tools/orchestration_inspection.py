"""Check a tenant reader across RPC loss and concurrent checkpoint changes."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
from urllib.parse import quote

from orchestration_handoff import check_result, on_remote, service
from orchestration_postgres_failover import build, instance
from orchestration_postgres_handoff import remote
from orchestration_scheme_partition import LoopbackLink, read_frame, relay_link


TEST = ["--ignored", "--exact", "worker::inspection::inspection_handoff", "--nocapture"]
CASES = ("before", "after", "revision")


class InspectionLink(LoopbackLink):
    """Interrupt the second dispatch read on the isolated reader's path."""

    def __init__(self, upstream, case, advance):
        super().__init__(upstream)
        if case not in CASES:
            raise ValueError("unknown inspection boundary")
        self.case = case
        self.advance = advance
        self.seen = set()
        self.dispatches = 0
        self.probes = 0
        self.replies = []
        self.advanced = False

    def relay(self, client):
        client.settimeout(5)
        with client.makefile("rb") as stream:
            frame, request = read_frame(stream)
        rid = request["request_id"]
        if request["version"] != 1 or not rid or rid in self.seen:
            raise ValueError("invalid or repeated request identity")
        self.seen.add(rid)
        op = request["operation"]
        if self.dispatches == 2 and not self.advanced:
            if op != {"CheckpointLoad": {"run_id": "order"}}:
                raise ValueError("expected a second inspection during isolation")
            self.probes += 1
            self.advance()
            self.advanced = True
            return
        if "InspectDispatch" not in op:
            if set(op) not in ({"CheckpointLoad"}, {"CheckpointTenant"}):
                raise ValueError("unexpected reader operation")
            client.sendall(self.exchange(frame, rid)[0])
            return
        self.dispatches += 1
        changed = self.advanced and self.case == "revision"
        if op["InspectDispatch"] != dict(run_id="order", revision=1 + int(changed), fence=int(changed)):
            raise ValueError("dispatch read was not pinned to the expected checkpoint")
        fault = self.dispatches == 2
        if fault and self.case == "before":
            return
        if fault and self.case == "revision":
            self.advance()
            self.advanced = True
        response, reply = self.exchange(frame, rid)
        if fault and self.case == "revision":
            if reply["result"] != {"Err": "Conflict"}:
                raise ValueError("stale checkpoint was not rejected")
            self.replies.append("conflict")
        else:
            dispatch = reply["result"]["Ok"]["Dispatch"]
            self.replies.append(dispatch["queue_position"])
            if self.dispatches <= 2 and dispatch != {"queue_position": 2, "lease": None}:
                raise ValueError("wrong initial dispatch snapshot")
        if not (fault and self.case == "after"):
            client.sendall(response)

    def verify(self):
        expected = {"before": [2, 1, 1], "after": [2, 2, 1, 1],
                    "revision": [2, "conflict", None, None]}[self.case]
        if (self.error or self.dispatches != 4 or self.replies != expected
                or self.probes != int(self.case != "revision") or not self.advanced):
            raise RuntimeError("incomplete inspection recovery evidence") from self.error


def cycle(args, root, case):
    env = {k: v for k, v in os.environ.items() if not k.startswith("PARROT_") and k != "DATABASE_URL"}
    env.update(PGHOST=str(root), PGPORT="55433", PGUSER="fixture", PGDATABASE="postgres")
    db = dict(env, PARROT_INSPECTION_CASE=case,
              PARROT_INSPECTION_PG="postgresql://fixture@localhost:55433/postgres?host=" + quote(str(root), safe=""))
    command = [args.exe, *TEST]

    def advance():
        result = subprocess.run(command, env=dict(db, PARROT_INSPECTION_ROLE="advance"),
                                text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=6)
        check_result(result, "ADVANCE_OK")

    with instance(env, "primary", 55433, hold_ack=True), service(
            command, dict(db, PARROT_INSPECTION_ROLE="server"), root / "service.log",
            "INSPECTION_READY") as endpoint:
        with relay_link(InspectionLink(endpoint, case, advance)) as (link, route):
            settings = dict(PARROT_INSPECTION_CASE=case, PARROT_INSPECTION_ROLE="reader")
            endpoints = {"PARROT_INSPECTION_ENDPOINT": route}
            if args.local_only:
                result = subprocess.run(command, env={**env, **settings, **endpoints}, text=True,
                                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=25)
            else:
                result = on_remote(args, endpoints, settings, TEST)
            if link.error:
                raise RuntimeError("inspection relay failed") from link.error
            check_result(result, "INSPECTION_OK " + ("1 2" if case == "revision" else "2 1"))
    return dict(case=case, replies=link.replies, isolated_probes=link.probes,
                dispatches=link.dispatches, reader="local" if args.local_only else "remote")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local-only", action="store_true")
    parser.add_argument("--host")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--remote-bin")
    parser.add_argument("--image")
    args = parser.parse_args()
    if args.local_only:
        if args.host or args.remote_bin or args.image:
            parser.error("unexpected remote flags for a local run")
    elif not (args.host and args.remote_bin and args.remote_bin.startswith("/")
              and "," not in args.remote_bin and args.image):
        parser.error("supply --host, --image and an absolute --remote-bin or use --local-only")
    args.exe = build()
    meta = dict(server=os.uname().sysname, arch=os.uname().machine,
                binary=hashlib.sha256(args.exe.read_bytes()).hexdigest())
    if not args.local_only:
        args.uid = remote(args, "id", "-u")
        if not args.uid.isdecimal() or int(args.uid) == 0:
            raise RuntimeError("expected an unprivileged fixture user")
        args.digest = remote(args, "sha256sum", args.remote_bin).split()[0]
        args.image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}", args.image)
        meta.update(remote=remote(args, "uname", "-sm"), image=args.image, remote_binary=args.digest)
    print(json.dumps(meta), flush=True)
    for case in CASES:
        with tempfile.TemporaryDirectory(dir="/tmp", prefix="inspect-") as root:
            print(json.dumps(cycle(args, Path(root), case)), flush=True)


if __name__ == "__main__":
    main()
