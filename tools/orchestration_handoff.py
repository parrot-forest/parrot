"""Run independent orchestration consumers on two hosts over private SSH sockets."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, ExitStack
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
from orchestration_scheme_partition import partition

WORKER = Path(__file__).with_name("orchestration_handoff_worker.py")
SCHEME = "integration/parrot-scheme-rust-orchestration/Cargo.toml"
AUDIT = "integration/parrot-durable-service-orchestration/Cargo.toml"
ACTOR = "integration/parrot-actor-orchestration/Cargo.toml"
ACTOR_TELLS = ("lost-reply", "tell-timeout")
ACTOR_CASES = (*ACTOR_TELLS, "partial-success", "partial-cancel", "partial-failed")
FSM = "integration/parrot-fsm-process-orchestration/Cargo.toml"
MCP = "integration/parrot-mcp-orchestration/Cargo.toml"
TEST = "durable::federation::exact_recovery_after_lost_ack"
SERVICE = "durable::service_restart_after_lost_ack"
DEADLINE = "PARROT_SCHEME_FEDERATION_DEADLINE"
ENDPOINT = "PARROT_SCHEME_FEDERATION_ENDPOINT"
ROLE = "PARROT_SCHEME_FEDERATION_ROLE"
DISPATCH = "durable::federation::live::restart::dispatch::dispatch_once_across_services"
LEDGER = "PARROT_SCHEME_DISPATCH_LEDGER"
FAULT = "PARROT_SCHEME_DISPATCH_FAULT"
PARTITION_CASES = ("business-before", "business-after", "journal-before", "journal-after")
SETTLEMENT_CASES = ("race", "claim-ack", "terminal-ack", "exit")
DISPATCH_CASES = (*SETTLEMENT_CASES, *PARTITION_CASES)
GRANT_TEST = "durable::federation::live::restart::faults::grant_handoff"
GRANT_CASES = ("cancel-submit", "cancel-lookup", "complete-submit", "complete-lookup", "revoke-lookup")


def build(manifest, *target):
    cmd = ["cargo", "test", "--locked", "--manifest-path", manifest, *target,
           "--no-run", "--message-format=json"]
    lines = subprocess.check_output(cmd, text=True, cwd=ROOT).splitlines()
    exe, = [a["executable"] for a in map(json.loads, lines)
            if a.get("executable") and a["profile"]["test"]]
    return Path(exe)


@contextmanager
def service(cmd, env, log, marker, expected_exit=None):
    with log.open("wb") as out, subprocess.Popen(
            cmd, env=env, stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT) as child:
        def ready():
            if child.poll() is not None:
                raise RuntimeError(log.read_text())
            return re.search(r"^" + marker + r" (127\.0\.0\.1:[0-9]+)$", log.read_text(), re.M)

        try:
            wait_until(ready, "service did not report its loopback port")
            yield ready().group(1)
            if expected_exit is not None:
                if child.wait(timeout=5) != expected_exit:
                    raise RuntimeError(log.read_text())
            elif child.poll() is not None:
                raise RuntimeError(log.read_text())
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=5)


def on_remote(args, endpoints, env, test, *, stdin_material=None):
    link = remote(args, "mktemp", "-d", "/tmp/parrot-handoff.XXXXXXXX")
    if not re.fullmatch(r"/tmp/parrot-handoff\.[a-zA-Z0-9]{8}", link):
        raise RuntimeError("unexpected private forwarding directory")
    try:
        env = env.copy()
        material = {} if stdin_material is None else stdin_material
        if "PARROT_FSM_HANDOFF_ROLE" in env:
            root = Path(env.pop("PARROT_FSM_TLS_DIR"))
            generation = 1 if env["PARROT_FSM_HANDOFF_ROLE"] == "dispatch" else 2
            prefix = f"parrot-fsm-process-source-{generation}"
            for name in ["ca.pem", prefix + ".cert.pem", prefix + ".key.pem"]:
                material[name] = (root / name).read_text()
        options = [arg for k, v in env.items() for arg in ("-e", f"{k}={v}")]
        command = ssh(
            args, "docker", "run", "--rm", "--network", "none", "--read-only",
            "--cap-drop=ALL", "--user", args.uid, "-i", "--tmpfs", "/tmp:rw,mode=1777,size=16m",
            "--mount", f"type=bind,source={link},target=/link,readonly",
            "--mount", f"type=bind,source={args.remote_bin},target=/worker,readonly",
            *options, "--entrypoint", "python3", args.image, "-B", "-c", WORKER.read_text(),
            args.digest, ",".join(endpoints), *test,
            forwarding=[f"{link}/{key}:{addr}" for key, addr in endpoints.items()])
        return subprocess.run(command, input=json.dumps(material), text=True, timeout=40,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    finally:
        if endpoints:
            remote(args, "rm", "-f", *(link + "/" + key for key in endpoints))
        remote(args, "rmdir", link)


def invoke(args, env, endpoints, settings, case, away):
    test = ["--exact", case, "--nocapture"]
    if away:
        return on_remote(args, endpoints, settings, test)
    return subprocess.run([args.exe, *test], text=True, timeout=30,
                          env={**env, **settings, **endpoints},
                          stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT)


def check_result(result, marker):
    if (result.returncode or result.stdout.splitlines().count(marker) != 1
            or result.stdout.count("test result: ok. 1 passed; 0 failed; 0 ignored") != 1):
        raise RuntimeError(f"{marker} missing or test failed: {result.stdout}")


def run(args, env, endpoint, variable, settings, case, marker, away, extra=None, output=None):
    result = invoke(args, env, {variable: endpoint, **(extra or {})}, settings, case, away)
    check_result(result, marker)
    if output is not None:
        output.extend(result.stdout.splitlines())
    return "remote" if away else "local"


def scheme_schema(args, env, root, index):
    test = "schemas::deployment::scheme_schema_deployment"
    publish_away = bool(index % 2) and not args.local_only
    consume_away = not publish_away and not args.local_only
    producer = invoke(args, env, {}, {"PARROT_SCHEMA_ROLE": "publish"}, test, publish_away)
    check_result(producer, "SCHEMA_PUBLISHED")
    lines = producer.stdout.splitlines()
    payload, = [v.removeprefix("SCHEMA_BYTES ") for v in lines if v.startswith("SCHEMA_BYTES ")]
    pin, = [v.removeprefix("SCHEMA_PIN ") for v in lines if v.startswith("SCHEMA_PIN ")]
    digest = hashlib.sha256(bytes(json.loads(payload))).digest()
    if digest != bytes(json.loads(pin)):
        raise RuntimeError("producer published an inconsistent schema digest")
    settings = {"PARROT_SCHEMA_ROLE": "consume", "PARROT_SCHEMA_BYTES": payload,
                "PARROT_SCHEMA_PIN": pin}
    consumer = invoke(args, env, {}, settings, test, consume_away)
    check_result(consumer, "SCHEMA_VALIDATED")
    return dict(publisher="remote" if publish_away else "local",
                consumer="remote" if consume_away else "local", schema_sha256=digest.hex())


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


def scheme_grant(args, env, root, index):
    case = GRANT_CASES[index % len(GRANT_CASES)]
    owner_remote = not args.local_only and (index // len(GRANT_CASES)) % 2 == 1
    other_remote = not args.local_only and not owner_remote
    config = {**env, "PARROT_SCHEME_DURABLE_CHILD": str(root / "store")}
    cmd = [args.exe, "--exact", SERVICE, "--nocapture"]

    def execute(addr, role, away):
        return run(args, env, addr, ENDPOINT, {ROLE: role, "PARROT_SCHEME_GRANT_CASE": case},
                   GRANT_TEST, f"GRANT_FINISHED {case} {role}", away)

    with service(cmd, config, root / "before.log", "SERVICE_READY") as address:
        with ThreadPoolExecutor(max_workers=2) as pool:
            peer = pool.submit(execute, address, "peer", other_remote)
            owner = execute(address, "owner", owner_remote)
            resolver = peer.result()
    with service(cmd, config, root / "after.log", "SERVICE_READY") as address:
        verifier = execute(address, "verify", other_remote)
    return dict(scenario=case, owner=owner, resolver=resolver, after_restart=verifier)


def scheme_step(args, env, root, index):
    test = "control::step::scheme_step_control_requires_the_inspected_revision_and_grant"
    config = {**env, "PARROT_SCHEME_DURABLE_CHILD": str(root / "store")}
    cmd = [args.exe, "--exact", SERVICE, "--nocapture"]
    roles = {}
    settings = {}
    for n, role in enumerate(("start", "resolve", "replay", "verify")):
        away = not args.local_only and (index + n) % 2 == 1
        output = []
        with service(cmd, config, root / f"{role}.log", "SERVICE_READY") as address:
            roles[role] = run(args, env, address, ENDPOINT,
                              {**settings, "PARROT_SCHEME_STEP_ROLE": role}, test,
                              "STEP " + role, away, output=output)
        if role == "start":
            snapshot, = [s.removeprefix("SNAPSHOT ") for s in output if s.startswith("SNAPSHOT ")]
            settings["PARROT_SCHEME_STEP_SNAPSHOT"] = snapshot
    return dict(roles=roles, receipt="waiting", status="completed", result="1/3")


def scheme_dispatch(args, env, root, index, backend=None, interrupt=None):
    isolated = args.case == "scheme-partition"
    cases = PARTITION_CASES if isolated or interrupt else SETTLEMENT_CASES if backend else DISPATCH_CASES
    fault = cases[index % len(cases)]
    group = index // len(cases)
    order = 1 + group % 2 if isolated or backend else group % 3
    first_remote = order == 2 and not args.local_only
    sites = {"a": first_remote, "b": not first_remote} if not args.local_only else {"a": False, "b": False}
    config = {DEADLINE: str(time.time_ns() // 1_000_000 + 60_000), FAULT: fault}
    target, _, boundary = fault.partition("-")
    crash = not isolated and not interrupt and fault in PARTITION_CASES
    if interrupt:
        config["PARROT_SCHEME_PG_COMMIT"] = "1"
    status = {"before": 87, "after": 88}[boundary] if crash else None
    if order:
        config["PARROT_SCHEME_DISPATCH_ORDERED"] = "1"
    cmd = [args.exe, "--exact", SERVICE, "--nocapture"]

    @contextmanager
    def both(phase):
        if backend:
            with backend(phase) as pair:
                yield pair
            return

        def start(name):
            settings = {**env, "PARROT_SCHEME_DURABLE_CHILD": str(root / name)}
            inject = crash and target == name and phase == "race"
            if inject:
                settings["PARROT_SCHEME_SERVICE_CRASH_AT"] = fault
            return service(cmd, settings, root / f"{name}-{phase}.log", "SERVICE_READY",
                           expected_exit=status if inject else None)
        with start("journal") as journal, start("business") as business:
            yield {ENDPOINT: journal, LEDGER: business}

    def compete(role):
        route = claimant_route if role == "a" else endpoints
        result = invoke(args, env, route, {**config, ROLE: role}, DISPATCH, sites[role])
        lines = result.stdout.splitlines()
        if fault == "exit" and result.returncode == 86 and lines.count(f"DISPATCH_EXIT {role}") == 1:
            return True
        check_result(result, f"DISPATCH_FINISHED {role}")
        won = lines.count(f"DISPATCH_WIN {role}")
        lost = lines.count(f"DISPATCH_LOST {role}")
        if interrupt:
            markers = [line for line in lines if line.startswith("DISPATCH_COMMIT_UNKNOWN ")]
            expected = "0" if target == "business" else "1"
            if markers != ([f"DISPATCH_COMMIT_UNKNOWN {expected}"] if won else []):
                raise RuntimeError(f"missing PostgreSQL Unknown outcome: {result.stdout}")
        if won + lost != 1 or (fault == "exit" and won):
            raise RuntimeError(f"unexpected claim result: {result.stdout}")
        return bool(won)

    def verify(route, role, away):
        result = invoke(args, env, route, {**config, ROLE: role}, DISPATCH, away)
        check_result(result, f"DISPATCH_FINISHED {role}")
        marker = "DISPATCH_PENDING 0" if pending else f"DISPATCH_RECOVERED {winner} 1 2/3"
        if result.stdout.splitlines().count(marker) != 1:
            raise RuntimeError(f"wrong ledger or replay: {result.stdout}")

    pending = fault in ("claim-ack", "business-before")
    with both("race") as endpoints, ExitStack() as stack:
        claimant_route = endpoints.copy()
        if isolated:
            key = LEDGER if target == "business" else ENDPOINT
            link, claimant_route[key] = stack.enter_context(partition(endpoints[key], fault))
        check_result(invoke(args, env, endpoints, {**config, ROLE: "init"}, DISPATCH, first_remote),
                     "DISPATCH_FINISHED init")
        with ThreadPoolExecutor(max_workers=2) as pool:
            tasks = [pool.submit(compete, role) for role in sites]
            if interrupt:
                interrupt()
            wins = [task.result() for task in tasks]
        if sum(wins) != 1:
            raise RuntimeError(f"expected one successful claim, got {wins}")
        winner = "a" if wins[0] else "b"
        if order and winner != "a":
            raise RuntimeError("late worker unexpectedly won the claim")
        recovery = sites["b" if winner == "a" else "a"]
        if crash or isolated:
            probe = invoke(args, env, claimant_route, {**config, ROLE: "offline"}, DISPATCH,
                           first_remote if isolated else recovery)
            check_result(probe, "DISPATCH_FINISHED offline")
            if probe.stdout.splitlines().count(f"DISPATCH_OFFLINE {fault}") != 1:
                raise RuntimeError(f"missing offline evidence: {probe.stdout}")
        if isolated:
            verify(endpoints, "recover", recovery)
            link.heal()
            verify(claimant_route, "rejoin", first_remote)
    if not isolated:
        with both("restart") as endpoints:
            verify(endpoints, "recover", recovery)
    extra = dict(denied=link.denied, reconnected=link.reconnected, conflicts=link.conflicts,
                 request_id=link.request_id) if isolated else {}
    return dict(fault=fault, ordered=bool(order), claimant="remote" if sites[winner] else "local",
                recovery="remote" if recovery else "local", effects=0 if pending else 1,
                result="Pending" if pending else "2/3", version=1 if pending else 2,
                service_exit=status, offline_checked=crash or isolated, **extra)


def temporal(args, env, root, index):
    cmd = [args.server, str(root / "store"), "127.0.0.1:0",
           "company-orchestration-fixture", "runtime-a", "tenant-a", ""]
    roles = {}
    for n, role in enumerate(("apply", "recover")):
        with service(cmd, env, root / f"{role}.log", "READY") as endpoint:
            roles[role] = run(
                args, env, endpoint, "PARROT_TEMPORAL_ENDPOINT", {"PARROT_TEMPORAL_ROLE": role},
                "tests::temporal_handoff_after_lost_commit_ack",
                "TEMPORAL_FINISHED " + role, (index + n) % 2 == 0)
    return dict(roles=roles, first_unknown=True, sequence=2, count=2, writers=2, winners=1)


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


def actor(args, env, root, index):
    ledger = root / "operation-ledger"
    config = {**env, "PARROT_ACTOR_HANDOFF": "1", "PARROT_ACTOR_FEDERATION_CHILD": "1",
              "PARROT_ACTOR_FEDERATION_READY": str(root / "ready"),
              "PARROT_ACTOR_FEDERATION_LEDGER": str(ledger)}
    cmd = [args.exe, "--exact", "tests::actor_federation_child", "--nocapture"]
    origin = index % 2 == 0
    roles = {}

    def execute(address, role, away, extra=None, **settings):
        lines = []
        roles[role] = run(args, env, address, "PARROT_ACTOR_ENDPOINT",
                          {"PARROT_ACTOR_HANDOFF_ROLE": role, **settings},
                          "tests::durable_replay_child", "ACTOR_FINISHED " + role,
                          away, extra, lines)
        return lines

    def journal(log):
        address, = re.findall(r"^JOURNAL_READY (127\.0\.0\.1:[0-9]+)$", log.read_text(), re.M)
        return address

    crash = {**config, "PARROT_ACTOR_DROP_RECEIPT": "1"}
    with service(cmd, crash, root / "crash.log", "ACTOR_READY", expected_exit=71) as address:
        execute(address, "interrupt", origin)
    if ledger.read_text().splitlines() != ["stable-run:stable-step"]:
        raise RuntimeError("missing durable effect after lost receipt")
    with service(cmd, config, root / "live.log", "ACTOR_READY") as address:
        execute(address, "receipt", not origin)
        lines = execute(address, "stream", origin,
                        {"PARROT_ACTOR_JOURNAL": journal(root / "live.log")})
        invocation, = [line.split(" ", 1)[1] for line in lines if line.startswith("INVOCATION ")]
    with service(cmd, config, root / "restart.log", "ACTOR_READY"):
        execute(journal(root / "restart.log"), "recover", not origin,
                PARROT_ACTOR_INVOCATION=invocation)
    if ledger.read_text().splitlines() != ["stable-run:stable-step"]:
        raise RuntimeError("operation id replay caused additional effects")
    return dict(roles=roles, crash_exit=71, ledger_entries=1, replayed_sequences=[1])


def actor_receipt(args, env, root, index, *, backend=None, local_only=False):
    """Restart the journal between actor death and offline settlement."""
    case = ACTOR_CASES[(index // 2) % len(ACTOR_CASES)]
    origin = index % 2 == 0
    cmd = [args.exe, "--exact", "tests::actor_federation_child", "--nocapture"]
    def journal(stage):
        if backend is not None:
            return backend(stage)
        store = {**env, "PARROT_ACTOR_STORE_ROOT": str(root / "journal")}
        return service(cmd, store, root / f"{stage}.log", "STORE_READY")

    ledger = root / "operation-ledger"
    roles = {}

    def execute(action, address, away, extra=None, **settings):
        lines = []
        role = "business-" + action
        roles[action] = run(args, env, address, "PARROT_ACTOR_STORE",
                            {"PARROT_ACTOR_HANDOFF_ROLE": role,
                             "PARROT_ACTOR_BUSINESS_RUN": case, **settings},
                            "tests::durable_replay_child", "ACTOR_FINISHED " + role,
                            away and not local_only, extra, lines)
        return lines

    exit_code = {"lost-reply": 72, "tell-timeout": 74}.get(case, 73)
    with journal("store") as address:
        target = {**env, "PARROT_ACTOR_STORE": address,
                  "PARROT_ACTOR_FEDERATION_READY": str(root / "ready"),
                  "PARROT_ACTOR_FEDERATION_LEDGER": str(ledger)}
        with service(cmd, target, root / "actor.log", "ACTOR_READY", exit_code) as actor_address:
            lines = execute("dispatch", address, origin, {"PARROT_ACTOR_ENDPOINT": actor_address})
            stale, = [int(s.split()[1]) for s in lines if s.startswith("STALE_VERSION ")]
        if case == "tell-timeout":
            operation, = [s.split(" ", 1)[1] for s in lines if s.startswith("TIMED_OUT ")]
            if (not operation.startswith(case + ":")
                    or ledger.with_suffix(".cancelled").read_text() != operation):
                raise RuntimeError("timeout and remote cancellation identities differ")

    # Only synthetic test receipts enter this isolated worker. No actor endpoint
    # is available to recovery or verification, even on the dispatch host.
    path, = [*root.glob("actor-tell-v1-*"), *root.glob("*.receipt")]
    raw = path.read_bytes()
    proof = json.loads(raw)
    if case in ACTOR_TELLS:
        proof = [path.name, proof]
    if case == "partial-success":
        with journal("restart") as address:
            lines = execute("fail-delivery", address, origin,
                            PARROT_ACTOR_BUSINESS_PROOF=json.dumps(proof))
            if lines.count("UNACKNOWLEDGED 1") != 1:
                raise RuntimeError("failed sink did not preserve the unacknowledged tail")
    with journal("retry" if case == "partial-success" else "restart") as address:
        execute("recover", address, not origin, PARROT_ACTOR_BUSINESS_PROOF=json.dumps(proof))
    with journal("verify") as address:
        lines = execute("verify", address, origin, PARROT_ACTOR_STALE_VERSION=str(stale))
        final, = [int(s.split()[1]) for s in lines if s.startswith("FINAL_VERSION ")]
    if final <= stale or path.read_bytes() != raw:
        raise RuntimeError("checkpoint did not advance or the business ledger changed")
    return dict(run=case, roles=roles, crash_exit=exit_code, stale_version=stale,
                final_version=final, ledger_sha256=hashlib.sha256(raw).hexdigest())


def fsm(args, env, root, index):
    temporal_case = args.case == "fsm-temporal"
    committed = index % 4 < 2
    if temporal_case:
        fault, code = ("after-fire", 74) if committed else ("before-fire", 73)
    else:
        fault, code = ("after-commit", 72) if committed else ("before-compute", 71)
    origin = index % 2 == 0
    target = root / "parrot-fsm-process-target"
    config = {**env, "PARROT_FSM_PROCESS_LEDGER": str(root / "fsm-ledger"),
              "PARROT_FSM_PROCESS_STATE_ROOT": str(root / "state"),
              "PARROT_FSM_PROCESS_CERT": str(target.with_suffix(".cert.pem")),
              "PARROT_FSM_PROCESS_KEY": str(target.with_suffix(".key.pem")),
              "PARROT_FSM_PROCESS_CA": str(root / "ca.pem"),
              "PARROT_FSM_PROCESS_READY": str(root / "ready")}
    case = "tests::fsm_process_child"
    cmd = [args.exe, "--exact", case, "--nocapture"]
    ledger = [args.server, str(root / "client"), "127.0.0.1:0", "fixture", "fsm", "tenant-a", ""]
    roles = {}
    codecs = {}

    def execute(address, store, role, away):
        settings = {"PARROT_FSM_HANDOFF_ROLE": role, "PARROT_FSM_TLS_DIR": str(root)}
        output = []
        if temporal_case:
            codec = "datum" if (role == "dispatch") == committed else "json"
            settings["PARROT_FSM_TEMPORAL_CODEC"] = codec
            codecs[role] = codec
        roles[role] = run(args, env, address, "PARROT_FSM_ENDPOINT", settings, case,
                          "FSM_FINISHED " + role, away, {"PARROT_FSM_LEDGER": store}, output)
        if temporal_case and output.count(f"TEMPORAL_FINISHED {role} {codec}") != 1:
            raise RuntimeError(f"missing temporal confirmation for {role}")

    crash = {**config, "PARROT_FSM_CRASH": fault, "PARROT_FSM_NEW_CA": str(root)}
    with service(ledger, env, root / "ledger.log", "READY") as store:
        with service(cmd, crash, root / "crash.log", "FSM_READY", expected_exit=code) as address:
            execute(address, store, "dispatch", origin)
    # The reference service uses a 60 s idempotency lease. Keep real clocks.
    time.sleep(61)
    with service(ledger, env, root / "recovered.log", "READY") as store:
        with service(cmd, config, root / "target.log", "FSM_READY") as address:
            execute(address, store, fault, not origin)
    calls = (root / "fsm-ledger.calls").read_text().splitlines()
    expected = ["fire"] if temporal_case else ["dispatch", "entered", "lookup"]
    if calls != expected:
        raise RuntimeError(f"unexpected FSM calls {calls}")
    return dict(roles=roles, fault=fault, exit=code, calls=calls,
                result="committed" if committed else "Unknown",
                **({"codecs": codecs} if temporal_case else {}))


def mcp(args, env, root, index):
    case = "recovery::json_rpc_restart_queries_status_then_replays_offline"
    cmd = [args.exe, "--exact", case, "--nocapture"]
    ledger = [args.server, str(root / "store"), "127.0.0.1:0", "decision", "test", "tenant-a", ""]
    origin = index % 2 == 0
    roles = {}
    log = root / "rpc.log"

    def execute(phase, away, rpc=None):
        with service(ledger, env, root / f"{phase}.log", "READY") as store:
            extra = {"PARROT_MCP_FACT_TEST_ENDPOINT": rpc} if rpc else None
            roles[phase] = run(args, env, store, "PARROT_MCP_JOURNAL",
                               {"PARROT_MCP_FACT_TEST_PHASE": phase}, case,
                               "FINISHED " + phase, away, extra)

    with service(cmd, {**env, "PARROT_MCP_HANDOFF_SERVER": "1"}, log,
                 "RPC_READY", expected_exit=0) as rpc:
        execute("initial", origin, rpc)
        execute("recover", not origin, rpc)
    if log.read_text().splitlines().count("RPC_VERIFIED customer_profile profile_status") != 1:
        raise RuntimeError(log.read_text())
    execute("offline", origin)
    return dict(roles=roles, calls=["customer_profile", "profile_status"], version="profile-v3")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=["scheme", "scheme-schema", "scheme-step", "scheme-grant", "scheme-dispatch", "scheme-partition", "audit", "temporal", "actor", "actor-receipt", "fsm", "fsm-temporal", "mcp"], default="scheme")
    parser.add_argument("--local-only", action="store_true", help="run Scheme schema, partition, grant or step checks locally")
    parser.add_argument("--host")
    parser.add_argument("--port", type=int, default=22)
    parser.add_argument("--remote-bin")
    parser.add_argument("--local-bin", type=Path, help="prebuilt test executable for this case")
    parser.add_argument("--service-bin", type=Path, help="prebuilt durable_service for audit, temporal, FSM or MCP")
    parser.add_argument("--image")
    parser.add_argument("--cycles", type=int)
    args = parser.parse_args()
    if args.cycles is None:
        args.cycles = {"actor-receipt": 2 * len(ACTOR_CASES),
                       "scheme-grant": (1 if args.local_only else 2) * len(GRANT_CASES),
                       "scheme-partition": (1 if args.local_only else 2) * len(PARTITION_CASES),
                       "scheme-dispatch": 3 * len(DISPATCH_CASES)}.get(args.case, 4)
    env = {k: v for k, v in os.environ.items() if not k.startswith("PARROT_")}
    if args.local_only:
        loopback = {"scheme-schema": scheme_schema, "scheme-step": scheme_step,
                    "scheme-grant": scheme_grant, "scheme-partition": scheme_dispatch}
        if (args.case not in loopback or args.cycles < 1 or args.host
                or args.image or args.remote_bin or args.service_bin):
            parser.error("local mode requires Scheme schema, partition, grant or step tests without SSH options")
        args.exe = args.local_bin or build(SCHEME, "--lib")
        for i in range(args.cycles):
            with tempfile.TemporaryDirectory(prefix="parrot-loopback-") as tmp:
                result = loopback[args.case](args, env, Path(tmp), i)
                print(json.dumps(dict(cycle=i+1, loopback=True, **result)), flush=True)
        return
    if (args.cycles < 1 or not args.host or not args.image or not args.remote_bin
            or not args.remote_bin.startswith("/") or "," in args.remote_bin):
        parser.error("need a positive cycle count and absolute remote executable path")
    args.uid = remote(args, "id", "-u")
    args.digest = remote(args, "sha256sum", args.remote_bin).split()[0]
    args.image = remote(args, "docker", "image", "inspect", "--format", "{{.Id}}", args.image)
    cycle, manifest = {"scheme": (scheme, SCHEME), "audit": (audit, AUDIT),
                       "scheme-schema": (scheme_schema, SCHEME),
                       "scheme-grant": (scheme_grant, SCHEME),
                       "scheme-step": (scheme_step, SCHEME),
                       "scheme-dispatch": (scheme_dispatch, SCHEME),
                       "scheme-partition": (scheme_dispatch, SCHEME),
                       "temporal": (temporal, AUDIT),
                       "actor": (actor, ACTOR), "actor-receipt": (actor_receipt, ACTOR),
                       "fsm": (fsm, FSM), "fsm-temporal": (fsm, FSM), "mcp": (mcp, MCP)}[args.case]
    if args.case in ("audit", "temporal", "fsm", "fsm-temporal", "mcp"):
        contract = None
        if args.service_bin is None or (manifest == AUDIT and not args.local_bin):
            contract = build(AUDIT, "--test", "contract")
        args.server = args.service_bin or contract.parents[1] / "durable_service"
    elif args.service_bin:
        parser.error("--service-bin applies only to audit, temporal, FSM or MCP")
    args.exe = args.local_bin or (contract if manifest == AUDIT else build(manifest, "--lib"))
    print(json.dumps(dict(case=args.case, local=os.uname().sysname, local_arch=os.uname().machine,
                          remote=remote(args, "uname", "-sm"), image=args.image,
                          server_binary=hashlib.sha256(getattr(args, "server", args.exe).read_bytes()).hexdigest(),
                          local_binary=hashlib.sha256(args.exe.read_bytes()).hexdigest(),
                          remote_binary=args.digest)), flush=True)
    for i in range(args.cycles):
        with tempfile.TemporaryDirectory(prefix="parrot-handoff-") as tmp:
            print(json.dumps(dict(cycle=i+1, **cycle(args, env, Path(tmp), i))), flush=True)


if __name__ == "__main__":
    main()
