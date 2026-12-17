# SPDX-License-Identifier: AGPL-3.0-only
"""Bounded Linux process-loss and resource checks, separate from the long soak."""
import argparse
import asyncio
from contextlib import AsyncExitStack
import hashlib
from itertools import combinations
import json
from pathlib import Path
import secrets
import signal
import ssl
import time

from full_cluster import create_ca, launch_node, profile, ready, run_isolated
from hub_mesh import KvConnection, verify_writes, wait_pairs
from soak import check_growth, sample


HUBS = [f"fold-c{i}-n0" for i in range(3)]
WORKERS = [f"fold-c{i}-n1" for i in range(3)]
VICTIM = WORKERS[-1]
PAIRS = {tuple(sorted(pair)) for pair in [*combinations(HUBS, 2), *zip(HUBS, WORKERS)]}


async def exercise(binaries, root, processes, endpoints, log):
    tls = ssl.create_default_context(cafile=root / "ca.pem")
    tls.load_cert_chain(root / "fold-probe/cert.pem", root / "fold-probe/key.pem")

    async def connect(name, stack):
        port = int(endpoints[name].rsplit(":", 1)[1])
        return await KvConnection.connect(name, port, tls, stack)

    async def check_paths(generation):
        await wait_pairs(processes, PAIRS)
        async with AsyncExitStack() as stack:
            clients = {n: await connect(n, stack) for n in HUBS + WORKERS}
            for i, worker in enumerate(WORKERS):
                marker = f"{generation}/{worker}/{secrets.token_hex(16)}"
                if not await clients[worker].kv(worker, "identity", marker, write=True):
                    raise RuntimeError("identity write failed")
                for j, hub in enumerate(HUBS):
                    if i != j:
                        while not await clients[hub].kv(worker, "identity", marker):
                            await asyncio.sleep(.05)
            for _ in range(5):
                await verify_writes(HUBS, WORKERS, clients, clients)

    async def outage():
        live = {name: proc for name, proc in processes.items() if name != VICTIM}
        await wait_pairs(live, {pair for pair in PAIRS if VICTIM not in pair})
        async with AsyncExitStack() as stack:
            for i, hub in enumerate(HUBS[:-1]):
                client = await connect(hub, stack)
                healthy = WORKERS[1-i]
                observer = await connect(healthy, stack)
                value = secrets.token_hex(16)
                if await client.kv(VICTIM, "outage", value, write=True):
                    raise RuntimeError("write to stopped process succeeded")
                if not await client.kv(healthy, "control", value, write=True):
                    raise RuntimeError("unaffected route failed")
                if not await observer.kv(healthy, "control", value):
                    raise RuntimeError("control readback failed")
        return sample(root, live)

    await asyncio.wait_for(check_paths(0), 30)
    initial = sample(root, processes)
    print(json.dumps({"baseline": initial}), file=log)
    for cycle in range(1, 9):
        old = processes[VICTIM]
        sig = signal.SIGTERM if cycle % 2 else signal.SIGKILL
        old.send_signal(sig)
        status = await asyncio.to_thread(old.wait, timeout=20)
        if status != (0 if sig == signal.SIGTERM else -signal.SIGKILL):
            raise RuntimeError(f"unexpected status {status}")
        down = await asyncio.wait_for(outage(), 35)
        directory = root / VICTIM
        (directory / "ready").unlink(missing_ok=True)
        (directory / "node.log").rename(directory / f"before-{cycle}.log")
        start = time.monotonic()
        home = HUBS[-1]
        launch_node(binaries, root, processes, VICTIM, "normal",
                    [f"{home}={endpoints[home]}"], [], worker_threads=1)
        new = processes[VICTIM]
        endpoints[VICTIM] = await asyncio.to_thread(ready, root, VICTIM, new)
        await asyncio.wait_for(check_paths(cycle), 30)
        elapsed = time.monotonic() - start
        current = sample(root, processes)
        print(json.dumps(dict(cycle=cycle, old=old.pid, new=new.pid, status=status,
                              signal=sig.name, outage=down, recovered=current,
                              recovery_and_writes_seconds=elapsed)), file=log)
        check_growth(initial, current)


def launch(binaries, root, processes, log):
    create_ca(root)
    for serial, name in enumerate(HUBS + WORKERS + ["fold-probe"], 1):
        profile(root, name, serial, name in HUBS)
    endpoints = {}
    for i, name in enumerate(HUBS + WORKERS):
        hub = name in HUBS
        peers = HUBS[:i] if hub else [HUBS[WORKERS.index(name)]]
        seeds = [f"{peer}={endpoints[peer]}" for peer in peers]
        prefixes = [f"parrot://{WORKERS[i]}/"] if hub else []
        launch_node(binaries, root, processes, name, "hub" if hub else "normal",
                    seeds, prefixes, worker_threads=1)
        endpoints[name] = ready(root, name, processes[name])
    asyncio.run(exercise(binaries, root, processes, endpoints, log))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binaries", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    with args.output.open("x", buffering=1) as output:
        binary = args.binaries.resolve() / "parrot-node"
        print(json.dumps({"node": hashlib.sha256(binary.read_bytes()).hexdigest()}), file=output)
        run_isolated(lambda b, r, p: launch(b, r, p, output), binary.parent)
        print(json.dumps({"orderly_shutdown": True}), file=output)
