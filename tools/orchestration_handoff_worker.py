"""Bridge one isolated container's loopback test client to its private SSH socket."""
import asyncio
from contextlib import AsyncExitStack
from functools import partial
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile


async def pump(reader, writer):
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
        writer.write_eof()
    except ConnectionError:
        writer.close()


async def forward(path, reader, writer):
    try:
        upstream, tunnel = await asyncio.open_unix_connection(path)
        try:
            await asyncio.gather(pump(reader, tunnel), pump(upstream, writer))
        finally:
            tunnel.close()
    finally:
        writer.close()


async def run(digest, variable, *args):
    if hashlib.sha256(Path("/worker").read_bytes()).hexdigest() != digest:
        raise RuntimeError("remote executable changed during the test")
    async with AsyncExitStack() as stack:
        env = dict(os.environ)
        if "PARROT_FSM_HANDOFF_ROLE" in env:
            root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
            generation = 1 if env["PARROT_FSM_HANDOFF_ROLE"] == "dispatch" else 2
            prefix = f"parrot-fsm-process-source-{generation}"
            material = json.load(sys.stdin)
            for name in ["ca.pem", prefix + ".cert.pem", prefix + ".key.pem"]:
                (root / name).write_text(material[name])
            env["PARROT_FSM_TLS_DIR"] = str(root)
        for name in filter(None, variable.split(",")):
            handler = partial(forward, "/link/" + name)
            server = await stack.enter_async_context(await asyncio.start_server(handler, "127.0.0.1", 0))
            env[name] = "127.0.0.1:" + str(server.sockets[0].getsockname()[1])
        child = await asyncio.create_subprocess_exec("/worker", *args, env=env)
        try:
            return await asyncio.wait_for(child.wait(), timeout=25)
        finally:
            if child.returncode is None:
                child.kill()
                await child.wait()


if __name__ == "__main__":
    sys.exit(asyncio.run(run(*sys.argv[1:])))
