"""Bridge one isolated container's loopback test client to its private SSH socket."""
import asyncio
import hashlib
import os
from pathlib import Path
import sys


async def pump(reader, writer):
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
        writer.write_eof()
    except ConnectionError:
        writer.close()


async def forward(reader, writer):
    try:
        upstream, tunnel = await asyncio.open_unix_connection("/link/service")
        try:
            await asyncio.gather(pump(reader, tunnel), pump(upstream, writer))
        finally:
            tunnel.close()
    finally:
        writer.close()


async def run(digest, variable, *args):
    if hashlib.sha256(Path("/worker").read_bytes()).hexdigest() != digest:
        raise RuntimeError("remote executable changed during the test")
    async with await asyncio.start_server(forward, "127.0.0.1", 0) as server:
        endpoint = "127.0.0.1:" + str(server.sockets[0].getsockname()[1])
        child = await asyncio.create_subprocess_exec(
            "/worker", *args, env={**os.environ, variable: endpoint})
        try:
            return await asyncio.wait_for(child.wait(), timeout=25)
        finally:
            if child.returncode is None:
                child.kill()
                await child.wait()


if __name__ == "__main__":
    sys.exit(asyncio.run(run(*sys.argv[1:])))
