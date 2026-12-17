#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Run the historical Wire codec over TCP against the current managed transport."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import tomllib

ROOT = Path(__file__).resolve().parents[1]
REVISION = "f2815f959ed0331ccb44b2fc1e28fc2161d0f32b"
PINS = {
    "crates/parrot-remote/src/frame.rs": "a32b1da0d1a3eae612d8aa362da4ab446aad950b14773c8444cf354a36013bda",
    "crates/parrot-remote/src/error.rs": "db5565de3c419b56571c08ddfe6b16552ab31a5554b1536cf5f12f0021e1cba7",
    "crates/parrot-remote/src/handshake.rs": "8e7aa788dfc90383aedb127d0c1be3544e78098d0cbdcf17923cae23e254f0c5",
    "crates/parrot-api/src/errors.rs": "0f563ddf8b84bcef82c80b6f00551c4ca8e8d72b965ea3146d3e5f2d4e3b3d6f"
}
CASE = "historical_wire_tcp_in_both_directions"


def snapshot(folder, history=None):
    folder.mkdir()
    for path, expected in PINS.items():
        name = Path(path).name
        source = (subprocess.check_output(["git", "show", f"{REVISION}:{path}"], cwd=ROOT)
                  if history is None else (history / name).read_bytes())
        if hashlib.sha256(source).hexdigest() != expected:
            raise ValueError(f"historical input mismatch: {name}")
        (folder / name).write_bytes(source)


def packages(lock):
    return {(p["name"], p["version"], p["source"], p["checksum"])
            for p in tomllib.loads(lock.read_text())["package"] if "source" in p}


def verify(work, history, release):
    src = work / "src"
    snapshot(src, history)
    shutil.copyfile(ROOT / "scripts/fixtures/historical_wire_peer.rs", src / "main.rs")
    (work / "Cargo.toml").write_text("""[package]
name = "wire-history"
version = "0.0.0"
edition = "2021"
publish = false
license = "AGPL-3.0-only"

[workspace]

[dependencies]
anyhow = "1"
bytes = "1"
thiserror = "2"
""")
    lock = work / "Cargo.lock"
    shutil.copyfile(ROOT / "Cargo.lock", lock)
    env = dict(os.environ, CARGO_TARGET_DIR=str(work / "target"))
    env.pop("CARGO_BUILD_BUILD_DIR", None)
    # Prune the workspace lock for this standalone peer. Disallow any new
    # dependency, version, registry or checksum before executing build scripts.
    subprocess.run(["cargo", "metadata", "--offline", "--format-version", "1"],
                   cwd=work, env=env, check=True, stdout=subprocess.DEVNULL)
    if not packages(lock) <= packages(ROOT / "Cargo.lock"):
        raise ValueError("unexpected dependency in historical peer")
    profile = ["--release"] if release else []
    subprocess.run(["cargo", "build", "--frozen", *profile], cwd=work, env=env, check=True)
    peer = work / "target" / ("release" if release else "debug") / "wire-history"
    print(json.dumps(dict(commit=REVISION, release=release,
                          peer=hashlib.sha256(peer.read_bytes()).hexdigest(),
                          lock=hashlib.sha256(lock.read_bytes()).hexdigest())), flush=True)
    result = subprocess.run(["cargo", "test", "--locked", "-p", "parrot-remote", *profile,
                             "--test", "historical_wire", "--", "--ignored", "--exact", CASE,
                             "--show-output"], cwd=ROOT, stdout=subprocess.PIPE,
                            env=dict(os.environ, PARROT_HISTORICAL_WIRE_PEER=str(peer)))
    if result.returncode:
        sys.stdout.buffer.write(result.stdout)
        result.check_returncode()
    subprocess.run([sys.executable, ROOT / "scripts/require_libtest_cases.py",
                    "--exact", "--unfiltered", CASE], input=result.stdout, check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--export", type=Path)
    group.add_argument("--history", type=Path)
    parser.add_argument("--release", action="store_true")
    args = parser.parse_args()
    if args.export:
        snapshot(args.export)
    else:
        with tempfile.TemporaryDirectory(prefix="parrot-wire-") as directory:
            verify(Path(directory), args.history, args.release)
