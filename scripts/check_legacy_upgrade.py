#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Run unchanged legacy consumers against the published and staged registries."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import tomllib

from check_first_counter import ROOT, digest
from check_published_channels import SOURCE

INPUTS = {
    "typed": ("crates/parrot/tests/test_m4_typed.rs", "403d22d5d2477d6458485b6f72bb7e88037beb928d3c9ec06f8c962a43d266ae"),
    "local": ("crates/parrot/tests/test_derived_local_runtime.rs", "8a8a14b2bc1d6fcf45e2e1ffff0fd49fe4280c16c8aa396cf0701a8d41d682c3"),
    "consumer": ("crates/parrot-api-consumer-tests/tests/consumer.rs", "32c79cc54c4666866cd43f01aee8cd82c3b31013d4beada7fa63ac579c391401"),
}
CONTRACT = "58804f087525d09035268b15af3729b5607a5be99d46958f576e337b3c1bb30f"
COUNTS = {"typed": 6, "local": 6, "consumer": 3, "contracts": 4, "channels": 1}
BASE = """[workspace]
[package]
name = "legacy-consumer"
edition = "2024"
version = "0.1.0"

[dependencies]
tokio = {version = "1", features = ["macros", "rt-multi-thread", "time", "sync"]}
parrot-api-derive = "=0.1.0"
"""
LOCAL = """parrot-api = "=0.1.0"
parrot-actor = "=0.1.0"
parrot-flume = "=0.1.0"
actix = "0.13"
futures = "0.3"
"""
WIRE = """actor-api = {package="parrot-api", version="=0.1.0", default-features=false}
serde = {version="1", features=["derive"], optional=true}
prost = {version="0.14.4", optional=true}
[features]
remote = ["actor-api/remote", "dep:serde"]
remote-protobuf = ["remote", "actor-api/remote-protobuf", "dep:prost"]
"""


def sources(contracts):
    result = {"channels": SOURCE.encode()}
    for key, (name, checksum) in {**INPUTS, "contracts": (contracts, CONTRACT)}.items():
        raw = (ROOT / name).read_bytes()
        if hashlib.sha256(raw).hexdigest() != checksum:
            raise ValueError("legacy source changed: " + key)
        result[key] = raw
    return result


def verify(stdout, expected):
    found = sorted(re.findall(r"^test (\S+) \.\.\. ok$", stdout, re.M))
    if len(found) != len(set(found)) or len(found) != expected:
        raise ValueError(f"incorrect selection: {expected=} {found=}")
    for line in stdout.splitlines():
        if line.startswith("test result:") and "0 failed; 0 ignored; 0 measured; 0 filtered out" not in line:
            raise ValueError(line)
    return found


def exercise(folder, inputs, wire, registry, profile):
    tests = folder / "tests"
    tests.mkdir(parents=True)
    manifest = folder / "Cargo.toml"
    manifest.write_text(BASE + (WIRE if wire else LOCAL))
    env = dict(os.environ, CARGO_NET_OFFLINE="true")
    if registry:
        home = folder.parent / "cargo"
        home.mkdir(exist_ok=True)
        (home / "config.toml").write_text(
            '[source.crates-io]\nreplace-with = "candidate"\n'
            '[source.candidate]\nlocal-registry = ' + json.dumps(str(registry)) + '\n')
        env["CARGO_HOME"] = str(home)
    keys = [name for name in inputs if (name == "consumer") == wire]
    for name in keys:
        (tests / (name + ".rs")).write_bytes(inputs[name])
    command = ["cargo", "test", "--offline", "--locked", "--tests"]
    if wire:
        command.extend(["--features", "remote-protobuf"])
    elif profile:
        command.extend(["--features", profile])
    subprocess.run(["cargo", "generate-lockfile", "--offline", "--quiet"], cwd=folder, env=env, check=True)
    lock = folder / "Cargo.lock"
    checksums = {}
    for dep in tomllib.loads(lock.read_text())["package"]:
        name = dep["name"]
        if "scheme" in name:
            raise ValueError("unexpected VM in old graph")
        if name.startswith("parrot-"):
            if not dep.get("source", "").startswith("registry+"):
                raise ValueError("non-registry package " + name)
            if registry and digest(registry / f"{name}-{dep['version']}.crate") != dep["checksum"]:
                raise ValueError("archive mismatch " + name)
            checksums[name] = dep["checksum"]
    if ("parrot-api" if wire else "parrot-actor") not in checksums:
        raise ValueError("missing package")
    output = subprocess.check_output(command, cwd=folder, env=env, text=True, timeout=600)
    print(output, flush=True)
    names = verify(output, sum(COUNTS[key] for key in keys))
    return dict(manifest=digest(manifest), sources={k:digest(tests/(k+".rs")) for k in keys},
                lock=digest(lock), tests=names, archives=checksums, command=command)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("registry", type=Path)
    parser.add_argument("contracts", type=Path)
    parser.add_argument("work", type=Path)
    args = parser.parse_args()
    work = args.work.resolve()
    if work.is_relative_to(ROOT):
        parser.error("use an external work directory")
    inputs = sources(args.contracts.resolve())
    baseline = {}
    for phase, profile in [("published", ""), ("upgrade", ""), ("macros", "parrot-actor/actor-macros"),
                           ("legacy", "parrot-actor/parrot_envelope_legacy"),
                           ("unified", "parrot-actor/parrot_envelope_legacy,parrot-actor/actor-macros"),
                           ("rollback", "")]:
        with tempfile.TemporaryDirectory(prefix="legacy-",dir=work) as tmp:
            for wire in ([False] if profile else [False, True]):
                registry = None if phase == "published" else args.registry.resolve()
                data = exercise(Path(tmp)/("wire" if wire else "actor"), inputs, wire, registry, profile)
                stable = {key:data[key] for key in ("manifest", "sources", "tests")}
                if baseline.setdefault(wire, stable) != stable:
                    raise ValueError("consumer drift")
                print("FLOW_CONSUMER " + json.dumps(dict(phase=phase, **data)), flush=True)


if __name__ == "__main__":
    main()
