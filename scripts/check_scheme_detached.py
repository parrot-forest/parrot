#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Run the original actor contract with neither VM nor adapter available."""
import argparse
import json
import os
from pathlib import Path
import shutil
import tomllib

from check_legacy_upgrade import CONTRACT, verify
from check_actor_coexistence import FIXTURE, NAMES
from check_scheme_bundle import ROOT, run, digest


def exercise(bundle, work):
    report = json.loads((bundle / "bundle.json").read_text())
    work.mkdir()
    vendor = work / "vendor"
    vendor.mkdir()
    for item in (bundle / "vendor").iterdir():
        if "scheme" not in item.name.lower():
            shutil.copytree(item, vendor / item.name)
    user = work / "user"
    (user / "tests").mkdir(parents=True)
    shutil.copytree(bundle / "user/.cargo", user / ".cargo")
    old = user / "tests/contracts.rs"
    shutil.copyfile(FIXTURE, old)
    if digest(old) != CONTRACT:
        raise ValueError("legacy consumer changed")
    (user / "Cargo.toml").write_text("""[workspace]
[package]
name="existing-user"
version="0.0.0"
edition="2024"
[dependencies]
parrot-actor="=0.1.0"
parrot-api="=0.1.0"
tokio={version="1",features=["macros","rt-multi-thread","sync","time"]}
""")
    env = dict(os.environ, CARGO_HOME=str(work / "empty"), CARGO_NET_OFFLINE="true",
               CARGO_TARGET_DIR=str(work / "target"))
    run("cargo", "generate-lockfile", "--offline", cwd=user, env=env)
    lock = user / "Cargo.lock"
    packages = tomllib.loads(lock.read_text())["package"]
    for pkg in packages:
        name = pkg["name"]
        if "scheme" in name.lower():
            raise ValueError(name)
        if name.startswith("parrot-") and report["archives"][name]["sha256"] != pkg["checksum"]:
            raise ValueError("wrong archive " + name)
    for profile in ["", "parrot-actor/actor-macros,parrot-actor/parrot_envelope_legacy", ""]:
        features = ["--features", profile] if profile else []
        log = run("cargo", "test", "--frozen", "--test", "contracts", *features, cwd=user, env=env)
        tests = verify(log, 4, NAMES)
        print(log, flush=True)
        print("FLOW_DETACHED", json.dumps(dict(features=features, tests=tests, lock=digest(lock),
              source=digest(old), packages=len(packages), vm_packages=0, manifest=digest(bundle / "bundle.json"))))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("bundle", type=Path)
    parser.add_argument("work", type=Path)
    args = parser.parse_args()
    if args.work.resolve().is_relative_to(ROOT):
        parser.error("use a new external folder")
    exercise(args.bundle.resolve(), args.work.resolve())
