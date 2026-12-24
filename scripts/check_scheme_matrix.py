#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Run every Scheme adapter test binary, binding exact case names to both source revisions."""
import argparse
import json
import os
from pathlib import Path
import platform
import re
import subprocess

from check_scheme_consumer import ROOT, BRIDGE
from release_registry import digest
from scheme_inventory import REQUIRED, check_names

VM = ROOT.parent / "parrot-scheme-rust"


def run(cwd, *args):
    return subprocess.check_output(args, cwd=cwd, text=True).strip()


def snapshot():
    data = {}
    for label, root in (("source", ROOT), ("vm", VM)):
        if run(root, "git", "status", "--porcelain", "--ignore-submodules=all"):
            raise ValueError(f"dirty checkout: {label}")
        data[label] = run(root, "git", "rev-parse", "HEAD")
    if os.environ.get("PARROT_SCHEME_REVISION", data["vm"]) != data["vm"]:
        raise ValueError("wrong Scheme checkout")
    data["bridge_lock"] = digest(BRIDGE / "Cargo.lock")
    data["vm_lock"] = digest(VM / "Cargo.lock")
    return data


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile", required=True, choices=["debug", "release"])
    parser.add_argument("--features", required=True, choices=["default", "legacy"])
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    output = args.output.resolve()
    if output.exists() or any(output.is_relative_to(base) for base in (ROOT, VM)):
        parser.error("use a new external report")
    inputs = snapshot()
    cmd = ["cargo", "test", "--tests", "--locked", "--no-run",
           "--message-format=json-render-diagnostics"]
    if args.profile == "release":
        cmd.append("--release")
    if args.features == "legacy":
        cmd.extend(["--features", "parrot-actor/parrot_envelope_legacy"])
    artifacts = [json.loads(line) for line in run(BRIDGE, *cmd).splitlines()]
    actor, = [a for a in artifacts if a.get("target", {}).get("name") == "parrot"
              and a["reason"] == "compiler-artifact" and "lib" in a["target"]["kind"]]
    if (("parrot_envelope_legacy" in actor["features"]) != (args.features == "legacy")
            or "actor-macros" not in actor["features"]):
        raise ValueError("compiled actor features differ from requested matrix cell")
    results = []
    names = []
    for artifact in artifacts:
        if not artifact.get("executable") or not artifact["profile"]["test"]:
            continue
        exe = Path(artifact["executable"])
        sha = digest(exe)
        log = subprocess.check_output([exe, "--test-threads=2", "--color=never", "--format=pretty"],
                                      cwd=BRIDGE, text=True, timeout=180)
        print(log, flush=True)
        cases = re.findall(r"^test (\S+) \.\.\. ok$", log, re.M)
        summary = re.findall(r"^test result: ok\. (\d+) passed; 0 failed; 0 ignored; 0 measured; "
                             r"0 filtered out;", log, re.M)
        target = artifact["target"]
        empty_host_harness = target["name"] == "parrot-scheme-host"
        if (summary != [str(len(cases))] or digest(exe) != sha or
                (not cases and "lib" not in target["kind"] and not empty_host_harness)):
            raise ValueError(f"incomplete test program: {exe.name}")
        names.extend(cases)
        results.append(dict(binary=exe.name, sha256=sha, tests=sorted(cases)))
    check_names(names)
    if snapshot() != inputs:
        raise ValueError("sources changed during test")
    report = dict(**inputs, command=cmd, rust=run(ROOT, "rustc", "-Vv"),
                  platform=platform.system(), arch=platform.machine(), profile=args.profile,
                  features=args.features, actor=actor["features"], results=results, passed=True)
    with output.open("x") as stream:
        json.dump(report, stream, sort_keys=True, indent=2)
    print("FLOW_SCHEME_MATRIX", digest(output), json.dumps(report))


if __name__ == "__main__":
    main()
