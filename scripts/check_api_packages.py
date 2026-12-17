#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Build a private package registry and run all independent upgrade cases."""
import argparse
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile

from check_release_archives import ROOT, prepare_source, release_plan
from release_registry import digest, stage


def run(args, root):
    source = root / "source"
    version = prepare_source(source, dict(os.environ))
    versions = release_plan()
    if args.fetch:
        subprocess.run(["cargo", "fetch", "--locked"], cwd=source, check=True)
    target = root / "target"
    subprocess.run(["cargo", "package", "--workspace", "--locked", "--offline",
                    "--no-verify", "--target-dir", str(target)], cwd=source, check=True)
    packages = target / "package"
    hashes = {p.name:digest(p) for p in packages.glob("*.crate")}
    expected = {f"{name}-{number}.crate" for name, number in versions.items()}
    if hashes.keys() != expected:
        raise ValueError(f"package set differs: {hashes.keys() ^ expected}")
    registry = root / "registry"
    stage(registry, packages, versions, hashes, source / "Cargo.lock",
          Path(os.environ.get("CARGO_HOME", Path.home()/".cargo")) / "registry")
    cmd = [sys.executable, "-B", "scripts/check_legacy_upgrade.py", str(registry),
           str(ROOT/"scripts/fixtures/actor-compat/contracts.rs"), str(root),
           "--runtime", args.runtime]
    if args.profile == "release":
        cmd.append("--release")
    if args.fetch:
        cmd.append("--fetch-published")
    env = dict(os.environ, CARGO_TERM_COLOR="never")
    env.setdefault("CARGO_TARGET_DIR", str(root/"consumer-target"))
    output = subprocess.run(cmd, cwd=ROOT, env=env, stdout=subprocess.PIPE, text=True)
    print(output.stdout, flush=True)
    output.check_returncode()
    records = [json.loads(line.removeprefix("FLOW_CONSUMER "))
               for line in output.stdout.splitlines() if line.startswith("FLOW_CONSUMER ")]
    combos = {(row["phase"], row["feature"]) for row in records}
    required = {(phase, feature) for phase in ["published", "upgrade", "rollback"]
                for feature in ["", "remote", "remote-protobuf"]}
    required.update({("macros", "parrot-actor/actor-macros"),
                     ("legacy", "parrot-actor/parrot_envelope_legacy"),
                     ("unified", "parrot-actor/parrot_envelope_legacy,parrot-actor/actor-macros")})
    # Local actors and the API without Wire both use the empty feature set.
    if combos != required or len(records) != 15 or sum(len(r["tests"]) for r in records) != 126:
        raise ValueError(f"consumer matrix incomplete: {required ^ combos}")
    for phase in ("published", "upgrade", "rollback"):
        blank = [len(r["tests"]) for r in records if r["phase"] == phase and not r["feature"]]
        if sorted(blank) != [1,18]:
            raise ValueError(f"missing default actor or no-Wire API in {phase}")
    return dict(**version, archives=hashes, platform=platform.system(), runtime=args.runtime,
                profile=args.profile, records=records, passed=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--runtime", choices=["standard", "project"], required=True)
    parser.add_argument("--profile", choices=["debug", "release"], required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--fetch", action="store_true", help="warm release and published caches")
    args = parser.parse_args()
    output = args.output.resolve()
    if output.is_relative_to(ROOT) or output.exists():
        parser.error("choose a new report path outside the workspace")
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        report = run(args, Path(tmp))
    with output.open("x") as file:
        json.dump(report, file, sort_keys=True, indent=2)
    print("FLOW_MATRIX", report["commit"], args.runtime, args.profile, digest(output))


if __name__ == "__main__":
    main()
