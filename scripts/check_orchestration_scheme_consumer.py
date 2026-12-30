#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Verify the public Scheme consumer before checking out any sibling VM."""
import argparse
import json
from pathlib import Path
import platform
import subprocess
import tomllib

from check_scheme_matrix import ROOT, BRIDGE, run
from release_orchestration import CASES, CONTROLLER_TESTS, test_names, verify_tests
from release_registry import CRATES_IO, digest

CASE = "scheme-rust"
FIXTURE = ROOT / "integration/parrot-scheme-rust-orchestration"
LOCK = FIXTURE / "Cargo.lock"
LEGACY = "parrot_envelope_legacy"


def command(profile, features):
    args = ["cargo", "test", "--locked", "--all-targets", "--no-fail-fast", "--color", "never"]
    if profile == "release":
        args.append("--release")
    if features == "legacy":
        args.extend(["--features", f"parrot/{LEGACY}"])
    return args


def check_build(artifacts, profile, features):
    def artifact(name):
        rows = [a for a in artifacts if a["reason"] == "compiler-artifact"
                and a["target"]["name"] == name]
        if len(rows) != 1:
            raise ValueError(f"expected one build of {name}, found {len(rows)}")
        return rows[0]

    vm, = [p for p in tomllib.loads(LOCK.read_text())["package"] if p["name"] == "parrot-scheme-rust"]
    if (vm.get("source") != CRATES_IO or not vm.get("checksum") or
            artifact("parrot_scheme_rust")["package_id"] !=
            f"{CRATES_IO}#parrot-scheme-rust@{vm['version']}"):
        raise ValueError("expected the locked crates.io Scheme VM")
    bridge = artifact("parrot_scheme")
    if Path(bridge["manifest_path"]).resolve() != BRIDGE / "Cargo.toml":
        raise ValueError("expected this checkout's interop/scheme")
    actor = artifact("parrot")["features"]
    if (LEGACY in actor) != (features == "legacy"):
        raise ValueError("actor features differ from matrix")
    fixture = artifact("parrot_scheme_rust_orchestration_integration")
    binary = Path(fixture["executable"])
    if (not fixture["profile"]["test"] or binary.parent.parent.name != profile
            or fixture["profile"]["debug_assertions"] != (profile == "debug")):
        raise ValueError("consumer profile differs from matrix")
    return dict(vm=vm["version"], vm_checksum=vm["checksum"], source=vm["source"],
                bridge=str(BRIDGE.relative_to(ROOT)), actor=actor,
                binary=binary.name, binary_sha256=digest(binary))


def check_output(listing, transcript):
    tests, ignored = test_names(transcript.read_text(), CASES[CASE])
    if ignored != sorted(CONTROLLER_TESTS[CASE]):
        raise ValueError("expected exactly the independent mTLS controller entry")
    record = dict(tests=tests, ignored=len(ignored), ignored_tests=ignored,
                  listing=digest(listing), transcript=digest(transcript))
    verify_tests(CASE, listing, record)
    return record


def snapshot():
    if (ROOT.parent / "parrot-scheme-rust").exists():
        raise ValueError("run in a checkout without a sibling parrot-scheme-rust")
    if run(ROOT, "git", "status", "--porcelain", "--ignore-submodules=all"):
        raise ValueError("use a clean checkout")
    return dict(commit=run(ROOT, "git", "rev-parse", "HEAD"), lock=digest(LOCK))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile", required=True, choices=["debug", "release"])
    parser.add_argument("--features", required=True, choices=["default", "legacy"])
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    output = args.output.resolve()
    if output.is_relative_to(ROOT):
        parser.error("use a fresh external directory")
    inputs = snapshot()
    output.mkdir()
    cmd = command(args.profile, args.features)
    messages = run(FIXTURE, *cmd, "--no-run", "--message-format=json-render-diagnostics")
    artifacts = [json.loads(line) for line in messages.splitlines()]
    build = check_build(artifacts, args.profile, args.features)
    listing, transcript = output / "consumer.tests", output / "consumer.log"
    with listing.open("xb") as stream:
        subprocess.run([*cmd, "--", "--list"], cwd=FIXTURE, stdout=stream, check=True)
    result = subprocess.run(cmd, cwd=FIXTURE, stdout=subprocess.PIPE, text=True, timeout=300)
    print(result.stdout, flush=True)
    result.check_returncode()
    transcript.write_text(result.stdout)
    record = check_output(listing, transcript)
    if snapshot() != inputs or check_build(artifacts, args.profile, args.features) != build:
        raise ValueError("source or test binary changed during verification")
    report = dict(**inputs, **build, **record, platform=platform.system(), arch=platform.machine(),
                  rust=run(ROOT, "rustc", "-Vv"), profile=args.profile, features=args.features,
                  command=cmd)
    (output / "consumer.json").write_text(json.dumps(report, sort_keys=True, indent=2) + "\n")
    print(f"Scheme consumer: {len(record['tests'])} passed, {record['ignored']} ignored")


if __name__ == "__main__":
    main()
