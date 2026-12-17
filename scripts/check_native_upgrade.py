#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Build a frozen native plug-in independently and exercise a real rollback."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
ABI = ROOT / "crates/parrot-abi"
REVISION = "614aec0584cad1d862411c525818ac03da29f83e"
CASE = "loader::artifact::upgrade::historical_native_upgrade_and_rollback"
PINS = {
    "benches/abi_bench.rs": "82063c0e1d40faa4257655040fcc86d8441d70e8a4fdb93d98f22fb817288829",
    "Cargo.toml": "c68c69f69e6a02b30fb70ca8fc042fb21d30f2f3538a6f778cc063e1b46e7084",
    "src/lib.rs": "6ea951b6a3dd8bc6c5030a04648f901b67eb0ce9445e3dcf58d17df229a7a160",
    "tests/fixtures/Cargo.toml": "278a66d9a7146414fdfb2189c2f6a4a1691a608adbcb4bc4a3e85ffa10c09239",
    "tests/fixtures/Cargo.lock": "41778e86b68777b1bb666d5a531478e3846e2a2cefa8e1b12e4962961a165e39",
    "tests/fixtures/hostcomp/Cargo.toml": "2c76e05d151033bdb89a94fbe19f93a03451d6614eaee7efd67ec968fe152059",
    "tests/fixtures/hostcomp/src/lib.rs": "44c2f58f540d9270af4cded26505798a0ef82ad123bdc7507b45360e1570bbcd",
    "tests/fixtures/messagingcomp/Cargo.toml": "e3aa7be28b0ff7a2be2da7ff74694368c970f201f9f8d699deddef213eda1e68",
    "tests/fixtures/messagingcomp/src/lib.rs": "7c675abddf2936bd8b1341eb7bfb1c61961d92d1ef0266bee013d3fee07f5a2f",
    "tests/fixtures/recordingcomp/Cargo.toml": "132d2db8acd64dc680c0c2efb46289d53d3d4ff43fda1a007a64a65bfeb0efc9",
    "tests/fixtures/recordingcomp/src/lib.rs": "52a978fea95e7830ff6015874474a8d01954d66c6918f20749a5cc807d6a29ca",
    "tests/fixtures/testcomp/Cargo.toml": "d1916b0d702ba82fe762a2a4ec58056d859c22bfd37069db4f64dfff3dcbae83",
    "tests/fixtures/testcomp/src/lib.rs": "df01f0e57c6a3cb62fe0ad494d24d2db601cd4b1c4b82f54eb42465ea30815a8",
    "tests/fixtures/violating/Cargo.toml": "9f036c7e66ebb90158e0c01ad97746b2ed15a5a1268459ff6ed956bd4b505f9e",
    "tests/fixtures/violating/src/lib.rs": "4ea272ea88b46129d326218d285e72fe176bf7d833194f809997c9b519a5ad6e"
}


def snapshot(destination, history=None):
    """Materialize only pinned inputs, including when running without Git."""
    destination.mkdir()
    for name, expected in PINS.items():
        data = ((history / name).read_bytes() if history is not None else
                subprocess.check_output(["git", "show", f"{REVISION}:crates/parrot-abi/{name}"],
                                        cwd=ROOT))
        if hashlib.sha256(data).hexdigest() != expected:
            raise ValueError(f"historical input mismatch: {name}")
        path = destination / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)


def build(source, target, env):
    fixture = source / "tests/fixtures"
    subprocess.run(["cargo", "build", "--release", "--locked", "--target-dir", target,
                    "-p", "parrot-abi-testcomp", "-p", "parrot-abi-violating"],
                   env=dict(env, CARGO_ENCODED_RUSTFLAGS="-C\x1fprefer-dynamic"),
                   cwd=fixture, check=True)
    return target / "release"


def verify(work, history, release):
    old = work / "old"
    snapshot(old, history)
    env = os.environ.copy()
    env.pop("CARGO_BUILD_TARGET", None)
    env.pop("CARGO_BUILD_BUILD_DIR", None)
    images = {}
    for label, source in [("old", old), ("new", ABI)]:
        directory = build(source, work / f"{label}-target", env)
        ext = "dylib" if sys.platform == "darwin" else "so"
        for crate in ["testcomp", "violating"]:
            image = directory / f"libparrot_abi_{crate}.{ext}"
            key = f"{label}_{crate}".upper()
            images[key] = hashlib.sha256(image.read_bytes()).hexdigest()
            env[f"PARROT_UPGRADE_{key}"] = str(image)
            env[f"PARROT_UPGRADE_{key}_SHA256"] = images[key]
    if len(set(images.values())) != len(images):
        raise ValueError("upgrade requires distinct plugin images")
    print(json.dumps({"commit": REVISION, "images": images, "release": release}, sort_keys=True),
          flush=True)
    command = ["cargo", "test", "--locked", "-p", "parrot-abi", "--features", "loader", "--lib"]
    if release:
        command.append("--release")
    result = subprocess.run([*command, "--", "--ignored", "--exact", CASE, "--show-output"],
                            env=env, cwd=ROOT, stdout=subprocess.PIPE)
    if result.returncode:
        sys.stdout.buffer.write(result.stdout)
        result.check_returncode()
    subprocess.run([sys.executable, ROOT / "scripts/require_libtest_cases.py", "--exact", CASE],
                   input=result.stdout, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--export", type=Path, help="export only the pinned sources and lockfile")
    group.add_argument("--history", type=Path, help="read an offline export instead of Git")
    parser.add_argument("--release", action="store_true", help="test the optimized host")
    args = parser.parse_args()
    if args.export:
        snapshot(args.export)
        return
    with tempfile.TemporaryDirectory(prefix="parrot-native-upgrade-") as directory:
        verify(Path(directory), args.history, args.release)


if __name__ == "__main__":
    main()
