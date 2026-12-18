#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Exercise two independent archive sets without changing either development tree."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import tomllib

from check_scheme_bundle import ROOT, VM, digest, run


def baseline(folder):
    for repo, ref in [(ROOT, "217c5e3a"), (VM, "06e54c87")]:
        clone = folder / repo.name
        revision = run("git", "rev-parse", ref + "^{commit}", cwd=repo)
        bundle = folder / (repo.name + ".bundle")
        run("git", "bundle", "create", str(bundle), "HEAD", cwd=repo)
        run("git", "clone", "--no-checkout", str(bundle), str(clone))
        run("git", "switch", "--detach", revision, cwd=clone)
    # Load the packaging helper against the old checkout's release and fixture inputs.
    with (ROOT / "scripts/check_scheme_bundle.py").open("rb") as script:
        subprocess.run([sys.executable, "-B", "-", str(folder / "old")],
                       stdin=script, cwd=folder / ROOT.name / "scripts", check=True)


def check_isolated_refusal(folder, locked, replacement, name, stage):
    """Keep every other dependency fixed, including the patched num-bigint."""
    if name not in ("parrot-scheme", "parrot-scheme-rust"):
        raise ValueError(name)
    lock = locked / "user/Cargo.lock"
    dep, = [p for p in tomllib.loads(lock.read_text())["package"] if p["name"] == name]
    package = f"{name}-{dep['version']}"
    original = locked / "vendor" / package
    other = replacement / "vendor" / package
    for dist, path in ((locked, original), (replacement, other)):
        record = json.loads((dist / "bundle.json").read_text())["archives"][name]
        checksum = json.loads((path / ".cargo-checksum.json").read_text())["package"]
        if (record != dict(version=dep["version"], sha256=checksum)
                or (dep["checksum"] == checksum) != (dist == locked)):
            raise ValueError(f"incorrect source or unchanged checksum for {package}")
    with tempfile.TemporaryDirectory(dir=folder) as tmp:
        root = Path(tmp)
        user = root / "user"
        shutil.copytree(locked / "user", user)
        vendor = root / "vendor"
        vendor.mkdir()
        for path in (locked / "vendor").iterdir():
            source = other if path.name == package else path
            (vendor / path.name).symlink_to(source.resolve(), target_is_directory=True)
        env = dict(os.environ, CARGO_HOME=str(root / "empty"), CARGO_TARGET_DIR=str(root / "target"),
                   CARGO_NET_OFFLINE="true", CARGO_TERM_COLOR="never")
        result = subprocess.run(["cargo", "metadata", "--format-version", "1", "--frozen"],
                                cwd=user, env=env, text=True, capture_output=True, timeout=120)
        reason = f"error: checksum for `{name} v{dep['version']}` changed between lock files"
        if (result.returncode != 101 or reason not in result.stderr.splitlines()
                or digest(user / "Cargo.lock") != digest(lock)):
            raise ValueError(f"{stage} did not reject {package}: {result.stderr}")
        print("FLOW_ISOLATED_REFUSAL", stage, result.returncode, reason, flush=True)


def restore(folder, current):
    old = folder / "old"
    versions = [json.loads((d / "bundle.json").read_text()) for d in (old, current)]
    for d, report in zip((old, current), versions):
        if (digest(d / "user/Cargo.lock") != report["user_lock"]
                or digest(d / "user/src/lib.rs") != report["consumer"]):
            raise ValueError("source or lock changed")
    if (versions[0]["consumer"] != versions[1]["consumer"]
            or versions[0]["user_lock"] == versions[1]["user_lock"]
            or any(versions[0][k] == versions[1][k] for k in ("scheme", "parrot"))
            or any(versions[0]["archives"][k] == versions[1]["archives"][k]
                   for k in ("parrot-scheme", "parrot-scheme-rust"))):
        raise ValueError("expected unchanged user and different package versions")
    for stage, locked, replacement in (("upgrade", old, current), ("rollback", current, old)):
        for name in ("parrot-scheme", "parrot-scheme-rust"):
            check_isolated_refusal(folder, locked, replacement, name, stage)
    user = folder / "install/user"
    shutil.copytree(old / "user", user)
    env = dict(os.environ, CARGO_NET_OFFLINE="true", CARGO_HOME=str(folder / "empty"))
    for stage, dist in (("before", old), ("upgrade", current), ("rollback", old)):
        vendor = user.parent / "vendor"
        if vendor.exists():
            vendor.rename(user.parent / ("previous-" + stage))
        shutil.copytree(dist / "vendor", vendor)
        env["CARGO_TARGET_DIR"] = str(folder / stage)
        if stage != "before":
            mismatch = subprocess.run(["cargo", "metadata", "--format-version", "1", "--frozen"],
                                      cwd=user, env=env, text=True, capture_output=True)
            if mismatch.returncode == 0 or "checksum" not in mismatch.stderr:
                raise ValueError("expected archive checksum refusal: " + mismatch.stderr)
            print("FLOW_REFUSAL", stage, mismatch.returncode, mismatch.stderr.splitlines()[0], flush=True)
            shutil.copy2(dist / "user/Cargo.lock", user / "Cargo.lock")
        result = run("cargo", "test", "--lib", "--frozen", "--", "--nocapture", cwd=user, env=env)
        if result.count("original=770") != 2 or "1 passed; 0 failed; 0 ignored" not in result:
            raise ValueError(result)
        print("FLOW_SWITCH", stage, digest(user / "Cargo.lock"), digest(user / "src/lib.rs"), result, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("folder", type=Path)
    options = parser.parse_args()
    folder = options.folder.resolve()
    if folder.is_relative_to(ROOT) or folder.is_relative_to(VM):
        parser.error("use a fresh external folder")
    folder.mkdir()
    baseline(folder)
    current = folder / "current"
    subprocess.run([sys.executable, "-B", "scripts/check_scheme_bundle.py", str(current)], cwd=ROOT, check=True)
    restore(folder, current)
