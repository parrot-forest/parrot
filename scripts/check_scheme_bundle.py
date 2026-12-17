#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Assemble a private Cargo directory source and consume the optional adapter offline."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tomllib

from check_scheme_consumer import ROOT, BRIDGE, FIXTURE
from check_release_archives import prepare_source
from release_registry import digest

VM = ROOT.parent / "parrot-scheme-rust"


def run(*args, cwd=ROOT, env=None):
    return subprocess.check_output(args, cwd=cwd, text=True, env=env).strip()


def head(repo):
    if run("git", "status", "--porcelain", "--ignore-submodules=all", cwd=repo):
        raise ValueError(f"commit all inputs in {repo}")
    return run("git", "rev-parse", "HEAD", cwd=repo)


def package(dest):
    versions = {"parrot": head(ROOT), "scheme": head(VM)}
    manifest = ["--manifest-path", str(BRIDGE / "Cargo.toml")]
    locked = ["--locked", "--offline"]
    data = json.loads(run("cargo", "metadata", "--format-version", "1", *locked, *manifest))
    local = {p["name"]: p for p in data["packages"] if not p["source"]}
    required = {"num-bigint", "parrot-api", "parrot-actor", "parrot-api-derive", "parrot-config",
                "parrot-flume", "parrot-scheme", "parrot-scheme-rust"}
    if local.keys() != required:
        raise ValueError(f"review package set {local.keys() ^ required}")
    vendor = dest / "vendor"
    run("cargo", "vendor", *locked, "--versioned-dirs", "--quiet", *manifest, str(vendor))
    patches = []
    for name, p in local.items():
        path = Path(p["manifest_path"]).parent
        if not any(path.is_relative_to(base) for base in (ROOT, VM)):
            raise ValueError(path)
        if name in {"parrot-actor", "parrot-api", "parrot-scheme-rust"}:
            patches.extend(["--config", f"patch.crates-io.{name}.path=" + json.dumps(str(path))])
    source = dest / "source"
    release = prepare_source(source, dict(os.environ))
    core = dest / "build" / "core"
    run("cargo", "package", "--workspace", "--offline", "--locked", "--no-verify",
        "--target-dir", str(core), cwd=source)
    pinned = {}
    for name, p in sorted(local.items()):
        target = dest / "build" / name
        source = Path(p["manifest_path"])
        key = name + "-" + p["version"]
        archive = target / "package" / (key + ".crate")
        if name == "num-bigint":
            # Already normalized by Cargo. Preserve the entire vendored fork.
            subdir = source.parent.relative_to(VM)
            archive.parent.mkdir(parents=True)
            run("git", "archive", "--format=tar.gz", "--prefix", key + "/", "--output", str(archive),
                versions["scheme"] + ":" + str(subdir), cwd=VM)
        elif name in {"parrot-scheme", "parrot-scheme-rust"}:
            run("cargo", "package", "--offline", "--no-verify", "--locked", "--manifest-path",
                str(source), "--target-dir", str(target), *(patches if name == "parrot-scheme" else []))
        else:
            archive = core / "package" / (key + ".crate")
        if (vendor / key).exists():
            raise ValueError(f"duplicate source for {key}")
        with tarfile.open(archive) as crate:
            for item in crate:
                if Path(item.name).parts[0] != key or not (item.isfile() or item.isdir()):
                    raise ValueError(item.name)
            crate.extractall(vendor, filter="data")
        folder = vendor / key
        files = {str(f.relative_to(folder)): digest(f) for f in sorted(folder.rglob("*")) if f.is_file()}
        checksum = digest(archive)
        (folder / ".cargo-checksum.json").write_text(json.dumps(dict(files=files, package=checksum)))
        pinned[name] = dict(version=p["version"], sha256=checksum)
    if (versions != {"parrot": head(ROOT), "scheme": head(VM)}
            or release["commit"] != versions["parrot"]
            or release["release_lock"] != digest(ROOT / "scripts/release/Cargo.lock")):
        raise ValueError("source changed during packaging")
    versions.update(release=release, lock=digest(BRIDGE / "Cargo.lock"), vm_lock=digest(VM / "Cargo.lock"),
                    archives=pinned)
    return versions


def exercise(dest, versions):
    user = dest / "user"
    user.mkdir()
    shutil.copytree(FIXTURE / "src", user / "src")
    (user / "Cargo.toml").write_text("""[workspace]
[package]
name = "scheme-user"
version = "0.0.0"
edition = "2024"
[dependencies]
parrot-scheme = "=0.1.0"
tokio = {version="1",features=["rt-multi-thread","macros","sync","time"]}
""")
    config = user / ".cargo"
    config.mkdir()
    (config / "config.toml").write_text("""[source.crates-io]
replace-with = "bundle"
[source.bundle]
directory = "../vendor"
""")
    env = dict(os.environ, CARGO_HOME=str(dest / "empty"), CARGO_TARGET_DIR=str(dest / "target"),
               CARGO_NET_OFFLINE="true")
    def cargo(*cmd):
        return run("cargo", *cmd, cwd=user, env=env)
    cargo("generate-lockfile", "--offline")
    metadata = json.loads(cargo("metadata", "--format-version", "1", "--frozen"))
    for pkg in metadata["packages"]:
        manifest = Path(pkg["manifest_path"]).resolve(strict=True)
        if manifest != user / "Cargo.toml" and not manifest.is_relative_to(dest / "vendor"):
            raise ValueError(pkg["manifest_path"])
    lock = user / "Cargo.lock"
    checks = {p["name"]: p["checksum"] for p in tomllib.loads(lock.read_text())["package"]
              if p["name"] in versions["archives"]}
    if not {"parrot-scheme", "parrot-scheme-rust", "num-bigint", "parrot-api"} <= checks.keys():
        raise ValueError("missing adapter dependency")
    if any(versions["archives"][name]["sha256"] != sha for name, sha in checks.items()):
        raise ValueError("incorrect archive")
    for profile in ([], ["--release"]):
        log = cargo("test", "--frozen", "--lib", *profile, "--", "--nocapture")
        print(log, flush=True)
        if log.count("original=770") != 2 or "1 passed; 0 failed; 0 ignored" not in log:
            raise ValueError("missing external business checks")
    versions.update(user_lock=digest(lock), consumer=digest(user / "src/lib.rs"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    dest = args.destination.resolve()
    if dest.is_relative_to(ROOT) or dest.is_relative_to(VM):
        parser.error("choose a new external destination")
    dest.mkdir()
    versions = package(dest)
    exercise(dest, versions)
    report = dest / "bundle.json"
    report.write_text(json.dumps(versions, indent=2, sort_keys=True))
    print("FLOW_BUNDLE", digest(report), json.dumps(versions))
