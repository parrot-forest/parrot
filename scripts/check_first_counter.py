#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Exercise the exact guide snippets against a private staged Cargo registry."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
import tomllib

ROOT = Path(__file__).resolve().parents[1]


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def block(text, language):
    [source] = re.findall(r"^```" + language + r"\n(.*?)^```$", text, re.M | re.S)
    return source


def verify(guide, registry, parent):
    text = guide.read_text()
    manifest = block(text, "toml")
    if set(tomllib.loads(manifest)["dependencies"]) != {"tokio", "parrot-actor"}:
        raise ValueError("unexpected direct dependencies")
    with tempfile.TemporaryDirectory(prefix="counter-", dir=parent) as name:
        root = Path(name).resolve()
        home = root / "cargo"
        home.mkdir()
        (home / "config.toml").write_text(
            '[source.crates-io]\nreplace-with = "candidate"\n'
            '[source.candidate]\nlocal-registry = ' + json.dumps(str(registry)) + '\n'
        )
        env = dict(os.environ, CARGO_HOME=str(home), CARGO_TARGET_DIR=str(root / "target"),
                   CARGO_NET_OFFLINE="true")
        subprocess.run(["cargo", "new", "--bin", "first-counter"], cwd=root, env=env, check=True)
        project = root / "first-counter"
        (project / "Cargo.toml").write_text(manifest)
        source = project / "src/main.rs"
        source.write_text(block(text, "rust"))
        start = time.monotonic()
        output = subprocess.check_output(["cargo", "run", "--offline", "--quiet"],
                                         cwd=project, env=env, text=True)
        elapsed = time.monotonic() - start
        if output != "2\n5\n" or output != block(text, "text"):
            raise ValueError(f"unexpected output {output!r}")
        lock = project / "Cargo.lock"
        packages = tomllib.loads(lock.read_text())["package"]
        checksums = {}
        for pkg in packages:
            if pkg["name"] == "first-counter":
                continue
            if not pkg.get("source", "").startswith("registry+"):
                raise ValueError(f"unexpected non-registry package {pkg}")
            if pkg["name"].startswith("parrot-"):
                archive = registry / (pkg["name"] + "-" + pkg["version"] + ".crate")
                if pkg["checksum"] != digest(archive):
                    raise ValueError(f"wrong archive {archive}")
                checksums[pkg["name"]] = pkg["checksum"]
        if "parrot-actor" not in checksums:
            raise ValueError("missing actor archive")
        print(json.dumps(dict(guide=guide.name, source=digest(source), lock=digest(lock),
                              archives=checksums, output=output, cold_seconds=elapsed)), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("registry", type=Path)
    parser.add_argument("work", type=Path)
    args = parser.parse_args()
    if args.work.resolve().is_relative_to(ROOT):
        parser.error("work directory must be outside the repository")
    for filename in ("FIRST-COUNTER.md", "FIRST-COUNTER.en.md"):
        verify(ROOT / "docs" / filename, args.registry.resolve(), args.work)
