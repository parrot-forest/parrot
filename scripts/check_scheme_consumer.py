#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Assemble and run a standalone downstream user outside the repository."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
from check_first_counter import ROOT, digest

BRIDGE = ROOT / "interop/scheme"
FIXTURE = ROOT / "scripts/fixtures/scheme-consumer"


def snapshot():
    paths = [BRIDGE / "Cargo.toml", BRIDGE / "Cargo.lock", *sorted((BRIDGE/"src").rglob("*.rs"))]
    return {str(p.relative_to(BRIDGE)): digest(p) for p in paths}


def run(work, mode, output):
    before = snapshot()
    with tempfile.TemporaryDirectory(dir=work, prefix="scheme-user-") as tmp:
        project = Path(tmp)
        shutil.copytree(FIXTURE/"src", project/"src")
        manifest = """[workspace]
[package]
name = "scheme-user"
version = "0.0.0"
edition = "2024"
[dependencies]
tokio = {version="1",features=["rt-multi-thread","macros","sync","time"]}
parrot-scheme = {path=BRIDGE}
[patch.crates-io]
num-bigint = {path=BIGINT}
""".replace("BRIDGE",json.dumps(str(BRIDGE))).replace(
            "BIGINT",json.dumps(str(ROOT.parent/"parrot-scheme-rust/third_party/num-bigint-0.4.8")))
        (project/"Cargo.toml").write_text(manifest)
        subprocess.run(["cargo","generate-lockfile","--offline"],cwd=project,check=True)
        if mode:
            subprocess.run(["cargo","build","--release","--offline","--locked"],cwd=project,check=True)
            if not output or output.resolve().is_relative_to(ROOT):
                raise ValueError("choose a fresh external output directory")
            output.mkdir()
            shutil.copyfile(project/"Cargo.lock",output/"Cargo.lock")
            target = Path(os.environ.get("CARGO_TARGET_DIR", project/"target"))
            program = output.resolve()/"scheme-user"
            shutil.copy2(target/"release/scheme-user",program)
            print("FLOW_BENCH "+json.dumps(dict(mode=mode, lock=digest(output/"Cargo.lock"),
                binary=digest(program), bridge=before)),flush=True)
            subprocess.run(["taskset","-c","2,4,6,8",str(program),mode],cwd=output,check=True)
            if before != snapshot():
                raise ValueError("bridge source drift")
            return
        for profile in ([],["--release"]):
            args = ["cargo","test","--locked","--offline","--lib",*profile,"--","--nocapture"]
            text = subprocess.check_output(args,cwd=project,text=True)
            print(text,flush=True)
            if "1 passed; 0 failed; 0 ignored" not in text or text.count("original=770") != 2:
                raise ValueError("extension checks did not run")
        if before != snapshot():
            raise ValueError("bridge source drift")
        print("FLOW_USER "+json.dumps(dict(bridge=before, lock=digest(project/"Cargo.lock"),
              consumer=digest(project/"src/lib.rs"))))


if __name__ == "__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("work",type=Path)
    parser.add_argument("--mode",choices=["smoke","churn","performance"])
    parser.add_argument("--output",type=Path)
    args=parser.parse_args()
    if args.work.resolve().is_relative_to(ROOT):
        parser.error("work directory must be outside the repository")
    run(args.work.resolve(), args.mode, args.output)
