#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Compile isolated manifests; never inherit feature unification from the workspace."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
PROBE = """#[derive(FACADE::Message)]
#[message(result = "u32")]
pub struct Count(u32);
"""
CONSUMER = """use API::{MessageDerive, ParrotTypedActor, TypedReceive, types::{ActorResult, BoxedFuture}};
#[derive(MessageDerive)]
#[message(result = "u32")]
pub struct Add(u32);
#[derive(ParrotTypedActor)]
#[ParrotTypedActor(msgs(Add))]
pub struct Counter(u32);
impl TypedReceive<Add> for Counter {
    fn receive_typed(&mut self, Add(n): Add) -> BoxedFuture<'_, ActorResult<u32>> {
        Box::pin(async move { self.0 += n; Ok(self.0) })
    }
}
"""


def manifest(deps):
    lines = ['[package]', 'name = "consumer"', 'version = "0.0.0"', 'edition = "2024"',
             '[workspace]', '[dependencies]']
    for key, crate in deps.items():
        package = "parrot-actor" if crate == "parrot" else crate
        path = json.dumps(str(ROOT / "crates" / crate))
        alias = f'package = "{package}", ' if key != package else ""
        lines.append(f'{key} = {{ {alias}path = {path} }}')
    return "\n".join(lines) + "\n"


def probe(directory, label, deps, src, expected=None, text=None, doctest=False):
    folder = directory / label
    (folder / "src").mkdir(parents=True)
    config = manifest(deps)
    if label == "alias-parrot-actor":
        config = config.replace("parrot-actor = { ", 'parrot-actor = { package = "parrot-actor", ')
    (folder / "Cargo.toml").write_text(config)
    (folder / "src/lib.rs").write_text(src)
    subprocess.run(["cargo", "generate-lockfile", "--offline", "--quiet"], cwd=folder, check=True)
    command = ["cargo", "test", "--doc"] if doctest else ["cargo", "check"]
    result = subprocess.run([*command, "--offline", "--locked", "--message-format=json"],
                            cwd=folder, capture_output=True, text=True)
    diagnostics = []
    for line in result.stdout.splitlines():
        if line.startswith("{"):
            entry = json.loads(line)
            if entry.get("reason") == "compiler-message" and entry["message"]["level"] == "error":
                diagnostics.append(entry["message"])
    codes = [d["code"]["code"] for d in diagnostics if d["code"]]
    observed = "\n".join(d["rendered"] or "" for d in diagnostics)
    if (result.returncode != (101 if expected else 0)
            or expected and not any(d["code"] and d["code"]["code"] == expected
                                    and text in d["rendered"] and "src/lib.rs:" in d["rendered"]
                                    for d in diagnostics)
            or doctest and "1 passed" not in result.stdout):
        raise SystemExit(f"{label}: {result.stderr}\n{observed}\n{result.stdout[-600:]}")
    return {"name": label, "exit_code": result.returncode, "diagnostics": codes,
            "expected_exit_code": 101 if expected else 0,
            "input_sha256": sha256(src.encode()).hexdigest(),
            "lock_sha256": sha256((folder / "Cargo.lock").read_bytes()).hexdigest()}


def check(base, baseline):
    cases = []
    plain = {"parrot-actor": "parrot"}
    alias = {"birds": "parrot"}
    for label, deps, facade in [("single", plain, "parrot"), ("renamed", alias, "birds")]:
        expected = ("E0433", "parrot_api") if baseline else ()
        cases.append(probe(base, label, deps, PROBE.replace("FACADE", facade), *expected))
    direct = {"protocol": "parrot-api"}
    for label, deps in [("api", direct), ("both", {**alias, **direct})]:
        cases.append(probe(base, label, deps, CONSUMER.replace("API", "protocol")))
    if not baseline:
        for key in ("parrot_actor", "parrot-actor"):
            deps = {key: "parrot"}
            cases.append(probe(base, "alias-" + key, deps,
                               PROBE.replace("FACADE", "parrot_actor")))
        for label, deps, facade in [("typed", plain, "parrot"), ("typed-alias", alias, "birds")]:
            cases.append(probe(base, label, deps, CONSUMER.replace("API", facade + "::api")))
        code = CONSUMER.replace("API", "parrot::api")
        cases.append(probe(base, "docs", plain,
                           "/// \x60\x60\x60rust\n" + "".join("/// " + line + "\n" for line in code.splitlines())
                           + "/// \x60\x60\x60\npub struct Example;\n", doctest=True))
        cases.append(probe(base, "wrong-reply", plain, code.replace('result = "u32"', 'result = "bool"'),
                           "E0053", "receive_typed"))
        cases.append(probe(base, "missing-remote", plain, PROBE.replace("FACADE", "parrot")
                           .replace("parrot::Message", "parrot::Message, parrot::RemoteMessage"),
                           "E0405", "RemoteMessage"))
    return cases


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--baseline", action="store_true")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(dir=ROOT.parent) as tmp:
        os.environ.setdefault("CARGO_TARGET_DIR", str(Path(tmp) / "target"))
        stages = check(Path(tmp), args.baseline)
        print(json.dumps({"baseline": args.baseline, "stages": stages, "passed": True,
                          "verified_task_ids": []}, indent=2))
