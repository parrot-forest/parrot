#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Run unchanged legacy consumers against the published and staged registries."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

from check_first_counter import digest
from check_published_channels import SOURCE
from check_api_consumer_features import CASES

ROOT = Path(__file__).resolve().parents[1]

EXHAUSTIVE = b"""
use parrot_api::{actor::ActorState, address::RetirementStatus};

#[test]
fn stable_states_remain_exhaustive() {
    fn actor(state: ActorState) -> u8 {
        match state {
            ActorState::Starting => 0,
            ActorState::Running => 1,
            ActorState::Stopping => 2,
            ActorState::Stopped => 3,
        }
    }
    fn retirement(status: RetirementStatus) -> u8 {
        match status {
            RetirementStatus::Unsupported => 0,
            RetirementStatus::Pending => 1,
            RetirementStatus::Retired(_) => 2,
        }
    }
    assert_eq!(actor(ActorState::Stopped), 3);
    assert_eq!(retirement(RetirementStatus::Pending), 1);
}
"""

INPUTS = {
    "typed": ("crates/parrot/tests/test_m4_typed.rs", "403d22d5d2477d6458485b6f72bb7e88037beb928d3c9ec06f8c962a43d266ae"),
    "local": ("crates/parrot/tests/test_derived_local_runtime.rs", "8a8a14b2bc1d6fcf45e2e1ffff0fd49fe4280c16c8aa396cf0701a8d41d682c3"),
    "consumer": ("crates/parrot-api-consumer-tests/tests/consumer.rs", "32c79cc54c4666866cd43f01aee8cd82c3b31013d4beada7fa63ac579c391401"),
}
CONTRACT = "58804f087525d09035268b15af3729b5607a5be99d46958f576e337b3c1bb30f"
COUNTS = {"typed": 6, "local": 6, "consumer": 3, "contracts": 4, "channels": 1, "states": 1}
ACTOR_TESTS = """derived_local_does_not_implicitly_enable_lifecycle
derived_local_handler_error_skips_normal_stop_and_retires_on_owner
derived_local_init_error_prevents_handlers_and_normal_stop_hook
derived_local_multi_protocol_cross_thread_and_dynamic_views_share_owner
derived_local_stop_error_survives_actual_actor_destruction
derived_local_termination_alias_is_delivered_through_non_event_entry_view
lifecycle_trait_without_macro_flag_is_inactive
m4_derive_envelope_dispatches_all_variants
m4_dual_track_bridge_into_dyn
m4_dual_track_coexist
m4_single_protocol_spawn
m4_static_track_ask_tell_zero_any
m4_static_vs_dynamic_throughput
public_channels_and_cancellation
published_before_init_and_tell_before_completion
same_actor_default_wait_changes_on_dynamic_bridge
same_path_does_not_retarget_retired_local_reference
stable_states_remain_exhaustive""".splitlines()
BASE = """[workspace]
[package]
name = "legacy-consumer"
edition = "2024"
version = "0.1.0"

[dependencies]
tokio = {{version = "1", features = ["macros", "rt-multi-thread", "time", "sync"]}}
parrot-api-derive = "={derive}"
"""
LOCAL = """parrot-api = "={api}"
parrot-actor = "={actor}"
parrot-flume = "={flume}"
actix = "0.13"
futures = "0.3"
"""
WIRE = """actor-api = {{package="parrot-api", version="={api}", default-features=false}}
serde = {{version="1", features=["derive"], optional=true}}
prost = {{version="0.14.4", optional=true}}
[features]
remote = ["actor-api/remote", "dep:serde"]
remote-protobuf = ["remote", "actor-api/remote-protobuf", "dep:prost"]
"""


def sources(contracts):
    result = {"channels": SOURCE.encode(), "states": EXHAUSTIVE}
    for key, (name, checksum) in {**INPUTS, "contracts": (contracts, CONTRACT)}.items():
        raw = (ROOT / name).read_bytes()
        if hashlib.sha256(raw).hexdigest() != checksum:
            raise ValueError("legacy source changed: " + key)
        result[key] = raw
    return result


def verify(stdout, expected, required=None):
    found = sorted(re.findall(r"^test (\S+) \.\.\. ok$", stdout, re.M))
    if required is not None and set(found) != set(required):
        raise ValueError(f"missing={sorted(set(required)-set(found))} unexpected={sorted(set(found)-set(required))}")
    if len(found) != len(set(found)) or len(found) != expected:
        raise ValueError(f"incorrect selection: {expected=} {found=}")
    for line in stdout.splitlines():
        if line.startswith("test result:") and "0 failed; 0 ignored; 0 measured; 0 filtered out" not in line:
            raise ValueError(line)
    return found


def test_command(profile, release):
    command = ["cargo", "test", "--offline", "--locked", "--tests"]
    if release:
        command.append("--release")
    if profile:
        command.extend(["--features", profile])
    return command


def candidate_version(registry, name):
    if registry is None:
        return "0.1.0"
    index = registry / "index" / "pa" / "rr" / name
    entries = [json.loads(line) for line in index.read_bytes().splitlines() if line]
    if any(entry["name"] != name for entry in entries):
        raise ValueError(f"wrong index identity for {name}")
    # Cargo's temporary registry writes null for an unpublished candidate.
    versions = [entry["vers"] for entry in entries
                if entry.get("yanked") is None or entry["yanked"] is False]
    if len(versions) != 1:
        raise ValueError(f"expected one candidate {name} version, found {versions}")
    return versions[0]


def consumer_manifest(registry, wire):
    versions = dict(derive=candidate_version(registry, "parrot-api-derive"),
                    api=candidate_version(registry, "parrot-api"))
    if not wire:
        versions.update(actor=candidate_version(registry, "parrot-actor"),
                        flume=candidate_version(registry, "parrot-flume"))
    return (BASE + (WIRE if wire else LOCAL)).format(**versions)


def exercise(folder, inputs, wire, registry, profile, *, runtime, release, locks, warm=False):
    import tomllib
    from check_first_counter import digest

    tests = folder / "tests"
    tests.mkdir(parents=True)
    manifest = folder / "Cargo.toml"
    expected_manifest = consumer_manifest(registry, wire)
    manifest.write_text(expected_manifest)
    env = dict(os.environ, CARGO_NET_OFFLINE="true")
    if runtime == "project":
        config = folder / ".cargo"
        config.mkdir()
        (config / "config.toml").write_text(
            '[patch.crates-io]\ntokio = {path=' + json.dumps(str(ROOT/"vendor/tokio")) + '}\n')
    if registry:
        home = folder.parent.parent / "cargo"
        home.mkdir(exist_ok=True)
        (home / "config.toml").write_text(
            '[source.crates-io]\nreplace-with = "candidate"\n'
            '[source.candidate]\nlocal-registry = ' + json.dumps(str(registry)) + '\n')
        env["CARGO_HOME"] = str(home)
    keys = [name for name in inputs if (name == "consumer") == wire]
    for name in keys:
        (tests / (name + ".rs")).write_bytes(inputs[name])
    command = test_command(profile, release)
    lock = folder / "Cargo.lock"
    key = (registry, wire)
    if key in locks:
        lock.write_bytes(locks[key])
    elif warm and registry is None:
        env.pop("CARGO_NET_OFFLINE", None)
        subprocess.run(["cargo", "fetch"], cwd=folder, env=env, check=True)
    else:
        subprocess.run(["cargo", "generate-lockfile", "--offline", "--quiet"], cwd=folder, env=env, check=True)
    if locks.setdefault(key, lock.read_bytes()) != lock.read_bytes():
        raise ValueError("consumer lock changed across features")
    checksums = {}
    packages = tomllib.loads(lock.read_text())["package"]
    tokio, = [dep for dep in packages if dep["name"] == "tokio"]
    if ("source" not in tokio) != (runtime == "project"):
        raise ValueError(f"wrong Tokio source for {runtime}: {tokio}")
    for dep in packages:
        name = dep["name"]
        if "scheme" in name:
            raise ValueError("unexpected VM in old graph")
        if name.startswith("parrot-"):
            if not dep.get("source", "").startswith("registry+"):
                raise ValueError("non-registry package " + name)
            if registry and digest(registry / f"{name}-{dep['version']}.crate") != dep["checksum"]:
                raise ValueError("archive mismatch " + name)
            checksums[name] = dep["checksum"]
    if ("parrot-api" if wire else "parrot-actor") not in checksums:
        raise ValueError("missing package")
    output = subprocess.check_output(command, cwd=folder, env=env, text=True, timeout=600)
    print(output, flush=True)
    if wire:
        required = list(CASES.values())[:list(CASES).index(profile) + 1]
        names = verify(output, len(required), required)
    else:
        names = verify(output, sum(COUNTS[key] for key in keys), ACTOR_TESTS)
    if manifest.read_bytes() != expected_manifest.encode():
        raise ValueError("consumer manifest changed during test")
    # Only candidate pins may vary between phases.
    manifest_digest = hashlib.sha256(consumer_manifest(None, wire).encode()).hexdigest()
    return dict(manifest=manifest_digest, sources={k:digest(tests/(k+".rs")) for k in keys},
                lock=digest(lock), tests=names, archives=checksums, command=command,
                tokio=tokio["version"], runtime=runtime, release=release)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("registry", type=Path)
    parser.add_argument("contracts", type=Path)
    parser.add_argument("work", type=Path)
    parser.add_argument("--runtime", choices=("standard", "project"), default="standard")
    parser.add_argument("--release", action="store_true")
    parser.add_argument("--fetch-published", action="store_true")
    args = parser.parse_args()
    work = args.work.resolve()
    if work.is_relative_to(ROOT):
        parser.error("use an external work directory")
    inputs = sources(args.contracts.resolve())
    baseline = {}
    with tempfile.TemporaryDirectory(dir=work) as private:
        matrix(args, inputs, baseline, Path(private))


def matrix(args, inputs, baseline, work):
    locks = {}
    for phase, profile in [("published", ""), ("upgrade", ""), ("macros", "parrot-actor/actor-macros"),
                           ("legacy", "parrot-actor/parrot_envelope_legacy"),
                           ("unified", "parrot-actor/parrot_envelope_legacy,parrot-actor/actor-macros"),
                           ("disable", ""), ("rollback", "")]:
        with tempfile.TemporaryDirectory(prefix="legacy-",dir=work) as tmp:
            variants = [(False, profile)]
            if not profile:
                variants.extend((True, feature) for feature in CASES)
            for wire, feature in variants:
                registry = None if phase in {"published", "rollback"} else args.registry.resolve()
                folder = Path(tmp) / ("wire-" + feature if wire else "actor")
                data = exercise(folder, inputs, wire, registry, feature, runtime=args.runtime,
                                release=args.release, locks=locks, warm=args.fetch_published)
                stable = {key:data[key] for key in ("manifest", "sources", "tests")}
                if baseline.setdefault((wire, feature if wire else None), stable) != stable:
                    raise ValueError("consumer drift: " + phase + " " + feature)
                print("FLOW_CONSUMER " + json.dumps(dict(phase=phase, feature=feature, **data)), flush=True)


if __name__ == "__main__":
    main()
