#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Test the gate itself using isolated copies of the candidate."""
import json
import os
from pathlib import Path
import subprocess
import tempfile

from check_legacy_upgrade import ROOT, CONTRACT, digest, verify
from check_method_consumers import CODE
from check_release_archives import prepare_source

FIXTURE = ROOT / "scripts/fixtures/actor-compat/contracts.rs"
WAIT = "same_actor_default_wait_changes_on_dynamic_bridge"
NAMES = sorted([WAIT, "published_before_init_and_tell_before_completion",
                "same_path_does_not_retarget_retired_local_reference",
                "lifecycle_trait_without_macro_flag_is_inactive"])


def run(base):
    if digest(FIXTURE) != CONTRACT:
        raise ValueError("changed legacy fixture")
    source = base / "source"
    prepare_source(source, dict(os.environ))
    client = base / "client"
    (client / "tests").mkdir(parents=True)
    (client / "Cargo.toml").write_text("""[workspace]
[package]
name="compat"
version="0.0.0"
edition="2024"
[dependencies]
parrot-actor={path="../source/crates/parrot"}
parrot-api={path="../source/crates/parrot-api"}
new-client={path="../modern"}
tokio={version="1",features=["macros","rt-multi-thread","time","sync"]}
""")
    modern = base / "modern"
    (modern / "src").mkdir(parents=True)
    (modern / "Cargo.toml").write_text("""[package]
name="new-client"
version="0.0.0"
edition="2024"
[dependencies]
bird={package="parrot-actor",path="../source/crates/parrot",features=["actor-macros"]}
""")
    code = modern / "src/lib.rs"
    tests = client / "tests/contracts.rs"
    tests.write_bytes(FIXTURE.read_bytes())
    code.write_text(CODE)
    subprocess.run(["cargo", "generate-lockfile"], cwd=client, check=True)
    channel = source / "crates/parrot-api/src/typed_channel.rs"
    original = channel.read_text()
    expr = "AskTimeout::Declared => options.timeout.or(Some(self.default_timeout)),"
    if original.count(expr) != 1:
        raise ValueError("mutation target moved")
    for mode in ["unified", "collision", "drift", "missing", "ignored", "restored"]:
        code.write_text(CODE + ("\nstruct CountRef;\n" if mode == "collision" else ""))
        channel.write_text(original.replace(expr, "AskTimeout::Declared => None,")
                           if mode == "drift" else original)
        content = FIXTURE.read_text()
        if mode in {"missing", "ignored"}:
            attr = "#[cfg(any())]" if mode == "missing" else "#[ignore]"
            content = content.replace("async fn " + WAIT, attr + "\nasync fn " + WAIT)
        tests.write_text(content)
        result = subprocess.run(["cargo", "test", "--locked", "--test", "contracts"],
                                cwd=client, timeout=600, text=True,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        output = result.stdout
        ok = result.returncode == 0
        if mode == "collision":
            valid = result.returncode == 101 and "E0428" in output and "CountRef" in output
        elif mode == "drift":
            valid = result.returncode == 101 and f"test {WAIT} ... FAILED" in output and "Elapsed" in output
        elif mode in {"missing", "ignored"}:
            try:
                verify(output, len(NAMES), NAMES)
            except ValueError as failure:
                if WAIT not in str(failure):
                    raise
                print("FLOW_REJECTION", mode, failure, flush=True)
                valid = ok and "3 passed" in output and ("1 ignored" in output) == (mode == "ignored")
            else:
                valid = False
        else:
            valid = ok and verify(output, len(NAMES)) == NAMES
        if not valid:
            raise RuntimeError(mode + "\n" + output[-3000:])
        print("FLOW_GATE " + json.dumps(dict(mode=mode, exit_code=result.returncode,
              checks=output.splitlines()[-16:], lock=digest(client/"Cargo.lock"))), flush=True)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(dir=ROOT.parent) as tmp:
        os.environ.setdefault("CARGO_TARGET_DIR", str(Path(tmp)/"target"))
        run(Path(tmp))
