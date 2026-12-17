#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Check opt-in lifecycle diagnostics independently of the runtime workspace."""
import json
import os
from pathlib import Path
import tempfile
from check_method_consumers import ROOT, probe

SOURCE = """use bird::prelude::*;
#[derive(MessageDerive)]
#[message(result="()")]
pub struct Read;
#[derive(ManagedTypedActor)]
#[ParrotTypedActor(msgs(Read), lifecycle)]
struct Counter;
impl TypedReceive<Read> for Counter {
    fn receive_typed(&mut self, _:Read) -> BoxedFuture<'_,ActorResult<()>> {
        Box::pin(async {Ok(())})
    }
}
"""
TRAIT = "impl bird::api::typed::TypedLifecycle for Counter {}\n"


def checks(base):
    sample = SOURCE + TRAIT
    yield probe(base, "lifecycle", sample, features=False)
    yield probe(base, "required", sample.replace(", lifecycle", ""),
                "ManagedTypedActor requires lifecycle", features=False)
    yield probe(base, "trait", SOURCE, "E0277", features=False)
    yield probe(base, "duplicate", sample.replace(", lifecycle", ", lifecycle, lifecycle"),
                "duplicate lifecycle option", features=False)
    legacy = sample.replace("ManagedTypedActor", "ParrotTypedActor").replace(", lifecycle", "")
    yield probe(base, "legacy", legacy, features=False)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(dir=ROOT.parent) as tmp:
        os.environ.setdefault("CARGO_TARGET_DIR", str(Path(tmp)/"target"))
        print(json.dumps({"stages": list(checks(Path(tmp))), "passed": True}, indent=2))
