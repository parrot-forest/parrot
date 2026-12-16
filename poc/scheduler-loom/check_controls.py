#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Run the production mailbox model and check that specific broken handoffs fail."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[2]
PACKAGE = Path("poc/scheduler-loom")

# Each control changes just one production operation in a disposable copy.
CONTROLS = [
    ("terminal-store", "terminal_release_discards_only_the_old_turn",
     "self.release_pending_wake();", "self.state.store(0, Ordering::Release);",
     "assert_eq!(slot.wake_if_owned(), new_turn);"),
    ("lost-wake", "concurrent_producers_coalesce_without_duplicating_queue_entries",
     "current | Self::WAKE", "current",
     '"the losing producer left work for the owner"'),
    ("lost-backlog", "backlog_retains_exclusive_ownership_while_a_producer_wakes",
     "has_more || current & Self::WAKE != 0", "current & Self::WAKE != 0",
     "assert!(retained);"),
    ("lost-handoff", "retiring_owner_transfers_a_registration_wake_once",
     "self.state.swap(0, Ordering::AcqRel) & Self::WAKE != 0",
     "self.state.swap(0, Ordering::AcqRel); false",
     '"one entry for the new scheduler"'),
    ("unpublished-wake", "retiring_worker_observes_every_coalesced_publication",
     "self.state\n            .fetch_update(",
     "if self.state.load(Ordering::Acquire) & Self::WAKE != 0 { return true; }\n"
     "        self.state\n            .fetch_update(",
     'assert!(delivered, "a coalesced wake did not publish its message");'),
]

CAPACITY_CONTROLS = [
    ("missed-registration", "first_poll_observes_the_only_dequeue",
     "if this.capacity.generation.load(Ordering::Relaxed) != this.generation {",
     "if false {", '"first poll lost its wake"'),
    ("stale-waker", "replacement_receives_or_observes_the_only_dequeue",
     "if registered.will_wake(cx.waker()) {", "if true {", '"replacement lost its wake"'),
    ("cancelled-slot", "concurrent_cancellation_transfers_to_exactly_one_survivor",
     "if forward {", "if false {", '"one survivor must receive the slot"'),
    ("short-broadcast", "close_and_dequeue_wake_each_registration_once",
     "for waker in waiting.into_values() {", "for waker in waiting.into_values().take(1) {",
     '"close must reach both senders"'),
    ("shared-drain", "a_second_thread_can_signal_while_the_first_is_in_wake",
     "let thread = thread::current().id();",
     "let thread = *queue.pending.keys().next().unwrap_or(&thread::current().id());",
     '"both notifications stalled"'),
]

SUITES = {
    "ownership": (Path("crates/parrot/src/thread/mailbox/schedule_state.rs"), CONTROLS, 7, ()),
    "capacity": (Path("crates/parrot-api/src/typed_channel/capacity.rs"), CAPACITY_CONTROLS, 5,
                 (Path("crates/parrot-api/src/owned_input.rs"),)),
}


def digest(data):
    return hashlib.sha256(data).hexdigest()


def run(workspace, output, sources, suite, label, test=None, assertion=None):
    state, _, minimum, _ = SUITES[suite]
    checkout = workspace / label
    for path, data in sources.items():
        target = checkout / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
    env = {k: v for k, v in os.environ.items() if not k.startswith("LOOM_")}
    env.update(LOOM_LOG="loom::model=info", CARGO_TARGET_DIR=str(workspace / "target"))
    command = ["cargo", "test", "--locked", "--release", "--manifest-path",
               str(PACKAGE / "Cargo.toml"), "--test", suite, "--",
               "--test-threads=1", "--nocapture"]
    if test:
        command.extend(["--exact", test])
    log = output / (label + ".log")
    with log.open("xb") as stream:
        result = subprocess.run(command, cwd=checkout, stdout=stream, stderr=subprocess.STDOUT, env=env)
    text = log.read_text()
    model = sources[PACKAGE / f"tests/{suite}.rs"].decode()
    receipt = dict(name=label, exit_code=result.returncode, expected_exit_code=101 if test else 0,
                   source_sha256=digest(sources[state]), log_sha256=digest(log.read_bytes()))
    (output / (label + ".exit")).write_text(str(result.returncode) + "\n")
    if test:
        # Check the assertion site as well as the libtest result. Compilation
        # errors, timeouts and other assertion failures cannot satisfy a control.
        start = model.index("fn " + test + "()")
        site = model.index(assertion, start)
        line = model.count("\n", 0, model.rindex("assert", start, site + len("assert"))) + 1
        if (result.returncode != 101 or "FAILED. 0 passed; 1 failed; 0 ignored;" not in text
                or f"panicked at tests/{suite}.rs:{line}:" not in text
                or not re.search(r"^    " + re.escape(test) + r"$", text, re.M)):
            raise RuntimeError(f"{label} did not fail at the expected assertion in {test}:{line}, see {log}")
        receipt.update(test=test, line=line)
    else:
        tests = re.findall(r"#\[test\]\s*fn (\w+)\(", model)
        counts = [int(n) for n in re.findall(r"Completed in (\d+) iterations", text)]
        if (result.returncode or len(tests) < minimum or len(counts) != len(tests) or min(counts) < 2
                or f"ok. {len(tests)} passed; 0 failed; 0 ignored;" not in text
                or any(f"test {name} ... " not in text for name in tests)):
            raise RuntimeError(f"incomplete Loom exploration, see {log}")
        receipt["iterations"] = counts
    print(label, result.returncode, flush=True)
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--suite", choices=SUITES, default="ownership")
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    state_path, controls, _, dependencies = SUITES[args.suite]
    paths = (state_path, PACKAGE / f"tests/{args.suite}.rs", PACKAGE / "Cargo.toml",
             PACKAGE / "Cargo.lock", *dependencies)
    sources = {path: (ROOT / path).read_bytes() for path in paths}
    state = sources[state_path].decode()
    with tempfile.TemporaryDirectory(prefix="parrot-loom-") as temporary:
        workspace = Path(temporary)
        stages = [run(workspace, output, sources, args.suite, "original")]
        for label, test, old, new, assertion in controls:
            if state.count(old) != 1:
                raise ValueError(f"{label}: expected exactly one matching production operation")
            variant = {**sources, state_path: state.replace(old, new).encode()}
            stages.append(run(workspace, output, variant, args.suite, label, test, assertion))
        stages.append(run(workspace, output, sources, args.suite, "restored"))
    if stages[0]["iterations"] != stages[-1]["iterations"]:
        raise ValueError("original and restored exploration counts differ")
    report = dict(passed=True, stages=stages, sources={str(p): digest(d) for p, d in sources.items()})
    (output / "results.json").write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
