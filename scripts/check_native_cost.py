#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Build and measure the same native workload with and without actor-macros."""
import argparse
import json
import os
from pathlib import Path
import platform
import shutil
from statistics import median
import subprocess

from release_registry import digest

ROOT = Path(__file__).resolve().parents[1]
PAIRS = [("typed", "typed"), ("typed", "method"), ("typed", "compat"),
         ("compat", "compat"), ("bridge", "bridge")]
CASES = ["empty", "kib", "full", "cancel"]


def output(*cmd):
    return subprocess.check_output(cmd, cwd=ROOT, text=True).strip()


def build(folder, mode):
    cmd = ["cargo", "build", "--locked", "--offline", "--release", "-p", "parrot-actor",
           "--bench", "native_cost", "--message-format=json-render-diagnostics"]
    if mode == "on":
        cmd.extend(["--features", "actor-macros"])
    artifacts = [json.loads(s) for s in output(*cmd).splitlines()]
    artifact, = [r for r in artifacts if r.get("executable") and r["target"]["name"] == "native_cost"]
    if ("actor-macros" in artifact["features"]) != (mode == "on"):
        raise ValueError("wrong feature set")
    binary = folder / mode
    shutil.copy2(artifact["executable"], binary)
    return dict(command=cmd, sha256=digest(binary), features=artifact["features"])


def sample(folder, pair, case, turn, mode, entry, cpu):
    raw = folder / f"{pair}-{case}-{turn}-{mode}.ns"
    result = output("taskset", "-c", str(cpu), str(folder / mode), str(raw), entry, case)
    line, = [s for s in result.splitlines() if s.startswith("FLOW_COST ")]
    row = json.loads(line.removeprefix("FLOW_COST "))
    count = 3 if case in ("full", "cancel") else 1
    if (row["macro"], row["entry"], row["workload"], row["runs"], row["warm"], row["calls"]) != (
            mode == "on", entry, case, 100000, 10000, 110000 * count):
        raise ValueError(row)
    times = sorted(map(int, raw.read_text().splitlines()))
    if len(times) != row["runs"] or min(times) <= 0 or sum(times) > row["elapsed_ns"]:
        raise ValueError(raw)
    return dict(**row, raw=raw.name, sha256=digest(raw), p50_ns=times[49999], p99_ns=times[98999],
                throughput=row["runs"] * 1e9 / row["elapsed_ns"])


def measure(folder, cpu, replay):
    if replay:
        original = json.loads((replay / "native.json").read_text())
        if original["cpu"] != cpu or original["host"] != platform.platform():
            raise ValueError("different CPU or host")
        for mode in ("off", "on"):
            shutil.copy2(replay / mode, folder / mode)
            if digest(folder / mode) != original["binaries"][mode]["sha256"]:
                raise ValueError("binary changed")
        metadata = {k: v for k, v in original.items() if k not in {"records", "summary", "passed"}}
        metadata["parent"] = digest(replay / "native.json")
        return run_pairs(folder, cpu, dict(**metadata, records=[], summary=[]))
    return run_pairs(folder, cpu, prepare(folder, cpu))


def prepare(folder, cpu):
    commit = output("git", "rev-parse", "HEAD")
    if output("git", "status", "--porcelain", "--", "Cargo.toml", "Cargo.lock", "crates", "vendor",
              "scripts/check_native_cost.py"):
        raise ValueError("commit all benchmark inputs first")
    report = dict(commit=commit, lock=digest(ROOT / "Cargo.lock"), host=platform.platform(),
                  cpu=cpu, model=next(s for s in Path("/proc/cpuinfo").read_text().splitlines()
                                      if s.startswith("model name")), rust=output("rustc", "-Vv"),
                  binaries={mode: build(folder, mode) for mode in ("off", "on")}, records=[], summary=[])
    if output("git", "rev-parse", "HEAD") != commit:
        raise ValueError("source changed during build")
    return report


def run_pairs(folder, cpu, report):
    print("FLOW_HOST", json.dumps(report), flush=True)
    for old, new in PAIRS:
        pair = old + "-" + new
        for case in CASES:
            rates, tails = [], []
            for turn in range(5):
                order = [("off", old), ("on", new)]
                if turn % 2:
                    order.reverse()
                rows = {mode: sample(folder, pair, case, turn, mode, entry, cpu)
                        for mode, entry in order}
                rates.append(rows["on"]["throughput"] / rows["off"]["throughput"])
                tails.append(rows["on"]["p99_ns"] / rows["off"]["p99_ns"])
                record = dict(pair=pair, case=case, turn=turn, **rows)
                report["records"].append(record)
                print("FLOW_PAIR", json.dumps(record), flush=True)
            summary = dict(pair=pair, case=case, throughput_ratio=median(rates), p99_ratio=median(tails),
                           passed=median(rates) >= 0.95 and median(tails) <= 1.10)
            report["summary"].append(summary)
            print("FLOW_BUDGET", json.dumps(summary), flush=True)
    report["passed"] = all(row["passed"] for row in report["summary"])
    path = folder / "native.json"
    path.write_text(json.dumps(report, indent=2))
    print("FLOW_NATIVE", digest(path), report["passed"])
    if not report["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("folder", type=Path)
    parser.add_argument("--cpu", type=int, required=True)
    parser.add_argument("--replay", type=Path, help="reuse a prior report's exact binary pair")
    args = parser.parse_args()
    folder = args.folder.resolve()
    if folder.is_relative_to(ROOT) or args.cpu not in os.sched_getaffinity(0):
        parser.error("choose an external folder and an available CPU")
    folder.mkdir()
    measure(folder, args.cpu, args.replay)
