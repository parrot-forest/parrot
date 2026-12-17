#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Independently reconstruct native cost results from all original samples."""
import argparse
import json
from pathlib import Path
from statistics import median

from check_native_cost import CASES, PAIRS
from release_registry import digest


def require(ok, context):
    if not ok:
        raise ValueError(context)


def verify(folder):
    report = json.loads((folder / "native.json").read_text())
    for mode in ("off", "on"):
        require(digest(folder / mode) == report["binaries"][mode]["sha256"], mode)
    records = iter(report["records"])
    summaries = iter(report["summary"])
    failed = []
    for old, new in PAIRS:
        pair = old + "-" + new
        for case in CASES:
            rates, tails = [], []
            for turn in range(5):
                row = next(records)
                require((row["pair"], row["case"], row["turn"]) == (pair, case, turn), pair)
                for mode, entry in (("off", old), ("on", new)):
                    data = row[mode]
                    path = folder / f"{pair}-{case}-{turn}-{mode}.ns"
                    require(data["raw"] == path.name and data["sha256"] == digest(path), path)
                    require(data["entry"] == entry and data["macro"] == (mode == "on")
                            and data["workload"] == case, path)
                    calls = 330000 if case in ("full", "cancel") else 110000
                    require((data["runs"], data["warm"], data["calls"]) == (100000, 10000, calls), path)
                    ns = sorted(map(int, path.read_text().splitlines()))
                    require(len(ns) == 100000 and 0 < ns[0] and sum(ns) <= data["elapsed_ns"], path)
                    require((data["p50_ns"], data["p99_ns"]) == (ns[49999], ns[98999]), path)
                    require(data["throughput"] == 1e14 / data["elapsed_ns"], path)
                rates.append(row["on"]["throughput"] / row["off"]["throughput"])
                tails.append(row["on"]["p99_ns"] / row["off"]["p99_ns"])
            passed = median(rates) >= .95 and median(tails) <= 1.10
            require(next(summaries) == dict(pair=pair, case=case, throughput_ratio=median(rates),
                    p99_ratio=median(tails), passed=passed), pair)
            if not passed:
                failed.append((pair, case))
    require(next(records, None) is None and next(summaries, None) is None, "unexpected extra results")
    require(len(list(folder.glob("*.ns"))) == 200, "expected exactly 200 sample files")
    require(report["passed"] == (not failed), "wrong verdict")
    print("FLOW_RECOMPUTED", digest(folder / "native.json"), 20000000, "failures", failed)
    return not failed


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("folder", type=Path)
    raise SystemExit(0 if verify(parser.parse_args().folder) else 1)
