#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Verify the three independent Cargo roots with pinned inputs. Emit JSON to stdout."""
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parents[1]
VM = ROOT.parent / "parrot-scheme-rust"
OLD = VM / "adapters/parrot"
NEW = ROOT / "interop/scheme"
PIN = "cd964df86707ce10d36d68bcbe21fa21da1a96e9"
LEGACY = VM / ".runtime/parrot" / PIN


def run(root, *args):
    return subprocess.check_output(args, text=True, cwd=root).strip()


def rev(root):
    return run(root, "git", "-c", f"safe.directory={root}", "rev-parse", "HEAD")


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def tree(root, *extra):
    rows = run(root, "cargo", "tree", "--locked", "--offline", "--prefix", "none",
               "--edges", "normal,build", "--format", "{p}", *extra).splitlines()
    return {s.removesuffix(" (*)") for s in rows}


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def validate():
    require(rev(LEGACY) == PIN, "legacy Parrot revision mismatch")
    report = {
        "source": rev(ROOT), "scheme": rev(VM), "legacy": PIN,
        "locks": {}, "checks": [], "stages": [], "verified_task_ids": [],
    }
    for label, root in [("default", ROOT), ("bridge", NEW), ("legacy", OLD)]:
        manifest = root / "Cargo.toml"
        lock = root / "Cargo.lock"
        report["locks"][label] = {"manifest": digest(manifest), "lock": digest(lock)}
        packages = tree(root, *(["-p", "parrot-actor"] if root == ROOT else []))
        names = {r.split()[0] for r in packages}
        require("parrot-api" in names, f"{label}: missing protocol")
        if root == ROOT:
            require(not any(n.startswith("parrot-scheme") for n in names),
                    "VM leaked into default runtime")
        else:
            require("parrot-scheme-rust" in names, f"{label}: missing VM")
            require(any(f"({VM}/crates/scheme)" in s for s in packages), "unexpected VM")
        source = LEGACY if root == OLD else ROOT
        paths = [r for r in packages if r.startswith("parrot-api ")]
        require(len(paths) == 1 and paths[0].endswith(f"({source}/crates/parrot-api)"),
                f"{label}: mixed protocol copies: {paths}")
        report["checks"].append({"root": label, "packages": len(packages),
                                 "protocol": paths[0].replace(str(ROOT.parent), "."),
                                 "scheme": sorted(n for n in names if n.startswith("parrot-scheme"))})
        if root == ROOT:
            continue
        args = ["cargo", "test", "--locked", "--offline", "--tests", "--quiet"]
        result = run(root, *args)
        counts = re.findall(r"test result: ok\. (\d+) passed; 0 failed; (\d+) ignored", result)
        passed = sum(int(n) for n, _ in counts)
        require(passed >= (13 if root == OLD else 6) and all(int(n) == 0 for _, n in counts),
                f"{label}: missing or ignored tests")
        report["stages"].append({"name": label, "command": " ".join(args),
                                 "tests": passed, "exit_code": 0})
    report["passed"] = True
    return report


if __name__ == "__main__":
    print(json.dumps(validate(), indent=2))
