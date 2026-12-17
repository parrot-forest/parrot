#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Replay T29/T34 consumer gates outside the workspace using an offline cache."""
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
SNAPSHOT = ROOT / "docs/progress/evidence/public-api-f7dcd392.json"


def verify_exports():
    if sha256(SNAPSHOT.read_bytes()).hexdigest() != "7172e1a8b6f92cbdcd57ecf9f9217e46de172dd11326746aecb7544769adcbd3":
        raise ValueError("unexpected baseline data")
    with tempfile.TemporaryDirectory(dir=ROOT.parent) as tmp:
        output = Path(tmp) / "snapshot.json"
        subprocess.run([sys.executable, "-B", "scripts/public_api_inventory.py", "--classify",
                        str(SNAPSHOT), "--output", str(output)], cwd=ROOT, check=True,
                       stdout=subprocess.PIPE)
        raw = output.read_bytes()
    fingerprint = sha256(raw).hexdigest()
    if fingerprint != "88726a87dcfbe983eb9e6ed13798f0afd50927231d86ebb7b321cb5c6deb4f02":
        raise ValueError("classification or signature drift")
    data = json.loads(raw)
    rows = data["entries"]
    diff = {"added": ["parrot::api use", "parrot::thread::system::InboundRoots::wait_started function"],
            "changed": ["parrot_api::typed_channel::consume_one function"], "removed": []}
    if data["differences"] != diff or len(rows) != 44634 or len(data["summary"]["profiles"]) != 20:
        raise ValueError("unreviewed exports or missing profile")
    for path, row in rows.items():
        if not all(row.get(name) for name in ("owner", "layer", "profiles", "stability")):
            raise ValueError("incomplete record " + path)
        if path.endswith((" macro", " proc_macro")) and not row.get("expansion"):
            raise ValueError("unclassified macro " + path)
    return {"classified_sha256": fingerprint, "entries": len(rows), "summary": data["summary"]}


def run():
    evidence = {"snapshot": verify_exports(), "stages": []}
    for name, size in [("published_channels", 2), ("facade_consumers", 11), ("method_consumers", 13)]:
        command = [sys.executable, "-B", "scripts/check_" + name + ".py"]
        result = subprocess.run(command, check=True, cwd=ROOT, stdout=subprocess.PIPE)
        record = json.loads(result.stdout)
        if record["passed"] is not True or len(record["stages"]) != size:
            raise ValueError(name + " did not run all cases")
        evidence["stages"].append({"name": name, "command": command, "exit_code": result.returncode,
                                   "results": record["stages"]})
    evidence["passed"] = True
    print(json.dumps(evidence, indent=2))


if __name__ == "__main__":
    run()
