#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Audit the tracked R5 release decision without changing task or evidence files."""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
from tools.progress_tracker import load_state, within
import check_legacy_upgrade as legacy
from scheme_inventory import check_names

R5_TASKS = {
    f"T{phase}-{number:02d}" for phase, count in enumerate((4, 4, 4, 3, 4, 4, 6), 29)
    for number in range(1, count + 1)
}
R5_STEPS = {f"{task}.{i:02d}" for task in R5_TASKS for i in range(1, 4)}
RELEASE_DEPS = {"T25-02", "T26-03", "T27-03"}
PLATFORMS = {"Linux", "Darwin"}
PROFILES = {"debug", "release"}
SWITCHES = {"macros": "parrot-actor/actor-macros",
            "legacy": "parrot-actor/parrot_envelope_legacy",
            "unified": "parrot-actor/parrot_envelope_legacy,parrot-actor/actor-macros"}
PHASES = ("published", "upgrade", "disable", "rollback")
ROLLBACK = {
    "old_read", "current_read", "old_lock_new_package_rejected",
    "new_lock_old_package_rejected", "macro_and_derive_coexist",
    "module_upgrade", "module_rollback", "old_consumer_unchanged",
    "without_vm", "restored_business", "retired_grants_rejected", "resources_released",
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def unique_keys(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), "JSON 含有重复字段")
    return obj


def sha(data):
    return hashlib.sha256(data).hexdigest()


def valid_hash(value, length=64):
    return isinstance(value, str) and re.fullmatch(f"[a-f0-9]{{{length}}}", value)


def nonempty(value):
    return isinstance(value, str) and bool(value.strip())


def success(entry):
    require(entry["passed"] is True, "存在未通过的记录")
    for field in ("exit_code", "failed", "missing", "ignored", "filtered"):
        number = entry[field] if field == "exit_code" else entry.get(field, 0)
        require(type(number) is int and number == 0, f"{field} 缺失或异常")
    cmd = entry["command"]
    require((nonempty(cmd) or isinstance(cmd, list) and cmd and all(map(nonempty, cmd)))
            and valid_hash(entry["log_sha256"]), "缺少命令或日志摘要")


def validate_first_use(report):
    people = report["participants"]
    require(isinstance(people, list) and len(people) >= 5, "缺少五位首次使用者的独立记录")
    ids, logs, fast = set(), set(), 0
    for p in people:
        require(nonempty(p["id"]) and p["id"].strip() not in ids, "参与者编号重复或为空")
        ids.add(p["id"].strip())
        require(valid_hash(p["log_sha256"]) and p["log_sha256"] not in logs, "日志缺失或重复")
        logs.add(p["log_sha256"])
        require(p["first_use"] is True and p["completed"] is True and p["independent"] is True
                and p["language"] in ("zh", "en") and nonempty(p["blocking_reason"]),
                "首次使用、独立完成、语言或阻塞记录不符合要求")
        require(type(p["exit_code"]) is int and p["exit_code"] == 0 and p["output"] == "2\n5\n",
                "计数器结果或退出码不符")
        start, end = (datetime.fromisoformat(p[key].replace("Z", "+00:00"))
                      for key in ("started_at", "ended_at"))
        require(start.utcoffset() is not None and end.utcoffset() is not None, "计时缺少时区")
        times = [p[key] for key in ("download_seconds", "compile_seconds", "net_seconds")]
        require(all(type(t) is int and t >= 0 for t in times) and times[-1] > 0
                and sum(times) == (end - start).total_seconds(), "耗时与扣除记录不一致")
        fast += times[-1] <= 600
    require(fast >= 4, "十分钟内完成人数不足四人")


# Keep the evidence reader usable on Python 3.10 without the packaging toolchain.
R5_PACKAGES = {f"parrot-{name}": "0.1.0" for name in (
    "abi", "actor", "api", "api-derive", "app", "config", "cpp-tls", "flume",
    "node", "remote", "rumqttc", "wasm",
)}


def archive_inventory(artifacts):
    versions = R5_PACKAGES
    expected = {name: f"{name}-{version}.crate" for name, version in versions.items()}
    require(isinstance(artifacts, dict) and len(expected) == 12
            and set(artifacts) == set(expected.values()) and all(map(valid_hash, artifacts.values()))
            and len(set(artifacts.values())) == 12, "发行包名称、版本或摘要不符")
    return {name: artifacts[filename] for name, filename in expected.items()}


def consumer_inputs():
    files = legacy.sources(Path("scripts/fixtures/actor-compat/contracts.rs"))
    return {wire: (sha((legacy.BASE + (legacy.WIRE if wire else legacy.LOCAL)).encode()),
                   {key: sha(data) for key, data in files.items() if (key == "consumer") == wire})
            for wire in (False, True)}


def validate_api_cell(cell, candidate):
    require(cell["commit"] == candidate["parrot"] and cell["release_lock"] == candidate["release_lock"],
            "包外消费者的候选或发行锁不符")
    artifacts = cell["archives"]
    require(artifacts == candidate["archives"], "消费的归档与冻结包不符")
    packages = archive_inventory(artifacts)
    fixtures = consumer_inputs()
    expected = Counter((phase, feature, count) for phase in PHASES
                       for feature, count in [("", 18), ("", 1), ("remote", 2), ("remote-protobuf", 3)])
    expected.update((phase, feature, 18) for phase, feature in SWITCHES.items())
    actual, inputs, installed = Counter(), {}, {}
    for row in cell["records"]:
        names = row["tests"]
        require(isinstance(names, list) and len(names) == len(set(names)) and all(map(nonempty, names)),
                "独立消费者测试名缺失或重复")
        phase, feature = row["phase"], row["feature"]
        actual[phase, feature, len(names)] += 1
        require(row["runtime"] == cell["runtime"] and row["release"] is (cell["profile"] == "release"),
                "Tokio 或构建模式不符")
        wire = len(names) != 18
        key = "api-" + feature if wire else "actor"
        require(not wire or feature in legacy.CASES, "未知 Wire 特性")
        cases = (list(legacy.CASES.values())[:list(legacy.CASES).index(feature) + 1]
                 if wire else legacy.ACTOR_TESTS)
        require(sorted(names) == sorted(cases) and row["command"] == legacy.test_command(feature, row["release"]),
                "旧消费者测试名或实际编译参数不符")
        spec = row["manifest"], row["sources"], sorted(names)
        require(spec[:2] == fixtures[wire]
                and inputs.setdefault(key, spec) == spec, "升级改变了消费者源码、清单或用例")
        deps = {"parrot-api", "parrot-api-derive", "parrot-flume"}
        if not wire:
            deps.update({"parrot-actor", "parrot-config"})
        require(valid_hash(row["lock"]) and set(row["archives"]) == deps
                and all(map(valid_hash, row["archives"].values())) and nonempty(row["tokio"]),
                "旧消费者锁或依赖异常")
        installed[phase, key] = row["lock"], row["archives"], row["tokio"]
        if phase not in ("published", "rollback"):
            require(row["archives"] == {name: packages[name] for name in deps}, "包名与冻结摘要不匹配")
    require(actual == expected, "独立消费者缺少完整的 19 组、150 个用例")
    for key in inputs:
        old, new, disabled, restored = (installed[phase, key] for phase in PHASES)
        require(old == restored and new == disabled and new[1] != old[1] and new[0] != old[0],
                "旧包恢复或关闭新特性失败")
    require(all(installed[phase, "actor"] == installed["upgrade", "actor"] for phase in SWITCHES),
            "宏或旧派生开关改变了依赖")
    require(all(installed[phase, "api-"] == installed[phase, "api-" + feature]
                for phase in PHASES for feature in legacy.CASES), "Wire 开关改变了依赖")
    return inputs


def validate_matrix(report):
    candidate = report["candidate"]
    inputs = {}
    for kind, variants in (("api", {"standard", "project"}), ("scheme", {"default", "legacy"})):
        required = {(os, profile, variant) for os in PLATFORMS for profile in PROFILES for variant in variants}
        for cell in report[kind]:
            success(cell)
            variant = cell["runtime" if kind == "api" else "features"]
            key = cell["platform"], cell["profile"], variant
            require(key in required, f"{kind} 组合重复或平台错误 {key}")
            required.remove(key)
            if kind == "api":
                observed = validate_api_cell(cell, candidate)
                require(inputs.setdefault(kind, observed) == observed, "跨平台消费者不一致")
            else:
                require(cell["source"] == candidate["parrot"] and cell["vm"] == candidate["scheme"]
                        and all(cell[key] == candidate[key] for key in ("bridge_lock", "vm_lock")),
                        "Scheme 源码或锁不符")
                require("actor-macros" in cell["actor"]
                        and ("parrot_envelope_legacy" in cell["actor"]) == (variant == "legacy"),
                        "适配器编译特性错误")
                binaries = cell["results"]
                require(len(binaries) == len({b["binary"] for b in binaries}) == 16 and
                        all(valid_hash(b["sha256"]) and nonempty(b["binary"]) for b in binaries),
                        "适配器二进制缺少摘要、重复或数量错误")
                check_names([name for b in binaries for name in b["tests"]])
        require(not required, f"{kind} 缺少组合 {sorted(required)}")


def validate_rollback(report):
    pending = PLATFORMS.copy()
    for row in report["platforms"]:
        require(row["platform"] in pending, "回退平台重复或不支持")
        pending.remove(row["platform"])
        require(row["candidate"] == report["candidate"], "回退使用其他候选")
        require(row["old_lock"] == row["restored_lock"] != row["current_lock"]
                and valid_hash(row["old_lock"]) and valid_hash(row["current_lock"])
                and row["consumer_before"] == row["consumer_after"]
                and valid_hash(row["consumer_before"]), "回退锁或旧消费者源码不符")
        require(row["results"] == [770, 771, 770], "升级回退业务值错误")
        require(set(row["checks"]) == ROLLBACK, "双仓回退场景不全")
        for check in row["checks"].values():
            success(check)
    require(not pending, f"缺少回退平台 {sorted(pending)}")


def git(root, *args):
    return subprocess.check_output(["git", *args], cwd=root)


def verify_candidate(root, candidate):
    vm = root.parent / "parrot-scheme-rust"
    for field in ("parrot", "scheme", "docs"):
        require(valid_hash(candidate[field], 40), "需要完整的双仓与文档提交")
    src = candidate["parrot"]
    require(git(root, "rev-parse", src + ":docs").decode().strip() == candidate["docs"],
            "文档不是源码提交固定的子模块")
    for repo, revision in [(root, src), (vm, candidate["scheme"]), (root / "docs", candidate["docs"])]:
        git(repo, "merge-base", "--is-ancestor", revision, "HEAD")
        require(not git(repo, "status", "--porcelain", "--ignore-submodules=all"), "候选工作树有修改")
    require(not git(root, "diff", "--name-only", src, "HEAD", "--", ".", ":(exclude)docs"),
            "候选冻结后有代码变动")
    require(git(vm, "rev-parse", "HEAD").decode().strip() == candidate["scheme"], "VM 版本不同")
    require(not git(root / "docs", "diff", "--name-only", candidate["docs"], "HEAD", "--", ".",
                    ":(exclude)progress", ":(exclude)TASKS.md", ":(exclude)EXECUTION-PLAN.md"),
            "冻结后修改了发布文档")
    for key, path in (("workspace_lock", root / "Cargo.lock"),
                      ("bridge_lock", root / "interop/scheme/Cargo.lock"),
                      ("vm_lock", vm / "Cargo.lock"),
                      ("release_lock", root / "scripts/release/Cargo.lock")):
        require(sha(path.read_bytes()) == candidate[key], f"锁文件不符 {key}")
    archive_inventory(candidate["archives"])


def validate_freeze(report):
    require(report["critical_defects"] == [] and nonempty(report["reviewer"]),
            "关键缺陷仍未处置或缺少复核")
    success(report["protocol_vectors"])
    require(valid_hash(report["protocol_vectors"]["vectors_sha256"]), "缺少协议向量摘要")
    require(report["supported_platforms"] == ["Darwin", "Linux"], "支持矩阵不全")


def validate_signoff(report):
    require(nonempty(report["reviewer"]) and nonempty(report["owner"])
            and report["reviewer"].strip() != report["owner"].strip(), "缺少独立复核")
    require(set(report["decisions"]) == R5_STEPS and all(
        item["approved"] is True and nonempty(item["basis"]) and nonempty(item["reproduce"])
        for item in report["decisions"].values()), "缺少逐步裁定、依据或复现命令")


GATES = {
    "T33-04.01": validate_freeze,
    "T29-04.03": validate_first_use,
    "T33-02.01": validate_matrix,
    "T35-06.03": validate_rollback,
    "T33-04.03": validate_signoff,
}


def pending_tasks(tasks):
    pending, seen = set(), set()
    queue = list(R5_TASKS | RELEASE_DEPS)
    while queue:
        key = queue.pop()
        if key in seen:
            continue
        seen.add(key)
        if key not in tasks or tasks[key]["status"] != "已验证":
            pending.add(key)
        if key in tasks:
            queue.extend(tasks[key]["dependencies"])
    return sorted(pending)


def read_report(root, step, batches):
    identity = step["evidence_id"]
    require(identity in batches, "小步尚无专属证据")
    batch = batches[identity]
    require(batch["repository"] == "main" and batch["passed"] is True, "证据范围或阶段错误")
    raw = within(root, batch["report"]).read_bytes()
    require(sha(raw) == batch["sha256"], "证据摘要不符")
    report = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_keys)
    steps = report.get("verified_steps")
    require(report.get("id") == identity and report.get("passed") is True
            and isinstance(steps, list) and step["id"] in steps,
            "缺少对应小步的成功裁定")
    return report


def audit(root, state):
    tasks = {task["id"]: task for task in state["tasks"]}
    steps = {step["id"]: step for key, task in tasks.items() if key in R5_TASKS for step in task["steps"]}
    batches = {entry["id"]: entry for entry in state["notes"]["batches"]}
    pending = pending_tasks(tasks)
    incomplete = sorted(k for k in R5_STEPS if steps.get(k, {}).get("status") != "已验证")
    gates, candidate = [], None
    for key, validate in GATES.items():
        step = steps.get(key, {})
        errors = []
        if step.get("status") != "已验证":
            errors.append("尚未验收")
        try:
            report = read_report(root, step, batches)
            validate(report)
            if key == "T33-04.01":
                verify_candidate(root, report["candidate"])
                candidate = report["candidate"]
            else:
                require(candidate is not None and report["candidate"] == candidate, "未绑定同一冻结候选")
            if key == "T33-04.03":
                for sid in R5_STEPS - {key}:
                    batch = batches[steps[sid]["evidence_id"]]
                    require(report["decisions"][sid]["sha256"] == batch["sha256"],
                            f"签核与小步证据不符 {sid}")
        except (KeyError, ValueError, TypeError, AttributeError, OSError, subprocess.CalledProcessError) as exc:
            errors.append(str(exc))
        if key == "T33-04.03" and (pending or incomplete or state["warnings"] or set(steps) != R5_STEPS):
            errors.append("前置依赖、87 步或跟踪器检查未通过")
        gates.append(dict(id=key, step_status=step.get("status"), evidence=step.get("evidence_id"),
                          passed=not errors, reasons=errors))
    return dict(schema_version=2, generated_at=state["generated_at"], gates=gates,
                passed=all(row["passed"] for row in gates), candidate=candidate,
                pending_tasks=pending, incomplete_steps=incomplete, warnings=state["warnings"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    root = args.root.resolve()
    try:
        result = audit(root, load_state(root))
    except (ValueError, KeyError, OSError, TypeError, AttributeError, IndexError) as exc:
        result = {"schema_version": 2, "passed": False, "error": str(exc)}
    payload = json.dumps(result, ensure_ascii=False, indent=2) + "\n"
    if args.output:
        dest = args.output.resolve()
        if dest.is_relative_to(root) or dest.is_relative_to((root.parent / "parrot-scheme-rust").resolve()):
            parser.error("use a new file outside both repositories")
        try:
            with dest.open("x", encoding="utf-8") as out:
                out.write(payload)
        except OSError as exc:
            parser.error(str(exc))
    else:
        sys.stdout.write(payload)
    return 0 if result["passed"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
