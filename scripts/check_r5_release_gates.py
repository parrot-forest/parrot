#!/usr/bin/env python3
"""Fail-closed R5 release gate evaluation for Parrot.

The checker consumes the existing progress contract and evidence batches.  It
does not change task state and never infers a platform result from another
platform.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from pathlib import Path
from typing import Any


GATES = (
    ("T29-04.03", "首次使用者独立计时"),
    ("T33-02.01", "macOS 四格消费者矩阵"),
    ("T35-06.03", "macOS 双仓升级回退"),
    ("T33-04.03", "同版候选逐条发布签核"),
)
R5_TASKS = tuple(f"T{phase:02d}-{part:02d}" for phase, parts in (
    (29, 4), (30, 4), (31, 4), (32, 3), (33, 4), (34, 4), (35, 6)
) for part in range(1, parts + 1))


def _fail(reason: str, **extra: Any) -> dict[str, Any]:
    result = {"passed": False, "reason": reason}
    result.update(extra)
    return result


def _pass(detail: str, **extra: Any) -> dict[str, Any]:
    result = {"passed": True, "detail": detail}
    result.update(extra)
    return result


def validate_first_use(report: dict[str, Any]) -> dict[str, Any]:
    """Validate the exact anonymous participant contract from FIRST-USE.md."""
    if report.get("passed") is not True:
        return _fail("首次使用报告未声明 passed=true")
    participants = report.get("participants")
    if type(participants) is not list or len(participants) < 5:
        return _fail("participants 必须至少包含五条匿名记录", count=len(participants) if isinstance(participants, list) else 0)
    required = {
        "id", "first_use", "language", "started_at", "ended_at",
        "net_seconds", "completed", "exit_code", "log_sha256", "blocking_reason",
    }
    invalid = []
    fast = 0
    for participant in participants:
        if not isinstance(participant, dict) or not required <= participant.keys():
            invalid.append(participant.get("id", "unknown") if isinstance(participant, dict) else "unknown")
            continue
        if participant["first_use"] is not True or participant["completed"] is not True or participant["exit_code"] != 0:
            invalid.append(str(participant["id"]))
            continue
        seconds = participant["net_seconds"]
        if type(seconds) not in (int, float) or seconds < 0:
            invalid.append(str(participant["id"]))
        elif seconds <= 600:
            fast += 1
        if not re.fullmatch(r"[0-9a-f]{64}", str(participant["log_sha256"])):
            invalid.append(str(participant["id"]))
    if invalid:
        return _fail("存在缺字段、非首次使用者、失败退出或非法日志摘要", invalid=sorted(set(invalid)))
    if fast < 4:
        return _fail("十分钟内完成的参与者少于四人", fast=fast, total=len(participants))
    return _pass("五名首次使用者均完成，至少四名净操作时间不超过十分钟", fast=fast, total=len(participants))


def validate_macos_matrix(report: dict[str, Any]) -> dict[str, Any]:
    if report.get("passed") is not True:
        return _fail("macOS 矩阵报告未声明 passed=true")
    platform = str(report.get("platform", ""))
    if "Darwin" not in platform and "macOS" not in platform:
        return _fail("矩阵平台不是 macOS", platform=platform)
    stages = report.get("stages")
    names = {stage.get("name") for stage in stages} if isinstance(stages, list) else set()
    expected = {"debug-default", "debug-legacy", "release-default", "release-legacy"}
    if names != expected:
        return _fail("macOS 矩阵必须恰好包含四个组合", stages=sorted(str(name) for name in names))
    invalid = []
    for stage in stages:
        if stage.get("exit_code") != 0 or stage.get("tests") != 42 or stage.get("binary_count") != 16:
            invalid.append(stage.get("name", "unknown"))
        if stage.get("ignored") != 0 or stage.get("filtered") != 0 or stage.get("missing") != 0:
            invalid.append(stage.get("name", "unknown"))
    if invalid:
        return _fail("macOS 矩阵存在失败、数量不符、ignored、filtered 或缺项", invalid=sorted(set(invalid)))
    return _pass("macOS Debug/Release 与 default/legacy 四格均通过", cells=4, tests=168)


def validate_macos_rollback(report: dict[str, Any]) -> dict[str, Any]:
    if report.get("passed") is not True:
        return _fail("macOS 双仓回退报告未声明 passed=true")
    platform = str(report.get("platform", ""))
    if "Darwin" not in platform and "macOS" not in platform:
        return _fail("回退平台不是 macOS", platform=platform)
    required = {
        "old_read", "current_read", "old_lock_new_package_rejected",
        "new_lock_old_package_rejected", "mixed_macro_rejected", "old_derived_rejected",
        "upgrade", "rollback", "old_consumer_unchanged",
    }
    checks = report.get("checks")
    if not isinstance(checks, dict) or set(checks) != required or any(value is not True for value in checks.values()):
        return _fail("双仓回退必须逐项记录九个场景且全部通过", checks=checks if isinstance(checks, dict) else {})
    return _pass("macOS 双仓升级、混用拒绝、回退和旧消费者均通过", checks=len(required))


def _load_report(root: Path, batch: dict[str, Any]) -> tuple[dict[str, Any] | None, str | None]:
    relative = batch.get("report")
    if not isinstance(relative, str) or not relative or Path(relative).is_absolute():
        return None, "证据报告路径不是仓库相对路径"
    path = (root / relative).resolve()
    if root.resolve() not in path.parents or not path.is_file():
        return None, "证据报告不存在或越出仓库"
    raw = path.read_bytes()
    expected = batch.get("sha256")
    actual = hashlib.sha256(raw).hexdigest()
    if not isinstance(expected, str) or actual != expected:
        return None, "证据报告 SHA256 与 tracker 记录不一致"
    try:
        value = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None, "证据报告不是 UTF-8 JSON"
    if not isinstance(value, dict):
        return None, "证据报告顶层不是对象"
    return value, None


def _step(state: dict[str, Any], step_id: str) -> dict[str, Any] | None:
    for task in state["tasks"]:
        for step in task.get("steps", []):
            if step.get("id") == step_id:
                return step
    return None


def _task(state: dict[str, Any], task_id: str) -> dict[str, Any] | None:
    return next((item for item in state["tasks"] if item.get("id") == task_id), None)


def _batch(state: dict[str, Any], evidence_id: str) -> dict[str, Any] | None:
    return next((item for item in state["notes"].get("batches", []) if item.get("id") == evidence_id), None)


def _evidence_batch_for_step(state: dict[str, Any], step_id: str) -> dict[str, Any] | None:
    step = _step(state, step_id)
    if not step:
        return None
    evidence_id = step.get("evidence_id")
    if evidence_id:
        return _batch(state, evidence_id)
    task_id = step_id.rsplit(".", 1)[0]
    task = _task(state, task_id)
    if not task:
        return None
    # Some external gates intentionally have no step evidence until the human
    # record exists.  Resolve the task's preparatory report for diagnostics,
    # while still requiring the step itself to become verified.
    candidates = task.get("evidence_ids", [])
    preferred = next((item for item in candidates if "first" in item or "matrix" in item or "rollback" in item), None)
    return _batch(state, preferred or (candidates[0] if candidates else ""))


def _task_status(state: dict[str, Any], task_id: str) -> str | None:
    task = next((item for item in state["tasks"] if item.get("id") == task_id), None)
    return task.get("status") if task else None


def evaluate(root: Path) -> dict[str, Any]:
    root = root.resolve()
    sys.path.insert(0, str(root))
    try:
        from tools.progress_tracker import load_state
        state = load_state(root)
    except Exception as error:  # pragma: no cover - contract errors are integration-only
        return {"schema_version": 1, "passed": False, "error": f"进度合同检查失败：{error}"}

    gates: list[dict[str, Any]] = []
    first_step = _step(state, "T29-04.03")
    first_batch = _evidence_batch_for_step(state, "T29-04.03")
    first_report, first_error = _load_report(root, first_batch) if first_batch else (None, "缺少首次使用证据")
    first_result = validate_first_use(first_report) if first_report else _fail(first_error or "缺少首次使用证据")
    first_result.update({"id": "T29-04.03", "title": "首次使用者独立计时", "step_status": first_step.get("status") if first_step else None})
    if first_result["passed"] and first_result["step_status"] != "已验证":
        first_result = _fail("首次使用报告通过但 tracker 小步尚未标记已验证", **{k: v for k, v in first_result.items() if k not in {"passed", "reason"}})
    gates.append(first_result)

    matrix_step = _step(state, "T33-02.01")
    matrix_batch = _evidence_batch_for_step(state, "T33-02.01")
    matrix_report, matrix_error = _load_report(root, matrix_batch) if matrix_batch else (None, "缺少 macOS 矩阵证据")
    matrix_result = validate_macos_matrix(matrix_report) if matrix_report else _fail(matrix_error or "缺少 macOS 矩阵证据")
    matrix_result.update({"id": "T33-02.01", "title": "macOS 四格消费者矩阵", "step_status": matrix_step.get("status") if matrix_step else None})
    if matrix_result["passed"] and matrix_result["step_status"] != "已验证":
        matrix_result = _fail("macOS 矩阵通过但 tracker 小步尚未标记已验证", **{k: v for k, v in matrix_result.items() if k not in {"passed", "reason"}})
    gates.append(matrix_result)

    rollback_step = _step(state, "T35-06.03")
    rollback_batch = _evidence_batch_for_step(state, "T35-06.03")
    rollback_report, rollback_error = _load_report(root, rollback_batch) if rollback_batch else (None, "缺少 macOS 双仓回退证据")
    rollback_result = validate_macos_rollback(rollback_report) if rollback_report else _fail(rollback_error or "缺少 macOS 双仓回退证据")
    rollback_result.update({"id": "T35-06.03", "title": "macOS 双仓升级回退", "step_status": rollback_step.get("status") if rollback_step else None})
    if rollback_result["passed"] and rollback_result["step_status"] != "已验证":
        rollback_result = _fail("macOS 回退通过但 tracker 小步尚未标记已验证", **{k: v for k, v in rollback_result.items() if k not in {"passed", "reason"}})
    gates.append(rollback_result)

    pending = [task_id for task_id in R5_TASKS if _task_status(state, task_id) != "已验证"]
    signoff_step = _step(state, "T33-04.03")
    signoff = _pass("T29 至 T35 所有主任务均已验证") if not pending and signoff_step and signoff_step.get("status") == "已验证" else _fail(
        "最终签核依赖仍未全部退出", pending_tasks=pending, step_status=signoff_step.get("status") if signoff_step else None)
    signoff.update({"id": "T33-04.03", "title": "同版候选逐条发布签核"})
    gates.append(signoff)

    passed = all(gate.get("passed") is True for gate in gates)
    return {
        "schema_version": 1,
        "passed": passed,
        "project": state.get("project_name"),
        "generated_at": state.get("generated_at"),
        "task_summary": state.get("states"),
        "step_summary": state.get("step_summary"),
        "gates": gates,
        "limits": "只有四个门禁和全部依赖均通过时才返回 passed=true。该检查不会修改 TASKS 或证据。",
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("."))
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    result = evaluate(args.root)
    payload = json.dumps(result, ensure_ascii=False, indent=2) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(payload, encoding="utf-8")
    else:
        sys.stdout.write(payload)
    return 0 if result.get("passed") is True else 2


if __name__ == "__main__":
    raise SystemExit(main())
