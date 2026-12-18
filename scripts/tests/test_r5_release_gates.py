import importlib.util
import unittest
from pathlib import Path


SPEC = importlib.util.spec_from_file_location("r5_gate_checker", Path(__file__).parent.parent / "check_r5_release_gates.py")
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class R5GateCheckerTests(unittest.TestCase):
    def participant(self, ident, seconds=300):
        return {
            "id": ident,
            "first_use": True,
            "language": "rust",
            "started_at": "2026-12-18T00:00:00Z",
            "ended_at": "2026-12-18T00:05:00Z",
            "net_seconds": seconds,
            "completed": True,
            "exit_code": 0,
            "log_sha256": "a" * 64,
            "blocking_reason": "none",
        }

    def test_first_use_requires_five_and_four_fast(self):
        report = {"passed": True, "participants": [self.participant(str(i), 300) for i in range(5)]}
        result = MODULE.validate_first_use(report)
        self.assertTrue(result["passed"])
        report["participants"] = report["participants"][:4]
        self.assertFalse(MODULE.validate_first_use(report)["passed"])

    def test_first_use_rejects_missing_log_digest(self):
        participant = self.participant("u1")
        participant["log_sha256"] = "missing"
        report = {"passed": True, "participants": [participant] * 5}
        self.assertFalse(MODULE.validate_first_use(report)["passed"])

    def matrix(self, platform="macOS 15 arm64", ignored=0):
        stages = []
        for name in ("debug-default", "debug-legacy", "release-default", "release-legacy"):
            stages.append({"name": name, "exit_code": 0, "tests": 42, "binary_count": 16, "ignored": ignored, "filtered": 0, "missing": 0})
        return {"passed": True, "platform": platform, "stages": stages}

    def test_matrix_rejects_linux_and_ignored(self):
        self.assertFalse(MODULE.validate_macos_matrix(self.matrix("Linux x86_64"))["passed"])
        self.assertFalse(MODULE.validate_macos_matrix(self.matrix(ignored=1))["passed"])
        self.assertTrue(MODULE.validate_macos_matrix(self.matrix())["passed"])

    def test_rollback_requires_every_scenario(self):
        checks = {name: True for name in (
            "old_read", "current_read", "old_lock_new_package_rejected",
            "new_lock_old_package_rejected", "mixed_macro_rejected", "old_derived_rejected",
            "upgrade", "rollback", "old_consumer_unchanged",
        )}
        self.assertTrue(MODULE.validate_macos_rollback({"passed": True, "platform": "Darwin 24", "checks": checks})["passed"])
        del checks["rollback"]
        self.assertFalse(MODULE.validate_macos_rollback({"passed": True, "platform": "Darwin 24", "checks": checks})["passed"])


if __name__ == "__main__":
    unittest.main()
