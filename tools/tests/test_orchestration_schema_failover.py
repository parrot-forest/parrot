"""Evidence and placement checks for signed schema recovery."""
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1]), *sys.path]):
    import orchestration_schema_failover as controller


class SchemaRecoveryTests(unittest.TestCase):
    backend = "SCHEMA_BACKEND linux promoted unix reader"
    vm = "SCHEMA_VM validated 5 6"
    summary = "test result: ok. 1 passed; 0 failed; 0 ignored"

    def recover(self, case, markers, code=0):
        out = "\n".join([*markers, f"SCHEMA_PHASE recover {case}", self.summary])
        result = subprocess.CompletedProcess([], code, out)
        args = SimpleNamespace(remote_bin="/worker")
        with patch.object(controller, "recovery_command", return_value=["remote"]), \
             patch.object(controller.subprocess, "run", return_value=result):
            return controller.participant(args, {}, case, "recover", link="/db")

    def test_remote_success_requires_correct_vm_response(self):
        for case in ("active", "rotated"):
            self.assertEqual(self.recover(case, [self.backend, self.vm]), "linux")
            for extra in ([], [self.vm, self.vm], ["SCHEMA_VM validated 5 7"]):
                with self.subTest(case=case, extra=extra), self.assertRaises(RuntimeError):
                    self.recover(case, [self.backend, *extra])

    def test_revocation_must_prevent_execution(self):
        self.assertEqual(self.recover("revoked", [self.backend]), "linux")
        with self.assertRaises(RuntimeError):
            self.recover("revoked", [self.backend, self.vm])

    def test_rejects_conflicting_backend_or_phase_and_process_failure(self):
        for markers in ([], [self.backend, self.backend],
                        [self.backend.replace("linux", "macos")],
                        [self.backend.replace("reader", "admin")],
                        [self.backend, "SCHEMA_PHASE recover revoked"]):
            with self.subTest(markers=markers), self.assertRaises(RuntimeError):
                self.recover("active", [*markers, self.vm])
        with self.assertRaises(RuntimeError):
            self.recover("active", [self.backend, self.vm], code=1)

    def test_missing_remote_socket_never_launches_local_fallback(self):
        with patch.object(controller.subprocess, "run") as launch:
            for worker, socket in (("/worker", None), (None, "/db")):
                with self.assertRaisesRegex(RuntimeError, "socket location"):
                    controller.participant(SimpleNamespace(remote_bin=worker), {}, "active",
                                           "recover", link=socket)
            launch.assert_not_called()
