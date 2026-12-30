"""Evidence and placement checks for signed schema recovery."""
from contextlib import ExitStack
import json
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
    waiting = "SCHEMA_APPROVAL waiting 3"
    completed = "SCHEMA_APPROVAL completed 3 7 7 8 1"
    pending = dict(application="app", runtime="consumer", tenant="tenant-a",
                   run="pending-invoice", task="approve-price", kind="approval",
                   resumable=True, waiting=True, terminal=False, completed=False, in_flight=False,
                   version=3, receipt="receipt", checkpoint="before")
    finished = dict(pending, waiting=False, terminal=True, completed=True, version=7,
                    checkpoint="after")
    summary = "test result: ok. 1 passed; 0 failed; 0 ignored"

    def recover(self, case, markers, code=0, authority=None):
        if authority is None:
            authority = [{"active": "SCHEMA_AUTHORITY 1 true", "revoked": "SCHEMA_AUTHORITY 2 false",
                          "rotated": "SCHEMA_AUTHORITY 3 true",
                          "root-rotated": "SCHEMA_AUTHORITY 2 true"}.get(case, "SCHEMA_AUTHORITY 1 true")]
        markers = [*markers, *authority]
        out = "\n".join([*markers, f"SCHEMA_PHASE recover {case}", self.summary])
        result = subprocess.CompletedProcess([], code, out)
        args = SimpleNamespace(remote_bin="/worker")
        with patch.object(controller, "recovery_command", return_value=["remote"]), \
             patch.object(controller.subprocess, "run", return_value=result):
            return controller.participant(args, {}, case, "recover", link="/db")

    def test_remote_success_requires_correct_vm_response(self):
        for case in ("active", "rotated", "root-rotated"):
            worker, markers = self.recover(case, [self.backend, self.vm, self.completed])
            self.assertEqual(worker, "linux")
            controller.verify_approval(self.pending, self.finished, case, markers)
            for extra in ([], [self.vm, self.vm], ["SCHEMA_VM validated 5 7"]):
                with self.subTest(case=case, extra=extra), self.assertRaises(RuntimeError):
                    self.recover(case, [self.backend, *extra])

    def test_root_change_requires_a_distinct_deployment_marker(self):
        args = SimpleNamespace(remote_bin=None, exe="participant")
        good = "SCHEMA_ROOT transitioned 1 2"
        for markers in ([], [good,good], ["SCHEMA_ROOT transitioned 1 3"]):
            output = "\n".join([*markers, "SCHEMA_PHASE deploy root-rotated", self.summary])
            with patch.object(controller.subprocess, "run",
                              return_value=subprocess.CompletedProcess([], 0, output)):
                with self.subTest(markers=markers), self.assertRaisesRegex(RuntimeError, "root transition"):
                    controller.participant(args, {}, "root-rotated", "deploy")

    def test_authority_must_be_reported_once_and_match_the_epoch(self):
        for signals in ([], ["SCHEMA_AUTHORITY 2 true"], ["SCHEMA_AUTHORITY 1 true"]*2):
            with self.subTest(signals=signals), self.assertRaisesRegex(RuntimeError, "signed schema authority"):
                self.recover("active", [self.backend, self.vm], authority=signals)
        with self.assertRaisesRegex(RuntimeError, "signed schema authority"):
            self.recover("revoked", [self.backend], authority=["SCHEMA_AUTHORITY 2 true"])

    def test_revocation_must_prevent_execution(self):
        self.assertEqual(self.recover("revoked", [self.backend]), ("linux", []))
        controller.verify_approval(self.pending, self.pending, "revoked", [])
        with self.assertRaises(RuntimeError):
            self.recover("revoked", [self.backend, self.vm])

    def test_waiting_approval_is_bound_to_the_run_and_receipt(self):
        controller.verify_pending(self.pending, "app", [self.waiting])
        for change in (dict(tenant="other"), dict(run="other"), dict(task="other"),
                       dict(receipt=None), dict(version=4), dict(resumable=False),
                       dict(terminal=True), dict(waiting=False), dict(completed=None)):
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                controller.verify_pending(dict(self.pending, **change), "app", [self.waiting])

    def test_recovery_checks_versions_output_and_call_count(self):
        for markers in ([], [self.completed] * 2, ["SCHEMA_APPROVAL completed 2 7 7 8 1"],
                        ["SCHEMA_APPROVAL completed 3 8 7 8 1"], ["SCHEMA_APPROVAL completed 3 7 7 9 1"],
                        ["SCHEMA_APPROVAL completed 3 7 7 8 2"]):
            with self.subTest(markers=markers), self.assertRaises(RuntimeError):
                _, reported = self.recover("active", [self.backend, self.vm, *markers])
                controller.verify_approval(self.pending, self.finished, "active", reported)

    def test_recovery_requires_terminal_progress_and_unchanged_receipt(self):
        for change in (dict(receipt="other"), dict(run="other"), dict(waiting=True),
                       dict(terminal=False), dict(completed=False), dict(checkpoint="before"),
                       dict(version=3)):
            after = dict(self.finished, **change)
            markers = [f"SCHEMA_APPROVAL completed 3 {after['version']} 7 8 1"]
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                controller.verify_approval(self.pending, after, "rotated", markers)

    def test_revocation_prevents_writes_and_approval_output(self):
        for state, markers in ((self.pending, [self.completed]), (self.finished, []),
                               (dict(self.pending, receipt="other"), [])):
            with self.subTest(state=state, markers=markers), self.assertRaises(RuntimeError):
                controller.verify_approval(self.pending, state, "revoked", markers)

    def test_rejects_conflicting_backend_or_phase_and_process_failure(self):
        for markers in ([], [self.backend, self.backend],
                        [self.backend.replace("linux", "macos")],
                        [self.backend.replace("reader", "admin")],
                        [self.backend, "SCHEMA_PHASE recover revoked"]):
            with self.subTest(markers=markers), self.assertRaises(RuntimeError):
                self.recover("active", [*markers, self.vm])
        with self.assertRaises(RuntimeError):
            self.recover("active", [self.backend, self.vm], code=1)

    def test_invoice_recovery_cannot_fabricate_or_repeat_a_commit(self):
        sent = dict(self.pending, waiting=False, in_flight=True, version=5)
        committed = "SCHEMA_LEDGER committed 5 7 8"
        unresolved = "SCHEMA_LEDGER unknown 5"
        controller.verify_approval(sent, self.finished, "posted", [committed])
        controller.verify_approval(sent, sent, "unposted", [unresolved])
        for case, after, markers in (
                ("posted", self.finished, [committed, committed]),
                ("posted", dict(self.finished, in_flight=True), [committed]),
                ("posted", self.finished, [self.completed]),
                ("unposted", self.finished, [unresolved]),
                ("unposted", sent, [committed]),
                ("unposted", dict(sent, checkpoint="other"), [unresolved])):
            with self.subTest(case=case, markers=markers), self.assertRaises(RuntimeError):
                controller.verify_approval(sent, after, case, markers)

    def test_only_the_selected_dispatch_exit_is_accepted(self):
        args = SimpleNamespace(remote_bin=None, exe="participant")
        for case, code in (("posted", 87), ("unposted", 86)):
            with patch.object(controller.subprocess, "run") as launch:
                launch.return_value = subprocess.CompletedProcess([], code, f"INVOICE_DISPATCH direct {code}")
                controller.participant(args, {}, case, "dispatch")
                with self.assertRaisesRegex(RuntimeError, "dispatch mode"):
                    controller.participant(args, {}, case, "dispatch", mode="resident")
                for wrong in (0, 101, 173 - code):
                    launch.return_value = subprocess.CompletedProcess([], wrong, "")
                    with self.subTest(case=case, code=wrong), self.assertRaises(RuntimeError):
                        controller.participant(args, {}, case, "dispatch")

    def test_recovery_cannot_report_a_different_actor_or_multiple_modes(self):
        for extra in ([], ["INVOICE_RECOVERY restartable"], ["INVOICE_RECOVERY direct"]*2):
            with self.subTest(extra=extra), self.assertRaisesRegex(RuntimeError, "recovery mode"):
                self.recover("posted", [self.backend,self.vm,*extra])

    def test_independent_cluster_requires_a_different_system_id(self):
        for identity in ("42", "", "invalid"):
            with self.subTest(identity=identity), ExitStack() as stack, \
                 patch.object(controller, "instance"), \
                 patch.object(controller, "sql", side_effect=[identity, "42"]):
                with self.assertRaisesRegex(RuntimeError, "different PostgreSQL clusters"):
                    controller.independent_ledger(stack, None, {}, None)

    def test_offline_worker_cannot_report_regular_recovery(self):
        args = SimpleNamespace(remote_bin=None, exe="participant")
        for marker in ("SCHEMA_PHASE recover posted", "SCHEMA_VM validated 5 6"):
            out = "\n".join([self.backend, "INVOICE_RECOVERY resident",
                             "SCHEMA_PHASE offline posted", marker, self.summary])
            with patch.object(controller.platform, "system", return_value="Linux"), \
                 patch.object(controller.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, out)):
                with self.subTest(marker=marker), self.assertRaises(RuntimeError):
                    controller.participant(args, {}, "posted", "offline", mode="resident")

    def test_ledger_outage_needs_stop_evidence_and_unchanged_data(self):
        pending = json.dumps({"version": 5, "checkpoint": "before"})
        row = [1, 8, "original"]
        expected = "SCHEMA_LEDGER unavailable 5"
        for status, markers, current, cluster, restored, error in (
                (0, [expected], pending, "42", row, "server stopped"),
                (1, [expected], pending, "42", row, "server stopped"),
                (3, ["SCHEMA_LEDGER unknown 5"], pending, "42", row, "original checkpoint"),
                (3, [expected], "different", "42", row, "original checkpoint"),
                (3, [expected], pending, "41", row, "changed cluster"),
                (3, [expected], pending, "42", [1, 8, "other"], "changed cluster")):
            with self.subTest(error=error, status=status, cluster=cluster), \
                 patch.object(controller.subprocess, "run",
                              return_value=subprocess.CompletedProcess([], status)), \
                 patch.object(controller, "participant", return_value=("linux", markers)) as worker, \
                 patch.object(controller, "sql", side_effect=[current, cluster]), \
                 patch.object(controller, "postings", return_value=restored):
                with self.assertRaisesRegex(RuntimeError, error):
                    controller.ledger_outage(None, {}, {"PGHOST": "/db"}, ["pg_ctl"], "42",
                                             "posted", [], None, "resident", pending, row)
                if status != 3:
                    worker.assert_not_called()

    def test_missing_remote_socket_never_launches_local_fallback(self):
        with patch.object(controller.subprocess, "run") as launch:
            for worker, socket in (("/worker", None), (None, "/db")):
                with self.assertRaisesRegex(RuntimeError, "socket location"):
                    controller.participant(SimpleNamespace(remote_bin=worker), {}, "active",
                                           "recover", link=socket)
            launch.assert_not_called()
