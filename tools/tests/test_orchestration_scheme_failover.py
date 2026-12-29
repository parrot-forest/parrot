"""Reject incomplete or changed Scheme histories during replica promotion."""
import json
import io
from contextlib import redirect_stderr
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from orchestration_scheme_commit import check_target, history as split_history
from orchestration_scheme_failover import check_recovery, verify
from orchestration_scheme_mtls import BACKEND, CASES, main, verify as verify_mtls, verify_backend


def mtls_snapshot(case):
    scope = dict(application_id="scheme-consumer", runtime_id="runtime-a", tenant_id="tenant-a")
    state = dict(events=[], feed=[], heads=[], policies=[])
    versions = ["p1"]
    if case in ("revoke", "reissue"):
        versions.append(None)
    if case == "reissue":
        versions.append("p2")
    for i, v in enumerate(versions, 1):
        state["policies"].append(dict(scope, revision=i, version=v, policy=dict(policy_version=v) if v else None))
    for stream, size in [("scheme-route:v1:a", 1), ("scheme-continuation:v1:b", 1 if case == "pending" else 2)]:
        state["heads"].append(dict(scope, run_id=stream, last_sequence=size))
        for seq in range(size):
            event = dict(run_id=stream, event_id=f"{stream}-{seq}")
            state["events"].append(dict(scope, **event, sequence=seq, event=event))
            state["feed"].append(dict(scope, **event, sequence=seq + 1))
    return state


class AuthenticatedPromotionTests(unittest.TestCase):
    def test_remote_service_requires_one_direct_database_marker(self):
        verify_backend("server starting\n" + BACKEND + "\nMTLS_POLICY denied")
        for output in ("", "MTLS_BACKEND linux standby unix", "MTLS_BACKEND linux promoted tcp",
                       BACKEND + "\n" + BACKEND, "unexpected " + BACKEND):
            with self.subTest(output=output), self.assertRaises(RuntimeError):
                verify_backend(output)

    def test_cannot_claim_migration_on_a_local_run(self):
        with patch.object(sys, "argv", ["test", "--migrate-service", "--local-only"]), \
                redirect_stderr(io.StringIO()) as errors, self.assertRaises(SystemExit) as failure:
            main()
        self.assertEqual(failure.exception.code, 2)
        self.assertIn("requires a remote standby", errors.getvalue())

    def test_snapshots_cannot_substitute_another_outcome(self):
        for original in CASES:
            raw = json.dumps(mtls_snapshot(original))
            for case in CASES:
                with self.subTest(original=original, case=case):
                    if original == case:
                        self.assertEqual(verify_mtls(raw, case)["version"], 1 if case == "pending" else 2)
                    else:
                        with self.assertRaises(ValueError):
                            verify_mtls(raw, case)

    def test_rejects_wrong_tenant_cursor_policy_or_event(self):
        for table, field, value in (
            ("events", "tenant_id", "other"), ("events", "event_id", "swapped"),
            ("feed", "sequence", 9), ("heads", "last_sequence", 0),
            ("policies", "revision", 6), ("policies", "version", "old"),
        ):
            snapshot = mtls_snapshot("reissue")
            snapshot[table][-1][field] = value
            with self.subTest(table=table, field=field), self.assertRaises(ValueError):
                verify_mtls(json.dumps(snapshot), "reissue")


def history(complete=False):
    keys = ["ready", "ready", "scheme-route:v1:id", "scheme-dispatch:v1:id",
            "effect", "scheme-continuation:v1:id"]
    if complete:
        keys.append(keys[-1])
    return [dict(application_id="scheme-consumer", runtime_id="runtime-a", tenant_id="tenant-a",
                 run_id=key, sequence=keys[:i].count(key), event_id=str(i),
                 event=dict(run_id=key, event_id=str(i), step_id="run-1:scheme:step-1"))
            for i, key in enumerate(keys)]


class RecoveryTests(unittest.TestCase):
    def test_interrupted_commit_must_match_target_and_delivery(self):
        rows = history(True)
        for target, record, wrong in (("business", rows[4], rows[-1]), ("journal", rows[-1], rows[4])):
            previous = [rows[0]]
            committed = previous + [record]
            check_target(previous, committed, target, True)
            check_target(previous, previous, target, False)
            for promoted, retained in [(previous, True), (committed, False), (previous + [wrong], True),
                                       ([record], True), (previous * 2, False), (committed + [record], True)]:
                with self.subTest(target=target, retained=retained), self.assertRaises(RuntimeError):
                    check_target(previous, promoted, target, retained)

    def test_wrong_database_is_rejected(self):
        rows = history()
        with self.assertRaisesRegex(RuntimeError, "business event"):
            split_history(rows, [])
        with self.assertRaisesRegex(RuntimeError, "journal event"):
            split_history([], rows)

    def test_independent_databases_allow_only_the_missing_terminal(self):
        for fault in ("business-before", "business-after", "journal-before", "journal-after"):
            rows = history(True)
            ledger = [] if fault == "business-before" else [rows.pop(4)]
            if fault == "business-before":
                rows.pop(4)
                rows.pop()
            if fault.startswith("journal"):
                marker = dict(run_id="lost", event_id="lost-b")
                ledger.append(dict(rows[0], **marker, event=marker))
            needs_terminal = fault in ("business-after", "journal-before")
            previous = split_history(rows[:-1] if needs_terminal else rows, ledger)
            final = split_history(rows, ledger)
            with self.subTest(fault=fault):
                result = check_recovery(previous, final, fault)
                self.assertEqual(result["effects"], int(fault != "business-before"))
                if needs_terminal:
                    with self.assertRaises(RuntimeError):
                        check_recovery(previous, previous, fault)

    def test_accepts_one_new_terminal_event(self):
        result = check_recovery(json.dumps(history()), json.dumps(history(True)), "exit")
        self.assertEqual((result["effects"], result["version"]), (1, 2))

    def test_invalid_claim_sequence_namespace_and_receipt(self):
        for field in range(6):
            rows = history()
            if field == 0:
                rows.pop(3)
            elif field == 1:
                rows[1]["sequence"] = 2
            elif field == 2:
                rows[2]["tenant_id"] = "foreign"
            elif field == 3:
                rows[4]["event"]["step_id"] = "wrong"
            elif field == 4:
                rows.append(rows[4])
            else:
                rows[1]["event_id"] = rows[1]["event"]["event_id"] = "0"
            with self.subTest(field=field), self.assertRaises(RuntimeError):
                verify(json.dumps(rows), "exit")

    def test_no_effect_can_appear_under_an_unconfirmed_claim(self):
        before = history()
        before.pop(4)
        with self.assertRaises(RuntimeError):
            check_recovery(json.dumps(before), json.dumps(history()), "claim-ack")

    def test_terminal_append_cannot_change_an_older_record(self):
        after = history(True)
        after[2]["event"]["payload"] = "changed"
        with self.assertRaisesRegex(RuntimeError, "modified"):
            check_recovery(json.dumps(history()), json.dumps(after), "exit")
