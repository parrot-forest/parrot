"""Reject incomplete or changed Scheme histories during replica promotion."""
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from orchestration_scheme_commit import check_target, history as split_history
from orchestration_scheme_failover import check_recovery, verify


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
