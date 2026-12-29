"""Offline guard tests for the isolated two-host PostgreSQL fixture."""
import json
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import orchestration_agent_failover as ha


class CommitTests(unittest.TestCase):
    @patch.object(ha, "sql", return_value="")
    def test_no_unique_target_waits_for_an_exact_match(self, sql):
        for phase, app in (("charge", "agent-billing"), ("journal", "agent-owner-journal"),
                           ("feed", "parrot-feed-owner")):
            self.assertFalse(ha.disconnect_commit({}, phase))
            query = sql.call_args.args[2]
            self.assertIn(f"application_name = '{app}'", query)
            self.assertIn("wait_event = 'SyncRep'", query)
            self.assertIn("(select count(*) from target) = 1", query)

    @patch.object(ha, "sql")
    def test_wrong_result_or_failed_termination_is_rejected(self, sql):
        for result in ("agent-queue|SyncRep|COMMIT|t", "agent-owner-journal|SyncRep|COMMIT|f",
                       "agent-owner-journal|SyncRep|ROLLBACK|t"):
            with self.subTest(result=result), self.assertRaisesRegex(RuntimeError, "termination"):
                sql.return_value = result
                ha.disconnect_commit({}, "journal")

    @patch.object(ha, "sql")
    def test_unknown_phase_does_not_touch_a_connection(self, sql):
        with self.assertRaises(KeyError):
            ha.disconnect_commit({}, "queue")
        sql.assert_not_called()


class PromotionTests(unittest.TestCase):
    ctl = ["pg_ctl", "-D", "/test/primary"]

    @patch.object(ha.subprocess, "run")
    def test_live_primary_or_unknown_status_forbids_promotion(self, run):
        for status in (0, 1, 2, 4, -9):
            with self.subTest(status=status):
                run.return_value.returncode = status
                promote = Mock()
                with self.assertRaisesRegex(RuntimeError, "old primary"):
                    ha.promote_after_stop({}, self.ctl, promote)
                promote.assert_not_called()

    @patch.object(ha.subprocess, "run")
    def test_status_timeout_forbids_promotion(self, run):
        run.side_effect = subprocess.TimeoutExpired(self.ctl, 10)
        promote = Mock()
        with self.assertRaises(subprocess.TimeoutExpired):
            ha.promote_after_stop({}, self.ctl, promote)
        promote.assert_not_called()

    @patch.object(ha.subprocess, "run")
    def test_confirmed_stop_allows_one_promotion(self, run):
        run.return_value.returncode = 3
        promote = Mock()
        ha.promote_after_stop({}, self.ctl, promote)
        self.assertEqual(run.call_args.args[0], [*self.ctl, "status"])
        promote.assert_called_once_with()

    @patch.object(ha, "sql")
    def test_diverged_checkpoint_never_cuts_replication(self, sql):
        sql.side_effect = ["3|" + "a"*32 + "|1|" + "b"*32 + "|1",
                           "2|" + "a"*32 + "|1|" + "b"*32 + "|1"]
        promote, link = Mock(), Mock()
        with self.assertRaisesRegex(RuntimeError, "incomplete synchronous"):
            ha.promote({ha.APP: "test"}, self.ctl, link, promote)
        link.terminate.assert_not_called()
        promote.assert_not_called()


class McpHistoryTests(unittest.TestCase):
    before = json.dumps([3, 1, {"reserved": True}, ["a", "b", "c"]])
    after = json.dumps([4, 1, {"settled": True}, ["a", "b", "c", "d"]])

    @patch.object(ha, "sql")
    def test_inconsistent_or_incomplete_reservation_prevents_outage(self, sql):
        short = json.dumps([3, 1, {"reserved": True}, ["a", "b"]])
        for pair in [(self.before, self.after), (short, short), ("", "")]:
            with self.subTest(pair=pair), self.assertRaises(RuntimeError):
                sql.side_effect = pair
                ha.mcp_snapshot({ha.APP: "fixture"})

    def test_partition_restores_only_the_exact_reservation(self):
        ha.check_mcp_history(self.before, self.before, False)
        for invalid in [self.after, self.before.replace("true", "false")]:
            with self.subTest(invalid=invalid), self.assertRaises(RuntimeError):
                ha.check_mcp_history(self.before, invalid, False)

    def test_flushed_commit_appends_exactly_once_to_preserved_history(self):
        ha.check_mcp_history(self.before, self.after, True)
        for version, fence, history in [(3, 1, "abcd"), (4, 2, "abcd"), (4, 1, "abdc"),
                                        (4, 1, "abc"), (4, 1, "abcde")]:
            with self.subTest(history=history, version=version, fence=fence):
                wrong = json.dumps([version, fence, {"settled": True}, list(history)])
                with self.assertRaises(RuntimeError):
                    ha.check_mcp_history(self.before, wrong, True)
