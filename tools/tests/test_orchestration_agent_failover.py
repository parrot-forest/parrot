"""Offline guard tests for the isolated two-host PostgreSQL fixture."""
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import orchestration_agent_failover as ha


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
