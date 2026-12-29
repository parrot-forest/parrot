"""Verify that local CI never silently replaces a requested two-host run."""
import io
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import orchestration_postgres_handoff as handoff


class HandoffModes(unittest.TestCase):
    target = ["--host", "fixture", "--image", "test", "--remote-bin", "/tmp/contract"]

    def test_explicit_local_mode_invokes_each_role_without_remote_calls(self):
        for case, contract in [("lease", handoff.CASE), ("agent", handoff.AGENT), ("mcp", handoff.MCP)]:
            args = handoff.options(["--case", case, "--local-only"])
            with self.subTest(case=case), patch.object(handoff, "remote") as remote:
                sockets = []
                for role in ("owner", "challenge", "takeover", "stale", "verify"):
                    cmd, env = handoff.invocation(args, {handoff.URL: "fixture"}, "worker", role, sockets, False)
                    self.assertEqual(cmd, ["worker", *contract])
                    self.assertEqual(env[handoff.ROLE], role)
                    self.assertEqual(env[handoff.URL], "fixture")
                remote.assert_not_called()
                self.assertFalse(sockets)

    def test_missing_mixed_or_invalid_target_fails(self):
        for options in ([], self.target[:-2], ["--local-only", *self.target],
                        ["--local-only", "--cycles", "0"], [*self.target[:-1], "relative"]):
            with self.subTest(options=options), patch("sys.stderr", new_callable=io.StringIO), \
                    self.assertRaises(SystemExit) as exc:
                handoff.options(options)
            self.assertEqual(exc.exception.code, 2)

    def test_two_host_owner_and_recovery_alternate(self):
        args = handoff.options(self.target)
        self.assertFalse(args.local_only)
        args.uid = "1000"
        env = {handoff.URL: "fixture", "PGHOST": "/tmp/fixture", "PGPORT": "55433", handoff.APP: "app"}
        for remote_owner in (True, False):
            with self.subTest(remote_owner=remote_owner), \
                    patch.object(handoff, "remote", return_value="/tmp/parrot-lease.12345678"):
                commands = [handoff.invocation(args, env, "local", role, [], remote_owner)[0][0]
                            for role in ("owner", "challenge", "takeover", "stale", "verify")]
                owner, recovery = ("ssh", "local") if remote_owner else ("local", "ssh")
                self.assertEqual(commands, [owner, recovery, recovery, owner, recovery])
