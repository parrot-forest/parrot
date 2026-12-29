"""The controller must distinguish a real row wait from delayed startup."""
from argparse import Namespace
from contextlib import redirect_stderr
import io
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from orchestration_postgres_handoff import URL, invocation
from orchestration_settlement_handoff import main, verify_times


class SettlementHandoffTests(unittest.TestCase):
    def test_deadline_is_exclusive(self):
        self.assertEqual(verify_times(10, 11, 11)["release_ms"], 11)
        for row in [(0, 10, 11), (10, 10, 11), (12, 11, 13), (10, 12, 11)]:
            with self.subTest(row=row), self.assertRaises(RuntimeError):
                verify_times(*row)

    def test_writer_and_holder_are_distinct(self):
        args = Namespace(case="settlement", settlement_test=["--exact", "target"], local_only=True)
        env = {URL: "postgresql://localhost/?host=fixture"}
        writer, wenv = invocation(args, env, "/worker", "settlement-writer", [], False)
        holder, henv = invocation(args, env, "/worker", "settlement-holder", [], False)
        self.assertEqual(writer, ["/worker", "--exact", "target"])
        self.assertIn("application_name=settlement-writer", wenv[URL])
        self.assertEqual(holder[0], "psql")
        self.assertEqual(henv["PGAPPNAME"], "settlement-holder")

    def test_incomplete_remote_setup_cannot_start(self):
        for args in [["--local-only", "--host", "host"], ["--host", "host", "--image", "img"],
                     ["--host", "host", "--image", "img", "--agent-bin", "relative",
                      "--durable-bin", "/worker"]]:
            with self.subTest(args=args), patch.object(sys, "argv", ["controller", *args]), \
                    redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as error:
                main()
            self.assertEqual(error.exception.code, 2)
