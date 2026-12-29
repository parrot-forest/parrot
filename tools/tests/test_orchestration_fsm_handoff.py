"""Validate both handoff protocols and reject incomplete temporal runs."""
from argparse import Namespace
from contextlib import contextmanager
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import orchestration_handoff as controller


class FsmHandoffTests(unittest.TestCase):
    def cycle(self, index, *, temporal=True, marker=True, calls=None):
        args = Namespace(case="fsm-temporal" if temporal else "fsm", exe="test", server="ledger")
        exits = []
        workers = []

        @contextmanager
        def service(cmd, env, log, ready, expected_exit=None):
            if expected_exit is not None:
                exits.append((env["PARROT_FSM_CRASH"], expected_exit))
            yield "127.0.0.1:1234"

        def client(args, env, endpoint, variable, settings, case, marker_text, away, extra, output):
            role = settings["PARROT_FSM_HANDOFF_ROLE"]
            self.assertEqual(marker_text, f"FSM_FINISHED {role}")
            self.assertEqual(set(extra), {"PARROT_FSM_LEDGER"})
            codec = settings.get("PARROT_FSM_TEMPORAL_CODEC")
            workers.append((role, away, codec))
            if marker:
                output.append(f"TEMPORAL_FINISHED {role} {codec}")
            return "remote" if away else "local"

        with tempfile.TemporaryDirectory() as tmp, patch.object(controller, "service", service), \
                patch.object(controller, "run", client), patch.object(controller.time, "sleep") as wait:
            root = Path(tmp)
            (root / "fsm-ledger.calls").write_text(calls if calls is not None else "fire\n")
            result = controller.fsm(args, {}, root, index)
            wait.assert_called_once_with(61)
        self.assertEqual(exits, [(result["fault"], result["exit"])])
        return result, workers

    def test_temporal_matrix(self):
        for index in range(4):
            with self.subTest(index=index):
                result, workers = self.cycle(index)
                committed = index < 2
                fault = "after-fire" if committed else "before-fire"
                self.assertEqual(result["fault"], fault)
                self.assertEqual(result["exit"], 74 if committed else 73)
                self.assertEqual(result["result"], "committed" if committed else "Unknown")
                self.assertEqual(workers, [
                    ("dispatch", index % 2 == 0, "datum" if committed else "json"),
                    (fault, index % 2 == 1, "json" if committed else "datum"),
                ])

    def test_missing_confirmation_fails(self):
        with self.assertRaisesRegex(RuntimeError, "missing temporal confirmation"):
            self.cycle(0, marker=False)

    def test_exactly_one_fire(self):
        for calls in ["", "fire\nfire\n", "dispatch\nentered\nlookup\n"]:
            with self.subTest(calls=calls), self.assertRaisesRegex(RuntimeError, "unexpected FSM calls"):
                self.cycle(2, calls=calls)

    def test_probability_path_does_not_use_temporal_codec(self):
        for index in range(4):
            result, workers = self.cycle(index, temporal=False, marker=False,
                                         calls="dispatch\nentered\nlookup\n")
            self.assertNotIn("codecs", result)
            self.assertTrue(all(codec is None for _, _, codec in workers))
            self.assertEqual(result["fault"], "after-commit" if index < 2 else "before-compute")
            self.assertEqual(result["exit"], 72 if index < 2 else 71)
