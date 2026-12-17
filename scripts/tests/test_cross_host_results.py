# SPDX-License-Identifier: AGPL-3.0-only
"""Regression checks for the two-host fixture drivers' final libtest result."""
import io
import json
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parents[1]
receipt = runpy.run_path(str(SCRIPTS / "check_component_receipts_cross_host.py"))
flow = runpy.run_path(str(SCRIPTS / "check_ordered_flow_cross_host.py"))
inbox = runpy.run_path(str(SCRIPTS / "check_inbox_cross_host.py"))


def result(case):
    return (f"running 1 test\ntest {case} ... ok\nsuccesses:\n    {case}\n\n"
            "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 3 filtered out; finished in 0.01s\n")


class CrossHostResults(unittest.TestCase):
    def test_completion_requires_remote_release_and_exact_handler_outcomes(self):
        verify = flow["verify_completion"]
        for mode, peer in [("direct", "flow-target"), ("hub", "flow-hub")]:
            def trial(i, **overrides):
                row = dict(id=i, peer=peer, pending_before_release=True, success=i != 2)
                row.update(overrides)
                return "RECEIPT_TRIAL " + json.dumps(row)

            def audit(**overrides):
                row = dict(hub=mode == "hub", started=3, released=3, completed=2)
                row.update(overrides)
                return "RECEIPT_RECEIVED " + json.dumps(row)

            sent = [trial(i) for i in (1, 2, 3)]
            self.assertEqual(verify(sent, [audit()], mode)["handler_errors"], 1)
            for tx in [sent[:2], sent[::-1], sent + sent, [trial(1, id=True), *sent[1:]],
                       [trial(1, pending_before_release=False), *sent[1:]],
                       [sent[0], trial(2, success=True), sent[2]], [trial(1, peer="wrong"), *sent[1:]]]:
                with self.assertRaises(RuntimeError):
                    verify(tx, [audit()], mode)
            for rx in [[], [audit(), audit()], [audit(hub=mode != "hub")],
                       [audit(completed=3)], [audit(released=2)], [audit(started=3.0)]]:
                with self.assertRaises(RuntimeError):
                    verify(sent, rx, mode)

    def test_each_inbox_sender_requires_its_own_final_success(self):
        check = inbox["verify_sender"]
        correct = result(inbox["CASE"]).encode()
        other = result("another_case").encode()
        check(io.BytesIO(correct), 0)
        for wrong in (b"", other, correct + other):
            with self.subTest(wrong=wrong), self.assertRaises(subprocess.CalledProcessError):
                check(io.BytesIO(wrong), 0)
        with self.assertRaises(RuntimeError):
            check(io.BytesIO(correct), 101)

    def test_measurements_require_complete_integer_samples(self):
        for mode in ("window", "direct", "hub"):
            window = mode == "window"
            prefix = "DIRECT" if window else "FLOW"
            peers = [f"direct-source-{i}" for i in range(4)]
            received = []
            sent = []
            if window:
                received.append("DIRECT_WIRE " + json.dumps(dict(ordered=False, peers=peers)))
            for r in range(7):
                count = 1000 if window else (256 if r else 64)
                tx = dict(round=r, messages=4 * count, verified_ns=100)
                rx = dict(round=r)
                if window:
                    tx.update(send_p50_ns=1, send_p99_ns=7, source_send_p99_ns=[7] * 4,
                              source_last_send_ns=[95] * 4)
                    rx.update(peers=peers, per_source=[count] * 4)
                else:
                    tx.update(routed=mode == "hub", peer="flow-hub" if mode == "hub" else "flow-target",
                              p50_ns=1, p99_ns=7)
                    rx.update(counts=[count] * 4)
                sent.append(prefix + "_TRIAL " + json.dumps(tx))
                received.append(prefix + "_RECEIVED " + json.dumps(rx))
            verify = flow["verify"]
            self.assertEqual(verify(sent, received, mode), 28000 if window else 6400)
            p99 = "send_p99_ns" if window else "p99_ns"
            for label, bad in [("boolean duration", dict(tx, verified_ns=True)),
                               ("inverted percentiles", dict(tx, **{p99: 0})),
                               ("missing percentile", {k: v for k, v in tx.items() if k != p99}),
                               ("float round", dict(tx, round=6.0))]:
                with self.subTest(mode=mode, label=label), self.assertRaises(RuntimeError):
                    verify(sent[:-1] + [prefix + "_TRIAL " + json.dumps(bad)], received, mode)
            if window:
                for values in ([1, 2, 3], [1, 2, 3, 110]):
                    bad = dict(tx, source_last_send_ns=values)
                    with self.subTest(values=values), self.assertRaises(RuntimeError):
                        verify(sent[:-1] + ["DIRECT_TRIAL " + json.dumps(bad)], received, mode)

    def test_parent_count_required_even_with_an_exact_success_list(self):
        report = result("physical_source")
        for flags in ([], ["--exact"]):
            for header in ("", "running 0 tests\n", "running 2 tests\n"):
                with self.subTest(flags=flags, header=header):
                    raw = report.replace("running 1 test\n", header)
                    run = subprocess.run(
                        [sys.executable, SCRIPTS / "require_libtest_cases.py", *flags, "physical_source"],
                        input=raw, text=True, capture_output=True)
                    self.assertEqual(run.stdout, raw)
                    self.assertNotEqual(run.returncode, 0)
                    self.assertIn("start count", run.stderr)

    def test_receipt_requires_parent_and_business_confirmation(self):
        marker = receipt["RECOVERY"] + "\n"
        expected = "physical_source"
        check = receipt["check_case"]
        check(expected, 0, (marker + result(expected)).encode())
        nested = marker + f"test {expected} ... ok\n" + result(expected) + result("another_case")
        with self.assertRaises(subprocess.CalledProcessError):
            check(expected, 0, nested.encode())
        with self.assertRaises(RuntimeError):
            check(expected, 0, result(expected).encode())
        with self.assertRaises(RuntimeError):
            check(expected, 1, (marker + result(expected)).encode())

    def test_flow_rejects_a_nested_success_for_the_requested_case(self):
        case = "multihost::mtls_multihost"
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "peer.log"
            path.write_text("FLOW_READY 127.0.0.1:1234\n" + result(case))
            self.assertIn("FLOW_READY 127.0.0.1:1234", flow["passed"](path, 0, case))
            with self.assertRaises(RuntimeError):
                flow["passed"](path, 1, case)
            path.write_text(f"test {case} ... ok\n" + result(case) + result("another_case"))
            with self.assertRaises(subprocess.CalledProcessError):
                flow["passed"](path, 0, case)
