"""Exercise the offline verifier without Docker, network or private docs."""
from copy import deepcopy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from tools.orchestration_soak_audit import audit, decode


def tx(mode, count):
    return dict(mode=mode, elapsed_ms=510 if mode == "delay" else 50,
                client_exit=101 if mode == "terminate" else 0, complete=count)


class AuditTests(unittest.TestCase):
    def setUp(self):
        manifest = dict(commit="a"*40, sha256={"resident": "b"*64})
        settings = dict(seconds=86400, interval=60, max_growth_kib=16384)
        self.header = dict(**deepcopy(manifest), settings=dict(**settings, prepared="/prepared",
                                                              postgres=True))
        self.initial = dict(postgres="17.11 (Debian)", baseline=tx("baseline", 1))
        self.rows = [
            dict(elapsed_s=i*64.0-60, runs=i*64000, fault_cycles=i, rss_kib=2048,
                 runs_during_cycle=200, runs_during_database_delay=100,
                 database_results=[tx("delay", 2*i), tx("terminate", 2*i), tx("baseline", 2*i+1)])
            for i in range(1, 1351)]
        self.report = dict(elapsed_s=86400.0, runs=1350*64000+50000, fault_cycles=1350,
                           rss_min_kib=2048, rss_max_kib=2048, rss_delta_kib=0,
                           runs_during_cycles=270000, min_runs_during_cycle=200,
                           database_delay=True, database_cycles=1350,
                           runs_during_database_delay=135000,
                           min_runs_during_database_delay=100, production_gate=False)
        run = dict(container="c"*64, started_utc="2026-12-20T10:00:00.123456789Z",
                   sample=deepcopy(self.rows[0]), settings=settings)
        self.start = dict(candidate=manifest["commit"], manifest=manifest, postgres="17.11",
                          long_run=run)
        self.state = dict(StartedAt=run["started_utc"], FinishedAt="2026-12-21T10:00:01Z",
                          Error="", ExitCode=0, Status="exited", Running=False,
                          OOMKilled=False, Paused=False, Dead=False, Restarting=False)
        self.inspect = dict(Id=run["container"], RestartCount=0, State=self.state)

    def log(self):
        rows = [self.header, self.initial, *self.rows]
        if self.report:
            rows.append(self.report)
        return "".join(json.dumps(r) + "\n" for r in rows).encode()

    def check(self):
        return audit(self.start, self.inspect, self.log())

    def test_full_duration_and_median_growth_boundary(self):
        for row in self.rows[-337:]:
            row["rss_kib"] += 16384
        self.report.update(rss_max_kib=18432, rss_delta_kib=16384)
        self.assertIs(self.check()["passed"], True)
        for row in self.rows[-337:]:
            row["rss_kib"] += 1
        with self.assertRaisesRegex(ValueError, "growth"):
            self.check()

    def test_partial_is_never_success(self):
        self.rows = self.rows[:2]
        self.report = None
        self.state.update(Status="running", Running=True)
        self.assertIsNone(self.check()["passed"])
        with tempfile.TemporaryDirectory() as tmp:
            inputs = [Path(tmp) / str(i) for i in range(3)]
            for path, data in zip(inputs, (json.dumps(self.start).encode(),
                                           json.dumps(self.inspect).encode(), self.log())):
                path.write_bytes(data)
            result = subprocess.run([sys.executable, "tools/orchestration_soak_audit.py", *inputs],
                                    capture_output=True, check=False)
            self.assertEqual(result.returncode, 2, result.stderr)
            self.assertIsNone(json.loads(result.stdout)["passed"])
        self.state.update(Status="exited", Running=False)
        with self.assertRaises((ValueError, KeyError)):
            self.check()

    def test_environment_receipt_requires_exact_version_and_first_cycle(self):
        run = self.start["long_run"]
        self.start.pop("postgres")
        self.start["environment"] = dict(postgres=self.initial["postgres"])
        run["initial_sample"] = run.pop("sample")
        self.assertIs(self.check()["passed"], True)
        self.initial["postgres"] = "17.11 (other build)"
        with self.assertRaisesRegex(ValueError, "PostgreSQL version"):
            self.check()
        self.initial["postgres"] = self.start["environment"]["postgres"]
        run["initial_sample"]["runs"] += 100
        with self.assertRaisesRegex(ValueError, "first cycle"):
            self.check()

    def test_missing_or_contradictory_pins_fail_closed(self):
        run = self.start["long_run"]
        self.start["environment"] = dict(postgres="17.12")
        with self.assertRaisesRegex(ValueError, "PostgreSQL version"):
            self.check()
        self.start.pop("environment")
        run["initial_sample"] = None
        with self.assertRaisesRegex(ValueError, "first cycle"):
            self.check()
        run.pop("initial_sample")
        run.pop("sample")
        with self.assertRaisesRegex(ValueError, "first cycle"):
            self.check()
        self.start.pop("postgres")
        with self.assertRaisesRegex(ValueError, "PostgreSQL version"):
            self.check()

    def test_wrong_source_or_container(self):
        self.header["sha256"]["resident"] = "0"*64
        with self.assertRaisesRegex(ValueError, "inputs"):
            self.check()
        self.inspect["Id"] = "other"
        with self.assertRaisesRegex(ValueError, "container"):
            self.check()

    def test_restarts_oom_and_unsuccessful_exit(self):
        for obj, key in [(self.inspect, "RestartCount"), (self.state, "OOMKilled"),
                         (self.state, "ExitCode"), (self.state, "Paused")]:
            before = obj[key]
            obj[key] = True if type(before) is bool else 1
            with self.subTest(field=key), self.assertRaises(ValueError):
                self.check()
            obj[key] = before

    def test_transaction_and_batch_corruption(self):
        row = self.rows[3]
        for obj, key, bad in [(row, "runs", self.rows[2]["runs"]),
                              (row, "fault_cycles", 3), (row, "elapsed_s", float("nan")),
                              (row, "runs_during_database_delay", 0),
                              (row, "runs_during_cycle", 64000), (row, "runs", 255999),
                              (row["database_results"][0], "elapsed_ms", 499),
                              (row["database_results"][1], "complete", 9),
                              (row["database_results"][1], "client_exit", 0),
                              (row["database_results"][2], "mode", "delay")]:
            before = obj[key]
            obj[key] = bad
            with self.subTest(field=key), self.assertRaises(ValueError):
                self.check()
            obj[key] = before

    def test_forged_totals_and_shortened_duration(self):
        for key, bad in [("fault_cycles", 1349), ("rss_min_kib", 1),
                         ("runs_during_database_delay", 1), ("production_gate", 0),
                         ("elapsed_s", 86399), ("elapsed_s", 86403),
                         ("runs", self.rows[-1]["runs"] + 62000)]:
            before = self.report[key]
            self.report[key] = bad
            with self.subTest(field=key), self.assertRaises(ValueError):
                self.check()
            self.report[key] = before

    def test_reject_duplicate_fields(self):
        with self.assertRaisesRegex(ValueError, "duplicate"):
            decode(b'{"runs":0, "runs":100}')
