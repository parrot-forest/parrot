# SPDX-License-Identifier: AGPL-3.0-only
from pathlib import Path
import sys
import tempfile
import tomllib
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from check_scheme_matrix import REQUIRED, check_names
import check_orchestration_scheme_consumer as consumer
from orchestration_scenarios import requirements


class SchemeCaseSelection(unittest.TestCase):
    def test_order_does_not_matter(self):
        self.assertGreater(len(REQUIRED), 0)
        check_names(REQUIRED[::-1])

    def test_missing_case(self):
        with self.assertRaisesRegex(ValueError, REQUIRED[0]):
            check_names(REQUIRED[1:])

    def test_replacement_preserving_total(self):
        with self.assertRaisesRegex(ValueError, "unreviewed_case"):
            check_names([*REQUIRED[1:], "unreviewed_case"])

    def test_duplicate_case(self):
        with self.assertRaises(ValueError):
            check_names([*REQUIRED, REQUIRED[0]])


class ExternalSchemeConsumer(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        binary = self.root / "release/deps/consumer"
        binary.parent.mkdir(parents=True)
        binary.touch()
        packages = tomllib.loads(consumer.LOCK.read_text())["package"]
        vm, = [p for p in packages if p["name"] == "parrot-scheme-rust"]
        self.vm = dict(package_id=f"{vm['source']}#parrot-scheme-rust@{vm['version']}")
        self.bridge = dict(manifest_path=str(consumer.BRIDGE / "Cargo.toml"))
        self.actor = dict(features=[consumer.LEGACY])
        self.fixture = dict(executable=str(binary), profile=dict(test=True, debug_assertions=False))
        self.rows = [
            dict(reason="compiler-artifact", target=dict(name=name), **data)
            for name, data in [
                ("parrot_scheme_rust", self.vm), ("parrot_scheme", self.bridge),
                ("parrot", self.actor), ("parrot_scheme_rust_orchestration_integration", self.fixture),
            ]
        ]

    def test_profile_and_feature_switches_reach_cargo(self):
        for profile in ("debug", "release"):
            for features in ("default", "legacy"):
                cmd = consumer.command(profile, features)
                self.assertEqual("--release" in cmd, profile == "release")
                self.assertEqual("parrot/parrot_envelope_legacy" in cmd, features == "legacy")
                self.assertIn("--locked", cmd)
                self.assertIn("--all-targets", cmd)
        consumer.check_build(self.rows, "release", "legacy")
        for profile, features in [("debug", "legacy"), ("release", "default")]:
            with self.assertRaisesRegex(ValueError, "matrix"):
                consumer.check_build(self.rows, profile, features)

    def test_reject_vm_substitution_and_shadow_bridge(self):
        for row, changes in [(0, dict(package_id="path+file:///sibling#0.4.1")),
                             (0, dict(package_id=consumer.CRATES_IO + "#parrot-scheme-rust@0.0.0")),
                             (1, dict(manifest_path=str(self.root / "Cargo.toml")))]:
            with patch.dict(self.rows[row], changes), self.assertRaises(ValueError):
                consumer.check_build(self.rows, "release", "legacy")
        with self.assertRaisesRegex(ValueError, "expected one build"):
            consumer.check_build([*self.rows, self.rows[0]], "release", "legacy")

    def test_sibling_is_rejected_before_build(self):
        (self.root / "parrot-scheme-rust").mkdir()
        with patch.object(consumer, "ROOT", self.root / "parrot"), self.assertRaisesRegex(
                ValueError, "sibling"):
            consumer.snapshot()

    def test_missing_scenario_filtered_and_ignored(self):
        listing = self.root / "consumer.tests"
        transcript = self.root / "consumer.log"
        controller, = consumer.CONTROLLER_TESTS[consumer.CASE]
        names = sorted(requirements(consumer.CASE))

        def check(tests, ignored, filtered=0):
            listing.write_text("".join(f"{n}: test\n" for n in tests + [ignored])
                               + f"\n{len(tests)+1} tests, 0 benchmarks\n")
            transcript.write_text("".join(f"test {n} ... ok\n" for n in tests)
                                  + f"test {ignored} ... ignored, controller\n"
                                  + f"test result: ok. {len(tests)} passed; 0 failed; "
                                  + f"1 ignored; 0 measured; {filtered} filtered out;\n")
            return consumer.check_output(listing, transcript)

        self.assertEqual(check(names, controller)["tests"], names)
        for args in [([], controller), (names, "other"), (names, controller, 1),
                     (["replacement", *names[1:]], controller)]:
            with self.assertRaises(ValueError):
                check(*args)
