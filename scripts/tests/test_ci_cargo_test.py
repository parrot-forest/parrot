"""Exercise the CI test reporter with actual Cargo subprocesses."""

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


REPORTER = Path(__file__).resolve().parents[1] / "ci_cargo_test.py"


class ReporterTest(unittest.TestCase):
    def cargo(self, source):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "Cargo.toml").write_text(
                '[package]\nname = "probe"\nversion = "0.1.0"\nedition = "2021"\n'
                '[lib]\npath = "lib.rs"\n[workspace]\n'
            )
            (root / "lib.rs").write_text(source)
            return subprocess.run(
                [sys.executable, str(REPORTER), "--offline", "--lib", "--no-fail-fast"],
                cwd=root, capture_output=True, text=True, timeout=60,
            )

    def test_failed_names_only(self):
        result = self.cargo(
            'mod inner { #[test] fn failed() { panic!("fixture details"); } }'
            '#[test] #[should_panic] fn no_panic() {}'
        )
        self.assertEqual(result.returncode, 101, result.stdout)
        self.assertIn("fixture details", result.stdout)
        annotations = [s for s in result.stdout.splitlines() if s.startswith("::error")]
        self.assertEqual(annotations, [
            "::error title=Rust test failure::inner::failed",
            "::error title=Rust test failure::no_panic",
        ])

    def test_compiler_failure(self):
        result = self.cargo("fn bad() { let _: u32 = false; }")
        self.assertEqual(result.returncode, 101, result.stdout)
        self.assertIn("::error title=Rust test failure::E0308", result.stdout)

    def test_success(self):
        result = self.cargo("#[test] fn works() {}")
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("1 passed", result.stdout)
        self.assertNotIn("::error", result.stdout)
