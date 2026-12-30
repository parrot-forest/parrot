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
            "::error title=Cargo target failure::--lib",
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

    def test_workspace_targets_survive_abrupt_exit_and_duplicate_names(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "Cargo.toml").write_text(
                '[workspace]\nmembers = ["alpha", "beta", "gamma"]\nresolver = "2"\n'
            )
            for name in ("alpha", "beta", "gamma"):
                package = root / name
                (package / "tests").mkdir(parents=True)
                (package / "Cargo.toml").write_text(
                    f'[package]\nname = "{name}"\nversion = "0.1.0"\nedition = "2021"\n'
                )
                body = 'std::process::exit(42)' if name == "gamma" else 'panic!("fixture details")'
                (package / "tests/recover.rs").write_text('#[test] fn restart() { ' + body + ' }')
            result = subprocess.run(
                [sys.executable, str(REPORTER), "--offline", "--workspace", "--all-targets",
                 "--no-fail-fast"], cwd=root, capture_output=True, text=True, timeout=60,
            )
            self.assertEqual(result.returncode, 101, result.stdout)
            annotations = [s for s in result.stdout.splitlines() if s.startswith("::error")]
            for name in ("alpha", "beta", "gamma"):
                self.assertEqual(annotations.count(
                    f"::error title=Cargo target failure::-p {name} --test recover"
                ), 1, result.stdout)
            self.assertEqual(annotations.count("::error title=Rust test failure::restart"), 1)
            self.assertFalse(any("fixture details" in s or folder in s for s in annotations))

    def test_no_manifest_retains_nonzero_status_without_quoting_paths(self):
        with tempfile.TemporaryDirectory() as folder:
            result = subprocess.run(
                [sys.executable, str(REPORTER), "--offline", "--manifest-path", "absent/Cargo.toml"],
                cwd=folder, capture_output=True, text=True, timeout=60,
            )
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual([s for s in result.stdout.splitlines() if s.startswith("::error")],
                         [f"::error title=Cargo failure::cargo test exited with status {result.returncode}"])

    def report(self, output, status):
        program = (
            "from ci_cargo_test import run; import sys; "
            "sys.exit(run([sys.executable, '-c', "
            f"'import sys; sys.stdout.buffer.write(sys.stdin.buffer.read()); sys.exit({status})']))"
        )
        result = subprocess.run([sys.executable, "-B", "-c", program], cwd=REPORTER.parent,
                                input=output, capture_output=True, timeout=30)
        self.assertEqual(result.returncode, status, result.stderr)
        self.assertTrue(result.stdout.startswith(output))
        return result.stdout[len(output):].splitlines()

    def test_windows_crlf_and_bounded_target_selectors(self):
        lines = [
            b"error: test failed, to rerun pass `-p app@0.1.0 --bin test-cli`",
            b"error: doctest failed, to rerun pass `-p domain --doc`",
            b"error: test failed, to rerun pass `--test ../../other`",
            b"error: test failed, to rerun pass `--test name%0Ainvalid`",
            b"test not_a_name\xff ... FAILED",
            b"test failing ... FAILED",
        ]
        output = b"\r\n".join(lines) + b"\r\n"
        self.assertEqual(self.report(output, 101), [
            b"::error title=Cargo target failure::-p app@0.1.0 --bin test-cli",
            b"::error title=Cargo target failure::-p domain --doc",
            b"::error title=Rust test failure::failing",
        ])
        self.assertEqual(self.report(output, 0), [])

    def test_deduplicates_and_caps_combined_annotations(self):
        lines = [f"test test_{index} ... FAILED\n".encode() for index in range(15)]
        lines.append(b"error: test failed, to rerun pass `--example worker`\n")
        annotations = self.report(b"".join(lines * 2), 42)
        self.assertEqual(len(annotations), 10)
        self.assertEqual(len(set(annotations)), 10)
        self.assertIn(b"::error title=Cargo target failure::--example worker", annotations)

    def test_truncated_process_output_keeps_annotation_on_its_own_line(self):
        self.assertEqual(self.report(b"last line without newline", 42), [
            b"", b"::error title=Cargo failure::cargo test exited with status 42",
        ])
