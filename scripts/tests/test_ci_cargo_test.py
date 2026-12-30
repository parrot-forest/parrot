"""Exercise the CI test reporter with actual Cargo subprocesses."""

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


REPORTER = Path(__file__).resolve().parents[1] / "ci_cargo_test.py"


class ReporterTest(unittest.TestCase):
    def make(self, source, *targets):
        with tempfile.TemporaryDirectory() as folder:
            (Path(folder) / "Makefile").write_text(source)
            return subprocess.run(
                [sys.executable, "-B", str(REPORTER), "--make", *targets],
                cwd=folder, capture_output=True, text=True, timeout=30,
            )

    def test_make_preserves_order_shared_dependencies_and_error_code(self):
        result = self.make(
            "prepare:\n\t@echo ONCE\n"
            "one: prepare\n\t@echo FIRST\n"
            "two: prepare\n"
            "\t@echo 'FAILED tests/test_example.py::TestWorker::test_timeout[param] - details'\n"
            "\t@echo 'make: *** [Makefile:8: ignored] Error 1 (ignored)'\n"
            "\t@echo 'FAILED tests/test_example.py::test_bad%0Ainvalid'\n"
            "\t@exit 9\n"
            "three:\n\t@echo NOT_RUN\n",
            "one", "two", "three",
        )
        self.assertEqual(result.returncode, 2, result.stdout)
        self.assertEqual(result.stdout.count("ONCE"), 1)
        self.assertIn("FIRST\nFAILED", result.stdout)
        self.assertNotIn("NOT_RUN", result.stdout)
        self.assertEqual([s for s in result.stdout.splitlines() if s.startswith("::error")], [
            "::error title=Make target failure::two",
            "::error title=Python test failure::test_example.py::TestWorker::test_timeout",
        ])

    def test_make_success_emits_no_annotations(self):
        result = self.make("pass:\n\t@echo 'FAILED test_retried.py::test_once'\n", "pass")
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertNotIn("::error", result.stdout)

    def test_make_prerequisite_error_and_bounded_annotations(self):
        result = self.make(
            "all: prepare\nprepare:\n"
            + "".join(f"\t@echo 'ERROR tests/test_failure.py::test_case{i}'\n" for i in range(20))
            + "\t@exit 1\n", "all",
        )
        self.assertEqual(result.returncode, 2, result.stdout)
        errors = [s for s in result.stdout.splitlines() if s.startswith("::error")]
        self.assertEqual(len(errors), 10)
        self.assertEqual(errors[0], "::error title=Make target failure::prepare")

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
