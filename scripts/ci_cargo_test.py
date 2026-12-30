"""Stream Cargo or Make output and identify failing targets in GitHub Checks."""

import re
import subprocess
import sys


FAILED = re.compile(rb"test ([A-Za-z0-9_:]{1,512})(?: - should panic)? \.\.\. FAILED")
COMPILER = re.compile(rb"error\[(E[0-9]{4})\]:")
# Only accept Cargo's package and target selectors. Do not forward paths,
# process arguments or panic messages into the annotation.
TARGET = re.compile(
    rb"error: (?:doc)?test failed, to rerun pass `("
    rb"(?:-p [a-zA-Z0-9_.-]{1,128}(?:@[a-zA-Z0-9.+-]{1,128})? )?"
    rb"--(?:lib|doc|(?:test|bin|example|bench) [a-zA-Z0-9_.-]{1,256}))`"
)
MAX_ERRORS = 10
MAKE_TARGET = re.compile(
    rb"(?:g?make)(?:\[\d+\])?: \*\*\* \[(?:Makefile:\d+: )?([a-zA-Z0-9_-]{1,128})\] "
    rb"(?:Error \d+|Terminated|Killed)"
)
PYTEST = re.compile(
    rb"(?:FAILED|ERROR) (?:[a-zA-Z0-9_.-]{1,128}/){0,16}(test_[a-zA-Z0-9_]{1,128}\.py"
    rb"(?:::[a-zA-Z0-9_]{1,128}){0,4})(?=\[| - |$)"
)


def run(command):
    make = command[0] == "make"
    recipes = set()
    python_tests = set()
    failures = set()
    targets = set()
    at_line_start = True
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as proc:
        for line in proc.stdout:
            sys.stdout.buffer.write(line)
            sys.stdout.buffer.flush()
            at_line_start = line.endswith(b"\n")
            line = line.rstrip(b"\r\n")
            if make:
                recipe = MAKE_TARGET.fullmatch(line)
                if recipe and len(recipes) < MAX_ERRORS:
                    recipes.add(recipe[1].decode("ascii"))
                case = PYTEST.match(line)
                if case and len(python_tests) < MAX_ERRORS:
                    python_tests.add(case[1].decode("ascii"))
            match = FAILED.fullmatch(line) or COMPILER.match(line)
            if match and len(failures) < MAX_ERRORS:
                failures.add(match[1].decode("ascii"))
            target = TARGET.fullmatch(line)
            if target and len(targets) < MAX_ERRORS:
                targets.add(target[1].decode("ascii"))
    if proc.returncode:
        if not at_line_start:
            print()
        remaining = MAX_ERRORS
        for title, identifiers in (("Make target", recipes), ("Cargo target", targets),
                                   ("Python test", python_tests), ("Rust test", failures)):
            for name in sorted(identifiers)[:remaining]:
                print(f"::error title={title} failure::{name}")
                remaining -= 1
        if remaining == MAX_ERRORS:
            title, tool = ("Make", "make") if make else ("Cargo", "cargo test")
            print(f"::error title={title} failure::{tool} exited with status {proc.returncode}")
    return proc.returncode


if __name__ == "__main__":
    if sys.argv[1:2] == ["--make"]:
        sys.exit(run(["make", *sys.argv[2:]]))
    sys.exit(run(["cargo", "test", "--color", "never", *sys.argv[1:]]))
