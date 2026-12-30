"""Stream Cargo output and identify failing targets and tests in GitHub Checks."""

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


def run(command):
    failures = set()
    targets = set()
    at_line_start = True
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as proc:
        for line in proc.stdout:
            sys.stdout.buffer.write(line)
            sys.stdout.buffer.flush()
            at_line_start = line.endswith(b"\n")
            line = line.rstrip(b"\r\n")
            match = FAILED.fullmatch(line) or COMPILER.match(line)
            if match and len(failures) < MAX_ERRORS:
                failures.add(match[1].decode("ascii"))
            target = TARGET.fullmatch(line)
            if target and len(targets) < MAX_ERRORS:
                targets.add(target[1].decode("ascii"))
    if proc.returncode:
        if not at_line_start:
            print()
        for target in sorted(targets):
            print(f"::error title=Cargo target failure::{target}")
        for name in sorted(failures)[:MAX_ERRORS - len(targets)]:
            print(f"::error title=Rust test failure::{name}")
        if not targets and not failures:
            print(f"::error title=Cargo failure::cargo test exited with status {proc.returncode}")
    return proc.returncode


if __name__ == "__main__":
    sys.exit(run(["cargo", "test", "--color", "never", *sys.argv[1:]]))
