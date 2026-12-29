"""Run Cargo tests and annotate failed Rust test names in GitHub Checks."""

import re
import subprocess
import sys


FAILED = re.compile(rb"test ([A-Za-z0-9_:]+)(?: - should panic)? \.\.\. FAILED")
COMPILER = re.compile(rb"error\[(E[0-9]{4})\]:")


def run(command):
    failures = set()
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as proc:
        for line in proc.stdout:
            sys.stdout.buffer.write(line)
            sys.stdout.buffer.flush()
            match = FAILED.fullmatch(line.rstrip(b"\r\n")) or COMPILER.match(line)
            if match and len(failures) < 10:
                failures.add(match[1].decode("ascii"))
    if proc.returncode:
        for name in sorted(failures):
            print(f"::error title=Rust test failure::{name}")
    return proc.returncode


if __name__ == "__main__":
    sys.exit(run(["cargo", "test", "--color", "never", *sys.argv[1:]]))
