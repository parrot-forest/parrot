#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Echo libtest --show-output and require named cases in its final success list."""
import argparse
import re
import sys

SUMMARY = re.compile(
    r"test result: ok\. (\d+) passed; 0 failed; 0 ignored; 0 measured; (\d+) filtered out; "
    r"finished in [0-9]+\.[0-9]+s"
)


def main(required, exact=False, unfiltered=False):
    started = None
    pending = None
    successes = None
    summary = None
    for raw in sys.stdin:
        sys.stdout.write(raw)
        line = raw.rstrip("\r\n")
        if not line:
            continue
        if started is None:
            header = re.fullmatch(r"running ([0-9]+) tests?", line)
            if header:
                started = int(header[1])
        summary = SUMMARY.fullmatch(line)
        if line == "successes:":
            # libtest prints captured output first, followed by the actual name list.
            pending = []
            successes = None
        elif line.startswith("test result:"):
            successes, pending = pending, None
        elif pending is not None:
            name = re.fullmatch(r"    (\S+)", line)
            if name:
                pending.append(name[1])
            else:
                pending = None

    if not summary or successes is None or len(set(successes)) != len(successes) or len(successes) != int(summary[1]):
        sys.exit("Missing or inconsistent final libtest success list")
    # A filtered run still announces the number it actually selected. Use the
    # outer start count and final list, since captured output can contain child runs.
    if started != len(successes):
        sys.exit("Missing or inconsistent libtest start count")
    if unfiltered and int(summary[2]):
        sys.exit(f"Expected a full suite, but {summary[2]} tests were filtered out")
    missing = set(required) - set(successes)
    if missing:
        sys.exit("Missing required libtest cases: " + ", ".join(sorted(missing)))
    unexpected = set(successes) - set(required)
    if exact and unexpected:
        sys.exit("Unexpected libtest cases: " + ", ".join(sorted(unexpected)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--exact", action="store_true", help="require exactly the requested cases")
    parser.add_argument("--unfiltered", action="store_true", help="require the entire test binary to run")
    parser.add_argument("cases", nargs="+")
    args = parser.parse_args()
    main(args.cases, args.exact, args.unfiltered)
