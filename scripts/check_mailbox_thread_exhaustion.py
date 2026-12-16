#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Run mailbox or native join thread-failure contracts in a bounded Linux container."""
import argparse
import json
from pathlib import Path
import re
import subprocess
import sys
import uuid

NATIVE_CASE = 'thread::native_budget::pid_exhaustion_contract::thread_exhaustion_retries_original_native_join'
MAILBOX_CASES = {
    f'thread_exhaustion_{action}_{kind}{suffix}'
    for kind in ('mpsc', 'spsc', 'ring')
    for action, suffix in (('closes', ''), ('preserves', '_failures'), ('rejects', ''))
} | {'thread_exhaustion_cancels_failed_tokio_job'}


def verify_receipts(output, native_join):
    expected = {NATIVE_CASE} if native_join else MAILBOX_CASES
    count = len(expected)
    # --show-output prints captured diagnostics, then a second successes
    # section naming only the tests that actually passed.
    parts = output.split('\nsuccesses:\n')
    if len(parts) != 3:
        raise ValueError('missing or repeated libtest success sections')
    starts, captured, final = parts
    header = f'running {count} test' + ('' if native_join else 's')
    rows = starts.strip().splitlines()
    if (not rows or rows[0] != header or len(rows) != count + 1
            or set(rows[1:]) != {f'test {name} ... ok' for name in expected}):
        raise ValueError('missing, duplicate or unexpected exhaustion contracts')
    rows = [s for s in final.splitlines() if s]
    filtered = r'\d+' if native_join else '0'
    if (len(rows) != count + 1 or set(rows[:-1]) != {'    ' + name for name in expected}
            or not re.fullmatch(rf'test result: ok\. {count} passed; 0 failed; 0 ignored; '
                                rf'0 measured; {filtered} filtered out; finished in \d+\.\d+s', rows[-1])):
        raise ValueError('inconsistent exhaustion success list or summary')

    sections = re.split(r'^---- (\S+) stdout ----\n', captured, flags=re.M)
    if sections[0].strip() or len(sections) != 2 * count + 1 or set(sections[1::2]) != expected:
        raise ValueError('expected one captured section per exhaustion contract')
    previous = 0
    for name, body in zip(sections[1::2], sections[2::2]):
        if native_join:
            match = re.fullmatch(
                r'native join startup PID denials (\d+) -> (\d+); worker admission rolled back\n'
                r'native join PID denials (\d+) -> (\d+); both original results and leases recovered',
                body.strip())
        else:
            # Hostile value destructors can also print caught panics.
            receipts = [line for line in body.splitlines() if 'PID denials' in line]
            match = (len(receipts) == 1 and
                     re.fullmatch(r'mailbox PID denials (\d+) -> (\d+)', receipts[0]))
        if not match:
            raise ValueError(f'missing or invalid PID denial receipt for {name}')
        for value in map(int, match.groups()):
            if value <= previous:
                raise ValueError(f'PID denial count did not advance for {name}')
            previous = value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, help='already built Linux test binary')
    parser.add_argument('--image', default='ubuntu:24.04')
    parser.add_argument('--release', action='store_true', help='build the optimized test executable')
    parser.add_argument('--native-join', action='store_true', help='run the library native join retry contract')
    args = parser.parse_args()
    target = 'parrot' if args.native_join else 'test_mailbox_thread_exhaustion'
    binary = args.binary
    if binary is None:
        command = [
            'cargo', 'test', '--locked', '-p', 'parrot-actor', '--all-features',
            '--no-run', '--message-format=json',
        ]
        command.extend(['--lib'] if args.native_join else ['--test', target])
        if args.release:
            command.append('--release')
        build = subprocess.run(command, cwd=Path(__file__).resolve().parents[1],
                               capture_output=True, text=True)
        sys.stderr.write(build.stderr)
        if build.returncode:
            sys.stdout.write(build.stdout)
            return build.returncode
        artifacts = [json.loads(line) for line in build.stdout.splitlines() if line.startswith('{')]
        binaries = [item['executable'] for item in artifacts
                    if item.get('reason') == 'compiler-artifact'
                    and item.get('target', {}).get('name') == target
                    and item.get('executable')]
        if len(binaries) != 1:
            raise ValueError(f'expected exactly one {target} test executable')
        binary = Path(binaries[0])
    binary = binary.resolve(strict=True)
    container = 'parrot-mailbox-exhaustion-' + uuid.uuid4().hex
    try:
        result = subprocess.run([
            'docker', 'run', '--rm', '--init', '--name', container, '--pids-limit=64',
            '--ulimit', 'core=0:0', '--ulimit', 'nofile=65536:65536',
            '--network=none', '-v', str(binary.parent) + ':/tests:ro',
            '--entrypoint', '/tests/' + binary.name, args.image, '--ignored', '--test-threads=1',
            '--show-output', '--format=pretty', '--color=never',
            *(['--exact', NATIVE_CASE] if args.native_join else []),
        ], capture_output=True, text=True, timeout=120)
    finally:
        subprocess.run(['docker', 'rm', '--force', container],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30)
    sys.stdout.write(result.stdout)
    sys.stderr.write(result.stderr)
    if result.returncode:
        return result.returncode
    verify_receipts(result.stdout, args.native_join)
    return 0


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        print(str(error), file=sys.stderr)
        raise SystemExit(1)
