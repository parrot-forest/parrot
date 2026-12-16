#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Run the complete Actor library suite with stock Tokio in a frozen copy."""
import argparse
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
import tempfile
import tomllib

import project_inputs
from list_compiled_tests import parse_cases
from native_contracts import verify_native


PID_CASE = 'thread::native_budget::pid_exhaustion_contract::thread_exhaustion_retries_original_native_join'
REQUIRED = {
    'actix::pool_retirement::helper_contracts::receipt_diagnostic_helper_dispatch',
    'actix::pool_retirement::helper_contracts::receipt_diagnostic_helper_dispatch_unwind',
    'actix::pool_retirement::helper_contracts::receipt_diagnostic_helper_join',
    'actix::pool_retirement::helper_contracts::receipt_diagnostic_helper_join_unwind',
    'constructor::retirement::receipt_contracts::receipt_diagnostic_factory',
    'constructor::retirement::receipt_contracts::receipt_diagnostic_factory_unwind',
    'owned_payload::diagnostic_contracts::receipt_diagnostic_modified',
    'owned_payload::diagnostic_contracts::receipt_diagnostic_modified_unwind',
    'owned_payload::diagnostic_contracts::receipt_diagnostic_owned_disposal',
    'owned_payload::diagnostic_contracts::receipt_diagnostic_owned_disposal_unwind',
    'owned_payload::diagnostic_contracts::receipt_diagnostic_value',
    'owned_payload::diagnostic_contracts::receipt_diagnostic_value_unwind',
    'owned_payload::receipt::tests::last_sender_drop_wakes_all_live_observers_despite_multiple_panics',
    'owned_payload::receipt::tests::publication_wakes_all_live_observers_despite_multiple_panics',
    'owned_payload::receipt_contracts::worker_builder_failure_preserves_actual_cleanup_receipts_and_recovery',
    'root_cohort::retirement::diagnostic_contracts::receipt_diagnostic_root',
    'root_cohort::retirement::diagnostic_contracts::receipt_diagnostic_root_abandoned',
    'root_cohort::retirement::diagnostic_contracts::receipt_diagnostic_root_abandoned_unwind',
    'root_cohort::retirement::diagnostic_contracts::receipt_diagnostic_root_unwind',
}


def verify_actor(listing, output, system):
    cases = parse_cases('parrot-actor', listing)
    ignored = {PID_CASE} if system == 'Linux' else set()
    expected = cases.keys() - ignored
    if any(kind != 'test' for kind in cases.values()) or not REQUIRED <= expected or not ignored <= cases.keys():
        raise RuntimeError(f'Actor inventory changed: missing {sorted((REQUIRED | ignored) - cases.keys())}')
    # A child can print a nested libtest report. Only the outer success
    # list, after the last captured-output section, certifies completion.
    before, marker, after = output.rpartition('\nsuccesses:\n')
    start = re.search(r'^running (\d+) tests?$', before, re.M)
    if not marker or not start or int(start[1]) != len(cases):
        raise RuntimeError('missing or inconsistent Actor test start')
    rows = [line for line in after.splitlines() if line]
    summary = (f'test result: ok. {len(expected)} passed; 0 failed; {len(ignored)} ignored; '
               '0 measured; 0 filtered out; ')
    if not rows or not rows[-1].startswith(summary) or not re.fullmatch(
            r'finished in [0-9]+\.[0-9]+s', rows[-1][len(summary):]):
        raise RuntimeError('missing or inconsistent Actor test result')
    successes = rows[:-1]
    if len(successes) != len(expected) or set(successes) != {'    ' + name for name in expected}:
        raise RuntimeError('actual Actor successes differ from compiled test inventory')
    skipped = re.findall(r'^test (\S+) \.\.\. ignored(?:, .*)?$', before, re.M)
    if skipped != sorted(ignored):
        raise RuntimeError('unexpected ignored Actor cases')
    return len(expected)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--offline', action='store_true')
    parser.add_argument('--release', action='store_true')
    parser.add_argument('--native', action='store_true',
                        help='also exercise native finalizers on Linux GNU with a C compiler')
    parser.add_argument('--tokio', default='1.54.2')
    args = parser.parse_args()
    if args.native and (platform.system() != 'Linux' or platform.libc_ver()[0] != 'glibc'):
        parser.error('--native requires Linux GNU')
    root = Path(__file__).resolve().parents[1]
    target = Path(os.environ.get('CARGO_TARGET_DIR', root / 'target')).resolve()
    env = dict(os.environ, CARGO_TARGET_DIR=str(target))
    if args.offline:
        env['CARGO_NET_OFFLINE'] = 'true'
    with tempfile.TemporaryDirectory(prefix='parrot-public-') as temp:
        bundle = Path(temp) / 'inputs'
        project_inputs.export(root, bundle)
        source = bundle / 'source'
        manifest = source / 'Cargo.toml'
        original = manifest.read_text(encoding='utf-8')
        data = tomllib.loads(original)
        if data.pop('patch', None) != {'crates-io': {'tokio': {'path': 'vendor/tokio'}}}:
            raise RuntimeError('review the workspace patches before running this check')
        plain = original.partition('[patch.crates-io]')[0]
        if tomllib.loads(plain) != data:
            raise RuntimeError('removing the Tokio patch would change other workspace settings')
        manifest.write_text(plain, encoding='utf-8')

        def cargo(*args, capture=False):
            return subprocess.run(['cargo', *args], cwd=source, env=env,
                                  stdout=subprocess.PIPE if capture else None, check=True).stdout

        # The old path package has no registry ID until Cargo resolves the
        # unpatched graph. Keep unrelated packages pinned by starting from it.
        cargo('metadata', '--format-version', '1', capture=True)
        cargo('update', '-p', 'tokio', '--precise', args.tokio)
        tree = json.loads(cargo('metadata', '--locked', '--format-version', '1', capture=True))
        runtimes = [p for p in tree['packages'] if p['name'] == 'tokio']
        if (len(runtimes) != 1 or runtimes[0]['version'] != args.tokio or
                runtimes[0]['source'] != 'registry+https://github.com/rust-lang/crates.io-index'):
            raise RuntimeError('expected exactly one crates.io Tokio at the requested version')
        print('Testing', runtimes[0]['id'], flush=True)
        profile = ['--release'] if args.release else []
        actor = ['test', '--locked', '-p', 'parrot-actor', '--lib', *profile, '--', '--color=never']
        listing = cargo(*actor, '--list', capture=True)
        try:
            output = cargo(*actor, '--format=pretty', '--show-output', capture=True)
        except subprocess.CalledProcessError as error:
            sys.stdout.buffer.write(error.stdout)
            raise
        sys.stdout.buffer.write(output)
        count = verify_actor(listing.decode(), output.decode(), platform.system())
        print(f'Verified {count} named Actor cases against compiled inventory', flush=True)
        if args.native:
            try:
                output = cargo('test', '--locked', '-p', 'parrot-app', '--features', 'dylib',
                               '--test', 'native_runtime_progress', *profile, '--',
                               '--test-threads=1', '--format=pretty', '--color=never', capture=True)
            except subprocess.CalledProcessError as error:
                sys.stdout.buffer.write(error.stdout)
                raise
            sys.stdout.buffer.write(output)
            verify_native(output.decode('utf-8'))


if __name__ == '__main__':
    main()
