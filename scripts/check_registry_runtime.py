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


def verify_native(output):
    cases = re.findall(r'^test (native_finalizer_keeps_\w+) \.\.\. ok$', output, re.M)
    final = output.strip().splitlines()[-1:] or ['']
    if (len(cases) != 16 or len(set(cases)) != 16 or
            not final[0].startswith('test result: ok. 16 passed; 0 failed; 0 ignored; '
                                    '0 measured; 0 filtered out;')):
        raise RuntimeError('expected all 16 distinct native finalizer tests to pass')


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
        cargo('test', '--locked', '-p', 'parrot-actor', '--lib', *profile)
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
