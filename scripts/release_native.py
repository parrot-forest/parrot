# SPDX-License-Identifier: AGPL-3.0-only
"""Check Linux native runtime receipts before accessing the public registry."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import tomllib

from check_release_archives import release_plan, require
from native_contracts import verify_loader, verify_native
from release_registry import BINS, digest
from tokio_patch import NATIVE_MARKER, VERSION

MIGRATION = ('newer-lock-selected', 'rollback', 'reapplied')


def release_inputs(verified):
    return dict(source=digest(verified / 'source.json'), installation=digest(verified / 'installation.json'),
                patch=digest(Path(__file__).with_name('tokio-patch.lock.json')))


def verify_migration(native, commands, *, progress=True):
    def snapshot(label):
        root = native / 'migration' / label
        return tuple((root / name).read_bytes() for name in ('Cargo.toml', 'Cargo.lock'))

    original, selected = snapshot('original'), snapshot('selected')
    for pair, public in [(original, True), (selected, False)]:
        manifest, lock = (tomllib.loads(data.decode()) for data in pair)
        packages = [p for p in lock['package'] if p['name'] == 'tokio']
        require(len(packages) == 1, 'migration requires a single Tokio')
        tokio = packages[0]
        patch = manifest.get('patch', {}).get('crates-io', {}).get('tokio')
        if public:
            require(patch is None and tokio['version'] == '1.53.2'
                    and tokio.get('source', '').startswith('registry+')
                    and manifest['dev-dependencies']['tokio']['version'] == '=1.53.2',
                    'migration requires the original registry Tokio')
        else:
            dependency = manifest.get('dependencies', {}).get('tokio', {})
            require(patch and patch.get('path') and tokio['version'] == VERSION
                    and 'source' not in tokio and dependency.get('version') == '=' + VERSION
                    and NATIVE_MARKER in dependency.get('features', []),
                    'migration requires the reviewed native Tokio')

    parent = None
    for phase in MIGRATION:
        expected = original if phase == 'rollback' else selected
        require(snapshot(phase) == expected, f'{phase}: migration inputs changed')
        tests = ['loader', 'progress'] if progress and phase != 'rollback' else ['loader']
        for suffix in ['', '-release']:
            for test in tests:
                name = f'{phase}{suffix}-{test}'
                cmd = commands[name]['command']
                require(cmd.count('--target-dir') == 1 and cmd[-1] != '--target-dir',
                        f'{name}: missing migration target')
                target = Path(cmd[cmd.index('--target-dir') + 1])
                root = target.parent.resolve()
                require(target.is_absolute() and target.name == phase and target.resolve() == root / phase
                        and root.name == 'migration' and parent in (None, root),
                        f'{name}: wrong migration target')
                parent = root
                require((native / (name + '.Cargo.lock')).read_bytes() == expected[1],
                        f'{name}: wrong execution lock')


def verify_release(verified, native, versions, hashes):
    report = json.loads((native / 'results.json').read_bytes())
    require(report['status'] == 'passed' and report['scope'] == 'compiled-and-runtime'
            and report['platform'] == 'Linux' and report['libc'] == 'glibc',
            'full Linux GNU native validation required')
    require(report['archives'] == hashes and report['inputs'] == release_inputs(verified),
            'native validation belongs to different release inputs')
    install = json.loads((verified / 'installation.json').read_bytes())
    version = versions['parrot-node']
    require(install['source'] == 'offline-local-registry' and install['profile'] == 'release'
            and install['version'] == version and install['archive'] == hashes[f'parrot-node-{version}.crate']
            and sorted(install['binaries']) == BINS
            and all(re.fullmatch('[0-9a-f]{64}', value) for value in install['binaries'].values()),
            'missing optimized node installation for the release archives')

    expected = {}
    for suffix in ['', '-release']:
        for label in MIGRATION:
            expected[label + suffix + '-loader'] = ('native_loader_roundtrip', verify_loader)
        for label in ['newer-lock-selected', 'reapplied', 'parrot-abi-loader-patched',
                      'parrot-app-dylib-patched', 'parrot-node-dylib-patched']:
            expected[label + suffix + '-progress'] = ('native_runtime_progress', verify_native)
    commands = {row['name']: row for row in report['commands']}
    require(len(commands) == len(report['commands']) and
            {name for name in commands if name.endswith(('-progress', '-loader'))} == expected.keys(),
            'incomplete or duplicate native test stages')
    verify_migration(native, commands)
    for name, (test, verify) in expected.items():
        row = commands[name]
        cmd = row['command']
        prefix = ['cargo'] + (['--offline'] if cmd[1:2] == ['--offline'] else []) + ['test', '--locked']
        if name.startswith(('newer-lock-selected-', 'rollback-', 'reapplied-')):
            target = cmd[len(prefix):len(prefix)+2]
            prefix.extend(target)
        if '-release-' in name:
            prefix.append('--release')
        mode = '--show-output' if test == 'native_loader_roundtrip' else '--test-threads=1'
        require(cmd == [*prefix, '--test', test, '--', mode, '--format=pretty', '--color=never']
                and row['exit'] == 0 and row['timeout'] is False, f'{name}: wrong profile, target or result')
        stdout = (native / (name + '.stdout')).read_bytes()
        require(hashlib.sha256(stdout).hexdigest() == row['stdout_sha256'], f'{name}: native test output changed')
        verify(stdout.decode())


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--verified-dir', type=Path, required=True)
    parser.add_argument('--native-dir', type=Path, required=True)
    args = parser.parse_args()
    versions = release_plan()
    hashes = {f'{name}-{v}.crate': digest(args.verified_dir / f'{name}-{v}.crate')
              for name, v in versions.items()}
    require(hashes == json.loads((args.verified_dir / 'checksums.json').read_bytes()), 'archive mismatch')
    verify_release(args.verified_dir, args.native_dir, versions, hashes)
    print('Verified optimized installation and both native profiles for the candidate archives.')
