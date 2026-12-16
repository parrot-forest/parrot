#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Verify the reviewed Tokio source, create a portable bundle or check an application."""
import argparse
import gzip
import hashlib
import io
import json
from pathlib import Path
import subprocess
import tarfile
import tomllib

ROOT = Path(__file__).resolve().parents[1]
LOCK = json.loads(Path(__file__).with_name('tokio-patch.lock.json').read_bytes())
VERSION = LOCK['version']
NAME = f"parrot-tokio-{VERSION}-r{LOCK['revision']}.tar.gz"
SOURCE = ROOT / 'vendor/tokio'
NATIVE_MARKER = 'parrot-native-progress'


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def read(root, name, digest):
    path = root / name
    require(path.resolve() == root.resolve() / name and path.is_file(), f'missing or linked: {name}')
    content = path.read_bytes()
    require(sha(content) == digest, f'wrong digest: {name}')
    return content


def inventory(root, upstream=None):
    changes = LOCK['overrides']
    original = json.loads(read(root, 'UPSTREAM.json', changes['UPSTREAM.json']))
    require(original['version'] == VERSION and original['crate_sha256'] == LOCK['crate_sha256'],
            'upstream version or archive hash changed')
    if upstream:
        data = upstream.read_bytes()
        require(sha(data) == LOCK['crate_sha256'], 'unexpected upstream archive')
        with tarfile.open(fileobj=io.BytesIO(data), mode='r:gz') as archive:
            files = {entry.name.removeprefix(f'tokio-{VERSION}/'): sha(archive.extractfile(entry).read())
                     for entry in archive if entry.isfile()}
        require(files == original['files'], 'upstream source list differs')
    expected = original['files'] | changes
    actual = {p.relative_to(root).as_posix() for p in root.rglob('*')
              if 'target' != p.relative_to(root).parts[0] and (p.is_symlink() or not p.is_dir())}
    require(actual == set(expected), f'unexpected source inventory: {sorted(actual ^ set(expected))[:8]}')
    files = {name: read(root, name, digest) for name, digest in sorted(expected.items())}
    package = tomllib.loads(files['Cargo.toml'].decode())['package']
    require(package['name'] == 'tokio' and package['version'] == VERSION and package.get('publish') is False,
            'vendored Tokio must keep its package identity and disable publishing')
    return files


def bundle(files, output):
    output.mkdir(parents=True, exist_ok=False)
    path = output / NAME
    with path.open('xb') as dest, gzip.GzipFile(filename='', mode='wb', fileobj=dest, mtime=0) as compressed:
        with tarfile.open(fileobj=compressed, mode='w', format=tarfile.USTAR_FORMAT) as archive:
            for name, content in sorted(files.items()):
                member = tarfile.TarInfo('vendor/tokio/' + name)
                member.size = len(content)
                archive.addfile(member, io.BytesIO(content))
    checksum = sha(path.read_bytes())
    (output / (NAME + '.sha256')).write_text(f'{checksum}  {NAME}\n')
    print(checksum, NAME)
    return path


def verify_native_member(metadata, package, name):
    # Workspace feature unification can hide a missing requirement on the host.
    members = [p for p in metadata['packages']
               if p['name'] == name and p['id'] in metadata['workspace_members']]
    require(len(members) == 1, f'expected one native workspace member named {name}')
    host = members[0]
    declared = [d for d in host['dependencies']
                if d['name'] == 'tokio' and d['kind'] is None and d['target'] is None
                and not d['optional'] and d['req'] == '=' + VERSION
                and NATIVE_MARKER in d['features']]
    require(len(declared) == 1,
            f'{name} must directly require tokio ={VERSION} with {NATIVE_MARKER} '
            'as an unconditional normal dependency')
    nodes = {n['id']: n for n in metadata['resolve']['nodes']}
    require(NATIVE_MARKER in nodes[package['id']]['features'], 'native progress feature was not resolved')
    require(any(d['pkg'] == package['id'] and
                any(k['kind'] is None and k['target'] is None for k in d['dep_kinds'])
                for d in nodes[host['id']]['deps']), f'{name} did not resolve the reviewed Tokio directly')


def verify_resolution(metadata, source, native_package=None):
    identities = [p for p in metadata['packages'] if p['name'] == 'tokio']
    require(len(identities) == 1, 'expected one Tokio identity')
    package = identities[0]
    require(package['version'] == VERSION and package['source'] is None
            and Path(package['manifest_path']).resolve() == source.resolve() / 'Cargo.toml',
            'the application did not select the reviewed Tokio path')
    require(any(n['id'] == package['id'] for n in metadata['resolve']['nodes']), 'Tokio is not resolved')
    if native_package:
        verify_native_member(metadata, package, native_package)
        print('Verified native dependency for', native_package, package['id'])
    else:
        print('Verified workspace Tokio source only', package['id'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path, default=SOURCE)
    parser.add_argument('--upstream', type=Path, help='original tokio .crate to compare against the pinned index')
    parser.add_argument('--output-dir', type=Path, help='new directory for archive and SHA-256 sidecar')
    parser.add_argument('--workspace', type=Path, help='verify the locked application dependency graph')
    parser.add_argument('--native-package', help='also verify the direct pin and feature on this host member')
    parser.add_argument('--offline', action='store_true')
    args = parser.parse_args()
    if args.native_package is not None and (not args.workspace or not args.native_package.strip()):
        parser.error('--native-package requires --workspace and a nonempty member name')
    files = inventory(args.source, args.upstream)
    print(f'{NAME}: verified {len(files)} source files')
    if args.workspace:
        command = ['cargo', 'metadata', '--locked', '--format-version', '1']
        if args.offline:
            command.append('--offline')
        verify_resolution(json.loads(subprocess.check_output(command, cwd=args.workspace)),
                          args.source, args.native_package)
    if args.output_dir:
        bundle(files, args.output_dir)


if __name__ == '__main__':
    main()
