#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Inspect candidate versions or publish after archive and native verification."""
import argparse
from collections import Counter
from contextlib import contextmanager
import email.utils
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

from check_release_archives import MANIFESTS, prepare_source, release_plan, require, unpack
from release_inventory import inventory
from release_native import verify_release
from release_orchestration import verify_report


def verify_inventory(verified, versions, hashes, source):
    with tempfile.TemporaryDirectory(prefix='parrot-inventory-') as temp:
        folders = {name: unpack(verified / f'{name}-{version}.crate', Path(temp), name, version)
                   for name, version in versions.items()}
        require((verified / 'release.cdx.json').read_bytes() ==
                inventory(folders, hashes, (source / 'Cargo.lock').read_text()), 'release inventory mismatch')


def registry_version(name, version):
    url = f'https://crates.io/api/v1/crates/{name}/{version}'
    request = urllib.request.Request(url, headers={'User-Agent': 'parrot-forest-release'})
    for attempt in range(4):
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                require(response.status == 200, f'{name}: unexpected registry response')
                data = json.load(response)
            record = data.get('version') if isinstance(data, dict) else None
            require(isinstance(record, dict) and record.get('crate') == name and record.get('num') == version
                    and isinstance(record.get('yanked'), bool) and isinstance(record.get('checksum'), str)
                    and re.fullmatch('[0-9a-f]{64}', record['checksum']),
                    f'{name} {version}: invalid registry record')
            return record
        except urllib.error.HTTPError as error:
            if error.code == 404:
                return None
            if error.code != 429 or attempt == 3:
                raise
            delay = error.headers.get('Retry-After', '')
            time.sleep(min(int(delay), 620) if delay.isdigit() else 60 * (attempt + 1))


def published(name, version, checksum):
    record = registry_version(name, version)
    if record is None:
        return False
    require(not record['yanked'], f'{name} {version}: yanked version')
    require(record['checksum'] == checksum,
            f'{name} {version}: archive checksum differs, review the version before publishing')
    return True


@contextmanager
def verified_archives(verified, *, require_postgres=False):
    versions = release_plan()
    hashes = json.loads((verified / 'checksums.json').read_bytes())
    require(set(hashes) == {f'{n}-{v}.crate' for n, v in versions.items()}, 'unexpected archive list')
    for name, version in versions.items():
        path = verified / f'{name}-{version}.crate'
        checksum = hashes[path.name]
        require(hashlib.sha256(path.read_bytes()).hexdigest() == checksum, f'{name}: archive changed')
    with tempfile.TemporaryDirectory(prefix='parrot-publish-') as temp:
        source = Path(temp) / 'source'
        env = dict(os.environ)
        env.pop('CARGO_REGISTRY_TOKEN', None)
        expected = json.loads((verified / 'source.json').read_bytes())
        require(prepare_source(source, env) == expected, 'release commit or lockfile changed')
        verify_inventory(verified, versions, hashes, source)
        verify_report(verified, expected['commit'], versions, hashes, require_postgres=require_postgres)
        yield versions, hashes, source, env, expected


def preflight(verified):
    """Read-only snapshot. Never use this report as authority to publish."""
    with verified_archives(verified) as (versions, hashes, _, _, provenance):
        rows = []
        for name, version in versions.items():
            checksum = hashes[f'{name}-{version}.crate']
            row = dict(name=name, version=version, archive_sha256=checksum)
            rows.append(row)
            try:
                record = registry_version(name, version)
            except (OSError, ValueError, http.client.HTTPException) as error:
                row.update(status='error', error=type(error).__name__)
                if isinstance(error, urllib.error.HTTPError):
                    row['http_status'] = error.code
                continue
            if record is None:
                row['status'] = 'missing'
            else:
                row['registry_sha256'] = record['checksum']
                if record['yanked']:
                    row['status'] = 'yanked'
                elif record['checksum'] != checksum:
                    row['status'] = 'conflict'
                else:
                    row['status'] = 'matched'
        counts = Counter(row['status'] for row in rows)
        return dict(source=provenance, packages=rows, counts=counts,
                    blocked=bool(set(counts) - {'matched', 'missing'}))


def publish(verified, native):
    with verified_archives(verified, require_postgres=True) as (versions, hashes, source, env, _):
        verify_release(verified, native, versions, hashes)
        pending = []
        for name, version in versions.items():
            checksum = hashes[f'{name}-{version}.crate']
            if not published(name, version, checksum):
                pending.append((name, version, checksum))
        upload(source, pending, env)


def upload(source, pending, env):
    for name, version, checksum in pending:
        target = source.parent / name
        args = ['--locked', '--registry', 'crates-io', '--manifest-path', MANIFESTS[name],
                '--target-dir', str(target)]
        # Once previous dependencies are public, check Cargo's single-package
        # resolution against the exact archive tested in the release workspace.
        subprocess.run(['cargo', 'package', *args], cwd=source, env=env, check=True)
        archive = target / 'package' / f'{name}-{version}.crate'
        require(hashlib.sha256(archive.read_bytes()).hexdigest() == checksum,
                f'{name}: registry resolution changed the verified package')
        command = ['cargo', 'publish', '--no-verify', *args]
        for attempt in range(4):
            result = subprocess.run(command, cwd=source, text=True, capture_output=True)
            log = result.stdout + '\n' + result.stderr
            print(log, flush=True)
            if result.returncode == 0 or 'already exists on crates.io' in log:
                break
            if '429 Too Many Requests' not in log or attempt == 3:
                result.check_returncode()
            match = re.search(r'try again after ([A-Za-z0-9, :]+GMT)', log)
            wait = 620
            if match:
                until = email.utils.parsedate_to_datetime(match[1]).timestamp()
                wait = min(620, max(30, int(until - time.time()) + 15))
            time.sleep(wait)
        for delay in (5, 10, 15, 30):
            time.sleep(delay)
            if published(name, version, checksum):
                break
        else:
            raise RuntimeError(f'{name} {version} was not confirmed in the registry')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--verified-dir', type=Path, required=True)
    parser.add_argument('--native-dir', type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--preflight', action='store_true', help='report registry conflicts without uploading')
    mode.add_argument('--publish', action='store_true')
    args = parser.parse_args(argv)
    if args.preflight:
        if args.native_dir is not None:
            parser.error('--native-dir is only used with --publish')
        report = preflight(args.verified_dir)
        print(json.dumps(report, indent=2))
        return int(report['blocked'])
    if args.native_dir is None:
        parser.error('--publish requires --native-dir')
    require(os.environ.get('CARGO_REGISTRY_TOKEN'), 'missing crates.io token')
    publish(args.verified_dir, args.native_dir)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
