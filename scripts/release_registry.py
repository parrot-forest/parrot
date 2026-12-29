# SPDX-License-Identifier: AGPL-3.0-only
"""Install the candidate by name from an isolated offline Cargo registry."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import tomllib

CRATES_IO = 'registry+https://github.com/rust-lang/crates.io-index'
SPARSE_INDEX = 'index.crates.io-1949cf8c6b5b557f'
BINS = ['parrot-membership', 'parrot-node', 'parrot-probe']
EXTERNAL_PARROT_CRATES = frozenset({'parrot-scheme-rust', 'parrot-scheme-host-metadata'})


def is_local_release_member(name):
    return name.startswith('parrot-') and name not in EXTERNAL_PARROT_CRATES


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def index_path(name):
    if not name.isascii() or not name.replace('-', '').replace('_', '').isalnum():
        raise ValueError(f'invalid package name: {name}')
    name = name.lower()
    if len(name) < 3:
        return Path(str(len(name)), name)
    if len(name) == 3:
        return Path('3', name[0], name)
    return Path(name[:2], name[2:4], name)


def checked_entry(entry, name, version, checksum):
    if (entry['name'], entry['vers'], entry['cksum']) != (name, version, checksum) or entry.get('yanked'):
        raise ValueError(f'invalid registry entry for {name} {version}')
    return json.dumps(entry, separators=(',', ':')).encode() + b'\n'


def cached_entry(path, name, version, checksum):
    # Cargo 1.98 sparse cache entries contain NUL-delimited version/JSON pairs.
    fields = path.read_bytes().split(b'\0')
    matches = [fields[i + 1] for i, field in enumerate(fields[:-1]) if field == version.encode()]
    if len(matches) != 1:
        raise ValueError(f'expected one sparse index record for {name} {version}')
    return checked_entry(json.loads(matches[0]), name, version, checksum)


def stage(registry, packages, versions, hashes, lock, cache):
    registry.mkdir()
    for name, version in versions.items():
        key = index_path(name)
        filename = f'{name}-{version}.crate'
        checksum = hashes[filename]
        entry = json.loads((packages / 'tmp-registry/index' / key).read_bytes())
        dest = registry / 'index' / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(checked_entry(entry, name, version, checksum))
        shutil.copyfile(packages / filename, registry / filename)
        if digest(registry / filename) != checksum:
            raise ValueError(f'{filename}: archive changed')

    for package in tomllib.loads(lock.read_text())['package']:
        name, version = package['name'], package['version']
        if name in versions:
            if version != versions[name]:
                raise ValueError(f'{name}: unexpected candidate version')
            continue
        if is_local_release_member(name) or package.get('source') != CRATES_IO:
            raise ValueError(f'{name}: unexpected source in embedded lock')
        key = index_path(name)
        checksum = package['checksum']
        row = cached_entry(cache / 'index' / SPARSE_INDEX / '.cache' / key, name, version, checksum)
        dest = registry / 'index' / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        with dest.open('ab') as stream:
            stream.write(row)
        # Cargo may not cache archives for inactive features or other targets.
        # The frozen install itself requires every archive for this target.
        filename = f'{name}-{version}.crate'
        archive = cache / 'cache' / SPARSE_INDEX / filename
        if archive.exists():
            shutil.copyfile(archive, registry / filename)
            if digest(registry / filename) != checksum:
                raise ValueError(f'{filename}: cached archive checksum mismatch')


def receipt(prefix, version, profile):
    installs = json.loads((prefix / '.crates2.json').read_bytes())['installs']
    key = f'parrot-node {version} ({CRATES_IO})'
    if list(installs) != [key]:
        raise ValueError('unexpected installed package or source')
    record = installs[key]
    if (record['version_req'] != '=' + version or record['profile'] != profile
            or sorted(record['bins']) != BINS or sorted(p.name for p in (prefix / 'bin').iterdir()) != BINS):
        raise ValueError('unexpected installed version, profile or executables')
    binaries = {}
    for name in BINS:
        path = prefix / 'bin' / name
        if path.is_symlink() or not path.is_file() or not os.access(path, os.X_OK):
            raise ValueError(f'{name}: expected installed executable')
        binaries[name] = digest(path)
    return dict(source='offline-local-registry', version=version, target=record['target'],
                profile=profile, binaries=binaries)


def offline_environment(root, registry, env, target):
    home = root / 'cargo'
    home.mkdir()
    (home / 'config.toml').write_text(
        '[source.crates-io]\nreplace-with = "candidate"\n'
        '[source.candidate]\nlocal-registry = ' + json.dumps(str(registry)) + '\n')
    clean = {k: v for k, v in env.items() if not k.startswith(('CARGO_REGISTR', 'CARGO_SOURCE_'))}
    clean.update(CARGO_HOME=str(home), CARGO_NET_OFFLINE='true', CARGO_TARGET_DIR=str(target))
    toolchain = Path(__file__).resolve().parents[1] / 'rust-toolchain.toml'
    clean['RUSTUP_TOOLCHAIN'] = tomllib.loads(toolchain.read_text())['toolchain']['channel']
    return clean


def install(packages, versions, hashes, lock, prefix, env, optimized):
    with tempfile.TemporaryDirectory(prefix='parrot-registry-') as temp:
        root = Path(temp).resolve()
        registry = root / 'registry'
        cache = Path(env.get('CARGO_HOME', Path.home() / '.cargo')).resolve() / 'registry'
        stage(registry, packages, versions, hashes, lock, cache)
        clean = offline_environment(root, registry, env, root / 'target')
        version = versions['parrot-node']
        command = ['cargo', 'install', '--frozen', '--root', str(prefix),
                   '--version', '=' + version, 'parrot-node']
        if not optimized:
            command.append('--debug')
        subprocess.run(command, cwd=root, env=clean, check=True)
        report = receipt(prefix, version, 'release' if optimized else 'dev')
        report['archive'] = hashes[f'parrot-node-{version}.crate']
        print('Verified frozen registry installation', json.dumps(report, sort_keys=True), flush=True)
        return report
