#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Build and exercise the exact Rust release archives without publishing."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import time
import tomllib

from release_registry import install, offline_environment, stage
from release_orchestration import exercise as exercise_orchestration, verify_report
from release_inventory import EXTERNAL_PARROT_CRATES, checked_graph, inventory, release_graph

ROOT = Path(__file__).resolve().parents[1]
RELEASE_LOCK = ROOT / 'scripts/release/Cargo.lock'
REGISTRY = 'registry+https://github.com/rust-lang/crates.io-index'
MANIFESTS = {
    'parrot-flume': 'vendor/flume/Cargo.toml',
    'parrot-rumqttc': 'vendor/rumqttc/Cargo.toml',
    'parrot-api-derive': 'crates/parrot-api-derive/Cargo.toml',
    'parrot-api': 'crates/parrot-api/Cargo.toml',
    'parrot-config': 'crates/parrot-config/Cargo.toml',
    'parrot-actor': 'crates/parrot/Cargo.toml',
    'parrot-remote': 'crates/parrot-remote/Cargo.toml',
    'parrot-wasm': 'crates/parrot-wasm/Cargo.toml',
    'parrot-abi': 'crates/parrot-abi/Cargo.toml',
    'parrot-cpp-tls': 'crates/parrot-cpp-tls/Cargo.toml',
    'parrot-scheme-derive': 'interop/scheme/derive/Cargo.toml',
    'parrot-scheme': 'interop/scheme/Cargo.toml',
    'parrot-app': 'crates/parrot-app/Cargo.toml',
    'parrot-node': 'crates/parrot-node/Cargo.toml',
    'parrot-agent-core': 'crates/parrot-agent/parrot-agent-core/Cargo.toml',
    'parrot-agent-provider-api': 'crates/parrot-agent/parrot-agent-provider-api/Cargo.toml',
    'parrot-agent-durable': 'crates/parrot-agent/parrot-agent-durable/Cargo.toml',
    'parrot-agent-providers': 'crates/parrot-agent/parrot-agent-providers/Cargo.toml',
    'parrot-agent-wire': 'crates/parrot-agent/parrot-agent-wire/Cargo.toml',
    'parrot-agent-mcp': 'crates/parrot-agent/parrot-agent-mcp/Cargo.toml',
    'parrot-agent-runtime': 'crates/parrot-agent/parrot-agent-runtime/Cargo.toml',
    'parrot-agent': 'crates/parrot-agent/parrot-agent/Cargo.toml',
    'parrot-agent-cli': 'crates/parrot-agent/parrot-agent-cli/Cargo.toml',
    'parrot-orchestration-core': 'crates/parrot-orchestration/parrot-orchestration-core/Cargo.toml',
    'parrot-orchestration-runtime': 'crates/parrot-orchestration/parrot-orchestration-runtime/Cargo.toml',
    'parrot-workflow-core': 'crates/parrot-workflow/parrot-workflow-core/Cargo.toml',
    'parrot-workflow-runtime': 'crates/parrot-workflow/parrot-workflow-runtime/Cargo.toml',
    'parrot-orchestration-durable': 'crates/parrot-orchestration/parrot-orchestration-durable/Cargo.toml',
    'parrot-decision-core': 'crates/parrot-decision/parrot-decision-core/Cargo.toml',
    'parrot-decision-runtime': 'crates/parrot-decision/parrot-decision-runtime/Cargo.toml',
    'parrot-orchestration-scheme-api': 'crates/parrot-orchestration/parrot-orchestration-scheme-api/Cargo.toml',
    'parrot-orchestration-scheme-adapter': 'crates/parrot-orchestration/parrot-orchestration-scheme-adapter/Cargo.toml',
    'parrot-orchestration-scheme-ffi': 'crates/parrot-orchestration/parrot-orchestration-scheme-ffi/Cargo.toml',
    'parrot-orchestration-parrot-adapter': 'crates/parrot-orchestration/parrot-orchestration-parrot-adapter/Cargo.toml',
    'parrot-orchestration-agent-adapter': 'crates/parrot-orchestration/parrot-orchestration-agent-adapter/Cargo.toml',
    'parrot-fsm-core': 'crates/parrot-fsm/parrot-fsm-core/Cargo.toml',
    'parrot-fsm-actor': 'crates/parrot-fsm/parrot-fsm-actor/Cargo.toml',
    'parrot-orchestration-fsm-adapter': 'crates/parrot-orchestration/parrot-orchestration-fsm-adapter/Cargo.toml',
    'parrot-fsm': 'crates/parrot-fsm/parrot-fsm/Cargo.toml',
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def release_plan():
    versions = {}
    for name, manifest in MANIFESTS.items():
        data = tomllib.loads((ROOT / manifest).read_text())
        package = data['package']
        require(package['name'] == name and package.get('publish') is not False,
                f'{manifest}: wrong identity or publishing disabled')
        if manifest.startswith(('crates/', 'interop/')):
            require(package['license'] == 'AGPL-3.0-only', f'{name}: unexpected license')
        for table in [data, *data.get('target', {}).values()]:
            for section in ('dependencies', 'build-dependencies'):
                for alias, dep in table.get(section, {}).items():
                    if isinstance(dep, dict) and 'path' in dep:
                        key = dep.get('package', alias)
                        require(key in versions and dep.get('version'),
                                f'{name}: missing version or earlier release for {key}')
                        local = (ROOT / manifest).parent / dep['path'] / 'Cargo.toml'
                        require(local.resolve() == ROOT / MANIFESTS[key], f'{name}: wrong path for {key}')
        versions[name] = package['version']
    return versions


def prepare_source(directory, env, *, refresh=False):
    # Include both forks in the same Cargo packaging operation, so dependents'
    # embedded locks refer to these archives even before they exist on crates.io.
    members = [str(Path(p).parent) for p in MANIFESTS.values()]
    archive_members = [m for m in members if not any(m.startswith(other + '/') for other in members)]
    inputs = ['Cargo.toml', 'Cargo.lock', 'rust-toolchain.toml', 'README.md', 'LICENSE', *archive_members]

    def git(*args):
        return subprocess.check_output(['git', *args], cwd=ROOT, env=env)

    commit = git('rev-parse', 'HEAD').decode().strip()
    require(not git('status', '--porcelain', '--untracked-files=all', '--', *inputs),
            'commit the release inputs before packaging')
    if not refresh:
        pinned = git('show', f'{commit}:scripts/release/Cargo.lock')
        require(pinned == RELEASE_LOCK.read_bytes(), 'commit the release lock before packaging')
    directory.mkdir()
    archive = directory.parent / 'inputs.tar'
    git('archive', '--format=tar', '--output', str(archive), commit, '--', *inputs)
    with tarfile.open(archive) as source:
        source.extractall(directory, filter='data')
    manifest = directory / 'Cargo.toml'
    original = manifest.read_text()
    dependencies = original.split('[workspace.dependencies]', 1)[1].split('\n[', 1)[0]
    workspace = {'resolver': '2', 'members': members,
                 'dependencies': tomllib.loads(original)['workspace']['dependencies']}
    manifest.write_text('[workspace]\nresolver = "2"\nmembers = ' + json.dumps(members)
                        + '\n[workspace.dependencies]' + dependencies + '\n')
    require(tomllib.loads(manifest.read_text()) == {'workspace': workspace},
            'release workspace does not match the dependency definitions')
    if refresh:
        subprocess.run(['cargo', 'tree', '--depth', '0', '--workspace'], cwd=directory,
                       env=env, check=True)
        shutil.copyfile(directory / 'Cargo.lock', RELEASE_LOCK)
    else:
        (directory / 'Cargo.lock').write_bytes(pinned)
    return {'commit': commit, 'release_lock': hashlib.sha256((directory / 'Cargo.lock').read_bytes()).hexdigest()}


def check_lock(folder, hashes):
    checked_graph(folder, hashes, release_graph(RELEASE_LOCK.read_text()))


def unpack(path, destination, name, version):
    prefix = f'{name}-{version}'
    with tarfile.open(path) as archive:
        for entry in archive:
            parts = entry.name.split('/')
            require(entry.isfile() and parts[0] == prefix and len(parts) > 1
                    and not set(parts).intersection({'', '.', '..'}) and '\\' not in entry.name,
                    f'unexpected crate entry: {entry.name}')
            target = destination.joinpath(*parts)
            target.parent.mkdir(parents=True, exist_ok=True)
            with target.open('xb') as stream:
                stream.write(archive.extractfile(entry).read())
    folder = destination / prefix
    data = tomllib.loads((folder / 'Cargo.toml').read_text())
    require(data['package']['name'] == name and data['package']['version'] == version
            and 'patch' not in data, f'{name}: archive identity or patch mismatch')
    return folder


def verify_sources(tree, folders):
    seen = set()
    for package in tree['packages']:
        name = package['name']
        if name in folders:
            require(package['source'] is None and Path(package['manifest_path']).resolve()
                    == folders[name] / 'Cargo.toml', f'{name}: unexpected dependency source')
            seen.add(name)
        elif name in EXTERNAL_PARROT_CRATES:
            require(package['source'] == REGISTRY, f'{name}: external crate must come from crates.io')
        elif name.startswith('parrot-'):
            raise ValueError(f'unplanned dependency: {name}')
    require(seen == folders.keys(), f'missing packages: {folders.keys() - seen}')
    runtimes = [p for p in tree['packages'] if p['name'] == 'tokio']
    require(len(runtimes) == 1 and runtimes[0]['source'] == REGISTRY, 'expected one registry Tokio')
    print('Registry Tokio', runtimes[0]['version'])


@contextmanager
def running_node(prefix, env, name):
    workdir = prefix / name
    workdir.mkdir()
    ready = workdir / 'endpoint'
    process = subprocess.Popen([prefix / 'bin/parrot-node'], cwd=workdir,
                               env=dict(env, PARROT_READY_FILE=str(ready)))
    try:
        deadline = time.monotonic() + 60
        while not ready.exists():
            require(process.poll() is None, f'{name}: exited before readiness')
            require(time.monotonic() < deadline, f'{name}: readiness timed out')
            time.sleep(0.05)
        yield ready.read_text().strip()
        require(process.poll() is None, f'{name}: exited early')
    finally:
        if process.poll() is None:
            process.terminate()
        try:
            process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise
    require(process.returncode == 0, f'{name}: shutdown failed')


@contextmanager
def node(prefix, env, name, seed=''):
    local = dict(env, PARROT_NODE_ID=name, PARROT_BIND='127.0.0.1:0', PARROT_SEEDS=seed,
                 PARROT_SECURITY_MODE='insecure-development', PARROT_ACTORS='echo,counter,kv,slow')
    with running_node(prefix, local, name) as endpoint:
        require(endpoint.startswith('127.0.0.1:'), f'{name}: unexpected endpoint')
        yield f'{name}={endpoint}'


def exercise_migration(prefix, env):
    data = prefix / 'replica'
    data.mkdir()
    state = data / 'raft.state'
    common = ("[remote.node]\nnode_id='voter'\nscheme='mem'\ntopology_role='directory'\n"
              "[remote.directory]\ngroup='release'\nstorage_dir=" + json.dumps(str(data)) + "\n")
    fixed = prefix / 'fixed.toml'
    fixed.write_text(common + 'peers=[]\n')
    target = prefix / 'target.toml'
    target.write_text(common + "peers=['mem://standby']\ninitial_voters=['voter']\n")
    wrong = prefix / 'wrong.toml'
    wrong.write_text(common + "peers=['mem://standby']\ninitial_voters=['voter','standby']\n")

    def migrate(config, expected):
        result = subprocess.run([prefix / 'bin/parrot-membership', 'migrate', config],
                                env=env, cwd=prefix, capture_output=True, text=True, timeout=30)
        if isinstance(expected, str):
            require(result.returncode == 1 and expected in result.stderr and not result.stdout,
                    f'expected migration rejection: {expected}, got {result}')
        else:
            require(result.returncode == 0, result.stderr)
            require(json.loads(result.stdout)['converted'] is expected, 'wrong conversion receipt')

    with running_node(prefix, dict(env, PARROT_CONFIG=str(fixed)), 'before') as endpoint:
        require(endpoint == 'mem://voter', 'fixed voter not ready')
        migrate(target, 'owner lock')
    original = state.read_bytes()
    migrate(wrong, 'membership mismatch')
    require(state.read_bytes() == original, 'rejected migration changed fixed state')
    migrate(target, True)
    converted = state.read_bytes()
    require(converted != original, 'conversion did not persist')
    migrate(target, False)
    require(state.read_bytes() == converted, 'repeated conversion changed state')
    migrate(wrong, 'invalid bootstrap binding')
    require(state.read_bytes() == converted, 'wrong bootstrap changed converted state')
    with running_node(prefix, dict(env, PARROT_CONFIG=str(target)), 'after') as endpoint:
        require(endpoint == 'mem://voter', 'converted voter not ready')
    print('Installed membership migration: lock and both voter mismatches rejected, converted once, reopened')


def exercise_install(prefix, env):
    clean = {key: value for key, value in env.items() if not key.startswith('PARROT_')}
    with node(prefix, clean, 'first') as first, node(prefix, clean, 'second', first) as second:
        probe = subprocess.run([prefix / 'bin/parrot-probe', first, second,
                                '--full', '--insecure-development'], cwd=prefix, env=clean,
                               stdout=subprocess.PIPE, text=True, timeout=180)
        print(probe.stdout, end='')
        probe.check_returncode()
        lines = probe.stdout.splitlines()
        require(lines and lines[-1] == 'parrot-probe FULL PASS'
                and all(any(line.startswith(f'[probe] PASS P{i} ') for line in lines)
                        for i in range(1, 8)), 'incomplete installed probe')
    print('Installed nodes shut down cleanly')
    exercise_migration(prefix, clean)


def verify(output, offline, optimized=False, *, postgres=False):
    env = dict(os.environ)
    env.pop('CARGO_REGISTRY_TOKEN', None)
    database_url = env.pop('PARROT_ORCHESTRATION_DATABASE_URL', '')
    if postgres:
        require(database_url.strip(), '--postgres-contracts requires PARROT_ORCHESTRATION_DATABASE_URL')
    versions = release_plan()
    output = output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    if offline:
        env['CARGO_NET_OFFLINE'] = 'true'
    with tempfile.TemporaryDirectory(prefix='parrot-archives-') as temp:
        root = Path(temp).resolve()
        target = root / 'packages'
        # Cargo's temporary registry can lose checksums during multi-package
        # verification. Verify all unpacked crates together in a clean workspace.
        source = root / 'source'
        provenance = prepare_source(source, env)
        subprocess.run(['cargo', 'package', '--workspace', '--locked', '--no-verify',
                        '--target-dir', str(target)], cwd=source, env=env, check=True)
        folders = {}
        hashes = {}
        for name, version in versions.items():
            path = target / 'package' / f'{name}-{version}.crate'
            folders[name] = unpack(path, root, name, version)
            hashes[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
        sbom = inventory(folders, hashes, (source / 'Cargo.lock').read_text())
        print(f'Checked {len(folders)} embedded lockfiles')
        registry = root / 'registry'
        cache = Path(env.get('CARGO_HOME', Path.home() / '.cargo')).resolve() / 'registry'
        stage(registry, target / 'package', versions, hashes, source / 'Cargo.lock', cache)
        clean = offline_environment(root, registry, env, root / 'consumer-target')
        consumers = exercise_orchestration(
            ROOT, root, provenance['commit'], versions, hashes, clean, output,
            database_url=database_url if postgres else None)
        (output / 'orchestration.json').write_text(json.dumps(consumers, indent=2, sort_keys=True) + '\n')
        verify_report(output, provenance['commit'], versions, hashes, require_postgres=postgres)
        vendor = [p.name for name, p in folders.items() if MANIFESTS[name].startswith('vendor/')]
        members = [p.name for p in folders.values() if p.name not in vendor]
        workspace = ['[workspace]', 'resolver = "2"', 'members = ' + json.dumps(members),
                     'exclude = ' + json.dumps(vendor), '[patch.crates-io]']
        for name, folder in folders.items():
            workspace.append(f'{name} = {{ path = "{folder.name}" }}')
        (root / 'Cargo.toml').write_text('\n'.join(workspace) + '\n')
        shutil.copyfile(source / 'Cargo.lock', root / 'Cargo.lock')
        env['CARGO_TARGET_DIR'] = str(Path(os.environ.get('CARGO_TARGET_DIR', ROOT / 'target')).resolve())
        def cargo(*args, capture=False):
            return subprocess.run(['cargo', *args], cwd=root, env=env, check=True,
                                  stdout=subprocess.PIPE if capture else None, text=True).stdout
        tree = json.loads(cargo('metadata', '--format-version', '1', capture=True))
        verify_sources(tree, folders)
        cargo('build', '--locked', '--workspace', '--lib', '--bins', '--features', 'parrot-app/host')
        demo = cargo('run', '--locked', '-p', 'parrot-actor', '--example', 'quickstart', capture=True)
        require(demo.splitlines() == ['Actix: count=5', 'Thread: count=5'], 'quickstart results differ')
        print(demo, end='')
        prefix = root / 'installed'
        report = install(target / 'package', versions, hashes, folders['parrot-node'] / 'Cargo.lock',
                         prefix, env, optimized)
        exercise_install(prefix, env)
        (output / 'installation.json').write_text(json.dumps(report, indent=2) + '\n')
        (output / 'release.cdx.json').write_bytes(sbom)
        (output / 'Cargo.lock').write_bytes((root / 'Cargo.lock').read_bytes())
        for filename in hashes:
            shutil.copyfile(target / 'package' / filename, output / filename)
        (output / 'source.json').write_text(json.dumps(provenance, indent=2) + '\n')
        (output / 'checksums.json').write_text(json.dumps(hashes, indent=2, sort_keys=True) + '\n')
        print(f'Verified {len(hashes)} release archives')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument('--output-dir', type=Path)
    action.add_argument('--refresh-lock', action='store_true')
    parser.add_argument('--offline', action='store_true')
    parser.add_argument('--postgres-contracts', action='store_true',
                        help='exercise database scenarios against an isolated PostgreSQL instance')
    parser.add_argument('--release-install', action='store_true',
                        help='install and exercise optimized registry binaries')
    args = parser.parse_args()
    if args.refresh_lock:
        if args.postgres_contracts:
            parser.error('--postgres-contracts requires --output-dir')
        env = dict(os.environ)
        env.pop('CARGO_REGISTRY_TOKEN', None)
        if args.offline:
            env['CARGO_NET_OFFLINE'] = 'true'
        with tempfile.TemporaryDirectory() as temp:
            prepare_source(Path(temp) / 'source', env, refresh=True)
    else:
        verify(args.output_dir, args.offline, args.release_install, postgres=args.postgres_contracts)
