#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Exercise offline Directory migration and pre-cutover rollback with a real old writer."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parents[1]
REVISION = '0a19225efbcfd6da5de031cbba232b54212c2002'
MANIFEST = '30160b2319efde5cb0c7af11daaa8c45613ec4a68adce16e02ccfd5db67a396c'
INPUTS = ['Cargo.toml', 'Cargo.lock', 'LICENSE', 'rust-toolchain.toml', 'crates', 'vendor',
          'apps/crawler-lab', 'apps/websearch', 'tools/federation-lab', 'tools/parrot-obs',
          ':(exclude)crates/parrot-remote/tests/fixtures/pem']
DRIVER = ROOT / 'scripts/fixtures/directory_upgrade.rs'
PRIOR_CLIENT = ROOT / 'scripts/fixtures/directory_prior_client.rs'
PROCESS_TEST = 'upgrade::stopped_group_migrates_and_restores_over_mtls'


def require(ok, message):
    if not ok:
        raise ValueError(message)


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def identity(archive):
    manifest = {}
    with tarfile.open(archive) as source:
        for entry in source:
            if entry.isdir():
                continue
            require(entry.isfile() and entry.name not in manifest, 'unexpected historical archive member')
            manifest[entry.name] = hashlib.sha256(source.extractfile(entry).read()).hexdigest()
    return hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()


def extract_prior(archive, prior):
    require(identity(archive) == MANIFEST, 'historical source manifest mismatch')
    with tarfile.open(archive) as source:
        source.extractall(prior, filter='data')


def collect_artifacts(output, root, profile, executables, first):
    node = root / 'crates/parrot-node'
    remote = root / 'crates/parrot-remote'
    artifacts = {}
    for line in output.splitlines():
        event = json.loads(line)
        if event['reason'] != 'compiler-artifact':
            continue
        target = event['target']
        name = target['name']
        if name == 'parrot_remote':
            crate, source = remote, 'src/lib.rs'
            require(target['kind'] == ['lib'], 'unexpected remote library kind')
            require(not first or event['fresh'] is False, 'unexpected cached remote library')
            path, = [Path(p) for p in event['filenames'] if p.endswith('.rlib')]
            name = 'library'
        elif name in executables:
            crate = node
            kind, source = executables[name]
            require(target['kind'] == [kind] and event.get('executable'), f'wrong target: {name}')
            path = Path(event['executable'])
            require(str(path) in event['filenames'], f'unlisted executable: {name}')
        else:
            continue
        require(name not in artifacts, f'duplicate artifact: {name}')
        require(Path(event['manifest_path']).resolve() == crate / 'Cargo.toml'
                and Path(target['src_path']).resolve() == crate / source, f'wrong source: {name}')
        require(path.is_file() and path.resolve().is_relative_to(profile), f'wrong output: {name}')
        artifacts[name] = path
    require(set(artifacts) == {'library', *executables}, f'incomplete build: {list(artifacts)}')
    return artifacts


def cargo(root, work, old, release, args, executables, first=False):
    # Cargo can report a path dependency from the new checkout as fresh even
    # when its cached object came from a different root with the same version.
    target = work / ('old-target' if old else 'current-target')
    if first:
        target.mkdir()
    require(target.is_dir() and target.resolve() == target, 'invalid build directory')
    command = ['cargo', *args, '--locked', '--message-format=json-render-diagnostics',
               '--target-dir', str(target)]
    if release:
        command.append('--release')
    # build.build-dir can otherwise redirect intermediate objects and fingerprints.
    env = dict(os.environ, CARGO_TARGET_DIR=str(target), CARGO_BUILD_BUILD_DIR=str(target))
    result = subprocess.run(command, cwd=root, env=env, check=True, text=True, stdout=subprocess.PIPE)
    profile = target / ('release' if release else 'debug')
    return collect_artifacts(result.stdout, root, profile, executables, first)


def library_hashes(old, current):
    hashes = dict(old=digest(old), current=digest(current))
    require(hashes['old'] != hashes['current'], 'identical historical and current remote libraries')
    return hashes


CLI = ('bin', 'src/bin/parrot-membership.rs')
NODE = ('bin', 'src/main.rs')


def build(root, work, old, release):
    args = ['build', '-p', 'parrot-remote', '--lib']
    if not old:
        args.extend(['-p', 'parrot-node', '--bin', 'parrot-membership'])
    artifacts = cargo(root, work, old, release, args, {} if old else {'parrot-membership': CLI}, first=True)
    library = artifacts['library']
    binary = work / ('historical-reader' if old else 'current-reader')
    rustc = ['rustc', '--edition', '2021', str(DRIVER), '--extern', f'parrot_remote={library}',
             '-L', f'dependency={library.parent / "deps"}', '-o', str(binary)]
    if old:
        rustc.extend(['--cfg', 'old_directory'])
    if release:
        rustc.append('-O')
    subprocess.run(rustc, check=True, cwd=root)
    return binary, artifacts.get('parrot-membership'), library


VOTERS = ('a', 'b', 'c')
MAGIC = {'journal': b'PRAFT02\0', 'snapshot': b'PRAFT03\0'}
NEW = b'PRAFT04\0'


def migrate(cli, live, voter, voters, roster, interrupt=False):
    config = live.parent / 'migration.toml'
    peers = ['mem://' + name for name in roster if name != voter]
    config.write_text(f"[remote.node]\nnode_id='{voter}'\nscheme='mem'\ntopology_role='directory'\n"
                      f"[remote.directory]\ngroup='upgrade'\npeers={json.dumps(peers)}\n"
                      f"storage_dir={json.dumps(str(live))}\ninitial_voters={json.dumps(voters)}\n")
    command = [cli, 'migrate', config]
    if interrupt:
        # Only the migration process is limited. Kill it mid-header, before rename.
        command = [sys.executable, '-I', '-c', """
import os, resource, signal, sys
resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
resource.setrlimit(resource.RLIMIT_FSIZE, (32, 32))
signal.signal(signal.SIGXFSZ, signal.SIG_DFL)
os.execv(sys.argv[1], sys.argv[1:])
""", *command]
    return subprocess.run(command, capture_output=True, text=True, timeout=30)


def check_interruption(result, partial):
    require(result.returncode == -signal.SIGXFSZ and not result.stdout,
            f'expected file-size signal during migration: {result}')
    data = partial.read_bytes()
    require(len(data) == 32 and data.startswith(NEW), 'expected a partial PRAFT04 header')
    return data


def exercise(directory, kind, old, current, cli):
    directory.mkdir()
    live = directory / 'live'
    live.mkdir()
    state = live / 'raft.state'
    backup = directory / 'stopped-backup'
    events = []

    def check(reader, action, location, expected):
        output = subprocess.check_output([reader, action, location, kind], text=True, timeout=30)
        require(output.splitlines() == [expected], f'{kind} {action}: unexpected output {output}')
        events.append(expected)

    def convert(wrong=False):
        voters = ['voter', 'standby'] if wrong else ['voter']
        return migrate(cli, live, 'voter', voters, ['voter', 'standby'])

    check(old, 'seed', live, 'old seed revision=2')
    require(state.read_bytes().startswith(MAGIC[kind]), 'unexpected historical format')
    original = digest(state)
    shutil.copytree(live, backup)
    failed = convert(wrong=True)
    require(failed.returncode == 1 and 'membership mismatch' in failed.stderr and not failed.stdout,
            f'wrong electorate was not rejected: {failed}')
    require(digest(state) == original, 'failed migration modified old data')
    check(old, 'inspect', live, 'old inspect revision=2')
    require(digest(state) == original, 'old data changed on inspection')
    changed = convert()
    require(changed.returncode == 0 and json.loads(changed.stdout)['converted'] is True, changed.stderr)
    require(state.read_bytes().startswith(NEW), 'new binding not written')
    migrated = digest(state)
    repeated = convert()
    require(repeated.returncode == 0 and json.loads(repeated.stdout)['converted'] is False,
            'conversion not idempotent')
    check(old, 'reject', live, 'old reader rejected PRAFT04')
    check(current, 'inspect', live, 'current inspect revision=2')
    require(digest(state) == migrated, 'inspection or retry modified converted data')

    # The upgraded copy is still quiescent. Restore the old copy before either
    # test branch accepts another write. This is not a reverse migration.
    upgraded = directory / 'upgraded'
    live.rename(upgraded)
    require(digest(backup / 'raft.state') == original, 'backup changed')
    shutil.copytree(backup, live)
    check(old, 'resume', live, 'old resume revision=3')
    check(current, 'resume', upgraded, 'current resume revision=3')
    check(old, 'reopen', live, 'old reopen revision=3')
    check(current, 'reopen', upgraded, 'current reopen revision=3')
    require(digest(backup / 'raft.state') == original, 'rollback changed backup')
    return dict(original=original, migrated=migrated, events=events)


def exercise_cluster(directory, kind, old, current, cli):
    live = directory / 'live'
    backup = directory / 'stopped-backup'
    upgraded = directory / 'upgraded'
    for voter in VOTERS:
        (live / voter).mkdir(parents=True)
    events = []

    def states(root):
        return {name: digest(root / name / 'raft.state') for name in VOTERS}

    def check(reader, action, root):
        version = 'old' if reader == old else 'current'
        count = 2 if action in ('seed', 'inspect') else 3
        expected = f'{version} cluster {action} revision={count} replicas=3'
        output = subprocess.check_output([reader, 'cluster-' + action, root, kind], text=True, timeout=30)
        require(output.splitlines() == [expected], f'{kind} {action}: unexpected output {output}')
        events.append(expected)

    def convert(name, expected):
        result = migrate(cli, live / name, name, VOTERS, VOTERS)
        require(result.returncode == 0 and json.loads(result.stdout)['converted'] is expected,
                f'{name} expected converted={expected}: {result}')
        state = live / name / 'raft.state'
        require(state.read_bytes().startswith(NEW), f'{name} missing new format')
        require(not (live / name / 'raft.next').exists(), f'{name} temporary file survived migration')
        events.append(f'{name} converted={expected}')
        return digest(state)

    check(old, 'seed', live)
    original = states(live)
    for name in VOTERS:
        require((live / name / 'raft.state').read_bytes().startswith(MAGIC[kind]),
                f'{name} wrong historical format')
    check(old, 'inspect', live)
    require(states(live) == original, 'old reader changed stopped states')
    shutil.copytree(live, backup)
    require(states(backup) == original, 'incomplete stopped backup')

    mixed = dict(original, a=convert('a', True))
    partial = live / 'b' / 'raft.next'
    require(not partial.exists(), 'unexpected temporary file before interruption')
    result = migrate(cli, live / 'b', 'b', VOTERS, VOTERS, interrupt=True)
    prefix = check_interruption(result, partial)
    require(states(live) == mixed, 'interrupted conversion changed committed files')
    events.append('b interrupted by SIGXFSZ')
    for name, reason in (('a', 'invalid bootstrap binding'), ('b', 'membership mismatch')):
        wrong = migrate(cli, live / name, name, ['a', 'b'], VOTERS)
        require(wrong.returncode == 1 and reason in wrong.stderr and not wrong.stdout,
                f'{name} wrong electorate not rejected: {wrong}')
        require(states(live) == mixed and partial.read_bytes() == prefix,
                'incorrect configuration modified the interrupted migration')
        events.append(f'{name} wrong electorate rejected')

    require(convert('a', False) == mixed['a'], 'retry rewrote first voter')
    require(states(live) == mixed and partial.read_bytes() == prefix, 'retry affected another voter')
    migrated = dict(mixed, b=convert('b', True))
    require((live / 'b' / 'raft.state').read_bytes().startswith(prefix), 'unexpected retry header')
    require(states(live) == migrated, 'second conversion affected another voter')
    migrated['c'] = convert('c', True)
    for name in VOTERS:
        require(convert(name, False) == migrated[name], 'retry changed migrated state')
    check(current, 'inspect', live)
    require(states(live) == migrated, 'inspection changed migrated state')

    live.rename(upgraded)
    shutil.copytree(backup, live)
    require(states(live) == original, 'partial restore')
    check(old, 'inspect', live)
    for reader, root in ((old, live), (current, upgraded)):
        check(reader, 'resume', root)
        committed = states(root)
        check(reader, 'reopen', root)
        require(states(root) == committed, 'reopen changed committed state')
    require(states(backup) == original, 'stopped backup changed')
    return dict(original=original, migrated=migrated, interrupted_prefix=prefix.hex(), events=events)


def process_events(path):
    require(path.is_file(), 'no process receipt')
    events = json.loads(path.read_bytes())
    require([event['phase'] for event in events] == ['rollback', 'upgrade'], 'incomplete process drill')
    for event in events:
        require(event['voters'] == 3 and event['original'] == events[0]['original'], 'wrong original group')
        before = event['original']['Applied']
        after = event['committed']['Applied']
        require(before['revision'] == 1 and after['revision'] == 2
                and 0 < before['term'] < after['term'] and 0 < before['index'] < after['index'],
                'invalid post-restart request receipt')
        historical = event.get('historical_client')
        require(isinstance(historical, dict) and set(historical) == {'Applied'},
                'no historical client commit')
        written = historical['Applied']
        require(written['revision'] == 3 and written['term'] > after['term']
                and written['index'] > after['index'], 'invalid historical client receipt')
    return events


def exercise_processes(prior, work, release):
    # Add a consumer to the temporary checkout without changing its lockfile or manifests.
    example = prior / 'crates/parrot-node/examples' / PRIOR_CLIENT.name
    example.parent.mkdir(exist_ok=True)
    with example.open('xb') as stream:
        stream.write(PRIOR_CLIENT.read_bytes())
    historical = cargo(prior, work, True, release,
                       ['build', '-p', 'parrot-node', '--bin', 'parrot-node', '--example', example.stem],
                       {'parrot-node': NODE, example.stem: ('example', 'examples/' + example.name)})
    old = historical['parrot-node']
    client = historical[example.stem]
    current = cargo(ROOT, work, False, release,
                    ['test', '-p', 'parrot-node', '--no-run', '--test', 'directory_cluster_process'],
                    {'parrot-node': NODE, 'parrot-membership': CLI,
                     'directory_cluster_process': ('test', 'tests/directory_cluster_process.rs')})
    libraries = library_hashes(historical['library'], current['library'])
    artifacts = dict(old=digest(old), client=digest(client), current=digest(current['parrot-node']),
                     cli=digest(current['parrot-membership']),
                     test=digest(current['directory_cluster_process']))
    require(len(set(artifacts.values())) == 5, 'unexpected process binary substitution')
    command = [current['directory_cluster_process'], '--exact', PROCESS_TEST, '--nocapture',
               '--test-threads=1', '--color=never']
    receipt = work / 'process-receipt.json'
    require(not receipt.exists(), 'stale process receipt')
    subprocess.run(command, cwd=ROOT, check=True, timeout=360,
                   env=dict(os.environ, PARROT_DIRECTORY_PRIOR_NODE=str(old),
                            PARROT_DIRECTORY_PRIOR_CLIENT=str(client),
                            PARROT_DIRECTORY_UPGRADE_RECEIPT=str(receipt)))
    return dict(binaries=artifacts, libraries=libraries, driver=digest(example), events=process_events(receipt))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--archive', type=Path, help='pinned historical git archive for offline runs')
    parser.add_argument('--history', type=Path, default=ROOT, help='repository containing the old commit')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--release', action='store_true')
    args = parser.parse_args()
    require(not args.output.exists(), 'provide a new results file')
    with tempfile.TemporaryDirectory(prefix='parrot-upgrade-') as temp:
        work = Path(temp).resolve()
        archive = args.archive
        if archive is None:
            archive = work / 'old.tar'
            subprocess.run(['git', 'archive', '--format=tar', '--output', str(archive),
                            REVISION, '--', *INPUTS], cwd=args.history, check=True)
        prior = work / 'prior'
        extract_prior(archive, prior)
        old, _, old_library = build(prior, work, True, args.release)
        current, cli, current_library = build(ROOT, work, False, args.release)
        results = dict(revision=REVISION, manifest=MANIFEST, release=args.release,
                       libraries=library_hashes(old_library, current_library),
                       driver=digest(DRIVER), old=digest(old), current=digest(current), cli=digest(cli))
        for kind in ('journal', 'snapshot'):
            results[kind] = exercise(work / kind, kind, old, current, cli)
            print(kind, results[kind], flush=True)
            name = 'cluster_' + kind
            results[name] = exercise_cluster(work / name, kind, old, current, cli)
            print(name, results[name], flush=True)
        results['processes'] = exercise_processes(prior, work, args.release)
        print('processes', json.dumps(results['processes'], sort_keys=True), flush=True)
        with args.output.open('x') as output:
            print(json.dumps(results, sort_keys=True, indent=2), file=output)


if __name__ == '__main__':
    main()
