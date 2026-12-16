#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Exercise offline Directory migration and pre-cutover rollback with a real old writer."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parents[1]
REVISION = '0a19225efbcfd6da5de031cbba232b54212c2002'
MANIFEST = '30160b2319efde5cb0c7af11daaa8c45613ec4a68adce16e02ccfd5db67a396c'
INPUTS = ['Cargo.toml', 'Cargo.lock', 'LICENSE', 'rust-toolchain.toml', 'crates', 'vendor',
          'apps/crawler-lab', 'apps/websearch', 'tools/federation-lab', 'tools/parrot-obs',
          ':(exclude)crates/parrot-remote/tests/fixtures/pem']
DRIVER = ROOT / 'scripts/fixtures/directory_upgrade.rs'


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


def build(root, work, old, release):
    mode = ['--release'] if release else []
    command = ['cargo', 'build', '--locked', '--message-format=json-render-diagnostics',
               '--target-dir', str(work / 'target'), *mode, '-p', 'parrot-remote', '--lib']
    if not old:
        command.extend(['-p', 'parrot-node', '--bin', 'parrot-membership'])
    result = subprocess.run(command, cwd=root, check=True, text=True, stdout=subprocess.PIPE)
    artifacts = {}
    for line in result.stdout.splitlines():
        event = json.loads(line)
        if event['reason'] != 'compiler-artifact':
            continue
        manifest = Path(event['manifest_path']).resolve()
        name = event['target']['name']
        if name == 'parrot_remote' and manifest == root / 'crates/parrot-remote/Cargo.toml':
            library, = [Path(p) for p in event['filenames'] if p.endswith('.rlib')]
            artifacts['library'] = library
        if name == 'parrot-membership' and manifest == root / 'crates/parrot-node/Cargo.toml':
            artifacts['cli'] = Path(event['executable'])
    library = artifacts['library']
    binary = work / ('historical-reader' if old else 'current-reader')
    rustc = ['rustc', '--edition', '2021', str(DRIVER), '--extern', f'parrot_remote={library}',
             '-L', f'dependency={library.parent / "deps"}', '-o', str(binary)]
    if old:
        rustc.extend(['--cfg', 'old_directory'])
    if release:
        rustc.append('-O')
    subprocess.run(rustc, check=True, cwd=root)
    return binary, artifacts.get('cli')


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
        config = directory / 'migration.toml'
        voters = ['voter', 'standby'] if wrong else ['voter']
        config.write_text("[remote.node]\nnode_id='voter'\nscheme='mem'\ntopology_role='directory'\n"
                          "[remote.directory]\ngroup='upgrade'\npeers=['mem://standby']\n"
                          f"storage_dir={json.dumps(str(live))}\ninitial_voters={json.dumps(voters)}\n")
        return subprocess.run([cli, 'migrate', config], capture_output=True, text=True, timeout=30)

    check(old, 'seed', live, 'old seed revision=2')
    magic = b'PRAFT02\0' if kind == 'journal' else b'PRAFT03\0'
    require(state.read_bytes().startswith(magic), 'unexpected historical format')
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
    require(state.read_bytes().startswith(b'PRAFT04\0'), 'new binding not written')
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
        old, _ = build(prior, work, True, args.release)
        current, cli = build(ROOT, work, False, args.release)
        results = dict(revision=REVISION, manifest=MANIFEST, release=args.release,
                       driver=digest(DRIVER), old=digest(old), current=digest(current), cli=digest(cli))
        for kind in ('journal', 'snapshot'):
            results[kind] = exercise(work / kind, kind, old, current, cli)
            print(kind, results[kind], flush=True)
        with args.output.open('x') as output:
            print(json.dumps(results, sort_keys=True, indent=2), file=output)


if __name__ == '__main__':
    main()
