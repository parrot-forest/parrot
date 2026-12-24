#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Exercise native runtime dependency protection from independent workspaces.

Full execution requires Linux GNU and a C compiler. --loader-only runs the
synchronous migration drill without the GNU finalizer probes. --resolution-only verifies
Cargo resolution, explicitly without claiming compiled/runtime coverage. Logs,
generated consumers and every intermediate lockfile are retained under a new
--output-dir. Cargo uses two build jobs, including metadata/update invocations.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import signal
import subprocess
import time

from native_contracts import verify_loader, verify_native
from release_registry import is_local_release_member
from tokio_patch import NATIVE_MARKER as MARKER, VERSION, inventory, verify_resolution


REMOTE_MARKER = 'parrot-deferred-mpsc'
BLOCKING_MARKER = 'parrot-blocking-ownership'
BLOCKING_CONTEXT_MARKER = 'parrot-blocking-context'
API_MARKERS = {'parrot-worker-startup', 'parrot-oneshot-retirement'}
CASES = [
    ('parrot-api', [], False),
    ('parrot', [], False),
    ('parrot-abi', [], False),
    ('parrot-app', [], False),
    ('parrot-app', ['host'], False),
    ('parrot-node', [], False),
    ('parrot-abi', ['loader'], True),
    ('parrot-app', ['dylib'], True),
    ('parrot-node', ['dylib'], True),
]


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def missing_tokio_capability(diagnostic, required):
    return any(f'depends on `tokio` with feature `{feature}` but `tokio` does not have that feature'
               in diagnostic for feature in required)


class Check:
    def __init__(self, args):
        self.args = args
        self.root = args.root.resolve()
        self.patch_dir = (getattr(args, 'patch_dir', None) or self.root / 'vendor/tokio').resolve()
        self.output = args.output_dir.resolve()
        self.output.mkdir(parents=True, exist_ok=False)
        self.env = dict(os.environ, CARGO_BUILD_JOBS='2')
        self.env.pop('CARGO_REGISTRY_TOKEN', None)
        self.env.pop('RUST_TEST_NOCAPTURE', None)
        self.loader_only = getattr(args, 'loader_only', False)
        self.env['CARGO_TARGET_DIR'] = str(args.target_dir.resolve())
        self.commands = []
        self.resolutions = []
        self.archives = {}
        self.hashes = {}
        self.inputs = {}

    def load_archives(self, directory):
        from check_release_archives import release_plan, unpack, check_lock
        from release_native import release_inputs
        self.inputs = release_inputs(directory)
        versions = release_plan()
        hashes = json.loads((directory / 'checksums.json').read_bytes())
        require(set(hashes) == {f'{n}-{v}.crate' for n, v in versions.items()},
                'unexpected release archive list')
        for name, version in versions.items():
            path = directory / f'{name}-{version}.crate'
            require(hashlib.sha256(path.read_bytes()).hexdigest() == hashes[path.name],
                    f'{name}: archive changed')
            folder = unpack(path, self.output / 'archives', name, version)
            check_lock(folder, hashes)
            self.archives[name] = folder
        self.hashes = hashes

    def package_path(self, package):
        if self.archives:
            return self.archives['parrot-actor' if package == 'parrot' else package]
        return self.root / 'crates' / package

    def verify_archive_sources(self, packages):
        if not self.archives:
            return []
        selected = []
        for package in packages:
            name = package['name']
            if is_local_release_member(name):
                require(name in self.archives and package['source'] is None
                        and Path(package['manifest_path']).resolve() == self.archives[name] / 'Cargo.toml',
                        f'{name}: resolved outside the release archives')
                selected.append(name)
        require(selected, 'no Parrot release archive selected')
        return sorted(selected)

    def run(self, name, consumer, arguments, expected=0):
        command = ['cargo', *(['--offline'] if self.args.offline else []), *arguments]
        base = self.output / name
        started = time.monotonic()
        timed_out = False
        with base.with_suffix('.stdout').open('x') as stdout, base.with_suffix('.stderr').open('x') as stderr:
            process = subprocess.Popen(command, cwd=consumer, env=self.env,
                                       stdout=stdout, stderr=stderr, start_new_session=True)
            try:
                code = process.wait(timeout=1800)
            except subprocess.TimeoutExpired:
                timed_out = True
                os.killpg(process.pid, signal.SIGKILL)
                code = process.wait()
        row = dict(name=name, cwd=str(consumer), command=command, exit=code,
                   stdout_sha256=hashlib.sha256(base.with_suffix('.stdout').read_bytes()).hexdigest(),
                   timeout=timed_out, seconds=time.monotonic() - started)
        self.commands.append(row)
        self.save('running')
        lock = consumer / 'Cargo.lock'
        if lock.exists():
            shutil.copy2(lock, self.output / (name + '.Cargo.lock'))
        print(json.dumps(row), flush=True)
        require(not timed_out and code == expected,
                f'{name}: expected exit {expected}, got {code}; see {base}.stderr')
        return base.with_suffix('.stdout').read_text(), base.with_suffix('.stderr').read_text()

    def save(self, status, error=None):
        scope = 'synchronous-loader' if self.loader_only else 'compiled-and-runtime'
        report = dict(status=status, archives=self.hashes,
                      inputs=self.inputs, platform=platform.system(), libc=platform.libc_ver()[0],
                      scope='resolution' if self.args.resolution_only else scope,
                      cargo_build_jobs=2, commands=self.commands, resolutions=self.resolutions, error=error)
        (self.output / 'results.json').write_text(json.dumps(report, indent=2) + '\n')

    def snapshot(self, name, consumer):
        files = {p: (consumer / p).read_bytes() for p in ('Cargo.toml', 'Cargo.lock')}
        directory = self.output / 'migration' / name
        directory.mkdir(parents=True)
        for path, content in files.items():
            (directory / path).write_bytes(content)
        return files

    def run_consumer(self, label, consumer, *, progress=False, migration=False):
        target = []
        if migration:
            directory = Path(self.env['CARGO_TARGET_DIR']) / 'migration' / label
            target = ['--target-dir', str(directory)]
        profiles = [('', [])]
        if migration or progress:
            profiles.append(('-release', ['--release']))
        for suffix, flags in profiles:
            name = label + suffix
            options = ['--locked', *target, *flags]
            self.run(name + '-run', consumer, ['run', *options])
            if migration:
                output, _ = self.run(name + '-loader', consumer,
                                     ['test', *options, '--test', 'native_loader_roundtrip', '--',
                                      '--show-output', '--format=pretty', '--color=never'])
                verify_loader(output)
            if progress:
                output, _ = self.run(name + '-progress', consumer,
                                     ['test', *options, '--test', 'native_runtime_progress', '--',
                                      '--test-threads=1', '--format=pretty', '--color=never'])
                verify_native(output)

    def check_migration(self, consumer, original, seed):
        selected = self.snapshot('selected', consumer)
        require(all(selected[p] != original[p] for p in original), 'migration did not change both inputs')

        def run_selected(label):
            self.run_consumer(label, consumer, migration=True, progress=not self.loader_only)
            require(self.snapshot(label, consumer) == selected, 'native inputs changed during execution')

        run_selected('newer-lock-selected')
        try:
            for path, content in original.items():
                (consumer / path).write_bytes(content)
            stdout, _ = self.run('rollback-resolve', consumer, ['metadata', '--locked', '--format-version', '1'])
            restored = json.loads(stdout)['packages']
            self.verify_archive_sources(restored)
            require([p['id'] for p in restored if p['name'] == 'tokio'] == [seed['id']],
                    'rollback selected a different Tokio')
            # The original public lock exercises synchronous loading only.
            self.run_consumer('rollback', consumer, migration=True)
            require(self.snapshot('rollback', consumer) == original, 'rollback changed the original inputs')
        finally:
            for path, content in selected.items():
                (consumer / path).write_bytes(content)
        self.metadata('reapplied-resolve', consumer, True, True, locked=True, startup=True)
        run_selected('reapplied')

    def manifest(self, consumer, package, features, patch, native, dependency_path=None, *, strict=True):
        dependency = {"path": str(dependency_path or self.package_path(package)), "features": features}
        # JSON strings/arrays are valid TOML values; construct only known keys.
        text = ('[package]\nname="native-consumer-contract"\nversion="0.0.0"\nedition="2021"\n'
                '[workspace]\n[dependencies]\n' + package + ' = { path = '
                + json.dumps(dependency['path']) + ', features = ' + json.dumps(features)
                + (', package = "parrot-actor"' if package == 'parrot' else '') + ' }\n')
        if patch or self.archives:
            text += '\n[patch.crates-io]\n'
            for name, folder in self.archives.items():
                text += name + ' = { path = ' + json.dumps(str(folder)) + ' }\n'
            if patch:
                text += 'tokio = { path = ' + json.dumps(str(self.patch_dir)) + ' }\n'
        # Only the consuming workspace can opt in to private Tokio capabilities.
        required = set()
        if strict and (package != 'parrot-abi' or native):
            required.update(API_MARKERS)
            if native:
                required.add(MARKER)
            if package in {'parrot-node', 'parrot-app'}:
                required.add(REMOTE_MARKER)
            if package in {'parrot', 'parrot-node'} or (package == 'parrot-app' and features):
                required.update([BLOCKING_MARKER, BLOCKING_CONTEXT_MARKER])
        if package == 'parrot-api':
            required.add('full')
        if required:
            version = '=' + VERSION if native and patch else '1'
            text += f'\n[dependencies.tokio]\nversion="{version}"\nfeatures=' + json.dumps(sorted(required)) + '\n'
        if native:
            text += ('\n[features]\ndefault=["dylib"]\ndylib=[]\n'
                     '[dev-dependencies]\ntokio={version="1",features=["full"]}\n'
                     'libloading="0.8.9"\nparking_lot="0.12.5"\ntempfile="3"\n'
                     'parrot-api={path=' + json.dumps(str(self.package_path('parrot-api'))) + '}\n')
        (consumer / 'Cargo.toml').write_text(text)

    def consumer(self, name, package, features, patch, native):
        consumer = self.output / 'consumers' / name
        (consumer / 'src').mkdir(parents=True)
        self.manifest(consumer, package, features, patch, native)
        if package == 'parrot-api':
            body = ('use parrot_api::runtime::{ActorRuntime, RuntimeConfig, TokioActorRuntime};\n'
                    'let host = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();\n'
                    'host.block_on(async {\n'
                    'let runtime = TokioActorRuntime::start(RuntimeConfig { worker_threads: Some(2), '
                    'io_threads: Some(2), ..Default::default() }).await.unwrap();\n'
                    'assert_eq!(runtime.spawn(async { 41 }).await.unwrap(), 41);\n'
                    'assert_eq!(runtime.spawn_io(async { 42 }).await.unwrap(), 42);\n'
                    'runtime.shutdown().await.unwrap();\n});')
        elif package == 'parrot':
            body = ('assert!(parrot::thread::config::ThreadActorSystemConfig::default()'
                    '.default_mailbox_capacity > 0);')
        elif package == 'parrot-abi':
            body = 'assert_eq!(parrot_abi::AbiStr::of_str("external").len, 8);'
            if native:
                body += '\nlet _loader = parrot_abi::DylibLoader;'
        elif package == 'parrot-app':
            body = ('let manifest = parrot_app::AppManifest::from_toml('
                    '"name = \\"external\\"\\nversion = \\"1.0.0\\"\\ncomponents = []\\n").unwrap();\n'
                    'assert_eq!(manifest.name, "external");')
            if native:
                body += '\nassert_eq!(parrot_app::host::dylib::DylibReply(vec![42]).0, vec![42]);'
        else:
            body = 'assert_eq!(parrot_node::builtin_manifest_components_from(Some("echo")), vec!["echo"]);'
            if native:
                body += '\nassert!(parrot_node::NativeTrust::default().is_empty());'
        (consumer / 'src/main.rs').write_text('fn main() {\n' + body + '\n}\n')
        if native:
            tests = consumer / 'tests'
            (tests / 'fixtures').mkdir(parents=True)
            source = self.root / 'crates/parrot-app/tests'
            shutil.copy2(source / 'fixtures/native_unload.c', tests / 'fixtures')
            if package == 'parrot-abi':
                shutil.copy2(self.root / 'scripts/fixtures/native_loader_roundtrip.rs', tests)
            support = tests / 'support'
            support.mkdir()
            for module in ('exact_child.rs', 'exact_command.rs', 'exact_report.rs'):
                shutil.copy2(self.root / 'crates/parrot-remote/tests/support' / module, support)
            probe = (source / 'native_runtime_progress.rs').read_text()
            original = '../../parrot-remote/tests/support/exact_child.rs'
            require(probe.count(original) == 1, 'review the native probe child harness import')
            (tests / 'native_runtime_progress.rs').write_text(
                probe.replace(original, 'support/exact_child.rs'))
        return consumer

    def metadata(self, name, consumer, native, patch, pure_abi=False, locked=False, remote=False,
                 blocking=False, startup=False):
        required = (({MARKER} if native else set()) | ({REMOTE_MARKER} if remote else set())
                    | ({BLOCKING_MARKER, BLOCKING_CONTEXT_MARKER} if blocking else set())
                    | (API_MARKERS if startup else set()))
        stdout, stderr = self.run(name, consumer, ['metadata', '--format-version', '1']
                                  + (['--locked'] if locked else []),
                                  expected=101 if required and not patch else 0)
        if required and not patch:
            require(missing_tokio_capability(stderr, required),
                    f'{name}: failure must identify the missing capability, not a network/compiler error')
            return
        data = json.loads(stdout)
        packages = [p for p in data['packages'] if p['name'] == 'tokio']
        if pure_abi:
            require(not packages, f'{name}: pure ABI unexpectedly acquired Tokio')
        else:
            require(len(packages) == 1, f'{name}: expected exactly one Tokio identity')
            tokio = packages[0]
            if patch:
                require(tokio['source'] is None and Path(tokio['manifest_path']).resolve()
                        == self.patch_dir / 'Cargo.toml', f'{name}: local patch was not selected')
                if required:
                    node = next(n for n in data['resolve']['nodes'] if n['id'] == tokio['id'])
                    require(required <= set(node['features']), f'{name}: required runtime capabilities missing')
                if native:
                    verify_resolution(data, self.patch_dir, 'native-consumer-contract')
            else:
                require((tokio['source'] or '').startswith('registry+'), f'{name}: expected registry Tokio')
        selected = self.verify_archive_sources(data['packages'])
        self.resolutions.append(dict(name=name, archives=selected, tokio=[dict(id=p['id'], version=p['version'],
                                                         source=p['source']) for p in packages]))

    def execute(self):
        if not self.args.resolution_only and not self.loader_only:
            require(platform.system() == 'Linux' and platform.libc_ver()[0] == 'glibc',
                    'full native contracts require Linux GNU; use --loader-only or --resolution-only elsewhere')
        builds = []
        for package, features, native in CASES:
            plain = package + '-' + ('-'.join(features) or 'default') + '-public'
            consumer = self.consumer(plain, package, features, False, native)
            self.manifest(consumer, package, features, False, native, strict=False)
            self.metadata(plain + '-resolve', consumer, False, False,
                          pure_abi=package == 'parrot-abi' and not native)
            builds.append((plain, consumer, False))
            for patch in [False, True]:
                name = package + '-' + ('-'.join(features) or 'default') + ('-patched' if patch else '-registry')
                consumer = self.consumer(name, package, features, patch, native)
                remote = package not in {'parrot-api', 'parrot', 'parrot-abi'}
                startup = package != 'parrot-abi' or native
                blocking = (package in {'parrot', 'parrot-node'} or
                            package == 'parrot-app' and bool(features))
                self.metadata(name + '-resolve', consumer, native, patch,
                              pure_abi=package == 'parrot-abi' and not native, remote=remote,
                              blocking=blocking, startup=startup)
                # Compile each supported consumer with its required runtime configuration.
                if patch == (native or remote or blocking or startup):
                    builds.append((name, consumer, native))

        # Migrate an existing public loader consumer to the strict runtime.
        consumer = self.consumer('newer-registry-lock', 'parrot-abi', ['loader'], False, True)
        self.manifest(consumer, 'parrot-abi', ['loader'], False, True, strict=False)
        manifest = consumer / 'Cargo.toml'
        manifest.write_text(manifest.read_text().replace('tokio={version="1"', 'tokio={version="=1.53.2"'))
        # The historical loader had no API startup capability dependency.
        manifest.write_text('\n'.join(line for line in manifest.read_text().splitlines()
                                      if not line.startswith('parrot-api=')) + '\n')
        stdout, _ = self.run('newer-lock-seed', consumer, ['metadata', '--format-version', '1'])
        seed = json.loads(stdout)['packages']
        self.verify_archive_sources(seed)
        tokio = [p for p in seed if p['name'] == 'tokio']
        require(len(tokio) == 1 and tokio[0]['version'] == '1.53.2'
                and (tokio[0]['source'] or '').startswith('registry+'), 'seed must use real registry 1.53.2')
        if not self.args.resolution_only:
            original = self.snapshot('original', consumer)
        self.manifest(consumer, 'parrot-abi', ['loader'], False, True)
        self.metadata('newer-lock-unpatched', consumer, True, False, startup=True)
        self.manifest(consumer, 'parrot-abi', ['loader'], True, True)
        # An existing lock isn't repaired by merely adding [patch]. Preserve
        # the failure and then perform the documented explicit selection.
        _, stderr = self.run('newer-lock-patched-not-selected', consumer,
                             ['metadata', '--format-version', '1', '--locked'], expected=101)
        missing_capability = missing_tokio_capability(stderr, {MARKER} | API_MARKERS)
        locked_change = '--locked' in stderr and ('lock file' in stderr or 'lockfile' in stderr)
        require(missing_capability or locked_change,
                'locked migration must fail on capability or required lock update, not an unrelated error')
        patched_versions = {package['version'] for resolution in self.resolutions
                            for package in resolution['tokio'] if package['source'] is None}
        require(len(patched_versions) == 1, 'patched consumers must agree on one runtime version')
        patched_version = patched_versions.pop()
        self.run('newer-lock-select-patch', consumer, ['update', '-p', 'tokio', '--precise', patched_version])
        self.metadata('newer-lock-selected', consumer, True, True, locked=True, startup=True)

        if not self.args.resolution_only:
            self.check_migration(consumer, original, tokio[0])
        if not self.args.resolution_only and not self.loader_only:
            for name, consumer, native in builds:
                self.run_consumer(name, consumer, progress=native)
        self.save('passed')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument('--output-dir', type=Path, required=True)
    parser.add_argument('--target-dir', type=Path, default=Path('target'))
    parser.add_argument('--patch-dir', type=Path, help='use a verified extracted Tokio source directory')
    parser.add_argument('--verified-dir', type=Path, help='test Parrot from the verified release archives')
    parser.add_argument('--offline', action='store_true')
    scope = parser.add_mutually_exclusive_group()
    scope.add_argument('--resolution-only', action='store_true')
    scope.add_argument('--loader-only', action='store_true', help='run resolution and synchronous ABI migration only')
    args = parser.parse_args()
    checker = Check(args)
    try:
        inventory(checker.patch_dir)
        if args.verified_dir:
            checker.load_archives(args.verified_dir)
        checker.execute()
    except Exception as error:
        checker.save('failed', str(error))
        raise


if __name__ == '__main__':
    main()
