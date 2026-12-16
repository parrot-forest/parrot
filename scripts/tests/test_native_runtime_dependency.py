# SPDX-License-Identifier: AGPL-3.0-only
"""Consumer generation and Cargo migration contracts without a Rust build."""
import importlib.util
import itertools
import json
import os
from pathlib import Path
import re
import tempfile
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(os.environ.get('PARROT_NATIVE_CONSUMER_ROOT', Path(__file__).resolve().parents[2]))
GATE = Path(os.environ.get('PARROT_NATIVE_CONSUMER_GATE', ROOT / 'scripts/check_native_runtime_dependency.py'))


def missing_feature(feature, package='tokio'):
    return f"package `consumer` depends on `{package}` with feature `{feature}` but `{package}` does not have that feature."


def gate_module():
    spec = importlib.util.spec_from_file_location('consumer_gate_contract', GATE)
    module = importlib.util.module_from_spec(spec)
    with patch.object(sys, 'path', [str(ROOT / 'scripts'), *sys.path]):
        spec.loader.exec_module(module)
    return module


def native_cases():
    source = (ROOT / 'crates/parrot-app/tests/native_runtime_progress.rs').read_text()
    names = re.findall(r'(?:fn |trace_contract!\(\s*)(native_finalizer_keeps_\w+)', source)
    return ['running 16 tests', *(f'test {name} ... ok' for name in names)]


class ConsumerGateContracts(unittest.TestCase):
    def test_offline_flag_stays_with_cargo_when_forwarding_test_arguments(self):
        gate = gate_module()
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            checker = gate.Check(SimpleNamespace(root=ROOT, output_dir=root / 'receipts',
                                                target_dir=root / 'target', offline=True,
                                                resolution_only=False))
            (root / 'Cargo.toml').write_text('[package]\nname="example"\nversion="0.1.0"\n'
                                             'edition="2021"\n[workspace]\n')
            (root / 'src').mkdir()
            (root / 'src/lib.rs').write_text('#[test] fn marker() { println!("forwarded"); }')
            output, _ = checker.run('offline', root, ['test', '--lib', '--', '--show-output'])
            self.assertIn('test marker ... ok', output)
            self.assertIn('forwarded', output)

    def test_release_consumer_rejects_checkout_or_registry_fallback(self):
        gate = gate_module()
        with tempfile.TemporaryDirectory() as td:
            directory = Path(td).resolve()
            checker = gate.Check(SimpleNamespace(root=ROOT, output_dir=directory / 'reports',
                                                 target_dir=directory / 'target'))
            checker.archives = {name: directory / name for name in ('parrot-api', 'parrot-actor')}
            checker.manifest(directory, 'parrot', [], True, True)
            manifest = (directory / 'Cargo.toml').read_text()
            self.assertNotIn(str(ROOT / 'crates'), manifest)
            self.assertIn(str(directory / 'parrot-actor'), manifest)
            self.assertIn(str(directory / 'parrot-api'), manifest)
            api = dict(name='parrot-api', source=None,
                       manifest_path=str(directory / 'parrot-api/Cargo.toml'))
            self.assertEqual(checker.verify_archive_sources([api]), ['parrot-api'])
            for bad in [[], [dict(api, source='registry+crates.io')],
                        [dict(api, manifest_path=str(ROOT / 'crates/parrot-api/Cargo.toml'))],
                        [api, dict(api, name='parrot-unknown')]]:
                with self.subTest(bad=bad), self.assertRaises(RuntimeError):
                    checker.verify_archive_sources(bad)

    def test_release_gate_precedes_publication_and_uses_both_archives(self):
        workflow = (ROOT / '.github/workflows/release-crates.yml').read_text()
        before, after = workflow.split('python3 scripts/check_native_runtime_dependency.py ')
        self.assertIn('python3 scripts/check_release_archives.py', before)
        self.assertIn('--verified-dir "$RUNNER_TEMP/parrot-release"', after.splitlines()[0])
        self.assertIn('--patch-dir "$RUNNER_TEMP/unpacked/vendor/tokio"', after.splitlines()[0])
        for reduced in ['--loader-only', '--resolution-only']:
            self.assertNotIn(reduced, after.splitlines()[0])
        self.assertIn('python3 scripts/publish_crates.py', after)

    def test_actor_gate_compares_named_receipts_with_the_compiled_inventory(self):
        with patch.object(sys, 'path', [str(ROOT / 'scripts'), *sys.path]):
            from check_registry_runtime import PID_CASE, REQUIRED, verify_actor
        # Keep one ordinary case in addition to the registry regression cases.
        active = sorted(REQUIRED) + ['another_case']
        self.assertEqual(len(REQUIRED), 19)

        def listing(names):
            return '\n'.join([*(name + ': test' for name in names), f'{len(names)} tests, 0 benchmarks'])

        def output(names, skip=None):
            ignored = int(bool(skip))
            return '\n'.join([
                f'running {len(names) + ignored} tests',
                f'test {skip} ... ignored, dedicated runner' if skip else '',
                'successes:', 'running 1 test', 'successes:', '    child',
                'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.02s',
                'successes:', *('    ' + name for name in reversed(names)),
                f'test result: ok. {len(names)} passed; 0 failed; {ignored} ignored; '
                '0 measured; 0 filtered out; finished in 2.04s'])

        linux = listing(active + [PID_CASE])
        self.assertEqual(verify_actor(linux, output(active, PID_CASE), 'Linux'), len(active))
        self.assertEqual(verify_actor(listing(active), output(active), 'Darwin'), len(active))
        for inventory, receipt in [
            (listing([]), output([])),
            (listing(active[1:] + [PID_CASE]), output(active[1:], PID_CASE)),
            (linux, output(active[:-1] + ['replacement'], PID_CASE)),
            (linux, output(active[:-1] + [active[0]], PID_CASE)),
            (linux, output(active[:-1] + [PID_CASE], active[-1])),
            (linux, output(active, PID_CASE).replace('0 filtered', '1 filtered')),
            (linux, output(active, PID_CASE).rsplit('successes:', 1)[0]),
            (linux, output(active, PID_CASE) + '\ntrailing output'),
        ]:
            with self.subTest(receipt=receipt[-150:]), self.assertRaises(RuntimeError):
                verify_actor(inventory, receipt, 'Linux')

    def test_registry_native_gate_rejects_empty_duplicate_or_truncated_results(self):
        with patch.object(sys, 'path', [str(ROOT / 'scripts'), *sys.path]):
            from check_registry_runtime import verify_native
        lines = native_cases()
        summary = 'test result: ok. 16 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 2s'
        verify_native('\n'.join([*lines, summary]))
        for report in [[], [summary], lines, [*lines[:-1], lines[1], summary],
                       [*lines[:-1], 'test native_finalizer_keeps_unrelated_live ... ok', summary],
                       [*lines, summary, summary],
                       [*lines, 'test extra ... FAILED', summary],
                       [*lines, 'test extra ... ignored', summary],
                       [*lines, summary.replace('finished in 2s', 'truncated')],
                       [*lines, summary + ' trailing text'],
                       [*lines[:-1], lines[-1].replace(' ...', ' - should panic ...'), summary],
                       [*lines, summary.replace('0 ignored', '1 ignored')]]:
            with self.assertRaises(RuntimeError):
                verify_native('\n'.join(report))

    def test_external_native_probe_has_its_own_complete_child_harness(self):
        gate = gate_module()
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            checker = gate.Check(SimpleNamespace(root=ROOT, output_dir=directory / 'evidence',
                                                target_dir=directory / 'target', offline=True,
                                                resolution_only=True))
            for package, features, native in gate.CASES:
                if not native:
                    continue
                with self.subTest(package=package):
                    root = checker.consumer(package, package, features, True, native)
                    source = root / 'tests/native_runtime_progress.rs'
                    for name in ['exact_child.rs', 'exact_command.rs', 'exact_report.rs']:
                        target = re.search(r'#\[path = "([^"]+)"\]', source.read_text())
                        self.assertIsNotNone(target)
                        source = (source.parent / target.group(1)).resolve()
                        self.assertTrue(source.is_relative_to(root.resolve()), source)
                        expected = ROOT / 'crates/parrot-remote/tests/support' / name
                        self.assertEqual(source.read_bytes(), expected.read_bytes())

    def test_native_consumers_can_import_the_trace_probe_without_changing_pure_abi(self):
        gate = gate_module()
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            checker = gate.Check(SimpleNamespace(root=ROOT, output_dir=directory / 'evidence',
                                                target_dir=directory / 'target', offline=True,
                                                resolution_only=True))
            for package, features, native in gate.CASES:
                with self.subTest(package=package, features=features):
                    consumer = checker.consumer(package + '-'.join(features), package, features, True, native)
                    manifest = (consumer / 'Cargo.toml').read_text()
                    dependency = re.search(r'^parrot-api=\{path=(.+)\}$', manifest, re.M)
                    if native:
                        self.assertIsNotNone(dependency, 'copied trace probes need an explicit dev dependency')
                        self.assertEqual(Path(json.loads(dependency.group(1))), ROOT / 'crates/parrot-api')
                    else:
                        self.assertIsNone(dependency, 'pure ABI must not acquire the trace dependency')

    def runtime_receipt(self, passed, failed=0, ignored=0, fault=None, loader_only=False):
        gate = gate_module()
        calls = []
        class Check(gate.Check):
            def metadata(self, name, consumer, native, patched, pure_abi=False, locked=False, remote=False,
                         blocking=False, startup=False):
                if patched and not pure_abi:
                    self.resolutions.append(dict(name=name, tokio=[dict(version='1.53.3', source=None)]))

            def run(self, name, consumer, arguments, expected=0):
                calls.append((name, arguments))
                lock = consumer / 'Cargo.lock'
                if name == 'newer-lock-seed':
                    lock.write_bytes(b'original')
                    return json.dumps(dict(packages=[dict(name='tokio', id='old', version='1.53.2',
                                                          source='registry+fixture')])), ''
                if name == 'newer-lock-select-patch':
                    lock.write_bytes(b'selected')
                if name == 'rollback-resolve':
                    if lock.read_bytes() != b'original' or '=1.53.2' not in (consumer / 'Cargo.toml').read_text():
                        raise AssertionError('original pair was not restored')
                    identity = 'wrong' if fault == name else 'old'
                    return json.dumps(dict(packages=[dict(name='tokio', id=identity)])), ''
                if name == 'newer-lock-patched-not-selected':
                    return '', '--locked requires lock file update'
                if name.endswith('-loader'):
                    if not (consumer / 'tests/native_loader_roundtrip.rs').is_file():
                        raise AssertionError('loader probe missing')
                    marker = 'external loader verified both drains, replies, quarantines and finalizers'
                    return '\n'.join(['running 1 test', 'test external_loader_roundtrip ... ok', 'successes:',
                                      '---- external_loader_roundtrip stdout ----', '' if fault == name else marker,
                                      'successes:', '    external_loader_roundtrip',
                                      'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; '
                                      '0 filtered out; finished in 0.05s']), ''
                if name.endswith('-progress'):
                    summary = (f'test result: ok. {passed} passed; {failed} failed; {ignored} ignored; '
                               '0 measured; 0 filtered out; finished in 2s')
                    cases = native_cases()
                    if name == fault:
                        cases.pop()
                    return '\n'.join([*cases, summary]), ''
                return '', ''

        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            checker = Check(SimpleNamespace(root=ROOT, output_dir=directory / 'evidence',
                                            target_dir=directory / 'target', offline=True,
                                            resolution_only=False, loader_only=loader_only))
            with patch.object(gate.platform, 'system', return_value='Linux'), patch.object(gate.platform, 'libc_ver', return_value=('glibc', 'fixture')):
                try:
                    checker.execute()
                    report = json.loads((checker.output / 'results.json').read_bytes())
                    scope = 'synchronous-loader' if loader_only else 'compiled-and-runtime'
                    self.assertEqual((report['status'], report['scope']), ('passed', scope))
                finally:
                    consumer = checker.output / 'consumers/newer-registry-lock'
                    self.assertEqual((consumer / 'Cargo.lock').read_bytes(), b'selected')
                    self.assertIn('parrot-native-progress', (consumer / 'Cargo.toml').read_text())
        return calls

    def test_runtime_gate_accepts_the_complete_extended_suite(self):
        calls = self.runtime_receipt(16)
        stages = [(name, command) for name, command in calls if '--target-dir' in command]
        expected = ['newer-lock-selected', 'rollback', 'reapplied']
        self.assertEqual([name for name, _ in stages], [
            phase + suffix + '-' + what for phase in expected for suffix in ['', '-release']
            for what in ['run', 'loader', 'progress'] if (phase, what) != ('rollback', 'progress')])
        self.assertTrue(all('--locked' in cmd for _, cmd in stages))
        self.assertEqual(len({cmd[cmd.index('--target-dir')+1] for _, cmd in stages}), 3)
        hosts = ['parrot-abi-loader-patched', 'parrot-app-dylib-patched', 'parrot-node-dylib-patched']
        self.assertCountEqual([n for n, _ in calls if n.endswith('-progress')], [
            host + suffix + '-progress' for host in ['newer-lock-selected', 'reapplied', *hosts]
            for suffix in ['', '-release']])
        for name, cmd in calls:
            if cmd[0] in ['test', 'run']:
                cargo_args = cmd[:cmd.index('--')] if '--' in cmd else cmd
                self.assertEqual('--release' in cargo_args, '-release-' in name, name)
                self.assertIn('--locked', cargo_args)

    def test_loader_only_never_claims_finalizer_progress(self):
        calls = self.runtime_receipt(16, loader_only=True)
        tests = [(name, cmd) for name, cmd in calls if cmd[0] == 'test']
        self.assertEqual(len(tests), 6)
        self.assertTrue(all(name.endswith('-loader') and 'native_loader_roundtrip' in cmd
                            for name, cmd in tests))
        self.assertEqual(sum('--release' in cmd for _, cmd in tests), 3)

    def test_migration_checks_both_native_suites_and_restored_runtime(self):
        for fault in ('newer-lock-selected-loader', 'rollback-loader', 'reapplied-loader',
                      'newer-lock-selected-release-loader', 'rollback-release-loader', 'reapplied-release-loader'):
            with self.subTest(fault=fault), self.assertRaisesRegex(RuntimeError, 'loader receipt'):
                self.runtime_receipt(16, fault=fault)
        for fault in ('newer-lock-selected-progress', 'rollback-resolve', 'reapplied-progress',
                      'newer-lock-selected-release-progress', 'reapplied-release-progress',
                      'parrot-abi-loader-patched-release-progress', 'parrot-app-dylib-patched-release-progress',
                      'parrot-node-dylib-patched-release-progress'):
            reason = 'different Tokio' if fault == 'rollback-resolve' else 'contracts must execute'
            with self.subTest(fault=fault), self.assertRaisesRegex(RuntimeError, reason):
                self.runtime_receipt(16, fault=fault)

    def test_runtime_gate_rejects_partial_failed_or_ignored_suites(self):
        for counts in [(8, 0, 0), (15, 0, 0), (16, 1, 0), (16, 0, 1)]:
            with self.subTest(counts=counts), self.assertRaisesRegex(RuntimeError, 'contracts must execute'):
                self.runtime_receipt(*counts)

    def check_metadata(self, stdout, stderr, *, patch, native=False, remote=True, blocking=False, startup=False):
        gate = gate_module()
        class Check(gate.Check):
            def run(self, name, consumer, arguments, expected=0):
                self.expected_exit = expected
                return stdout, stderr

        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            checker = Check(SimpleNamespace(root=ROOT, output_dir=directory / 'evidence',
                                            target_dir=directory / 'target', offline=True,
                                            resolution_only=True))
            checker.metadata('external', directory, native, patch, remote=remote, blocking=blocking, startup=startup)
            return checker.expected_exit, checker.resolutions

    def test_remote_only_missing_patch_must_identify_the_deferred_mpsc_capability(self):
        gate = gate_module()
        expected, resolutions = self.check_metadata('', missing_feature(gate.REMOTE_MARKER), patch=False)
        self.assertEqual(expected, 101)
        self.assertEqual(resolutions, [])
        for stderr in ['network unavailable', missing_feature(gate.MARKER),
                       gate.REMOTE_MARKER + ': unrelated compiler failure',
                       missing_feature('unrelated') + '\nhelp: available features: ' + gate.REMOTE_MARKER,
                       missing_feature(gate.REMOTE_MARKER, 'unrelated-package')]:
            with self.subTest(stderr=stderr), self.assertRaisesRegex(RuntimeError, 'missing capability'):
                self.check_metadata('', stderr, patch=False)

    def test_patched_native_remote_consumer_requires_both_runtime_capabilities(self):
        gate = gate_module()
        def metadata(features):
            direct = dict(name='tokio', req='=' + gate.VERSION, features=[gate.MARKER],
                          kind=None, target=None, optional=False)
            host = dict(id='host', name='native-consumer-contract', dependencies=[direct])
            edge = dict(pkg='patched', dep_kinds=[dict(kind=None, target=None)])
            return json.dumps(dict(packages=[host, dict(name='tokio', id='patched', version=gate.VERSION,
                source=None, manifest_path=str(ROOT / 'vendor/tokio/Cargo.toml'))], workspace_members=['host'],
                resolve=dict(nodes=[dict(id='patched', features=features), dict(id='host', deps=[edge])])))

        for features in [[gate.MARKER], [gate.REMOTE_MARKER], []]:
            with self.subTest(features=features), self.assertRaisesRegex(RuntimeError, 'capabilities missing'):
                self.check_metadata(metadata(features), '', patch=True, native=True)
        expected, resolutions = self.check_metadata(metadata([gate.MARKER, gate.REMOTE_MARKER]),
                                                    '', patch=True, native=True)
        self.assertEqual(expected, 0)
        self.assertEqual(len(resolutions), 1)

    def test_core_consumer_cannot_silently_use_an_unpatched_blocking_pool(self):
        gate = gate_module()
        required = [gate.BLOCKING_MARKER, gate.BLOCKING_CONTEXT_MARKER]
        for capability in required:
            with self.subTest(capability=capability):
                result = self.check_metadata('', missing_feature(capability), patch=False, remote=False, blocking=True)
                self.assertEqual(result, (101, []))
        for stderr in ['network unavailable', missing_feature(gate.MARKER)]:
            with self.subTest(stderr=stderr), self.assertRaisesRegex(RuntimeError, 'missing capability'):
                self.check_metadata('', stderr, patch=False, remote=False, blocking=True)
        def metadata(features):
            return json.dumps(dict(packages=[dict(name='tokio', id='patched', version='1.53.3',
                source=None, manifest_path=str(ROOT / 'vendor/tokio/Cargo.toml'))],
                resolve=dict(nodes=[dict(id='patched', features=features)])))
        for features in ([], [required[0]], [required[1]]):
            with self.subTest(features=features), self.assertRaisesRegex(RuntimeError, 'capabilities missing'):
                self.check_metadata(metadata(features), '', patch=True, remote=False, blocking=True)
        self.check_metadata(metadata(required), '', patch=True, remote=False, blocking=True)

    def migrate(self, versions):
        gate = gate_module()
        commands = []

        class Check(gate.Check):
            def metadata(self, name, consumer, native, patch, pure_abi=False, locked=False, remote=False,
                         blocking=False, startup=False):
                if patch and not pure_abi and versions is not None:
                    self.resolutions.append(dict(name=name, tokio=[dict(version=next(versions), source=None)]))

            def run(self, name, consumer, arguments, expected=0):
                commands.append((name, arguments))
                if name == 'newer-lock-seed':
                    return json.dumps(dict(packages=[dict(name='tokio', version='1.53.2', source='registry+fixture')])), ''
                if name == 'newer-lock-patched-not-selected':
                    return '', '--locked requires lock file update'
                if name == 'newer-lock-select-patch':
                    return '', ''
                raise AssertionError('unexpected Cargo boundary: ' + name)

        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            checker = Check(SimpleNamespace(root=ROOT, output_dir=directory / 'evidence',
                                            target_dir=directory / 'target', offline=True,
                                            resolution_only=True))
            checker.execute()
        return next(arguments for name, arguments in commands if name == 'newer-lock-select-patch')

    def test_migration_selects_the_runtime_resolved_by_consumers(self):
        for version in ['1.53.1', '1.53.3', '1.54.0']:
            with self.subTest(version=version):
                arguments = self.migrate(itertools.repeat(version))
                self.assertEqual(arguments, ['update', '-p', 'tokio', '--precise', version])

    def test_api_consumer_requires_worker_startup_and_reply_retirement(self):
        gate = gate_module()
        api_features = {'parrot-worker-startup', 'parrot-oneshot-retirement'}
        for feature in api_features:
            with self.subTest(missing_registry_capability=feature):
                expected, resolutions = self.check_metadata(
                    '', missing_feature(feature), patch=False, remote=False, startup=True)
                self.assertEqual((expected, resolutions), (101, []))
        for stderr in ['network unavailable', missing_feature(gate.BLOCKING_MARKER)]:
            with self.subTest(stderr=stderr), self.assertRaisesRegex(RuntimeError, 'missing capability'):
                self.check_metadata('', stderr, patch=False, remote=False, startup=True)
        data = dict(packages=[dict(name='tokio', id='patched', version='1.53.3',
                    source=None, manifest_path=str(ROOT / 'vendor/tokio/Cargo.toml'))],
                    resolve=dict(nodes=[dict(id='patched', features=[])]))
        with self.assertRaisesRegex(RuntimeError, 'capabilities missing'):
            self.check_metadata(json.dumps(data), '', patch=True, remote=False, startup=True)
        for feature in api_features:
            data['resolve']['nodes'][0]['features'] = [feature]
            with self.subTest(only_patched_capability=feature), self.assertRaisesRegex(RuntimeError, 'capabilities missing'):
                self.check_metadata(json.dumps(data), '', patch=True, remote=False, startup=True)
        data['resolve']['nodes'][0]['features'] = sorted(api_features)
        self.check_metadata(json.dumps(data), '', patch=True, remote=False, startup=True)

    def test_missing_patched_identity_cannot_select_a_version(self):
        with self.assertRaisesRegex(RuntimeError, 'agree on one runtime version'):
            self.migrate(None)

    def test_conflicting_patched_versions_cannot_select_a_version(self):
        with self.assertRaisesRegex(RuntimeError, 'agree on one runtime version'):
            self.migrate(itertools.cycle(['1.53.3', '1.54.0']))

    def test_application_consumer_receives_the_exact_document(self):
        gate = gate_module()
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            checker = gate.Check(SimpleNamespace(root=ROOT, output_dir=directory / 'evidence',
                                                target_dir=directory / 'target', offline=True,
                                                resolution_only=True))
            consumer = checker.consumer('application', 'parrot-app', [], False, False)
            source = (consumer / 'src/main.rs').read_text()
            literal = re.search(r'AppManifest::from_toml\(([^\n]+)\)\.unwrap', source).group(1)
            self.assertEqual(json.loads(literal), 'name = "external"\nversion = "1.0.0"\ncomponents = []\n')


if __name__ == '__main__':
    unittest.main()
