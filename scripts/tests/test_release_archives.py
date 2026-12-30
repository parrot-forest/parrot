# SPDX-License-Identifier: AGPL-3.0-only
import hashlib
from contextlib import contextmanager
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import tomllib
import unittest
import urllib.error
from unittest.mock import patch

with patch.object(sys, 'path', [str(Path(__file__).resolve().parents[1]), *sys.path]):
    import check_legacy_upgrade as legacy
    import check_release_archives as archives
    import publish_crates as release
    import release_native
    import native_contracts
    import orchestration_scenarios as scenarios
    import release_registry as registry
    import release_orchestration as orchestration
    import release_inventory as inventory


class OrchestrationArchiveTests(unittest.TestCase):
    def test_scenario_coverage_survives_consistent_listing_and_report_removal(self):
        self.assertEqual({row[0] for row in scenarios.SCENARIOS.values()}, set(orchestration.CASES))
        with tempfile.TemporaryDirectory() as tmp:
            listing = Path(tmp) / 'consumer.tests'

            def check(names):
                listing.write_text(''.join(f'{n}: test\n' for n in names)
                                   + f'\n{len(names)} tests, 0 benchmarks\n')
                record = dict(tests=names, ignored=0, ignored_tests=[], listing=registry.digest(listing))
                orchestration.verify_tests(case, listing, record)

            for case, sentinel in orchestration.CASES.items():
                required = scenarios.requirements(case)
                self.assertIn(sentinel, {name.split('::')[-1] for name in required})
                check(sorted(required))
                for test in sorted(required):
                    others = sorted(required - {test})
                    for substitute in ([], ['renamed::' + test], [test, test]):
                        with self.subTest(case=case, test=test, substitute=substitute):
                            with self.assertRaises(ValueError):
                                check(others + substitute)

    def test_scenario_runner_rejects_incomplete_success(self):
        topic = 'actor-stream'
        _, *names = scenarios.SCENARIOS[topic]
        for subset in ([], names[:-1], names + names[:1]):
            output = ''.join(f'test {n} ... ok\n' for n in subset)
            result = subprocess.CompletedProcess([], 0, stdout=output)
            with patch.object(subprocess, 'run', return_value=result), patch('sys.stdout', io.StringIO()):
                with self.assertRaises(ValueError):
                    scenarios.run(topic)

    def test_database_scenarios_require_a_live_job_and_exact_results(self):
        self.assertTrue(scenarios.SCENARIOS.keys().isdisjoint(scenarios.POSTGRES_SCENARIOS))
        for topic, (consumer, *names) in scenarios.POSTGRES_SCENARIOS.items():
            self.assertTrue(scenarios.requirements(consumer).isdisjoint(names))
            with patch.dict(os.environ, clear=True), patch.object(subprocess, 'run') as cargo:
                with self.assertRaisesRegex(ValueError, 'PARROT_ORCHESTRATION_DATABASE_URL'):
                    scenarios.run(topic)
                cargo.assert_not_called()
            with patch.dict(os.environ, PARROT_ORCHESTRATION_DATABASE_URL="test"), \
                    patch.object(subprocess, 'run') as cargo, patch('sys.stdout', io.StringIO()):
                cargo.return_value = subprocess.CompletedProcess([], 0, stdout='')
                with self.assertRaises(ValueError):
                    scenarios.run(topic)
                self.assertIn('postgres-contracts', cargo.call_args.args[0])
                cargo.return_value.stdout = ''.join(f'test {n} ... ok\n' for n in names)
                scenarios.run(topic)

    def test_packaged_database_scenarios_use_frozen_staged_consumers(self):
        root = Path('staged')
        env = dict(CARGO_NET_OFFLINE='true', PARROT_ORCHESTRATION_DATABASE_URL='isolated')
        for topic, (case, *names) in scenarios.POSTGRES_SCENARIOS.items():
            output = ''.join(f'test {name} ... ok\n' for name in names)
            with patch.object(subprocess, 'run') as cargo, patch('sys.stdout', io.StringIO()):
                cargo.return_value = subprocess.CompletedProcess([], 0, stdout=output)
                self.assertEqual(scenarios.run(topic, staged_root=root, env=env), output)
                args = cargo.call_args.args[0]
                self.assertEqual(cargo.call_args.kwargs['cwd'], root)
                self.assertEqual(cargo.call_args.kwargs['env'], env)
                self.assertIn('--frozen', args)
                self.assertEqual(args[args.index('--manifest-path') + 1],
                                 f'integration/parrot-{case}-orchestration/Cargo.toml')
                self.assertEqual(args[args.index('--features') + 1], 'postgres-contracts')
                self.assertEqual('--ignored' in args, topic == 'decision-archive-postgres')
                self.assertEqual(args[args.index('--exact') + 1:], names)

    def test_database_rehearsal_requires_explicit_connection_before_packaging(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(subprocess, 'run') as cargo:
            destination = Path(tmp) / 'result'
            with patch.dict(os.environ, PARROT_ORCHESTRATION_DATABASE_URL='  '):
                with self.assertRaisesRegex(ValueError, 'PARROT_ORCHESTRATION_DATABASE_URL'):
                    archives.verify(destination, True, postgres=True)
            self.assertFalse(destination.exists())
            cargo.assert_not_called()

    def test_database_transcript_requires_all_exact_successes(self):
        with tempfile.TemporaryDirectory() as tmp:
            locks = Path(tmp)
            for topic, (case, *names) in scenarios.POSTGRES_SCENARIOS.items():
                (locks / f'{case}.lock').write_text(case)
                path = locks / f'{topic}.postgres'
                with self.assertRaises(ValueError):
                    orchestration.postgres_record(topic, locks)
                for results in (names, [], names[1:], names + names[:1], ['other::' + names[0], *names[1:]]):
                    text = ''.join(f'test {n} ... ok\n' for n in results)
                    summary = (f'test result: ok. {len(results)} passed; 0 failed; 0 ignored; '
                               '0 measured; 12 filtered out;\n')
                    path.write_text(text + summary)
                    if results != names:
                        with self.assertRaises(ValueError):
                            orchestration.postgres_record(topic, locks)
                        continue
                    record = orchestration.postgres_record(topic, locks)
                    self.assertEqual(record['tests'], sorted(names))
                    self.assertEqual(record['lock'], registry.digest(locks / f'{case}.lock'))
                    for bad in (text, text + summary * 2, text + 'test unexpected ... ignored\n'
                                + summary.replace('0 ignored', '1 ignored')):
                        path.write_text(bad)
                        with self.assertRaises(ValueError):
                            orchestration.postgres_record(topic, locks)

    def test_all_consumer_manifests_preserve_features_aliases_and_constraints(self):
        versions = archives.release_plan()
        self.assertEqual(len(orchestration.CASES), 6)
        for case in orchestration.CASES:
            with self.subTest(case=case):
                path = archives.ROOT / f'integration/parrot-{case}-orchestration/Cargo.toml'
                data = tomllib.loads(path.read_text())
                text, required = orchestration.registry_manifest(path.read_text(), versions)
                projected = tomllib.loads(text)
                self.assertEqual(projected.get('test'), data.get('test'))
                self.assertEqual(projected.get('features'), data.get('features'))
                self.assertIn('parrot-orchestration-runtime', required)
                for group in ('dependencies', 'dev-dependencies'):
                    for key, dep in data.get(group, {}).items():
                        actual = projected[group][key]
                        if isinstance(dep, dict) and 'path' in dep:
                            dep.pop('path')
                            dep.setdefault('version', '=' + versions[dep.get('package', key)])
                        self.assertEqual(actual, dep)

    def test_fixture_tests_cannot_escape_or_disable_the_harness(self):
        text = (archives.ROOT / 'integration/parrot-durable-service-orchestration/Cargo.toml').read_text()
        versions = archives.release_plan()
        explicit = text + '\npath = "tests/archive_promotion.rs"\n'
        orchestration.registry_manifest(explicit, versions)
        for bad in (explicit.replace('tests/archive_promotion.rs', '../archive_promotion.rs'),
                    explicit.replace('tests/archive_promotion.rs', 'tests/other.rs'),
                    text.replace('required-features = ["postgres-archive"]', 'required-features = ["unknown"]'),
                    text + '\nharness = false\n', text.replace('[[test]]', '[test]')):
            self.assertNotEqual(text, bad)
            with self.assertRaises(ValueError):
                orchestration.registry_manifest(bad, versions)

    def test_unrecognized_sources_and_overrides_are_not_staged(self):
        base = '[workspace]\n[dependencies]\nparrot-test = { path = "../../crates/test" }\n'
        for text in (base + '[patch.crates-io]\n', base.replace('parrot-test', 'unknown'),
                     base.replace('../../crates/test', '/var/tmp/other')):
            with self.assertRaises(ValueError):
                orchestration.registry_manifest(text, {'parrot-test': '1.0.0'})

    def test_consumer_lock_requires_exact_archives_and_single_root(self):
        def check(lock):
            return orchestration.verify_lock(
                lock, 'fixture', {'parrot-test'}, {'parrot-test': '1.0.0'},
                {'parrot-test-1.0.0.crate': 'expected'},
            )
        root = '[[package]]\nname="fixture"\nversion="0.0.0"\n'
        candidate = ('[[package]]\nname="parrot-test"\nversion="1.0.0"\n'
                     f'source="{registry.CRATES_IO}"\nchecksum="expected"\n')
        self.assertEqual(check(root + candidate), {'parrot-test': 'expected'})
        for altered in ('', candidate * 2, candidate.replace('expected', 'other'),
                        candidate.replace('1.0.0', '1.0.1'),
                        candidate.replace(registry.CRATES_IO, 'git+file:///local'),
                        candidate.split('source=')[0], candidate + root):
            with self.subTest(altered=altered), self.assertRaises(ValueError):
                check(root + altered)

    def test_success_requires_a_real_complete_test_run(self):
        passed = 'test nested::restart ... ok\n'
        summary = 'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;\n'
        self.assertEqual(orchestration.test_names(passed + summary, 'restart'),
                         (['nested::restart'], []))
        for output in ('', summary, passed, passed.replace('restart', 'other') + summary,
                       passed + summary.replace('1 passed', '2 passed'),
                       passed + summary.replace('0 filtered', '1 filtered'),
                       passed + summary.replace('0 ignored', '1 ignored'),
                       passed + summary + 'test result: FAILED. 0 passed; 1 failed;\n'):
            with self.subTest(output=output), self.assertRaises(ValueError):
                orchestration.test_names(output, 'restart')

    def test_named_ignored_entry_and_multiple_targets(self):
        output = (
            'test worker ... ignored, requires independent service\n'
            'test result: ok. 0 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out;\n'
            'test nested::restart ... ok\n'
            'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;\n'
        )
        self.assertEqual(orchestration.test_names(output, 'restart'),
                         (['nested::restart'], ['worker']))

    def test_listing_preserves_multiplicity_and_allows_only_known_controller(self):
        required = sorted(scenarios.requirements('scheme-rust'))
        controller = 'durable::federation::live::mtls::promotion::worker'
        with tempfile.TemporaryDirectory() as temp:
            listing = Path(temp) / 'scheme-rust.tests'
            text = (''.join(f'{n}: test\n' for n in required)
                    + f'same: test\n\n{len(required)+1} tests, 0 benchmarks\n'
                    f'same: test\n{controller}: test\n\n2 tests, 0 benchmarks\n')
            listing.write_text(text)
            record = dict(listing=registry.digest(listing), tests=required + ['same', 'same'],
                          ignored=1, ignored_tests=[controller])
            orchestration.verify_tests('scheme-rust', listing, record)
            with patch.dict(record, tests=required + ['same']), self.assertRaises(ValueError):
                orchestration.verify_tests('scheme-rust', listing, record)
            with patch.dict(record, ignored=True), self.assertRaises(ValueError):
                orchestration.verify_tests('scheme-rust', listing, record)
            listing.write_text(text.replace('2 tests', '3 tests'))
            with patch.dict(record, listing=registry.digest(listing)), self.assertRaises(ValueError):
                orchestration.verify_tests('scheme-rust', listing, record)
            listing.unlink()
            with self.assertRaises(ValueError):
                orchestration.verify_tests('scheme-rust', listing, record)

    def test_receipt_binds_each_lock_commit_and_test(self):
        versions = archives.release_plan()
        hashes = {f'{name}-{ver}.crate': hashlib.sha256(name.encode()).hexdigest()
                  for name, ver in versions.items()}
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            locks = root / 'orchestration-locks'
            locks.mkdir()
            records = {}
            for case in orchestration.CASES:
                fixture = f'parrot-{case}-orchestration'
                path = archives.ROOT / 'integration' / fixture / 'Cargo.toml'
                _, required = orchestration.registry_manifest(path.read_text(), versions)
                lock = locks / f'{case}.lock'
                rows = [f'[[package]]\nname="{fixture}-integration"\nversion="0.1.0"\n']
                selected = {}
                for name in sorted(required):
                    version = versions[name]
                    selected[name] = hashes[f'{name}-{version}.crate']
                    rows.append(f'[[package]]\nname="{name}"\nversion="{version}"\n'
                                f'source="{registry.CRATES_IO}"\nchecksum="{selected[name]}"\n')
                lock.write_text(''.join(rows))
                plan = locks / f'{case}.tests'
                tests = sorted(scenarios.requirements(case) | {'second'})
                plan.write_text(''.join(f'{n}: test\n' for n in tests)
                                + f'\n{len(tests)} tests, 0 benchmarks\n')
                records[case] = dict(archives=selected, lock=registry.digest(lock),
                                     listing=registry.digest(plan), tests=tests,
                                     ignored=0, ignored_tests=[])

            def verify(**extra):
                (root / 'orchestration.json').write_text(json.dumps(
                    dict(commit='current', records=records, **extra)))
                orchestration.verify_report(root, 'current', versions, hashes)

            verify()
            with self.assertRaisesRegex(ValueError, 'PostgreSQL'):
                orchestration.verify_report(root, 'current', versions, hashes, require_postgres=True)
            database = {}
            for topic, (_, *names) in scenarios.POSTGRES_SCENARIOS.items():
                path = locks / f'{topic}.postgres'
                path.write_text(''.join(f'test {name} ... ok\n' for name in names)
                                + f'test result: ok. {len(names)} passed; 0 failed; 0 ignored; '
                                '0 measured; 9 filtered out;\n')
                database[topic] = orchestration.postgres_record(topic, locks)
            verify(postgres=database)
            orchestration.verify_report(root, 'current', versions, hashes, require_postgres=True)
            for value in (None, {}, dict(database, extra={}), {topic: database[topic]}):
                with self.assertRaisesRegex(ValueError, 'PostgreSQL'):
                    verify(postgres=value)
            for field in ('lock', 'consumer', 'tests', 'transcript', 'feature'):
                with patch.dict(database[topic], {field: 'wrong'}), self.assertRaises(ValueError):
                    verify(postgres=database)
            path.write_text(path.read_text() + '\n')
            with self.assertRaisesRegex(ValueError, 'inconsistent PostgreSQL'):
                verify(postgres=database)
            verify()
            with self.assertRaises(ValueError):
                orchestration.verify_report(root, 'old', versions, hashes)
            with patch.dict(records['scheme-rust'], tests=[]), self.assertRaises(ValueError):
                verify()
            with patch.dict(records['mcp'], archives={}), self.assertRaises(ValueError):
                verify()
            sentinel = orchestration.CASES['mcp']
            for change in (dict(tests=[sentinel]), dict(tests=[sentinel, sentinel]),
                           dict(ignored=1), dict(tests=[sentinel], ignored_tests=['second'], ignored=1),
                           dict(listing='old')):
                with self.subTest(change=change), patch.dict(records['mcp'], change), self.assertRaises(ValueError):
                    verify()
            with patch.dict(records['scheme-rust'], tests=[orchestration.CASES['scheme-rust']],
                            ignored_tests=['second'], ignored=1), self.assertRaises(ValueError):
                verify()
            lock.write_text(lock.read_text() + '\n')
            with self.assertRaises(ValueError):
                verify()


class ArchiveTests(unittest.TestCase):
    def test_legacy_consumer_pins_each_staged_version_independently(self):
        versions = {'parrot-actor': '0.1.3', 'parrot-api': '0.1.4',
                    'parrot-api-derive': '0.1.5', 'parrot-flume': '0.1.2'}
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            index = root / 'index/pa/rr'
            index.mkdir(parents=True)
            for name, version in versions.items():
                (index / name).write_text(json.dumps(dict(name=name, vers=version, yanked=None)))
            local = tomllib.loads(legacy.consumer_manifest(root, False))['dependencies']
            for name, version in versions.items():
                self.assertEqual(local[name], '=' + version)
            wire = tomllib.loads(legacy.consumer_manifest(root, True))['dependencies']
            self.assertEqual(wire['actor-api']['version'], '=0.1.4')
            self.assertNotIn('parrot-flume', wire)
            baseline = tomllib.loads(legacy.consumer_manifest(None, False))['dependencies']
            self.assertEqual({baseline[name] for name in versions}, {'=0.1.0'})

    def test_legacy_index_refuses_wrong_or_ambiguous_versions(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            index = root / 'index/pa/rr/parrot-flume'
            index.parent.mkdir(parents=True)
            entry = dict(name=index.name, vers='0.1.2', yanked=False)
            for rows in [[], [dict(entry, yanked=True)], [dict(entry, yanked=0)], [dict(entry, name='parrot-actor')],
                         [entry, dict(entry, vers='0.1.3')]]:
                index.write_text('\n'.join(map(json.dumps, rows)))
                with self.subTest(rows=rows), self.assertRaises(ValueError):
                    legacy.candidate_version(root, index.name)

    def test_reverse_dev_dependencies_do_not_require_unpublished_packages(self):
        manifests = {name: tomllib.loads((archives.ROOT / path).read_text())
                     for name, path in archives.MANIFESTS.items()}
        dependencies = {}
        dev_edges = []
        for name, data in manifests.items():
            dependencies[name] = set()
            for table in [data, *data.get('target', {}).values()]:
                for section in ('dependencies', 'build-dependencies', 'dev-dependencies'):
                    for alias, dep in table.get(section, {}).items():
                        if not isinstance(dep, dict) or 'path' not in dep:
                            continue
                        target = dep.get('package', alias)
                        if section == 'dev-dependencies':
                            dev_edges.append((name, target, dep))
                        else:
                            dependencies[name].add(target)
        for name, target, dep in dev_edges:
            pending, seen = [target], set()
            while pending:
                current = pending.pop()
                if current in seen:
                    continue
                seen.add(current)
                pending.extend(dependencies.get(current, ()))
            if name in seen:
                with self.subTest(package=name, dev_dependency=target):
                    self.assertNotIn('version', dep)

    def test_local_self_dev_dependencies_are_omitted_from_archives(self):
        # With a version, Cargo looks up the package itself on the registry
        # before it has been published. A warm index can hide this failure.
        for name, manifest in archives.MANIFESTS.items():
            data = tomllib.loads((archives.ROOT / manifest).read_text())
            for table in [data, *data.get('target', {}).values()]:
                for alias, dep in table.get('dev-dependencies', {}).items():
                    if isinstance(dep, dict) and dep.get('package', alias) == name and 'path' in dep:
                        with self.subTest(package=name, alias=alias):
                            self.assertNotIn('version', dep)

    def test_uncommitted_release_lock_is_not_used_for_packaging(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            lock = root / 'uncommitted.lock'
            lock.write_bytes(b'changed locally')
            git = self.enterContext(patch.object(archives.subprocess, 'check_output',
                                                 side_effect=[b'abc\n', b'', b'committed']))
            with patch.object(archives, 'RELEASE_LOCK', lock), \
                    self.assertRaisesRegex(ValueError, 'commit the release lock'):
                archives.prepare_source(root / 'source', dict(os.environ))
            self.assertEqual(git.call_args.args[0], ['git', 'show', 'abc:scripts/release/Cargo.lock'])
            self.assertFalse((root / 'source').exists())

    def test_complete_plan_excludes_private_runtime_and_demos(self):
        names = list(archives.release_plan())
        self.assertEqual(len(names), 39)
        self.assertLess(names.index('parrot-orchestration-scheme-adapter'),
                        names.index('parrot-orchestration-scheme-ffi'))
        self.assertTrue(all(name.startswith('parrot-') for name in names))
        self.assertLess(names.index('parrot-actor'), names.index('parrot-app'))
        self.assertLess(names.index('parrot-scheme-derive'), names.index('parrot-scheme'))
        self.assertLess(names.index('parrot-scheme'), names.index('parrot-app'))
        self.assertLess(names.index('parrot-fsm-core'), names.index('parrot-fsm-actor'))
        self.assertLess(names.index('parrot-fsm-actor'), names.index('parrot-fsm'))
        self.assertEqual(names[13], 'parrot-node')
        self.assertEqual(names[-1], 'parrot-fsm')

    def test_unexpected_archive_members_are_not_written(self):
        with tempfile.TemporaryDirectory() as td:
            directory = Path(td)
            for path in ['wrong/file', 'demo-1/../escape', '/outside', 'demo-1/src/lib.rs']:
                with self.subTest(path=path):
                    package = directory / 'demo.crate'
                    entry = tarfile.TarInfo(path)
                    if path.endswith('lib.rs'):
                        entry.type = tarfile.SYMTYPE
                        entry.linkname = 'other'
                    with tarfile.open(package, 'w:gz') as archive:
                        archive.addfile(entry)
                    with self.assertRaisesRegex(ValueError, 'unexpected crate entry'):
                        archives.unpack(package, directory, 'demo', '1')
                    self.assertEqual(list(directory.iterdir()), [package])

    def test_cannot_verify_a_checkout_dependency_or_second_tokio(self):
        home = Path.cwd().resolve()
        local = {'name': 'parrot-api', 'source': None, 'manifest_path': str(home / 'Cargo.toml')}
        tokio = {'name': 'tokio', 'version': '1.54.2', 'source': archives.REGISTRY}

        def verify(packages):
            archives.verify_sources({'packages': packages}, {'parrot-api': home})

        verify([local, tokio])
        for bad in [[tokio], [local], [local, tokio, tokio], [local, dict(tokio, source=None)],
                    [dict(local, manifest_path=str(home / 'else' / 'Cargo.toml')), tokio],
                    [dict(local, source='registry+somewhere'), tokio]]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                verify(bad)

    def test_workflow_uses_separate_publish_step(self):
        workflow = (archives.ROOT / '.github/workflows/release-crates.yml').read_text()
        rehearsal, publish = workflow.split('- name: Publish the verified Rust release')
        self.assertIn('default: true', rehearsal)
        self.assertIn('scripts/check_release_archives.py', rehearsal)
        self.assertIn('scripts/check_release_archives.py --release-install', rehearsal)
        self.assertIn('--release-install --postgres-contracts', rehearsal)
        self.assertIn('image: postgres:17', rehearsal)
        self.assertIn('PARROT_ORCHESTRATION_DATABASE_URL:', rehearsal)
        self.assertNotIn('PARROT_ORCHESTRATION_DATABASE_URL', publish)
        self.assertNotIn('CARGO_REGISTRY_TOKEN', rehearsal)
        self.assertNotIn('scripts/publish_crates.py', rehearsal)
        self.assertIn("github.event.inputs.dry_run == 'false'", publish)
        self.assertIn("startsWith(github.ref, 'refs/tags/rust-v')", publish)
        self.assertIn('scripts/publish_crates.py', publish)
        self.assertIn('scripts/release_native.py', rehearsal)
        for phase in [rehearsal, publish]:
            self.assertIn('--native-dir "$RUNNER_TEMP/native-consumer-contracts"', phase)

    def test_lock_rejects_stale_fork_checksum_version_source_or_path(self):
        with tempfile.TemporaryDirectory() as td:
            folder = Path(td) / 'parrot-api-1'
            folder.mkdir()
            lock = folder / 'Cargo.lock'
            hashes = {'parrot-flume-1.crate': 'a' * 64}
            entries = ('[[package]]\nname = "parrot-api"\nversion = "1"\n'
                       'dependencies = ["parrot-flume"]\n'
                       '[[package]]\nname = "parrot-flume"\nversion = "1"\n'
                       f'source = "{archives.REGISTRY}"\nchecksum = "{"a" * 64}"\n')
            pinned = folder / 'pinned'
            pinned.write_text(entries)
            self.enterContext(patch.object(archives, 'RELEASE_LOCK', pinned))
            lock.write_text(entries)
            archives.check_lock(folder, hashes)
            for bad in (entries.replace('a' * 64, 'b' * 64), entries.replace('"1"', '"2"'),
                        entries.replace(archives.REGISTRY, 'git+elsewhere'), entries.split('source')[0]):
                lock.write_text(bad)
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    archives.check_lock(folder, hashes)

    def test_command_requires_explicit_publish(self):
        result = subprocess.run([sys.executable, '-B', release.__file__, '--verified-dir', '.'],
                                env={}, text=True, capture_output=True)
        self.assertEqual(result.returncode, 2)
        self.assertIn('--publish', result.stderr)


class InventoryTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name) / 'parrot-demo-1'
        self.folder.mkdir()
        self.folders = {'parrot-demo': self.folder}
        self.hashes = {'parrot-demo-1.crate': 'f' * 64}
        self.lock = self.folder / 'Cargo.lock'
        self.root = ('[[package]]\nname="parrot-demo"\nversion="1"\n'
                     'dependencies=["dep 1", "dep 2+build"]\n')
        self.dep = ('[[package]]\nname="dep"\nversion="1"\n'
                    f'source="{archives.REGISTRY}"\nchecksum="{"a"*64}"\n')
        self.other = self.dep.replace('"1"', '"2+build"').replace('a'*64, 'b'*64)
        self.pinned = self.root + self.dep + self.other

    def build(self, text):
        self.lock.write_text(text)
        return inventory.inventory(self.folders, self.hashes, self.pinned)

    def test_stable_cyclonedx_graph_with_versions_and_checksums(self):
        raw = self.build(self.pinned)
        self.assertEqual(raw, self.build(self.other + self.dep + self.root))
        doc = json.loads(raw)
        self.assertEqual((doc['bomFormat'], doc['specVersion']), ('CycloneDX', '1.5'))
        ids = ['pkg:cargo/dep@1', 'pkg:cargo/dep@2%2Bbuild', 'pkg:cargo/parrot-demo@1']
        for index, item in enumerate(doc['components']):
            self.assertEqual(item['purl'], ids[index])
            self.assertEqual(item['bom-ref'], item['purl'])
            self.assertEqual(item['hashes'], [{'alg': 'SHA-256', 'content': 'abf'[index]*64}])
        self.assertEqual(doc['dependencies'], [
            {'ref': ref, 'dependsOn': ids[:2] if ref == ids[-1] else []} for ref in ids])

    def test_invalid_graph_or_registry_identity_is_rejected(self):
        for bad in (self.pinned + self.dep, self.root + self.dep,
                    self.pinned.replace('"dep 1"', '"dep"'),
                    self.pinned.replace('"dep 1"', '"dep 2+build"'),
                    self.pinned.replace('"dep 1", ', ''),
                    self.pinned.replace(archives.REGISTRY, 'git+elsewhere'),
                    self.pinned.replace('a'*64, 'c'*64),
                    self.pinned.replace('2+build', '3'),
                    self.pinned + 'dependencies=["dep 1"]\n',
                    self.root.split('dependencies')[0]):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.build(bad)

    def test_packaged_lock_accepts_source_qualified_self_dependency(self):
        registry = archives.REGISTRY
        packaged = ('[[package]]\nname="parrot-demo"\nversion="1"\n'
                    f'dependencies=["parrot-demo 1 ({registry})"]\n'
                    '[[package]]\nname="parrot-demo"\nversion="1"\n'
                    f'source="{registry}"\nchecksum="{"a" * 64}"\n')
        pinned = '[[package]]\nname="parrot-demo"\nversion="1"\n'
        self.lock.write_text(packaged)
        self.assertIn('parrot-demo@1', inventory.inventory(
            self.folders, self.hashes, pinned).decode())

    def test_publish_recomputes_inventory_from_real_archive_members(self):
        output = self.folder.parent
        (output / 'Cargo.lock').write_text(self.pinned)
        crate = output / 'parrot-demo-1.crate'
        with tarfile.open(crate, 'w:gz') as archive:
            for filename, text in [('Cargo.lock', self.pinned),
                                   ('Cargo.toml', '[package]\nname="parrot-demo"\nversion="1"\n')]:
                entry = tarfile.TarInfo('parrot-demo-1/' + filename)
                entry.size = len(text.encode())
                archive.addfile(entry, io.BytesIO(text.encode()))
        self.hashes[crate.name] = hashlib.sha256(crate.read_bytes()).hexdigest()
        document = output / 'release.cdx.json'
        document.write_bytes(self.build(self.pinned))
        release.verify_inventory(output, {'parrot-demo': '1'}, self.hashes, output)
        document.write_text('{}')
        with self.assertRaisesRegex(ValueError, 'inventory mismatch'):
            release.verify_inventory(output, {'parrot-demo': '1'}, self.hashes, output)


class OfflineInstallTests(unittest.TestCase):
    def test_migration_receipt_cannot_replace_a_persisted_conversion(self):
        with tempfile.TemporaryDirectory() as td:
            prefix = Path(td)

            @contextmanager
            def fixed_node(*args):
                (prefix / 'replica/raft.state').write_bytes(b'fixed')
                yield 'mem://voter'

            results = [
                subprocess.CompletedProcess([], 1, '', 'owner lock'),
                subprocess.CompletedProcess([], 1, '', 'membership mismatch'),
                subprocess.CompletedProcess([], 0, '{"converted":true}', ''),
            ]
            with patch.object(archives, 'running_node', fixed_node), \
                    patch.object(archives.subprocess, 'run', side_effect=results):
                with self.assertRaisesRegex(ValueError, 'conversion did not persist'):
                    archives.exercise_migration(prefix, {})

    def test_exact_sparse_entry_only(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / 'index'
            record = dict(name='tokio', vers='1.0.0', cksum='good', yanked=False)

            def lookup(entries):
                path.write_bytes(b'header\0' + b''.join(
                    b'1.0.0\0' + json.dumps(entry).encode() + b'\0' for entry in entries))
                return registry.cached_entry(path, 'tokio', '1.0.0', 'good')

            self.assertEqual(json.loads(lookup([record])), record)
            for entries in ([], [record, record], [dict(record, name='else')],
                            [dict(record, vers='1.2.0')], [dict(record, yanked=True)],
                            [dict(record, cksum='stale')]):
                with self.subTest(entries=entries), self.assertRaises(ValueError):
                    lookup(entries)

    def test_registry_archive_must_agree_with_verified_bytes(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            name = 'parrot-node'
            path = root / 'tmp-registry/index' / registry.index_path(name)
            path.parent.mkdir(parents=True)
            digest = hashlib.sha256(b'verified').hexdigest()
            path.write_text(json.dumps(dict(name=name, vers='1', cksum=digest)))
            filename = 'parrot-node-1.crate'
            (root / filename).write_bytes(b'changed')
            with self.assertRaisesRegex(ValueError, 'archive changed'):
                registry.stage(root / 'registry', root, {name: '1'}, {filename: digest},
                               root / 'unused', root / 'unused')

    def test_installed_identity_profile_and_all_executables(self):
        with tempfile.TemporaryDirectory() as td:
            prefix = Path(td)
            binaries = prefix / 'bin'
            binaries.mkdir()
            for binary in registry.BINS:
                path = binaries / binary
                path.write_bytes(binary.encode())
                path.chmod(0o700)
            key = 'parrot-node 0.1.0 (' + registry.CRATES_IO + ')'
            record = dict(profile='release', version_req='=0.1.0', target='test', bins=registry.BINS)

            def check(source=key, **fields):
                (prefix / '.crates2.json').write_text(json.dumps(
                    {'installs': {source: dict(record, **fields)}}))
                return registry.receipt(prefix, '0.1.0', 'release')

            self.assertEqual(sorted(check()['binaries']), registry.BINS)
            for changed in [dict(source='parrot-node 0.1.0 (path+file:///local)'),
                            dict(version_req='*'), dict(profile='dev'), dict(bins=registry.BINS[:-1])]:
                with self.subTest(changed=changed), self.assertRaises(ValueError):
                    check(**changed)
            (binaries / 'parrot-node').unlink()
            with self.assertRaises(ValueError):
                check()
            (binaries / 'parrot-node').symlink_to(binaries / 'parrot-probe')
            with self.assertRaises(ValueError):
                check()


class NativeReleaseTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.native = self.root / 'native'
        self.native.mkdir()
        self.versions = {'parrot-node': '1'}
        self.hashes = {'parrot-node-1.crate': 'a' * 64}
        install = dict(source='offline-local-registry', profile='release', version='1', archive='a' * 64,
                       binaries={name: 'b' * 64 for name in registry.BINS})
        (self.root / 'installation.json').write_text(json.dumps(install))
        (self.root / 'source.json').write_text('{"commit":"test"}')
        self.report = dict(status='passed', scope='compiled-and-runtime', platform='Linux', libc='glibc',
                           inputs=release_native.release_inputs(self.root), archives=self.hashes, commands=[])
        self.rows = self.report['commands']
        self.migration = self.native / 'migration'
        for phase in ['original', 'selected', 'newer-lock-selected', 'rollback', 'reapplied']:
            public = phase in {'original', 'rollback'}
            directory = self.migration / phase
            directory.mkdir(parents=True)
            manifest = ('[dev-dependencies]\ntokio={version="=1.53.2"}\n' if public else
                        '[patch.crates-io]\ntokio={path="/patch"}\n[dependencies.tokio]\n'
                        'version="=1.53.3"\nfeatures=["parrot-native-progress"]\n')
            lock = ('[[package]]\nname="tokio"\n' +
                    ('version="1.53.2"\nsource="registry+https://github.com/rust-lang/crates.io-index"\n'
                     if public else 'version="1.53.3"\n'))
            (directory / 'Cargo.toml').write_text(manifest)
            (directory / 'Cargo.lock').write_text(lock)
        for host in ['newer-lock-selected', 'rollback', 'reapplied', 'parrot-abi-loader-patched',
                     'parrot-node-dylib-patched', 'parrot-app-dylib-patched']:
            for suffix in ['', '-release']:
                cmd = ['cargo', 'test', '--locked']
                if not host.startswith('parrot-'):
                    cmd += ['--target-dir', str(self.root / 'target' / 'migration' / host)]
                if suffix:
                    cmd.append('--release')
                name = host + suffix
                if '--target-dir' in cmd:
                    self.add(name + '-loader', cmd, 'native_loader_roundtrip', '--show-output', [
                        'running 1 test', 'test external_loader_roundtrip ... ok', 'successes:',
                        '---- external_loader_roundtrip stdout ----',
                        'external loader verified both drains, replies, quarantines and finalizers',
                        'successes:', '    external_loader_roundtrip'], 1)
                if host != 'rollback':
                    self.add(name + '-progress', cmd, 'native_runtime_progress', '--test-threads=1', [
                        'running 16 tests', *(f'test {case} ... ok' for case in sorted(native_contracts.CASES))], 16)

    def add(self, name, cmd, test, option, lines, count):
        lines.append(f'test result: ok. {count} passed; 0 failed; 0 ignored; 0 measured; '
                     '0 filtered out; finished in 0.1s')
        path = self.native / (name + '.stdout')
        path.write_text('\n'.join(lines))
        if '--target-dir' in cmd:
            phase = Path(cmd[cmd.index('--target-dir') + 1]).name
            (self.native / (name + '.Cargo.lock')).write_bytes((self.migration / phase / 'Cargo.lock').read_bytes())
        self.rows.append(dict(name=name, exit=0, timeout=False, stdout_sha256=registry.digest(path),
                              command=[*cmd, '--test', test, '--', option, '--format=pretty', '--color=never']))

    def check(self):
        (self.native / 'results.json').write_text(json.dumps(self.report))
        release_native.verify_release(self.root, self.native, self.versions, self.hashes)

    def test_complete_native_receipts_and_candidate_identity(self):
        self.check()
        for changes in [dict(scope='synchronous-loader'), dict(scope='resolution'), dict(status='running'),
                        dict(libc='musl'), dict(platform='Darwin'), dict(archives={}),
                        dict(commands=self.rows[:-1]), dict(commands=self.rows + self.rows[:1])]:
            with self.subTest(fields=list(changes)), patch.dict(self.report, changes), self.assertRaises(ValueError):
                self.check()
        for key in self.report['inputs']:
            with self.subTest(key=key), patch.dict(self.report['inputs'], {key: 'changed'}), self.assertRaises(ValueError):
                self.check()

    def test_migration_cannot_reuse_another_stage_target(self):
        for row in self.rows:
            if row['name'].startswith('rollback-'):
                cmd = row['command']
                cmd[cmd.index('--target-dir') + 1] = str(self.root / 'target/migration/reapplied')
        with self.assertRaises(ValueError):
            self.check()

    def test_rollback_must_restore_the_original_manifest(self):
        (self.migration / 'rollback/Cargo.toml').write_bytes(
            (self.migration / 'selected/Cargo.toml').read_bytes())
        with self.assertRaises(ValueError):
            self.check()

    def test_reapplied_release_must_use_the_selected_lock(self):
        (self.native / 'reapplied-release-progress.Cargo.lock').write_bytes(
            (self.migration / 'original/Cargo.lock').read_bytes())
        with self.assertRaises(ValueError):
            self.check()

    def test_consistently_unpatched_migration_cannot_pass(self):
        for phase in ['selected', 'newer-lock-selected', 'reapplied']:
            for filename in ('Cargo.toml', 'Cargo.lock'):
                (self.migration / phase / filename).write_bytes(
                    (self.migration / 'original' / filename).read_bytes())
        for path in self.native.glob('*.Cargo.lock'):
            path.write_bytes((self.migration / 'original/Cargo.lock').read_bytes())
        with self.assertRaises(ValueError):
            self.check()

    def test_installation_requires_matching_release_node_and_binaries(self):
        path = self.root / 'installation.json'
        install = json.loads(path.read_text())
        for changes in [dict(profile='dev'), dict(archive='other'), dict(version='2'), dict(binaries={})]:
            path.write_text(json.dumps(dict(install, **changes)))
            self.report['inputs'] = release_native.release_inputs(self.root)
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, 'optimized node'):
                self.check()

    def test_profile_exit_timeout_and_actual_transcripts_must_match(self):
        row = self.rows[-1]
        for changes in [dict(exit=101), dict(timeout=True), dict(command=self.rows[-2]['command']),
                        dict(stdout_sha256='0' * 64)]:
            with self.subTest(changes=changes), patch.dict(row, changes), self.assertRaises(ValueError):
                self.check()
        for row in self.rows[:2]:
            path = self.native / (row['name'] + '.stdout')
            original = path.read_bytes()
            path.write_bytes(original.replace(b' ... ok', b' ... FAILED', 1))
            with patch.dict(row, stdout_sha256=registry.digest(path)), self.assertRaises(RuntimeError):
                self.check()
            path.write_bytes(original)


class RegistryTests(unittest.TestCase):
    def response(self, **fields):
        data = dict(crate='sample', num='1.0.0', checksum='a' * 64, yanked=False)
        data.update(fields)
        response = io.BytesIO(json.dumps({'version': data}).encode())
        response.status = 200
        return response

    def lookup(self, *replies):
        with patch.object(release.urllib.request, 'urlopen', side_effect=replies):
            return release.published('sample', '1.0.0', 'a' * 64)

    @staticmethod
    def http(code):
        return urllib.error.HTTPError('url', code, 'failed', {'Retry-After': '3'}, None)

    def test_only_absence_permits_upload(self):
        self.assertFalse(self.lookup(self.http(404)))
        self.assertTrue(self.lookup(self.response()))
        for status in [401, 403, 500, 503]:
            with self.subTest(status=status), self.assertRaises(urllib.error.HTTPError):
                self.lookup(self.http(status))
        for fields in [dict(yanked=True), dict(yanked=0), dict(crate='other'), dict(num='1.2.0'),
                       dict(checksum='b' * 64), dict(checksum='invalid')]:
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                self.lookup(self.response(**fields))

    def test_registry_throttle_is_bounded(self):
        with patch.object(release.time, 'sleep') as wait:
            self.assertTrue(self.lookup(self.http(429), self.response()))
            wait.assert_called_once_with(3)
            with self.assertRaises(urllib.error.HTTPError):
                self.lookup(*(self.http(429) for _ in range(4)))

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.versions = {'parrot-api': '0.1.0', 'parrot-actor': '0.1.0'}
        self.enterContext(patch.object(release, 'release_plan', return_value=self.versions))
        hashes = {}
        for name, version in self.versions.items():
            package = self.root / f'{name}-{version}.crate'
            package.write_bytes(name.encode())
            hashes[package.name] = hashlib.sha256(package.read_bytes()).hexdigest()
        (self.root / 'checksums.json').write_text(json.dumps(hashes))
        self.source = {'commit': 'abc', 'release_lock': 'def'}
        (self.root / 'source.json').write_text(json.dumps(self.source))
        self.prepare = self.enterContext(patch.object(release, 'prepare_source', return_value=self.source))
        # These transaction tests use name-only archive bytes. InventoryTests
        # exercises real tar members independently of registry calls.
        self.inventory = self.enterContext(patch.object(release, 'verify_inventory'))
        self.consumers = self.enterContext(patch.object(release, 'verify_report'))
        self.native = self.enterContext(patch.object(release, 'verify_release'))
        self.run_cargo = self.enterContext(patch.object(release.subprocess, 'run'))
        self.enterContext(patch.dict(os.environ, CARGO_REGISTRY_TOKEN='not-a-real-token'))
        self.replies = []
        self.repackage = None

    def cargo(self, args, **kwargs):
        if args[1] == 'package':
            self.assertNotIn('CARGO_REGISTRY_TOKEN', kwargs['env'])
            self.assertTrue(kwargs['check'])
            directory = Path(args[args.index('--target-dir') + 1])
            name = directory.name
            (directory / 'package').mkdir(parents=True)
            path = directory / 'package' / f'{name}-{self.versions[name]}.crate'
            path.write_bytes(self.repackage or name.encode())
            return subprocess.CompletedProcess(args, 0)
        self.assertEqual(args[1], 'publish')
        return self.replies.pop(0)

    def test_unverified_commit_or_release_lock_cannot_upload(self):
        for key in self.source:
            self.prepare.return_value = dict(self.source, **{key: 'unverified'})
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, 'commit or lockfile'):
                release.publish(self.root, self.root / 'native')
        self.run_cargo.assert_not_called()

    def test_changed_repackaged_archive_cannot_upload(self):
        self.run_cargo.side_effect = self.cargo
        self.repackage = b'different'
        with patch.object(release, 'published', return_value=False):
            with self.assertRaisesRegex(ValueError, 'registry resolution changed'):
                release.publish(self.root, self.root / 'native')
        self.run_cargo.assert_called_once()

    def test_inventory_failure_precedes_any_registry_request(self):
        self.inventory.side_effect = ValueError('inventory mismatch')
        with patch.object(release, 'published') as lookup:
            with self.assertRaisesRegex(ValueError, 'inventory mismatch'):
                release.publish(self.root, self.root / 'native')
            lookup.assert_not_called()
        self.run_cargo.assert_not_called()

    def test_native_evidence_failure_precedes_any_registry_request(self):
        self.native.side_effect = ValueError('different release inputs')
        with patch.object(release, 'published') as lookup:
            with self.assertRaisesRegex(ValueError, 'different release inputs'):
                release.publish(self.root, self.root / 'native')
            self.native.assert_called_once()
            lookup.assert_not_called()
        self.run_cargo.assert_not_called()

    def test_orchestration_evidence_required_before_preflight_and_upload(self):
        self.consumers.side_effect = ValueError('consumer evidence differs')
        with patch.object(release, 'registry_version') as lookup:
            with self.assertRaisesRegex(ValueError, 'consumer evidence'):
                release.preflight(self.root)
            self.assertFalse(self.consumers.call_args.kwargs['require_postgres'])
            with self.assertRaisesRegex(ValueError, 'consumer evidence'):
                release.publish(self.root, self.root / 'native')
            self.assertTrue(self.consumers.call_args.kwargs['require_postgres'])
            lookup.assert_not_called()
        self.run_cargo.assert_not_called()

    def test_late_conflict_stops_all_uploads(self):
        with patch.object(release, 'published', side_effect=[False, ValueError('conflict')]):
            with self.assertRaisesRegex(ValueError, 'conflict'):
                release.publish(self.root, self.root / 'native')
        self.run_cargo.assert_not_called()

    def candidate(self, name, **fields):
        fields.setdefault('checksum', hashlib.sha256(name.encode()).hexdigest())
        return self.response(crate=name, num=self.versions[name], **fields)

    def inspect(self, *replies, expected_exit):
        with patch.object(release.urllib.request, 'urlopen', side_effect=replies) as calls, \
                patch.object(release, 'upload') as upload, patch('sys.stdout', new_callable=io.StringIO) as out:
            result = release.main(['--preflight', '--verified-dir', str(self.root)])
        self.assertEqual(result, expected_exit)
        self.assertEqual(calls.call_count, len(self.versions))
        for call in calls.call_args_list:
            request = call.args[0]
            self.assertEqual(request.get_method(), 'GET')
            self.assertFalse(request.has_header('Authorization'))
        self.native.assert_not_called()
        upload.assert_not_called()
        self.run_cargo.assert_not_called()
        report = json.loads(out.getvalue())
        self.assertEqual(report['source'], self.source)
        self.assertEqual([row['name'] for row in report['packages']], list(self.versions))
        self.assertEqual(report['blocked'], bool(expected_exit))
        return report

    def test_preflight_does_not_require_token_or_publish(self):
        with patch.dict(os.environ, {}, clear=True):
            report = self.inspect(self.candidate('parrot-api'), self.http(404), expected_exit=0)
        self.inventory.assert_called_once()
        self.assertEqual(report['counts'], {'matched': 1, 'missing': 1})
        row = report['packages'][0]
        self.assertEqual(row['archive_sha256'], row['registry_sha256'])

    def test_preflight_reports_every_conflict_with_credentials_present(self):
        report = self.inspect(self.candidate('parrot-api', checksum='0' * 64),
                              self.candidate('parrot-actor', yanked=True), expected_exit=1)
        self.assertEqual(report['counts'], {'conflict': 1, 'yanked': 1})
        self.assertEqual(report['packages'][0]['registry_sha256'], '0' * 64)

    def test_preflight_keeps_registry_errors_distinct_from_missing(self):
        for failure in [self.http(503), TimeoutError(), self.candidate('parrot-actor'),
                        self.candidate('parrot-api', checksum=None), self.candidate('parrot-api', yanked=0)]:
            with self.subTest(failure=failure):
                report = self.inspect(failure, self.http(404), expected_exit=1)
                self.assertEqual(report['counts'], {'error': 1, 'missing': 1})
                if isinstance(failure, urllib.error.HTTPError):
                    self.assertEqual(report['packages'][0]['http_status'], 503)

    def test_preflight_rejects_invalid_inventory_before_lookup(self):
        self.inventory.side_effect = ValueError('inventory mismatch')
        with patch.object(release.urllib.request, 'urlopen') as lookup, self.assertRaisesRegex(ValueError, 'inventory'):
            release.preflight(self.root)
        lookup.assert_not_called()

    def test_preflight_and_publish_are_disjoint(self):
        for options in [['--preflight', '--publish'], ['--publish'], ['--preflight', '--native-dir', '.'],
                        ['--pub', '--native-dir', '.']]:
            with self.subTest(options=options), patch('sys.stderr', new_callable=io.StringIO), \
                    self.assertRaises(SystemExit) as exc:
                release.main(['--verified-dir', str(self.root), *options])
            self.assertEqual(exc.exception.code, 2)
        self.prepare.assert_not_called()
        self.run_cargo.assert_not_called()

    def test_local_archive_change_stops_all_uploads(self):
        (self.root / 'parrot-actor-0.1.0.crate').write_bytes(b'changed')
        with patch.object(release, 'published', return_value=False):
            with self.assertRaisesRegex(ValueError, 'archive changed'):
                release.publish(self.root, self.root / 'native')
        self.run_cargo.assert_not_called()

    def test_already_exists_message_cannot_fake_success(self):
        self.run_cargo.side_effect = self.cargo
        self.replies.append(subprocess.CompletedProcess([], 101, '', 'already exists on crates.io'))
        with patch.object(release, 'published', return_value=False), patch.object(release.time, 'sleep'):
            with self.assertRaisesRegex(RuntimeError, 'not confirmed'):
                release.publish(self.root, self.root / 'native')
        self.assertEqual(self.run_cargo.call_count, 2)

    def test_existing_release_and_retried_upload_both_require_confirmation(self):
        self.run_cargo.side_effect = self.cargo
        self.replies = [subprocess.CompletedProcess([], 101, '', '429 Too Many Requests'),
                        subprocess.CompletedProcess([], 0, '', '')]
        with patch.object(release, 'published', side_effect=[True, False, False, True]) as check, \
                patch.object(release.time, 'sleep'):
            release.publish(self.root, self.root / 'native')
            self.assertEqual(check.call_count, 4)
        self.assertEqual(self.run_cargo.call_count, 3)
        for call in self.run_cargo.call_args_list:
            self.assertIn('crates/parrot/Cargo.toml', call.args[0])
            self.assertIn('--locked', call.args[0])
