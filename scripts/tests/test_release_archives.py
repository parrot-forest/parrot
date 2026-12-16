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
import unittest
import urllib.error
from unittest.mock import patch

with patch.object(sys, 'path', [str(Path(__file__).resolve().parents[1]), *sys.path]):
    import check_release_archives as archives
    import publish_crates as release
    import release_registry as registry


class ArchiveTests(unittest.TestCase):
    def test_complete_plan_excludes_private_runtime_and_demos(self):
        names = list(archives.release_plan())
        self.assertEqual(len(names), 12)
        self.assertTrue(all(name.startswith('parrot-') for name in names))
        self.assertLess(names.index('parrot-actor'), names.index('parrot-app'))
        self.assertEqual(names[-1], 'parrot-node')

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
        self.assertNotIn('CARGO_REGISTRY_TOKEN', rehearsal)
        self.assertNotIn('scripts/publish_crates.py', rehearsal)
        self.assertIn("github.event.inputs.dry_run == 'false'", publish)
        self.assertIn("startsWith(github.ref, 'refs/tags/rust-v')", publish)
        self.assertIn('scripts/publish_crates.py', publish)

    def test_lock_rejects_stale_fork_checksum_version_source_or_path(self):
        with tempfile.TemporaryDirectory() as td:
            folder = Path(td) / 'parrot-api-1'
            folder.mkdir()
            lock = folder / 'Cargo.lock'
            hashes = {'parrot-flume-1.crate': 'new'}
            entries = ('[[package]]\nname = "parrot-api"\nversion = "1"\n'
                       '[[package]]\nname = "parrot-flume"\nversion = "1"\n'
                       f'source = "{archives.REGISTRY}"\nchecksum = "new"\n')
            lock.write_text(entries)
            archives.check_lock(folder, hashes)
            for bad in (entries.replace('new', 'old'), entries.replace('"1"', '"2"'),
                        entries.replace(archives.REGISTRY, 'git+elsewhere'), entries.split('source')[0]):
                lock.write_text(bad)
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    archives.check_lock(folder, hashes)

    def test_command_requires_explicit_publish(self):
        result = subprocess.run([sys.executable, '-B', release.__file__, '--verified-dir', '.'],
                                env={}, text=True, capture_output=True)
        self.assertEqual(result.returncode, 2)
        self.assertIn('--publish', result.stderr)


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


class RegistryTests(unittest.TestCase):
    def response(self, **fields):
        data = dict(crate='sample', num='1.0.0', checksum='expected', yanked=False)
        data.update(fields)
        response = io.BytesIO(json.dumps({'version': data}).encode())
        response.status = 200
        return response

    def lookup(self, *replies):
        with patch.object(release.urllib.request, 'urlopen', side_effect=replies):
            return release.published('sample', '1.0.0', 'expected')

    @staticmethod
    def http(code):
        return urllib.error.HTTPError('url', code, 'failed', {'Retry-After': '3'}, None)

    def test_only_absence_permits_upload(self):
        self.assertFalse(self.lookup(self.http(404)))
        self.assertTrue(self.lookup(self.response()))
        for status in [401, 403, 500, 503]:
            with self.subTest(status=status), self.assertRaises(urllib.error.HTTPError):
                self.lookup(self.http(status))
        for fields in [dict(yanked=True), dict(crate='other'), dict(num='1.2.0'), dict(checksum='other')]:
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
                release.publish(self.root)
        self.run_cargo.assert_not_called()

    def test_changed_repackaged_archive_cannot_upload(self):
        self.run_cargo.side_effect = self.cargo
        self.repackage = b'different'
        with patch.object(release, 'published', return_value=False):
            with self.assertRaisesRegex(ValueError, 'registry resolution changed'):
                release.publish(self.root)
        self.run_cargo.assert_called_once()

    def test_late_conflict_stops_all_uploads(self):
        with patch.object(release, 'published', side_effect=[False, ValueError('conflict')]):
            with self.assertRaisesRegex(ValueError, 'conflict'):
                release.publish(self.root)
        self.run_cargo.assert_not_called()

    def test_local_archive_change_stops_all_uploads(self):
        (self.root / 'parrot-actor-0.1.0.crate').write_bytes(b'changed')
        with patch.object(release, 'published', return_value=False):
            with self.assertRaisesRegex(ValueError, 'archive changed'):
                release.publish(self.root)
        self.run_cargo.assert_not_called()

    def test_already_exists_message_cannot_fake_success(self):
        self.run_cargo.side_effect = self.cargo
        self.replies.append(subprocess.CompletedProcess([], 101, '', 'already exists on crates.io'))
        with patch.object(release, 'published', return_value=False), patch.object(release.time, 'sleep'):
            with self.assertRaisesRegex(RuntimeError, 'not confirmed'):
                release.publish(self.root)
        self.assertEqual(self.run_cargo.call_count, 2)

    def test_existing_release_and_retried_upload_both_require_confirmation(self):
        self.run_cargo.side_effect = self.cargo
        self.replies = [subprocess.CompletedProcess([], 101, '', '429 Too Many Requests'),
                        subprocess.CompletedProcess([], 0, '', '')]
        with patch.object(release, 'published', side_effect=[True, False, False, True]) as check, \
                patch.object(release.time, 'sleep'):
            release.publish(self.root)
            self.assertEqual(check.call_count, 4)
        self.assertEqual(self.run_cargo.call_count, 3)
        for call in self.run_cargo.call_args_list:
            self.assertIn('crates/parrot/Cargo.toml', call.args[0])
            self.assertIn('--locked', call.args[0])
