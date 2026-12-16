# SPDX-License-Identifier: AGPL-3.0-only
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch

with patch.object(sys, 'path', [str(Path(__file__).resolve().parents[1]), *sys.path]):
    import check_directory_upgrade as upgrade


class HistoryChecks(unittest.TestCase):
    def test_same_version_path_crates_execute_their_own_code(self):
        with tempfile.TemporaryDirectory() as td:
            work = Path(td).resolve()
            driver = work / 'driver.rs'
            driver.write_text('fn main() { println!("{}", parrot_remote::value()) }')
            prior, current = work / 'prior', work / 'current'
            for root, value in [(prior, 11), (current, 22)]:
                remote = root / 'crates/parrot-remote'
                node = root / 'crates/parrot-node'
                (remote / 'src').mkdir(parents=True)
                (node / 'src/bin').mkdir(parents=True)
                (root / 'Cargo.toml').write_text('[workspace]\nresolver="2"\nmembers=["crates/*"]\n')
                for crate in [remote, node]:
                    (crate / 'Cargo.toml').write_text(
                        f'[package]\nname="{crate.name}"\nversion="0.1.0"\nedition="2021"\n'
                    )
                (remote / 'src/lib.rs').write_text(f'pub fn value() -> u32 {{ {value} }}')
                (node / 'src/bin/parrot-membership.rs').write_text('fn main() {}')
                subprocess.run(['cargo', 'generate-lockfile', '--offline'], cwd=root, check=True)
                # A restored checkout can predate the first build.
                for source in root.rglob('*.rs'):
                    os.utime(source, (1_600_000_000, 1_600_000_000))
            shared = str(work / 'shared')
            with patch.object(upgrade, 'DRIVER', driver), patch.dict(
                    os.environ, CARGO_TARGET_DIR=shared, CARGO_BUILD_BUILD_DIR=shared):
                old = upgrade.build(prior, work, True, False)[0]
                new = upgrade.build(current, work, False, False)[0]
            self.assertEqual(subprocess.check_output([old]), b'11\n')
            self.assertEqual(subprocess.check_output([new]), b'22\n')
            self.assertFalse(Path(shared).exists())

    def test_library_must_come_from_expected_build_and_source(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td).resolve()
            profile = root / 'current-target/debug'
            profile.mkdir(parents=True)
            library = profile / 'libparrot_remote.rlib'
            library.write_bytes(b'current')
            outside = root / 'previous.rlib'
            outside.write_bytes(library.read_bytes())
            with self.assertRaisesRegex(ValueError, 'identical'):
                upgrade.library_hashes(outside, library)
            remote = root / 'crates/parrot-remote'
            target = dict(kind=['lib'], name='parrot_remote', src_path=str(remote / 'src/lib.rs'))
            event = dict(reason='compiler-artifact', manifest_path=str(remote / 'Cargo.toml'),
                         target=target, filenames=[str(library)], fresh=False)

            def collect(*events, first=True):
                stream = '\n'.join(json.dumps(e) for e in events)
                return upgrade.collect_artifacts(stream, root, profile, {}, first)

            self.assertEqual(collect(event), {'library': library})
            self.assertEqual(collect(dict(event, fresh=True), first=False), {'library': library})
            for bad in [(), (event, event), (dict(event, fresh=True),),
                        (dict(event, filenames=[str(outside)]),),
                        (dict(event, manifest_path=str(root / 'Cargo.toml')),),
                        (dict(event, target=dict(target, src_path=str(root / 'lib.rs'))),)]:
                with self.subTest(events=bad), self.assertRaises(ValueError):
                    collect(*bad)
            library.unlink()
            library.symlink_to(outside)
            with self.assertRaisesRegex(ValueError, 'wrong output'):
                collect(event, first=False)

    def test_missing_partial_or_inconsistent_process_evidence_fails(self):
        with tempfile.TemporaryDirectory() as td:
            receipt = Path(td) / 'process.json'
            with self.assertRaisesRegex(ValueError, 'no process receipt'):
                upgrade.process_events(receipt)
            original = {'Applied': dict(index=2, term=1, revision=1)}
            committed = {'Applied': dict(index=4, term=2, revision=2)}
            historical = {'Applied': dict(index=6, term=3, revision=3)}
            rollback = dict(phase='rollback', voters=3, original=original, committed=committed,
                            historical_client=historical)
            migrated = dict(rollback, phase='upgrade')
            for bad in [[], [rollback], [migrated, rollback], [rollback, rollback],
                        [rollback, dict(migrated, voters=2)],
                        [rollback, dict(migrated, original=committed)],
                        [rollback, dict(migrated, committed=original)],
                        [rollback, dict(migrated, historical_client=None)],
                        [rollback, dict(migrated, historical_client=committed)],
                        [rollback, dict(migrated, historical_client={'Applied': dict(index=4, term=3, revision=3)})],
                        [rollback, dict(migrated, historical_client={'Applied': dict(index=6, term=2, revision=3)})]]:
                with self.subTest(events=bad):
                    receipt.write_text(json.dumps(bad))
                    with self.assertRaises(ValueError):
                        upgrade.process_events(receipt)
            receipt.write_text(json.dumps([rollback, migrated]))
            self.assertEqual(upgrade.process_events(receipt), [rollback, migrated])

    @unittest.skipUnless(hasattr(signal, 'SIGXFSZ'), 'requires the Unix migration fault injector')
    def test_interrupted_conversion_requires_signal_and_partial_checkpoint(self):
        with tempfile.TemporaryDirectory() as td:
            partial = Path(td) / 'raft.next'
            prefix = b'PRAFT04\0' + bytes(24)
            killed = -signal.SIGXFSZ
            for code, output, data in [(1, '', prefix), (0, '', prefix),
                                       (killed, '{"converted":true}', prefix),
                                       (killed, '', b'PRAFT03\0' + bytes(24)),
                                       (killed, '', prefix[:8]), (killed, '', prefix + b'x')]:
                with self.subTest(code=code, output=output, data=data):
                    partial.write_bytes(data)
                    result = subprocess.CompletedProcess([], code, stdout=output)
                    with self.assertRaises(ValueError):
                        upgrade.check_interruption(result, partial)
            partial.write_bytes(prefix)
            result = subprocess.CompletedProcess([], killed, stdout='')
            self.assertEqual(upgrade.check_interruption(result, partial), prefix)

    def test_archive_is_verified_before_extraction(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / 'source.tar'
            destination = Path(td) / 'prior'

            def write(records):
                with tarfile.open(path, 'w') as archive:
                    for name, body in records:
                        entry = tarfile.TarInfo(name)
                        entry.size = len(body)
                        archive.addfile(entry, io.BytesIO(body))

            original = [('src/lib.rs', b'old'), ('Cargo.lock', b'locked')]
            write(original)
            identity = upgrade.identity(path)
            with patch.object(upgrade, 'MANIFEST', identity):
                for bad in [original[:1], original + [('extra', b'x')],
                            original + original, [('src/lib.rs', b'current'), original[1]]]:
                    with self.subTest(records=bad):
                        write(bad)
                        with self.assertRaises(ValueError):
                            upgrade.extract_prior(path, destination)
                        self.assertFalse(destination.exists())
                write(original[::-1])
                upgrade.extract_prior(path, destination)
                self.assertEqual((destination / 'src/lib.rs').read_bytes(), b'old')

    def test_current_journal_cannot_supply_the_historical_input(self):
        with tempfile.TemporaryDirectory() as td:
            archive = Path(td) / 'current.tar'
            path = 'crates/parrot-remote/src/raft/storage/journal.rs'
            with tarfile.open(archive, 'w') as tar:
                tar.add(upgrade.ROOT / path, arcname=path)
            with self.assertRaisesRegex(ValueError, 'historical source manifest mismatch'):
                upgrade.extract_prior(archive, Path(td) / 'prior')
