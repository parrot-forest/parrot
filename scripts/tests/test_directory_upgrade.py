# SPDX-License-Identifier: AGPL-3.0-only
import io
from pathlib import Path
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch

with patch.object(sys, 'path', [str(Path(__file__).resolve().parents[1]), *sys.path]):
    import check_directory_upgrade as upgrade


class HistoryChecks(unittest.TestCase):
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
