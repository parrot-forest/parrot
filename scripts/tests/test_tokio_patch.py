# SPDX-License-Identifier: AGPL-3.0-only
import json
import subprocess
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

with patch.object(sys, 'path', [str(Path(__file__).resolve().parents[1]), *sys.path]):
    import tokio_patch as gate


class PatchTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.files = gate.inventory(gate.SOURCE)

    def test_repeatable_bundle_has_the_exact_reviewed_tree(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            first = gate.bundle(self.files, root / 'a')
            other = gate.bundle(dict(reversed(self.files.items())), root / 'b')
            self.assertEqual(first.read_bytes(), other.read_bytes())
            with tarfile.open(first) as archive:
                self.assertEqual(archive.getnames(), ['vendor/tokio/' + name for name in self.files])
                for member in archive:
                    self.assertTrue(member.isfile())
                    self.assertEqual(archive.extractfile(member).read(),
                                     self.files[member.name.removeprefix('vendor/tokio/')])

    def test_rejects_unreviewed_source_even_if_the_manifest_still_matches(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            for name, content in self.files.items():
                (root / name).parent.mkdir(exist_ok=True, parents=True)
                (root / name).write_bytes(content)
            self.assertEqual(gate.inventory(root), self.files)
            for name in ['src/runtime/park.rs', 'src/lib.rs', 'UPSTREAM.json', 'Cargo.toml']:
                with self.subTest(name=name):
                    (root / name).write_bytes(self.files[name] + b' ')
                    with self.assertRaisesRegex(ValueError, 'wrong digest'):
                        gate.inventory(root)
                    (root / name).write_bytes(self.files[name])
            extra = root / 'build.rs'
            extra.write_text('fn main() {}')
            with self.assertRaisesRegex(ValueError, 'inventory'):
                gate.inventory(root)
            extra.unlink()
            (root / 'LICENSE').unlink()
            with self.assertRaisesRegex(ValueError, 'inventory'):
                gate.inventory(root)

    def test_only_one_locked_source_identity_is_accepted(self):
        tokio = dict(name='tokio', id='resolved', source=None, version=gate.VERSION,
                     manifest_path=str(gate.SOURCE / 'Cargo.toml'))
        def verify(*packages):
            gate.verify_resolution(dict(packages=packages, resolve=dict(nodes=[dict(id='resolved')])),
                                   gate.SOURCE)
        verify(tokio)
        for bad in [[], [tokio, tokio], [dict(tokio, source='registry+remote')],
                    [dict(tokio, manifest_path='elsewhere')], [dict(tokio, id='unused')]]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                verify(*bad)

    def test_real_cargo_workspace_cannot_lend_a_siblings_native_requirement(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            spec = f'{{ version = "={gate.VERSION}", features = ["{gate.NATIVE_MARKER}"] }}'
            (root / 'Cargo.toml').write_text(
                '[workspace]\nmembers=["host","helper"]\nresolver="2"\n'
                f'[workspace.dependencies]\ntokio={spec}\n'
                f'[patch.crates-io]\ntokio={{path={json.dumps(str(gate.SOURCE))}}}\n')
            for name in ('host', 'helper'):
                (root / name / 'src').mkdir(parents=True)
                (root / name / 'src/main.rs').write_text('fn main() {}')
            package = '[package]\nname="{}"\nversion="0.1.0"\nedition="2021"\n'
            good = '[dependencies]\ntokio.workspace=true\n'
            (root / 'helper/Cargo.toml').write_text(package.format('helper') + good)
            cases = [
                '', '[dev-dependencies]\ntokio.workspace=true',
                '[build-dependencies]\ntokio.workspace=true',
                '[dependencies]\ntokio={workspace=true,optional=true}',
                '[target.\'cfg(unix)\'.dependencies]\ntokio.workspace=true',
                '[dependencies]\ntokio="=' + gate.VERSION + '"',
                '[dependencies]\ntokio=' + spec.replace('=' + gate.VERSION, '1'),
                good,
            ]
            for declaration in cases:
                with self.subTest(host=declaration):
                    (root / 'host/Cargo.toml').write_text(package.format('host') + declaration)
                    subprocess.run(['cargo', 'generate-lockfile', '--offline'], cwd=root, check=True)
                    metadata = json.loads(subprocess.check_output(
                        ['cargo', 'metadata', '--offline', '--locked', '--format-version', '1'], cwd=root))
                    gate.verify_resolution(metadata, gate.SOURCE, 'helper')
                    if declaration == good:
                        gate.verify_resolution(metadata, gate.SOURCE, 'host')
                        with self.assertRaisesRegex(ValueError, 'workspace member'):
                            gate.verify_resolution(metadata, gate.SOURCE, 'tokio')
                    else:
                        with self.assertRaisesRegex(ValueError, 'directly require'):
                            gate.verify_resolution(metadata, gate.SOURCE, 'host')
