# SPDX-License-Identifier: AGPL-3.0-only
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

with patch.object(sys, 'path', [str(Path(__file__).resolve().parents[1]), *sys.path]):
    import check_guide_tests as guides


class GuideTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(directory.cleanup)
        root = Path(directory.name).resolve()
        (root / 'src').mkdir()
        (root / 'tests').mkdir()
        (root / 'Cargo.toml').write_text(
            '[package]\nname="sample"\nversion="0.1.0"\nedition="2021"\n[features]\nhost=[]\n')
        (root / 'src/lib.rs').write_text('#[test] fn ordinary() {}')
        (root / 'tests/gateway.rs').write_text(
            '#![cfg(feature="host")]\n#[test] #[ignore="external"] fn live_host() { panic!() }')
        subprocess.run(['cargo', 'generate-lockfile', '--offline'], cwd=root, check=True)
        cls.lib = 'cargo test -p sample --lib'
        cls.disabled = 'cargo test -p sample --test gateway'
        cls.enabled = cls.disabled + ' --features host'
        requests = [guides.parse('guide', cmd) for cmd in [cls.lib, cls.disabled, cls.enabled]]
        cls.compiled = {}
        plan = guides.build_plan(requests)
        if len(plan) != 2:
            raise AssertionError('host feature must be isolated')
        with patch.dict(os.environ, CARGO_NET_OFFLINE='true'):
            for group, args in plan.items():
                records = guides.compile_group(root, root / 'target', args)
                cls.compiled.update(guides.index(group, records))

    def check(self, cmd):
        return guides.audit([guides.parse('guide', cmd)], self.compiled)

    def test_disabled_feature_and_ignored_only_suite_are_empty(self):
        for command in [self.disabled + ' -- --ignored', self.enabled, self.lib + ' -- --ignored']:
            with self.subTest(cmd=command), self.assertRaisesRegex(ValueError, 'no runnable tests'):
                self.check(command)
        self.assertEqual(self.check(self.enabled + ' live_host -- --exact --ignored')[0]['matches'],
                         ['live_host'])
        self.assertEqual(self.check(self.enabled + ' -- --include-ignored host')[0]['matches'],
                         ['live_host'])

    def test_every_filter_and_target_must_select_a_case(self):
        self.assertEqual(self.check(self.lib + ' ord')[0]['matches'], ['ordinary'])
        for command in [self.lib + ' ord -- --exact', self.lib + ' -- ordinary stale',
                        self.lib + ' --test gateway', self.lib + ' --release']:
            with self.subTest(cmd=command), self.assertRaises(ValueError):
                self.check(command)

    def test_missing_inventory_and_unscoped_filters_fail(self):
        with self.assertRaises(ValueError):
            guides.audit([], self.compiled)
        for command in ['cargo test -p sample missing', self.lib + ' ""',
                        'cargo test --package=sample --test=../outside']:
            with self.subTest(cmd=command), self.assertRaises(ValueError):
                guides.parse('guide', command)
