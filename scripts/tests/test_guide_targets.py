# SPDX-License-Identifier: AGPL-3.0-only
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

with patch.object(sys, 'path', [str(Path(__file__).resolve().parents[1]), *sys.path]):
    import check_guide_targets as guides


class GuideTargets(unittest.TestCase):
    def check(self, text):
        metadata = dict(workspace_members=['workspace'], packages=[
            dict(id='workspace', name='parrot-actor', targets=[
                dict(kind=['example'], name='example1'),
                dict(kind=['test'], name='test1'),
                dict(kind=['test'], name='test2'),
            ]),
            dict(id='dependency', name='parrot', targets=[dict(kind=['test'], name='test1')]),
        ])
        return guides.check(metadata, [('guide.md', text)])

    def test_renamed_member_is_not_resolved_by_a_dependency(self):
        with self.assertRaisesRegex(ValueError, 'guide.md: missing workspace package parrot'):
            self.check('cargo test -p parrot --test test1')

    def test_swapped_kind_or_stale_second_target(self):
        for bad in ['--test example1', '--example test1', '--test test1 --test missing']:
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, 'missing --'):
                self.check('cargo test --package=parrot-actor ' + bad)

    def test_continuations_separate_snippets_and_program_flags(self):
        self.assertEqual(self.check(
            'Run `cargo run -p parrot-actor --example example1 -- -p other --bin b` or '
            '`cargo test --package parrot-actor \\\n    --test test1 --test=test2`.'
        ), (2, 3))

    def test_empty_selection_is_not_a_pass(self):
        for text in ['', 'cargo test --all', 'cargo test -p parrot-actor --lib']:
            with self.subTest(text=text), self.assertRaisesRegex(ValueError, 'no named'):
                self.check(text)
