# SPDX-License-Identifier: AGPL-3.0-only
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from check_scheme_matrix import REQUIRED, check_names


class SchemeCaseSelection(unittest.TestCase):
    def test_order_does_not_matter(self):
        self.assertGreater(len(REQUIRED), 0)
        check_names(REQUIRED[::-1])

    def test_missing_case(self):
        with self.assertRaisesRegex(ValueError, REQUIRED[0]):
            check_names(REQUIRED[1:])

    def test_replacement_preserving_total(self):
        with self.assertRaisesRegex(ValueError, "unreviewed_case"):
            check_names([*REQUIRED[1:], "unreviewed_case"])

    def test_duplicate_case(self):
        with self.assertRaises(ValueError):
            check_names([*REQUIRED, REQUIRED[0]])
