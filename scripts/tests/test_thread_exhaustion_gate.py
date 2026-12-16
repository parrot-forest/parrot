# SPDX-License-Identifier: AGPL-3.0-only
"""Check captured PID receipts independently of the Linux-only test runner."""
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from check_mailbox_thread_exhaustion import NATIVE_CASE, MAILBOX_CASES, verify_receipts

START = 'native join startup PID denials 1 -> 2; worker admission rolled back'
RETRY = 'native join PID denials 3 -> 4; both original results and leases recovered'


def report(native):
    names = [NATIVE_CASE] if native else sorted(MAILBOX_CASES)
    n = len(names)
    lines = [f"running {n} test" + ("" if native else "s")]
    lines.extend(f'test {name} ... ok' for name in names)
    lines.extend(['', 'successes:', ''])
    for i, name in enumerate(names):
        lines.append(f'---- {name} stdout ----')
        if native:
            lines.extend([START, RETRY])
        else:
            lines.extend(['caught disposal panic', f'mailbox PID denials {i*2+1} -> {i*2+2}'])
        lines.append('')
    lines.append('successes:')
    lines.extend(f'    {name}' for name in names)
    lines.extend(['', f'test result: ok. {n} passed; 0 failed; 0 ignored; 0 measured; '
                      f'{1845 if native else 0} filtered out; finished in 0.01s', ''])
    return '\n'.join(lines)


class ThreadExhaustionGate(unittest.TestCase):
    def test_complete_reports(self):
        self.assertEqual(len(MAILBOX_CASES), 10)
        for native in (True, False):
            verify_receipts(report(native), native)

    def test_same_name_empty_rust_test_is_not_evidence(self):
        with tempfile.TemporaryDirectory() as temp:
            binary = Path(temp) / 'fixture'
            source = '#[test] #[ignore] fn ' + NATIVE_CASE.split('::')[-1] + '() {}'
            for module in reversed(NATIVE_CASE.split('::')[:-1]):
                source = f'mod {module} {{ {source} }}'
            subprocess.run(['rustc', '--test', '-', '-o', binary], input=source, text=True, check=True)
            output = subprocess.check_output([binary, '--ignored', '--exact', NATIVE_CASE,
                                              '--show-output', '--color=never'], text=True)
            self.assertIn(f'test {NATIVE_CASE} ... ok', output)
            with self.assertRaisesRegex(ValueError, 'captured section'):
                verify_receipts(output, True)

    def test_native_requires_rollback_and_join_in_order(self):
        for old, replacement in [(START, ''), (RETRY, ''), (START, RETRY), (RETRY, RETRY + '\n' + RETRY),
                                 ('1 -> 2', '1 -> 1'), ('3 -> 4', '2 -> 4'), ('3 -> 4', '4 -> 3'),
                                 ('both original results and leases recovered', 'done')]:
            with self.subTest(old=old, replacement=replacement), self.assertRaises(ValueError):
                verify_receipts(report(True).replace(old, replacement), True)

    def test_mailbox_requires_distinct_case_receipts(self):
        first, second = sorted(MAILBOX_CASES)[:2]
        receipt = 'mailbox PID denials 3 -> 4'
        for old, replacement in [(receipt, ''), (receipt, receipt + '\n' + receipt),
                                 ('3 -> 4', '1 -> 2'), ('3 -> 4', '3 -> 3'), ('3 -> 4', '4 -> 3'),
                                 (second + ' stdout', first + ' stdout'), ('0 filtered', '1 filtered')]:
            with self.subTest(old=old, replacement=replacement), self.assertRaises(ValueError):
                verify_receipts(report(False).replace(old, replacement), False)

    def test_complete_success_list_and_summary_are_required(self):
        for native in (True, False):
            output = report(native)
            name = NATIVE_CASE if native else min(MAILBOX_CASES)
            for bad in (output.replace('running ', 'running 99'), output + 'trailing output',
                        output.replace('0 ignored', '1 ignored'), output.replace('... ok', '... ignored', 1),
                        output.replace('    ' + name, '    other'), output + output,
                        output.rsplit('successes:', 1)[0]):
                with self.subTest(native=native), self.assertRaises(ValueError):
                    verify_receipts(bad, native)


if __name__ == '__main__':
    unittest.main()
