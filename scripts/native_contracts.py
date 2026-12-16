# SPDX-License-Identifier: AGPL-3.0-only
"""Shared exact case inventory for the two Linux native runtime gates."""
import re

CASES = {
    'native_finalizer_keeps_cold_worker_timers_live',
    'native_finalizer_keeps_cold_block_on_caller_live',
    'native_finalizer_keeps_current_thread_timers_live',
    'native_finalizer_keeps_blocking_oneshot_live',
    'native_finalizer_keeps_blocking_bounded_receive_live',
    'native_finalizer_keeps_blocking_unbounded_receive_live',
    'native_finalizer_keeps_blocking_bounded_send_live',
    'native_finalizer_keeps_shutdown_timeout_live',
    'native_finalizer_keeps_cold_trace_current_live',
    'native_finalizer_keeps_cold_trace_sync_live',
    'native_finalizer_keeps_cold_trace_clear_live',
    'native_finalizer_keeps_cold_trace_poll_live',
    'native_finalizer_keeps_cold_trace_poll_clear_live',
    'native_finalizer_keeps_cold_trace_capture_live',
    'native_finalizer_keeps_cold_trace_drop_live',
    'native_finalizer_keeps_cold_trace_unwind_live',
}


def verify_loader(output):
    marker = 'external loader verified both drains, replies, quarantines and finalizers'
    lines = [s for s in output.splitlines() if s]
    if (lines[:-1] != ['running 1 test', 'test external_loader_roundtrip ... ok', 'successes:',
                       '---- external_loader_roundtrip stdout ----', marker,
                       'successes:', '    external_loader_roundtrip']
            or not re.fullmatch(r'test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured; '
                                r'0 filtered out; finished in \d+(?:\.\d+)?s', lines[-1])):
        raise RuntimeError('missing or inconsistent external loader receipt')


def verify_native(output):
    lines = output.strip().splitlines()
    passed = re.findall(r'^test (\S+) \.\.\. ok$', output, re.M)
    count = len(CASES)
    if (set(passed) != CASES or len(passed) != count or
            [line for line in lines if line.startswith('running ')] != [f'running {count} tests'] or
            [line for line in lines if line.startswith('test result:')] != lines[-1:] or
            not lines[-1].startswith(f'test result: ok. {count} passed; 0 failed; 0 ignored; '
                                     '0 measured; 0 filtered out;')):
        raise RuntimeError('all named native contracts must execute exactly once and pass')
