# SPDX-License-Identifier: AGPL-3.0-only
"""Keep the real protobuf performance gate strict at its numeric boundary."""
from contextlib import nullcontext
from types import SimpleNamespace

import pytest

import run_ray_proto_batch as bench


@pytest.mark.parametrize("output", [
    '{"replies": 1000, "elapsed_ns": NaN}',
    '{"replies": 1000, "elapsed_ns": true}',
    '{"replies": 1000.0, "elapsed_ns": 1}',
    '{"replies": 999, "elapsed_ns": 1}',
    '{"replies": 1000, "elapsed_ns": 0}',
])
def test_wire_rejects_invalid_driver_receipt(monkeypatch, output):
    monkeypatch.setattr(bench.subprocess, 'run', lambda *a, **kw: SimpleNamespace(stdout=output))
    with pytest.raises(ValueError, match='invalid coordinator receipt'):
        bench.wire_batch('driver', 1, 10000)


@pytest.mark.parametrize(('nanoseconds', 'passes'), [
    ([110, 110, 114, 115, 128, 130], True),
    ([110, 110, 114, 116, 128, 130], False),
    ([115] * 6, False),
])
def test_gate_checks_exact_median_of_six_pairs(monkeypatch, tmp_path, nanoseconds, passes):
    times = iter(nanoseconds)
    actor = SimpleNamespace(__ray_ready__=None)
    monkeypatch.setattr(bench, 'owned_ray_cluster', lambda *a, **kw: nullcontext())
    monkeypatch.setattr(bench, 'running_gateway', lambda *a: nullcontext(1234))
    monkeypatch.setattr(bench.ray, 'get_runtime_context', lambda: SimpleNamespace(gcs_address='local'))
    monkeypatch.setattr(bench.Direct, 'remote', lambda: actor)
    monkeypatch.setattr(bench, '_kill_and_confirm', lambda *a: None)
    monkeypatch.setattr(bench, 'wire_batch', lambda *a: next(times))
    monkeypatch.setattr(bench, 'pure_batch', lambda *a: 100)
    if passes:
        bench.measure(None, tmp_path, False)
    else:
        with pytest.raises(RuntimeError, match='15% limit'):
            bench.measure(None, tmp_path, False)
