"""Audit the frozen Linux resident/PostgreSQL run from offline evidence."""
import argparse
from datetime import datetime
import hashlib
import json
import math
from pathlib import Path
import re
import statistics
import sys


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def unique(items):
    result = dict(items)
    require(len(items) == len(result), "duplicate JSON field")
    return result


def decode(raw):
    row = json.loads(raw, object_pairs_hook=unique)
    require(isinstance(row, dict), "expected a JSON object")
    return row


def natural(n, minimum=0):
    require(type(n) is int and n >= minimum, f"invalid counter {n!r}")
    return n


def batches(n):
    require(natural(n, 100) % 100 == 0, "partial resident batch")
    return n


def seconds(n):
    require(type(n) in (int, float) and math.isfinite(n) and n > 0, "invalid elapsed time")
    return n


def timestamp(value):
    require(value.endswith("Z"), "expected UTC timestamp")
    # Docker publishes nanoseconds. Python 3.9 accepts six fractional digits.
    return datetime.fromisoformat(re.sub(r"(\.\d{6})\d+Z$", r"\1Z", value)[:-1])


def transaction(row, mode, committed):
    code = 101 if mode == "terminate" else 0
    require(row["mode"] == mode and natural(row["client_exit"]) == code
            and natural(row["complete"]) == committed, f"{mode} transaction mismatch")
    return natural(row["elapsed_ms"], 500 if mode == "delay" else 1)


def samples(rows, interval):
    rss, overlaps, delays = [], [], []
    last_time, runs = 0, 0
    for i, row in enumerate(rows, 1):
        require(natural(row["fault_cycles"]) == i, f"missing or repeated cycle {i}")
        elapsed = seconds(row["elapsed_s"])
        current = batches(row["runs"])
        overlap = batches(row["runs_during_cycle"])
        delay = batches(row["runs_during_database_delay"])
        # The fixture and PostgreSQL windows are disjoint in timed_faults().
        require(overlap + delay <= current - runs, f"invalid overlap at cycle {i}")
        delayed, interrupted, recovered = row["database_results"]
        ms = (transaction(delayed, "delay", 2*i)
              + transaction(interrupted, "terminate", 2*i)
              + transaction(recovered, "baseline", 2*i+1))
        # Three rounded query durations and two rounded cycle timestamps.
        require(elapsed - last_time + 0.003 >= (interval if i > 1 else 0) + ms / 1000,
                f"invalid interval at cycle {i}")
        rss.append(natural(row["rss_kib"], 1))
        overlaps.append(overlap)
        delays.append(delay)
        last_time, runs = elapsed, current
    require(rss, "missing samples")
    window = max(1, len(rss) // 4)
    delta = statistics.median(rss[-window:]) - statistics.median(rss[:window])
    return dict(elapsed_s=last_time, runs=runs, fault_cycles=len(rss),
                rss_min_kib=min(rss), rss_max_kib=max(rss), rss_delta_kib=delta,
                runs_during_cycles=sum(overlaps), min_runs_during_cycle=min(overlaps),
                database_delay=True, database_cycles=len(delays),
                runs_during_database_delay=sum(delays),
                min_runs_during_database_delay=min(delays), production_gate=False)


def audit(start, inspect, log):
    run = start["long_run"]
    state = inspect["State"]
    require(inspect["Id"] == run["container"] and state["StartedAt"] == run["started_utc"],
            "wrong container or start time")
    require(natural(inspect["RestartCount"]) == 0 and state["Error"] == ""
            and all(state[k] is False for k in ("OOMKilled", "Paused", "Restarting", "Dead")),
            "container restarted or unhealthy")
    running = state["Running"] is True
    require(state["Running"] is running and state["Status"] == ("running" if running else "exited")
            and natural(state["ExitCode"]) == 0, "unexpected container status")
    header, initial, *rows = map(decode, log.splitlines())
    settings = header.pop("settings")
    require(header == start["manifest"] and header["commit"] == start["candidate"],
            "wrong source revision or prepared inputs")
    duration, interval, limit = (natural(settings[k], 1)
                                 for k in ("seconds", "interval", "max_growth_kib"))
    require(duration >= 86400 and interval <= 60 and limit <= 16384
            and run["settings"] == dict(seconds=duration, interval=interval, max_growth_kib=limit)
            and settings["postgres"] is True and settings["prepared"], "wrong run settings")
    # Original receipts pinned the numeric version. New receipts also pin
    # the distribution string. Check both when both are present.
    environment = start.get("environment", {})
    require(isinstance(environment, dict) and ("postgres" in start or "postgres" in environment),
            "missing PostgreSQL version")
    version = initial["postgres"]
    require(isinstance(version, str) and version.strip()
            and ("postgres" not in start or version.split()[0] == start["postgres"])
            and ("postgres" not in environment or version == environment["postgres"]),
            "PostgreSQL version mismatch")
    transaction(initial["baseline"], "baseline", 1)
    pinned = [run[key] for key in ("sample", "initial_sample") if key in run]
    require(rows and pinned and all(rows[0] == sample for sample in pinned),
            "first cycle differs from start receipt")
    final = None if running else rows.pop()
    expected = samples(rows, interval)
    require(expected["rss_delta_kib"] <= limit, "resident memory growth exceeded limit")
    if final is not None:
        wall = (timestamp(state["FinishedAt"]) - timestamp(state["StartedAt"])).total_seconds()
        elapsed = seconds(final["elapsed_s"])
        require(len(rows) >= 3 and duration <= elapsed <= wall + 0.001, "invalid run duration")
        # The runner emits one additional batch after each sample and can
        # continue sampling the resident until the next cycle would be due.
        tail = elapsed - expected["elapsed_s"]
        extra = batches(final["runs"]) - expected["runs"]
        require(0 <= tail <= interval + 16 and 100 <= extra <= 100 * (1 + int((tail + .001) * 10)),
                "impossible final batch count or missing trailing cycles")
        expected.update(elapsed_s=elapsed, runs=final["runs"])
        require(final.keys() == expected.keys() and all(
            type(final[k]) is type(v) and final[k] == v for k, v in expected.items()),
            "summary disagrees with raw samples")
    return dict(passed=True if final else None, status=state["Status"],
                candidate=start["candidate"], container=inspect["Id"],
                log_sha256=hashlib.sha256(log).hexdigest(), summary=expected)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("start", type=Path, help="pinned launch receipt")
    parser.add_argument("inspect", type=Path, help="Docker Id, RestartCount and State as one object")
    parser.add_argument("log", type=Path, help="unmodified docker logs (NDJSON)")
    args = parser.parse_args()
    try:
        report = audit(decode(args.start.read_bytes()), decode(args.inspect.read_bytes()),
                       args.log.read_bytes())
    except (OSError, KeyError, TypeError, ValueError, AttributeError, IndexError, OverflowError) as exc:
        print(f"invalid soak evidence: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2))
    return 0 if report["passed"] else 2


if __name__ == "__main__":
    sys.exit(main())
