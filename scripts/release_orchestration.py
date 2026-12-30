# SPDX-License-Identifier: AGPL-3.0-only
"""Exercise the external orchestration fixtures against the staged archives."""

import json
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import tomllib

from orchestration_scenarios import POSTGRES_SCENARIOS, run as run_scenario, verify_scenarios
from release_registry import CRATES_IO, digest, is_local_release_member


CASES = {
    "scheme-rust": "outer_timeout_does_not_reissue_scheme_call",
    "actor": "real_actor_checkpoint_and_task_share_trace_and_retry_without_business_fields",
    "mcp": "restart_queries_status_then_replays_offline",
    "fsm": "temporal_actor_lost_receipt_never_refires_during_lookup",
    "fsm-process": "decision_recovers_lost_receipt_without_reexecuting_after_target_exit",
    "durable-service": "order_survives_lost_ack_and_process_restart",
}

# These entry points run only under their independent controllers.
CONTROLLER_TESTS = {
    "scheme-rust": {"durable::federation::live::mtls::promotion::worker"},
}


def registry_manifest(text, versions):
    data = tomllib.loads(text)
    if data.get("workspace") != {} or data.keys() - {
        "package", "workspace", "dependencies", "dev-dependencies", "bin", "features", "test"
    }:
        raise ValueError("unexpected fixture manifest layout")
    targets = data.get("test", [])
    if not isinstance(targets, list):
        raise ValueError("invalid fixture test targets")
    for target in targets:
        if not isinstance(target, dict) or set(target) - {"path"} != {"name", "required-features"}:
            raise ValueError("unexpected fixture test layout")
        name, features = target["name"], target["required-features"]
        if (not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z0-9_-]+", name)
                or ("path" in target and target["path"] != f"tests/{name}.rs")
                or not isinstance(features, list) or not features
                or not all(isinstance(f, str) and f in data.get("features", {}) for f in features)):
            raise ValueError("unexpected fixture test path or feature")
    required = set()
    for section in ("dependencies", "dev-dependencies"):
        for alias, dep in data.get(section, {}).items():
            if not isinstance(dep, dict) or "path" not in dep:
                continue
            name = dep.get("package", alias)
            path = dep.pop("path")
            if name not in versions or not path.startswith("../../"):
                raise ValueError(f"{alias}: dependency is not a release member")
            required.add(name)
            # Keep any original version constraint. The registry contains only
            # the candidate version, so an incompatible constraint must fail.
            if "version" in dep:
                text = text.replace(', path = ' + json.dumps(path), '')
            else:
                dep["version"] = "=" + versions[name]
                text = text.replace('path = ' + json.dumps(path),
                                    'version = ' + json.dumps(dep["version"]))
    if not required or tomllib.loads(text) != data:
        raise ValueError("fixture projection changed more than its dependency sources")
    return text, required


def verify_lock(lock, package, required, versions, hashes):
    selected = {}
    roots = []
    for row in tomllib.loads(lock)["package"]:
        name, version = row["name"], row["version"]
        if row.get("source") is None:
            roots.append(name)
            continue
        if row["source"] != CRATES_IO:
            raise ValueError(f"{name}: unexpected repository")
        if name in versions or is_local_release_member(name):
            filename = f"{name}-{version}.crate"
            if (name in selected or versions.get(name) != version
                    or row.get("checksum") != hashes[filename]):
                raise ValueError(f"{name}: unexpected release archive")
            selected[name] = row["checksum"]
    if roots != [package] or not required.issubset(selected):
        raise ValueError("missing candidate or unexpected local dependency")
    return selected


def test_names(output, sentinel, *, filtered=False):
    names = re.findall(r"^test ([\w:]+) \.\.\. ok$", output, re.MULTILINE)
    ignored = re.findall(r"^test ([\w:]+) \.\.\. ignored(?:, .*)?$", output, re.MULTILINE)
    summaries = re.findall(
        r"^test result: ok\. (\d+) passed; 0 failed; (\d+) ignored; 0 measured; (\d+) filtered out;",
        output, re.MULTILINE,
    )
    if (not any(n.split("::")[-1] == sentinel for n in names)
            or len(summaries) != len(re.findall(r"^test result:", output, re.MULTILINE))
            or (not filtered and any(int(n) for _, _, n in summaries))
            or sum(int(n) for n, _, _ in summaries) != len(names)
            or sum(int(n) for _, n, _ in summaries) != len(ignored)):
        raise ValueError(f"missing or incomplete fixture results for {sentinel}")
    return sorted(names), sorted(ignored)


def verify_tests(case, listing, record):
    tests = record.get("tests")
    ignored = record.get("ignored_tests")
    if (not isinstance(tests, list) or not isinstance(ignored, list)
            or not all(isinstance(name, str) for name in tests + ignored)
            or type(record.get("ignored")) is not int or record["ignored"] != len(ignored)
            or not listing.is_file() or record.get("listing") != digest(listing)):
        raise ValueError(f"{case}: missing or inconsistent test evidence")
    output = listing.read_text()
    names = re.findall(r"^([\w:]+): test$", output, re.MULTILINE)
    totals = re.findall(r"^(\d+) tests?, 0 benchmarks?$", output, re.MULTILINE)
    # Keep multiplicity: different Cargo targets can have the same test name.
    if (sum(map(int, totals)) != len(names) or sorted(names) != sorted(tests + ignored)
            or not set(ignored).issubset(CONTROLLER_TESTS.get(case, set()))
            or not any(t.split("::")[-1] == CASES[case] for t in tests)):
        raise ValueError(f"{case}: test results differ from the Cargo listing or controller policy")
    verify_scenarios(case, tests)


def postgres_record(topic, locks):
    case, *expected = POSTGRES_SCENARIOS[topic]
    transcript = locks / f"{topic}.postgres"
    if not transcript.is_file():
        raise ValueError(f"{topic}: missing PostgreSQL test output")
    tests, ignored = test_names(transcript.read_text(), expected[0].split("::")[-1], filtered=True)
    if ignored or tests != sorted(expected):
        raise ValueError(f"{topic}: incomplete PostgreSQL results")
    return dict(consumer=case, feature="postgres-contracts", tests=tests,
                lock=digest(locks / f"{case}.lock"), transcript=digest(transcript))


def verify_report(output, commit, versions, hashes, *, require_postgres=False):
    report = json.loads((output / "orchestration.json").read_text())
    records = report["records"]
    if report["commit"] != commit or records.keys() != CASES.keys():
        raise ValueError("orchestration evidence is stale or incomplete")
    for case in CASES:
        record = records[case]
        fixture = f"parrot-{case}-orchestration"
        manifest = Path(__file__).resolve().parents[1] / "integration" / fixture / "Cargo.toml"
        _, required = registry_manifest(manifest.read_text(), versions)
        lock = output / "orchestration-locks" / f"{case}.lock"
        selected = verify_lock(lock.read_text(), fixture + "-integration", required, versions, hashes)
        if record["lock"] != digest(lock) or record["archives"] != selected:
            raise ValueError(f"{case}: consumer evidence differs from release")
        verify_tests(case, lock.with_suffix(".tests"), record)
    if require_postgres or "postgres" in report:
        postgres = report.get("postgres")
        if not isinstance(postgres, dict) or postgres.keys() != POSTGRES_SCENARIOS.keys():
            raise ValueError("incomplete PostgreSQL release evidence")
        for topic in POSTGRES_SCENARIOS:
            if postgres[topic] != postgres_record(topic, output / "orchestration-locks"):
                raise ValueError(f"{topic}: inconsistent PostgreSQL release evidence")


def exercise(repo, root, commit, versions, hashes, env, output, *, database_url=None):
    fixtures = {case: Path(f"integration/parrot-{case}-orchestration") for case in CASES}
    archive = root / "consumers.tar"
    subprocess.run(["git", "archive", "--format=tar", "--output", archive, commit, "--",
                    *fixtures.values()], cwd=repo, check=True)
    with tarfile.open(archive) as source:
        source.extractall(root, filter="data")
    locks = output / "orchestration-locks"
    locks.mkdir()
    records = {}
    for case, fixture in fixtures.items():
        directory = root / fixture
        manifest = directory / "Cargo.toml"
        text, required = registry_manifest(manifest.read_text(), versions)
        manifest.write_text(text)
        lock = directory / "Cargo.lock"
        lock.unlink()
        subprocess.run(["cargo", "generate-lockfile", "--offline"], cwd=directory,
                       env=env, check=True)
        selected = verify_lock(lock.read_text(), tomllib.loads(text)["package"]["name"],
                               required, versions, hashes)
        command = ["cargo", "test", "--frozen", "--all-targets", "--no-fail-fast", "--color", "never"]
        listing = locks / f"{case}.tests"
        with listing.open("wb") as stream:
            subprocess.run([*command, "--", "--list"], cwd=directory, env=env, stdout=stream, check=True)
        result = subprocess.run(command, cwd=directory, env=env, stdout=subprocess.PIPE, text=True)
        print(result.stdout, flush=True)
        result.check_returncode()
        tests, ignored = test_names(result.stdout, CASES[case])
        shutil.copyfile(lock, locks / f"{case}.lock")
        records[case] = dict(lock=digest(lock), archives=selected, listing=digest(listing),
                             tests=tests, ignored=len(ignored), ignored_tests=ignored)
        verify_tests(case, listing, records[case])
        print(f"Verified packaged {case}: {len(tests)} passed, {len(ignored)} ignored", flush=True)
    report = dict(commit=commit, records=records)
    if database_url is not None:
        report["postgres"] = {}
        pg_env = dict(env, PARROT_ORCHESTRATION_DATABASE_URL=database_url)
        for topic, (case, *_) in POSTGRES_SCENARIOS.items():
            transcript = run_scenario(topic, staged_root=root, env=pg_env)
            if digest(root / fixtures[case] / "Cargo.lock") != records[case]["lock"]:
                raise ValueError(f"{topic}: staged consumer lock changed")
            (locks / f"{topic}.postgres").write_text(transcript)
            record = postgres_record(topic, locks)
            report["postgres"][topic] = record
            print(f"Verified packaged {topic}: {len(record['tests'])} passed", flush=True)
    return report
