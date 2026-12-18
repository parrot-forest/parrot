# SPDX-License-Identifier: AGPL-3.0-only
from copy import deepcopy
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import check_r5_release_gates as gate
from scheme_inventory import REQUIRED


def digest(text):
    return gate.sha(text.encode())


def record(**extra):
    return dict(command="test", log_sha256=digest("log"), exit_code=0, passed=True, **extra)


def participants():
    return [dict(id=str(i), first_use=True, independent=True, language="zh",
                 started_at="2026-12-18T00:00:00Z", ended_at="2026-12-18T00:11:00Z",
                 compile_seconds=50, download_seconds=10, net_seconds=600,
                 completed=True, exit_code=0, output="2\n5\n", blocking_reason="none",
                 log_sha256=digest(str(i))) for i in range(5)]


def matrix():
    archives = {f"{name}-{version}.crate": digest(name) for name, version in gate.R5_PACKAGES.items()}
    fixtures = gate.consumer_inputs()
    candidate = dict(parrot="a"*40, scheme="b"*40, archives=archives,
                     release_lock=digest("release"), vm_lock=digest("vm"), bridge_lock=digest("bridge"))
    result = dict(api=[], scheme=[], candidate=candidate)
    for platform in gate.PLATFORMS:
        for profile in gate.PROFILES:
            for runtime in ("project", "standard"):
                rows = []
                for phase in (*gate.PHASES, *gate.SWITCHES):
                    old = phase in ("published", "rollback")
                    cases = [("", 1), ("", 18), ("remote", 2), ("remote-protobuf", 3)]
                    if phase in gate.SWITCHES:
                        cases = [(gate.SWITCHES[phase], 18)]
                    for feature, size in cases:
                        wire = size != 18
                        manifest, sources = fixtures[wire]
                        names = list(gate.legacy.CASES.values())[:size] if wire else gate.legacy.ACTOR_TESTS.copy()
                        deps = ["parrot-api", "parrot-flume", "parrot-api-derive"]
                        if not wire:
                            deps.extend(["parrot-actor", "parrot-config"])
                        rows.append(dict(phase=phase, feature=feature, tests=names, tokio="1.54.2",
                                         runtime=runtime, release=profile == "release", manifest=manifest,
                                         sources=sources.copy(), lock=digest(str(old)),
                                         command=gate.legacy.test_command(feature, profile == "release"),
                                         archives={k: digest(("old" if old else "") + k) for k in deps}))
                result["api"].append(record(platform=platform, profile=profile, runtime=runtime, records=rows,
                                            commit=candidate["parrot"], archives=archives,
                                            release_lock=candidate["release_lock"]))
            for variant in ("legacy", "default"):
                actor = ["actor-macros"]
                if variant == "legacy":
                    actor.append("parrot_envelope_legacy")
                binaries = [dict(binary=f"exe{i}", sha256=digest(str(i)), tests=REQUIRED[i::16])
                            for i in range(16)]
                result["scheme"].append(record(source=candidate["parrot"], vm=candidate["scheme"],
                                               bridge_lock=candidate["bridge_lock"], vm_lock=candidate["vm_lock"],
                                               profile=profile, features=variant, actor=actor, platform=platform,
                                               results=binaries))
    return result


class GateTests(unittest.TestCase):
    def test_all_complete_four_fast(self):
        users = participants()
        users[-1].update(net_seconds=610, compile_seconds=40)
        gate.validate_first_use(dict(participants=users))
        users[0].update(net_seconds=610, compile_seconds=40)
        with self.assertRaises(ValueError):
            gate.validate_first_use(dict(participants=users))

    def test_missing_or_invalid_sessions(self):
        with self.assertRaises(ValueError):
            gate.validate_first_use(dict(participants=participants()[:-1]))
        for change in (dict(id="1"), dict(log_sha256=digest("2")), dict(first_use=False),
                       dict(independent=False), dict(exit_code=False), dict(net_seconds=1),
                       dict(compile_seconds=-1), dict(net_seconds=float("nan")), dict(output="5\n")):
            users = participants()
            users[0].update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                gate.validate_first_use(dict(participants=users))

    def test_dual_platform_inventory(self):
        report = matrix()
        report["scheme"][0]["command"] = ["cargo", "test"]
        gate.validate_matrix(report)
        report["scheme"][0]["command"] = []
        with self.assertRaises(ValueError):
            gate.validate_matrix(report)

    def test_missing_or_repeated_cells(self):
        for name in ("api", "scheme"):
            report = matrix()
            report[name][-1] = report[name][0]
            with self.assertRaises(ValueError):
                gate.validate_matrix(report)
            report[name] = []
            with self.assertRaises(ValueError):
                gate.validate_matrix(report)

    def test_wrong_platform_commit_or_features(self):
        for field, value in (("platform", "Linux macOS"), ("ignored", 1), ("exit_code", False),
                             ("source", "b"*40), ("actor", []), ("bridge_lock", digest("other"))):
            report = matrix()
            report["scheme"][0][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                gate.validate_matrix(report)

    def test_preserving_totals_is_insufficient(self):
        report = matrix()
        report["scheme"][0]["results"][0]["tests"][0] = REQUIRED[1]
        with self.assertRaises(ValueError):
            gate.validate_matrix(report)
        report = matrix()
        rows = report["api"][0]["records"]
        rows[0] = deepcopy(rows[4])
        with self.assertRaises(ValueError):
            gate.validate_matrix(report)

    def test_wrong_archive_or_source(self):
        for change in (dict(archives={"pkg": digest("untrusted")}), dict(sources={"user": digest("drift")})):
            report = matrix()
            report["api"][0]["records"][4].update(change)
            with self.assertRaises(ValueError):
                gate.validate_matrix(report)

    def test_rollback_requires_successful_coexistence(self):
        rows = [dict(platform=name, candidate={}, old_lock=digest("old"), current_lock=digest("new"),
                     restored_lock=digest("old"), consumer_before=digest("src"), consumer_after=digest("src"),
                     results=[770, 771, 770], checks={k:record() for k in gate.ROLLBACK})
                for name in gate.PLATFORMS]
        report = dict(candidate={}, platforms=rows)
        gate.validate_rollback(report)
        checks = rows[0]["checks"]
        checks["mixed_macro_rejected"] = checks.pop("macro_and_derive_coexist")
        with self.assertRaises(ValueError):
            gate.validate_rollback(report)

    def test_hashes_must_match_package_names_and_features(self):
        report = matrix()
        cell = report["api"][0]
        candidate = report["candidate"]
        actors = {row["phase"]: row for row in cell["records"] if "parrot-actor" in row["archives"]}
        for phase in ("upgrade", *gate.SWITCHES):
            row = actors[phase]
            deps = row["archives"]
            deps["parrot-actor"], deps["parrot-api"] = deps["parrot-api"], deps["parrot-actor"]
            with self.subTest(phase=phase), self.assertRaisesRegex(ValueError, "包名"):
                gate.validate_api_cell(cell, candidate)
            deps["parrot-actor"], deps["parrot-api"] = deps["parrot-api"], deps["parrot-actor"]
        for phase, feature, field, value in (
                ("macros", gate.SWITCHES["macros"], "lock", digest("other")),
                ("unified", gate.SWITCHES["unified"], "command", ["cargo", "test"]),
                ("upgrade", "remote", "tokio", "1.0.0"),
                ("published", "remote-protobuf", "sources", {"other": digest("other")})):
            changed = deepcopy(cell)
            row, = [r for r in changed["records"] if r["phase"] == phase and r["feature"] == feature]
            row[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                gate.validate_api_cell(changed, candidate)

    def test_consistent_but_wrong_inventory(self):
        report = matrix()
        cell = report["api"][0]
        for row in cell["records"]:
            if len(row["tests"]) == 18:
                row["tests"][0] = "substitute"
        with self.assertRaisesRegex(ValueError, "测试名"):
            gate.validate_api_cell(cell, report["candidate"])
        archives = report["candidate"]["archives"]
        archives["other-0.1.0.crate"] = archives.pop("parrot-config-0.1.0.crate")
        with self.assertRaisesRegex(ValueError, "发行包"):
            gate.archive_inventory(archives)

    def test_transitive_dependencies(self):
        tasks = {k: dict(status="已验证", dependencies=[]) for k in gate.R5_TASKS | gate.RELEASE_DEPS}
        tasks["T26-03"]["dependencies"] = ["T26-02"]
        self.assertEqual(gate.pending_tasks(tasks), ["T26-02"])
        self.assertEqual(len(gate.R5_STEPS), 87)

    def test_no_task_level_fallback_or_digest_drift(self):
        with tempfile.TemporaryDirectory() as tmp:
            data = json.dumps(dict(id="proof", passed=True, verified_steps=["T33-04.01"]))
            path = Path(tmp) / "proof.json"
            path.write_text(data)
            batches = {"proof":dict(repository="main", report=path.name, sha256=digest(data), passed=True)}
            step = dict(id="T33-04.01", evidence_id="proof")
            gate.read_report(Path(tmp), step, batches)
            path.write_text(data + " ")
            with self.assertRaises(ValueError):
                gate.read_report(Path(tmp), step, batches)
            with self.assertRaises(ValueError):
                gate.read_report(Path(tmp), dict(step, evidence_id=None), batches)


if __name__ == "__main__":
    unittest.main()
