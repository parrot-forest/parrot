# SPDX-License-Identifier: AGPL-3.0-only
"""Exercise both MQTT CI entry points with controlled Cargo receipts."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "check_mqtt_bridge.sh"
BRIDGE = (
    "qos0_reaches_a_real_thread_actor_with_all_twenty_distinct_payloads",
    "qos1_ack_waits_for_business_commit_and_broker_acceptance_of_wire_receipt",
    "offline_wal_reopens_and_conflicting_submission_identity_is_not_acknowledged",
    "stale_connection_completion_cannot_ack_a_new_packet_reusing_the_same_id",
    "malformed_and_unauthorized_input_fails_closed_without_ack_or_side_effects",
    "dropped_owner_and_cancelled_drain_keep_durable_cleanup_owned",
    "configuration_is_secure_by_default_and_persistent_binding_rejects_route_reuse",
    "overload_disconnects_without_ack_and_redelivery_keeps_one_business_effect",
    "missing_broker_never_reports_readiness_and_close_releases_the_owner",
    "drain_after_reopen_waits_for_preexisting_wal_without_new_mqtt_publications",
)
BROKER = ("real_mosquitto_mtls_acl_and_bridge_reopen_preserve_business_commit",)


class MqttGate(unittest.TestCase):
    def check_gate(self, expected, names, *, filtered=0, status=0):
        with tempfile.TemporaryDirectory() as directory:
            cargo = Path(directory) / "cargo"
            cargo.write_text('#!/bin/sh\nprintf "%s\\n" "$RECEIPT"\nexit "$STATUS"\n')
            cargo.chmod(0o755)
            receipt = f"running {len(names)} tests\nsuccesses:\n"
            receipt += "".join(f"    {n}\n" for n in names)
            receipt += (f"test result: ok. {len(names)} passed; 0 failed; 0 ignored; "
                        f"0 measured; {filtered} filtered out; finished in 0.10s\n")
            env = dict(os.environ, PATH=directory + os.pathsep + os.environ["PATH"],
                       PARROT_MOSQUITTO_BIN=str(cargo), RECEIPT=receipt, STATUS=str(status))
            args = ["bash", str(SCRIPT)]
            if expected == BROKER:
                args.append("--broker")
            return subprocess.run(args, capture_output=True, text=True, env=env, timeout=15)

    def test_valid_complete_receipts(self):
        for suite in (BRIDGE, BROKER):
            result = self.check_gate(suite, suite)
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_wrong_or_incomplete_selection(self):
        for suite in (BRIDGE, BROKER):
            for names in dict.fromkeys(((), suite[:-1], suite[:-1] + ("unrelated_test",))):
                with self.subTest(suite=suite[0], names=names):
                    self.assertNotEqual(self.check_gate(suite, names).returncode, 0)

    def test_filtered_suite(self):
        for suite in (BRIDGE, BROKER):
            with self.subTest(suite=suite[0]):
                self.assertNotEqual(self.check_gate(suite, suite, filtered=1).returncode, 0)

    def test_success_text_cannot_mask_cargo_failure(self):
        for suite in (BRIDGE, BROKER):
            self.assertEqual(self.check_gate(suite, suite, status=101).returncode, 101)


if __name__ == "__main__":
    unittest.main()
