#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
set -euo pipefail
cd "$(dirname "$0")/.."
report=(--show-output --format=pretty --color=never)
case "${1:-}" in
  "")
    cargo test --locked -p parrot-actor --test test_mqtt_bridge -- "${report[@]}" |
      python3 scripts/require_libtest_cases.py --unfiltered \
        qos0_reaches_a_real_thread_actor_with_all_twenty_distinct_payloads \
        qos1_ack_waits_for_business_commit_and_broker_acceptance_of_wire_receipt \
        offline_wal_reopens_and_conflicting_submission_identity_is_not_acknowledged \
        stale_connection_completion_cannot_ack_a_new_packet_reusing_the_same_id \
        malformed_and_unauthorized_input_fails_closed_without_ack_or_side_effects \
        dropped_owner_and_cancelled_drain_keep_durable_cleanup_owned \
        configuration_is_secure_by_default_and_persistent_binding_rejects_route_reuse \
        overload_disconnects_without_ack_and_redelivery_keeps_one_business_effect \
        missing_broker_never_reports_readiness_and_close_releases_the_owner \
        drain_after_reopen_waits_for_preexisting_wal_without_new_mqtt_publications
    ;;
  --broker)
    command -v "${PARROT_MOSQUITTO_BIN:-mosquitto}" >/dev/null || { echo "Mosquitto executable is required for the broker gate" >&2; exit 1; }
    cargo test --locked -p parrot-remote --test mqtt_mosquitto -- --include-ignored "${report[@]}" |
      python3 scripts/require_libtest_cases.py --unfiltered \
        real_mosquitto_mtls_acl_and_bridge_reopen_preserve_business_commit
    ;;
  *) echo "usage: $0 [--broker]" >&2; exit 2 ;;
esac
