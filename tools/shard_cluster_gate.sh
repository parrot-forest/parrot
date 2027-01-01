#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# One private PostgreSQL cluster, one clean database per process scenario.
set -euo pipefail
cd "$(dirname "$0")/.."
root="$(mktemp -d /tmp/parrot-cluster.XXXXXXXX)"
export PGHOST="$root" PGPORT=5432 PGUSER=postgres PGDATABASE=postgres
unset PGHOSTADDR PGOPTIONS PGSERVICE PGSERVICEFILE
data="$root/pg"
cleanup() {
    if [[ -s "$data/postmaster.pid" ]]; then
        pg_ctl -D "$data" -m fast -w stop >/dev/null || return 1
    fi
    rm -rf -- "$root"
}
trap cleanup EXIT
initdb -D "$data" -U postgres --no-locale -E UTF8 --auth-local=trust --auth-host=reject >/dev/null
pg_ctl -D "$data" -o "-k $root -h '' -c fsync=on -c synchronous_commit=on" -l "$root/log" -w start >/dev/null
createdb shard_template
for file in deploy/postgres-shards/[0-9][0-9][0-9]_*.sql crates/parrot-node/tests/shard_router/credit.sql; do
    psql -d shard_template -Xq -v ON_ERROR_STOP=1 -f "$file"
done
cases=(
    postgres::shared_partition_fences_delayed_member_after_takeover
    postgres::receiver_orders_inflight_effects_and_rejects_a_surviving_actor_after_takeover
    postgres::normal_route_recovers_state_on_owner_loss_and_rejoin
    competition::contenders_consume_one_generation_and_keep_the_winner_until_it_fails
    competition::contenders_create_one_owner_for_an_unassigned_key
    partition::split_and_heal_with_the_old_actor_still_running
    partition::recover_after_partition_successor_dies_before_release
    swim_partition::reported_death_moves_a_shard_and_fences_the_living_holder
    directory_failover::recover_inflight_takeover_through_a_new_directory_majority
)
for i in "${!cases[@]}"; do
    case_name="${cases[$i]}"
    createdb -T shard_template "scenario_$i"
    endpoint="localhost:5432/scenario_$i?host=${root//\//%2F}"
    export PARROT_TEST_PG_ADMIN="postgresql://postgres@$endpoint"
    export PARROT_TEST_PG_HOST="postgresql://shard_host@$endpoint"
    export PARROT_TEST_PG_BUSINESS="postgresql://shard_business_user@$endpoint"
    cargo test --locked -p parrot-node --features postgres --test shard_router \
        -- --ignored --exact "$case_name" --nocapture 2>&1 | tee "$root/result"
    grep -Fxq "test $case_name ... ok" "$root/result"
    grep -q "^test result: ok. 1 passed; 0 failed; 0 ignored" "$root/result"
done
