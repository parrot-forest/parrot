#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
# Run with PostgreSQL server and client utilities on PATH. No shared database.
set -euo pipefail
cd "$(dirname "$0")/.."
base="$(mktemp -d /tmp/parrot-gate.XXXXXXXX)"
export PGHOST="$base" PGPORT=5432 PGUSER=postgres PGDATABASE=postgres
unset PGSERVICE PGSERVICEFILE PGHOSTADDR PGOPTIONS
data="$base/pg"
cleanup() {
    if test -s "$data/postmaster.pid"; then
        pg_ctl -D "$data" -m fast -w stop >/dev/null || return 1
    fi
    rm -rf -- "$base"
}
trap cleanup EXIT
initdb -U postgres -D "$data" --no-locale -E UTF8 -A trust >/dev/null
start_cluster() {
    pg_ctl -D "$data" -o "-k $base -h '' -c fsync=on -c synchronous_commit=on" -l "$base/log" -w start >/dev/null
}
start_cluster
sql() {
    psql -X -qAt -v ON_ERROR_STOP=1 -v VERBOSITY=verbose "$@"
}
check() {
    local result
    result="$(sql -c "$1")"
    if [[ "$result" != "$2" ]]; then
        printf 'wanted %s, got %s\n' "$2" "$result" >&2
        exit 1
    fi
}
reject() {
    if sql -c "$1" >"$base/result" 2>"$base/err"; then
        printf 'unexpected admission\n' >&2
        exit 1
    fi
    if ! grep -q "ERROR:  $2:" "$base/err"; then
        cat "$base/err" >&2
        exit 1
    fi
}
sql -c 'SHOW server_version'
for migration in deploy/postgres-shards/00{1,2,3}_*.sql; do
    sql -f "$migration"
done
old="00000000-0000-4000-8000-000000000001"
new="00000000-0000-4000-8000-000000000002"
scope="'tenant','app','family','key'"
source="'src','bucket-a','$old'"
target="'dst','bucket-b','$new'"
src_guard="SELECT parrot_shard.require_route($scope,2,1,$source)"
dst_guard="SELECT parrot_shard.require_route($scope,5,2,$target)"
observe="SELECT * FROM parrot_shard.observe_route($scope)"
check "$observe" ""
check "SELECT parrot_shard.install('src','bucket-a',42,'n1','$old')" "$old"
check "SELECT parrot_shard.install('dst','bucket-b',1,'n2','$new')" "$new"
check "SELECT parrot_shard.create_route($scope,1,'src','bucket-a')" 1
check "$observe" "1|1|src|bucket-a|sealed|0"
reject "SELECT parrot_shard.create_route($scope,1,'src','bucket-a')" 23505
reject "$src_guard" 55000
reject "SELECT parrot_shard.activate_route($scope,1,1,$target,0)" 55000
check "SELECT parrot_shard.activate_route($scope,1,1,$source,0)" 2
check "$src_guard" ""
reject "SELECT parrot_shard.require_route('other','app','family','key',2,1,$source)" 55000
reject "SELECT parrot_shard.require_route($scope,2,1,'src','bucket-a','$new')" 55000
reject "SELECT parrot_shard.require_route($scope,2,1,$target)" 55000
sql -c 'CREATE ROLE app_reader; GRANT USAGE ON SCHEMA parrot_shard TO app_reader'
reject "SET ROLE app_reader; $src_guard" 42501
reject "SET ROLE app_reader; $observe" 42501
reject "SET ROLE app_reader; UPDATE parrot_shard.routing_gate SET phase='active'" 42501
printf 'PASS initialization, scope, group, ticket and role isolation\n'

# Hold an authorized transaction open via stdin until the contender times out.
mkfifo "$base/in"
sql <"$base/in" >"$base/out" &
writer=$!
exec 3>"$base/in"
printf 'BEGIN;\n%s;\n\\echo locked\n' "$src_guard" >&3
for ((i=0;i<500;i++)); do
    if grep -q locked "$base/out"; then break; fi
    sleep 0.01
done
grep -q locked "$base/out"
freeze="SELECT parrot_shard.freeze_route($scope,2)"
reject "SET lock_timeout='100ms'; $freeze" 55P03
reject "SET lock_timeout='100ms'; SELECT parrot_shard.install('src','bucket-a',43,'n2','$new')" 55P03
printf 'COMMIT;\n' >&3
exec 3>&-
wait "$writer"
check "BEGIN; $freeze; ROLLBACK" 3
check "$src_guard" ""
check "$freeze" 3
check "$observe" "3|1|src|bucket-a|frozen|0"
reject "$freeze" 55000
reject "$src_guard" 55000
reject "SELECT parrot_shard.activate_route($scope,3,2,$target,0)" 55000
printf 'PASS business lock, rollback, freeze and stale version\n'

check "SELECT parrot_shard.seal_route($scope,3,18)" 4
reject "SELECT parrot_shard.activate_route($scope,4,2,$target,17)" 55000
reject "SELECT parrot_shard.activate_route($scope,4,2,'dst','bucket-b','$old',18)" 55000
check "$observe" "4|1|src|bucket-a|sealed|18"
check "SELECT parrot_shard.activate_route($scope,4,2,$target,18)" 5
check "$dst_guard" ""
check "SELECT parrot_shard.require_current($source)" ""
reject "$src_guard" 55000
reject "SELECT parrot_shard.require_route($scope,5,2,$source)" 55000
printf 'PASS cutover, old ticket still locally valid, old route denied\n'
pg_ctl -D "$data" -m immediate -w stop >/dev/null
start_cluster
check "$observe" "5|2|dst|bucket-b|active|18"
check "$dst_guard" ""
reject "$src_guard" 55000
check "SELECT parrot_shard.freeze_route($scope,5)" 6
reject "SELECT parrot_shard.seal_route($scope,6,17)" 55000
check "SELECT parrot_shard.seal_route($scope,6,21)" 7
reject "SELECT parrot_shard.activate_route($scope,7,1,$source,21)" 55000
check "SELECT parrot_shard.activate_route($scope,7,3,$source,21)" 8
reject "$dst_guard" 55000
reject "$src_guard" 55000
check "SELECT parrot_shard.require_route($scope,8,3,$source)" ""
check "$observe" "8|3|src|bucket-a|active|21"
printf 'PASS crash recovery, durable watermark and reverse migration\n'
