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
for migration in deploy/postgres-shards/[0-9][0-9][0-9]_*.sql; do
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

partition="'managed-group','/shards/managed/partitions/0'"
activate="SELECT parrot_shard.activate_member($partition"
require="SELECT parrot_shard.require_member($partition"
retire="SELECT parrot_shard.retire_member($partition"
third="00000000-0000-4000-8000-000000000003"
reject "SET ROLE app_reader; $activate,1,'a','left','$old')" 42501
reject "SET ROLE app_reader; $retire,'left','$old')" 42501
reject "SET ROLE app_reader; $require,'left','$old')" 42501
reject "SET synchronous_commit=off; $activate,1,'a','left','$old')" 55000
check "$activate,1,'a','left','$old')" "$old"
check "$activate,1,'a','right','$new')" "$new"
check "$require,'left','$old')" ""
reject "$require,'right','$old')" 55000
reject "SELECT parrot_shard.require_current($partition,'$old')" 55000
member_scope="'managed','app','family','partition-zero'"
member_init="ROW($member_scope,1,1,$partition,'$old')::parrot_shard.route_proof"
member_v1="ROW($member_scope,2,1,$partition,'$old')::parrot_shard.route_proof"
member_v2="ROW($member_scope,2,1,$partition,'$third')::parrot_shard.route_proof"
reject "SET ROLE app_reader; SELECT parrot_shard.create_member_route($member_init,'left')" 42501
reject "SELECT parrot_shard.create_member_route($member_init,'right')" 55000
check "SELECT parrot_shard.create_member_route($member_init,'left')" 2
reject "SELECT parrot_shard.create_member_route($member_init,'left')" 23505
member_args="'caller','op','data',now()+interval '5 minutes',1,4"
reject "SELECT * FROM parrot_shard.accept_operation($member_v1,'right',$member_args)" 55000
reject "SET synchronous_commit=local; SELECT * FROM parrot_shard.accept_operation($member_v1,'left',$member_args)" 55000
check "SELECT * FROM parrot_shard.accept_operation($member_v1,'left',$member_args)" '1|Pending||t'
check "SELECT epoch FROM parrot_shard.claim_operation($member_v1,'left',60000)" 1
reject "SELECT parrot_shard.freeze_member_route($member_v1,'left')" 55000
check "SELECT phase,gate_version FROM parrot_shard.observe_route($member_scope)" "active|2"
check "$retire,'left','$old')" ""
reject "$require,'left','$old')" 55000
check "$require,'right','$new')" ""
check "$activate,1,'a','left','$third')" "$third"
check "$retire,'left','$old')" ""
check "$require,'left','$third')" ""
reject "SELECT parrot_shard.complete_operation($member_v1,'left',1,1,0,'state','reply')" 55000
reject "SELECT parrot_shard.complete_operation($member_v2,'left',1,1,0,'state','reply')" 55000
check "SELECT epoch FROM parrot_shard.claim_operation($member_v2,'left',60000)" 2
check "SELECT parrot_shard.complete_operation($member_v2,'left',1,2,0,'state','reply')" 1
check "SELECT outcome,convert_from(response,'UTF8'),inserted FROM parrot_shard.accept_operation($member_v2,'left',$member_args)" 'Completed|reply|f'
printf 'PASS partition route, inbox, member-bound reclaim, snapshot and replay\n'
next_partition="'managed-next','/shards/managed/partitions/3'"
next_sealed="ROW($member_scope,4,2,$next_partition,'$old')::parrot_shard.route_proof"
next_active="ROW($member_scope,5,2,$next_partition,'$old')::parrot_shard.route_proof"
check "SELECT parrot_shard.activate_member($next_partition,1,'c','left','$old')" "$old"
reject "SET ROLE app_reader; SELECT parrot_shard.freeze_member_route($member_v2,'left')" 42501
reject "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT parrot_shard.freeze_member_route($member_v2,'left')" 55000
check "SELECT parrot_shard.freeze_member_route($member_v2,'left')" 3
check "SELECT parrot_shard.seal_route($member_scope,3,1)" 4
reject "SELECT parrot_shard.activate_member_route($next_sealed,'left',1)" 55000
check "$activate,2,'b','left','$new')" "$new"
reject "SELECT * FROM parrot_shard.accept_operation($member_v2,'left',$member_args)" 55000
reject "$require,'left','$third')" 55000
reject "$require,'right','$new')" 55000
reject "$activate,1,'a','left','$old')" 55000
check "SELECT parrot_shard.install($partition,2,'b',NULL)" ""
reject "SET ROLE app_reader; SELECT parrot_shard.activate_member_route($next_sealed,'left',1)" 42501
reject "SELECT parrot_shard.activate_member_route($next_sealed,'left',0)" 55000
reject "SELECT parrot_shard.activate_member_route($next_sealed,'right',1)" 55000
check "SELECT phase,gate_version FROM parrot_shard.observe_route($member_scope)" "sealed|4"
check "SELECT parrot_shard.activate_member_route($next_sealed,'left',1)" 5
reject "SELECT parrot_shard.activate_member_route($next_sealed,'left',1)" 55000
check "SELECT outcome,inserted FROM parrot_shard.accept_operation($next_active,'left',$member_args)" "Completed|f"
check "SELECT parrot_shard.freeze_member_route($next_active,'left')" 6
check "SELECT parrot_shard.seal_route($member_scope,6,1)" 7
check "SELECT parrot_shard.install($next_partition,1,'c',NULL)" ""
check "$activate,3,'a','left','$third')" "$third"
back_stale="ROW($member_scope,7,1,$partition,'$third')::parrot_shard.route_proof"
back_sealed="ROW($member_scope,7,3,$partition,'$third')::parrot_shard.route_proof"
back_active="ROW($member_scope,8,3,$partition,'$third')::parrot_shard.route_proof"
reject "SELECT parrot_shard.activate_member_route($back_stale,'left',1)" 55000
check "SELECT parrot_shard.activate_member_route($back_sealed,'left',1)" 8
reject "SELECT * FROM parrot_shard.accept_operation($member_v2,'left',$member_args)" 55000
check "SELECT outcome,inserted FROM parrot_shard.accept_operation($back_active,'left',$member_args)" "Completed|f"
check "SELECT parrot_shard.freeze_member_route($back_active,'left')" 9
check "SELECT parrot_shard.seal_route($member_scope,9,1)" 10
same_slot="ROW($member_scope,10,4,$partition,'$third')::parrot_shard.route_proof"
reject "SELECT parrot_shard.activate_member_route($same_slot,'left',1)" 55000
check "SELECT parrot_shard.install($partition,3,'a',NULL)" ""
check "$activate,4,'a','left','$new')" "$new"
new_slot="ROW($member_scope,10,4,$partition,'$new')::parrot_shard.route_proof"
new_active="ROW($member_scope,11,4,$partition,'$new')::parrot_shard.route_proof"
check "SELECT parrot_shard.activate_member_route($new_slot,'left',1)" 11
check "SELECT outcome,inserted FROM parrot_shard.accept_operation($new_active,'left',$member_args)" "Completed|f"
check "SELECT parrot_shard.install($partition,4,'a',NULL)" ""
printf 'PASS same partition requires replacement generation and preserves receipt\n'
printf 'PASS drained member route, stale watermark, cutover and forward-version rollback\n'
check "SELECT count(*) FROM parrot_shard.partition_member" 0
reject "$activate,2,'b','left','$third')" 55000
printf 'PASS partition member isolation, reactivation, stale retirement and takeover\n'

unit="'live','app','family','one'"
initial="ROW($unit,1,1,$partition,'$old')::parrot_shard.route_proof"
active="ROW($unit,2,1,$partition,'$old')::parrot_shard.route_proof"
sealed="ROW($unit,4,2,$next_partition,'$third')::parrot_shard.route_proof"
opened="ROW($unit,5,2,$next_partition,'$third')::parrot_shard.route_proof"
seal="SELECT * FROM parrot_shard.seal_single_member($active,'left')"
open_unit="SELECT parrot_shard.open_single_member($sealed,'left',1)"
check "$activate,5,'a','left','$old')" "$old"
check "$activate,5,'a','right','$new')" "$new"
check "SELECT parrot_shard.activate_member($next_partition,2,'c','left','$third')" "$third"
check "SELECT parrot_shard.create_member_route($initial,'left')" 2
reject "$seal" 55000
check "SELECT * FROM parrot_shard.accept_operation($active,'left',$member_args)" '1|Pending||t'
reject "$seal" 55000
check "SELECT epoch FROM parrot_shard.claim_operation($active,'left',60000)" 1
check "SELECT parrot_shard.complete_operation($active,'left',1,1,0,'one','first')" 1
right="ROW($unit,2,1,$partition,'$new')::parrot_shard.route_proof"
reject "BEGIN;
    SELECT * FROM parrot_shard.accept_operation($right,'right',$member_args);
    SELECT epoch FROM parrot_shard.claim_operation($right,'right',60000);
    SELECT parrot_shard.complete_operation($right,'right',1,1,0,'one','two');
    $seal" 55000
reject "SET ROLE app_reader; $seal" 42501
check "BEGIN; $seal; ROLLBACK" '4|1'
check "SELECT phase,gate_version FROM parrot_shard.observe_route($unit)" 'active|2'
check "$seal" '4|1'
reject "$open_unit" 55000
check "$retire,'left','$old')" ""
check "$require,'right','$new')" ""
reject "SET ROLE app_reader; $open_unit" 42501
reject "SET synchronous_commit=local; $open_unit" 55000
reject "SELECT parrot_shard.open_single_member($sealed,'left',0)" 55000
reject "SELECT parrot_shard.open_single_member($sealed,'right',1)" 55000
reject "SELECT parrot_shard.activate_route($unit,4,2,$next_partition,
    (SELECT parent_ticket FROM parrot_shard.partition_member WHERE member_ticket='$third'),1)" 55000
check "BEGIN; $open_unit; ROLLBACK" 5
pg_ctl -D "$data" -m immediate -w stop >/dev/null
start_cluster
check "SELECT phase,gate_version,watermark FROM parrot_shard.observe_route($unit)" 'sealed|4|1'
check "$open_unit" 5
reject "$open_unit" 55000
check "$activate,5,'a','left','$old')" "$old"
reject "SELECT * FROM parrot_shard.accept_operation($active,'left',$member_args)" 55000
check "SELECT outcome,inserted FROM parrot_shard.accept_operation($opened,'left',$member_args)" 'Completed|f'
check "SELECT parrot_shard.activate_member($next_partition,2,'c','right','$new')" "$new"
other="ROW($unit,5,2,$next_partition,'$new')::parrot_shard.route_proof"
reject "SELECT * FROM parrot_shard.accept_operation($other,'right',$member_args)" 55000
printf 'PASS single-key seal, sibling continuity, rollback, restart and stale route rejection\n'
check "SELECT * FROM parrot_shard.accept_operation($opened,'left','caller','second','data',now()+interval '5 minutes',1,4)" '2|Pending||t'
check "SELECT epoch FROM parrot_shard.claim_operation($opened,'left',60000)" 1
check "SELECT parrot_shard.complete_operation($opened,'left',2,1,1,'two','second')" 2
check "SELECT * FROM parrot_shard.seal_single_member($opened,'left')" '7|2'
check "SELECT parrot_shard.retire_member($next_partition,'left','$third')" ""
reverse="ROW($unit,7,3,$partition,'$old')::parrot_shard.route_proof"
reject "SELECT parrot_shard.open_single_member($reverse,'left',1)" 55000
check "SELECT parrot_shard.open_single_member($reverse,'left',2)" 8
check "SELECT phase,gate_version,active_layout,watermark FROM parrot_shard.observe_route($unit)" 'active|8|3|2'
check "SELECT convert_from(response,'UTF8') FROM parrot_shard.lookup_operation('live','app','family','left','caller','second')" second
check "$require,'right','$new')" ""
check "SELECT parrot_shard.install($partition,5,'a',NULL)" ""
check "SELECT parrot_shard.install($next_partition,2,'c',NULL)" ""
printf 'PASS single-key reverse migration retains target writes and rejects previous watermark\n'

journal="SELECT parrot_shard.compare_migration_journal('tenant','app','family'"
read_journal="SELECT convert_from(parrot_shard.read_migration_journal('tenant','app','family'),'UTF8')"
reject "SET ROLE app_reader; $read_journal" 42501
reject "SET ROLE app_reader; $journal,NULL,'a')" 42501
reject "SET synchronous_commit=off; $journal,NULL,'a')" 55000
check "BEGIN; $journal,NULL,'a'); ROLLBACK" t
check "$read_journal" ""
check "$journal,NULL,'a')" t
check "$journal,NULL,'b')" f
check "$journal,'a','b')" t
check "$journal,'a','c')" f
check "$read_journal" b
check "SELECT parrot_shard.read_migration_journal('other','app','family')" ""
printf 'PASS migration journal role, rollback, durable commit and conditional replacement\n'

# Migration snapshots use the source route proof for every write.  Replays are
# idempotent, conflicting bytes at one revision are rejected, and an older
# revision cannot move the handoff backwards.
snapshot_transfer="SELECT parrot_shard.transfer_migration_snapshot"
snapshot_proof="ROW($scope,2,1,$source)::parrot_shard.route_proof"
snapshot_digest="sha256(convert_to('state','UTF8'))"
check "$snapshot_transfer($snapshot_proof,'entity-snapshot',7,3,2,convert_to('state','UTF8'),$snapshot_digest)" inserted
check "$snapshot_transfer($snapshot_proof,'entity-snapshot',7,3,2,convert_to('state','UTF8'),$snapshot_digest)" replay
reject "$snapshot_transfer($snapshot_proof,'entity-snapshot',7,3,2,convert_to('other','UTF8'),sha256(convert_to('other','UTF8')))" P0003
reject "$snapshot_transfer($snapshot_proof,'entity-snapshot',7,2,2,convert_to('older','UTF8'),sha256(convert_to('older','UTF8')))" 55000
check "SELECT source_generation,state_revision,layout_revision,convert_from(payload,'UTF8') FROM parrot_shard.observe_migration_snapshot($scope,'entity-snapshot')" "7|3|2|state"
printf 'PASS migration snapshot fencing, digest, replay and monotonic revision\n'

# Block the first conflicting INSERT on a real, uncommitted tuple. A
# SELECT-before-upsert without a second revision check would lose revision 4.
mkfifo "$base/snapshot-in"
sql <"$base/snapshot-in" >"$base/snapshot-out" &
snapshot_writer=$!
exec 4>"$base/snapshot-in"
printf "BEGIN;\n%s;\n" "$snapshot_transfer($snapshot_proof,'race',7,4,2,'new',sha256('new'))" >&4
printf '\\echo snapshot-ready\n' >&4
for ((i=0;i<500;i++)); do
    if grep -q snapshot-ready "$base/snapshot-out"; then break; fi
    sleep 0.01
done
grep -q snapshot-ready "$base/snapshot-out"
reject "SET application_name='snapshot-contender'; SET lock_timeout='15s'; $snapshot_transfer($snapshot_proof,'race',7,3,2,'old',sha256('old'))" 55000 &
snapshot_contender=$!
for ((i=0;i<100;i++)); do
    blocked="$(sql -c "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name='snapshot-contender' AND cardinality(pg_blocking_pids(pid))>0)")"
    if [[ "$blocked" == t ]]; then break; fi
    sleep 0.02
done
printf 'COMMIT;\n' >&4
exec 4>&-
wait "$snapshot_writer"
wait "$snapshot_contender"
test "$blocked" = t
check "SELECT state_revision,convert_from(payload,'UTF8') FROM parrot_shard.observe_migration_snapshot($scope,'race')" "4|new"
printf 'PASS concurrent snapshot insert rechecks the winning revision\n'

# Managed entity TELL staging uses the same route proof and keeps completed
# operation identities for reconciliation after a lost append or ack reply.
input_proof="ROW($scope,2,1,$source)::parrot_shard.route_proof"
input_append="SELECT sequence FROM parrot_shard.append_managed_input"
input_body="convert_to('payload','UTF8')"
input_digest="sha256($input_body)"
check "$input_append($input_proof,'input-entity','input-op',1,'test/input',$input_body,$input_digest,2,1024,8)" "1"
check "$input_append($input_proof,'input-entity','input-op',1,'test/input',$input_body,$input_digest,2,1024,8)" "1"
reject "$input_append($input_proof,'input-entity','input-op',1,'test/input',convert_to('other','UTF8'),sha256(convert_to('other','UTF8')),2,1024,8)" P0003
check "SELECT count(*) FROM parrot_shard.pending_managed_input($input_proof,'input-entity')" "1"
check "SELECT acknowledged,sequence FROM parrot_shard.lookup_managed_input($input_proof,'input-entity','input-op')" "f|1"
sql -c "SELECT parrot_shard.ack_managed_input($input_proof,'input-entity','input-op',8)" >/dev/null
check "SELECT count(*) FROM parrot_shard.pending_managed_input($input_proof,'input-entity')" "0"
check "SELECT acknowledged,sequence FROM parrot_shard.lookup_managed_input($input_proof,'input-entity','input-op')" "t|1"
check "SELECT count(*) FROM parrot_shard.lookup_managed_input($input_proof,'input-entity','missing-op')" "0"
check "$input_append($input_proof,'input-entity','input-op',1,'test/input',$input_body,$input_digest,2,1024,8)" "1"
printf 'PASS managed input route fencing, replay, conflict and acknowledgement\n'

proof="ROW($scope,2,1,$source)::parrot_shard.route_proof"
accept="SELECT * FROM parrot_shard.accept_operation"
deadline="clock_timestamp()+interval '1 day'"
admit="$accept($proof,'entity','issuer','alpha','v1:input',$deadline,2,12)"
lookup="SELECT operation_seq,outcome FROM parrot_shard.lookup_operation"
identity="'tenant','app','family','entity','issuer','alpha'"
reject "SET synchronous_commit=off; $admit" 55000
reject "SET ROLE app_reader; $admit" 42501
reject "SET ROLE app_reader; $lookup($identity)" 42501
reject "$accept($proof,'entity','issuer','alpha','v1:input',clock_timestamp(),2,12)" PR001
check "BEGIN; $admit; ROLLBACK" "1|Pending||t"
check "$lookup($identity)" ""
pids=()
for i in {1..8}; do
    sql -c "$admit" >"$base/accept-$i" &
    pids+=("$!")
done
for pid in "${pids[@]}"; do wait "$pid"; done
test "$(grep -hxc '1|Pending||t' "$base"/accept-* | awk '{s+=$1} END{print s}')" = 1
test "$(grep -hxc '1|Pending||f' "$base"/accept-* | awk '{s+=$1} END{print s}')" = 7
check "$lookup($identity)" "1|Pending"
check "$lookup('tenant','app','family','entity','other','alpha')" ""
check "$lookup('other','app','family','entity','issuer','alpha')" ""
reject "$accept($proof,'entity','issuer','alpha','v2:input',$deadline,2,12)" P0003
reject "$accept($proof,'entity','issuer','beta','12345',$deadline,2,12)" 53000
check "$accept($proof,'entity','other','alpha','1234',$deadline,2,12)" "2|Pending||t"
reject "$accept($proof,'entity','issuer','beta','',$deadline,2,12)" 53000
check "$admit" "1|Pending||f"
check "SELECT last_seq,queued_bytes FROM parrot_shard.entity_state WHERE tenant='tenant'" "2|12"
printf 'PASS concurrent replay, caller isolation, rollback and queue bounds\n'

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
check "$lookup($identity)" "1|Pending"
reject "$admit" 55000
successor="ROW($scope,5,2,$target)::parrot_shard.route_proof"
snapshot_acquire="SELECT source_generation,state_revision,layout_revision,convert_from(payload,'UTF8') FROM parrot_shard.acquire_migration_snapshot"
check "$snapshot_acquire($scope,'entity-snapshot',5,2,'dst','bucket-b','$new')" "7|3|2|state"
reject "$snapshot_acquire($scope,'entity-snapshot',4,2,'dst','bucket-b','$new')" 55000
check "$accept($successor,'entity','issuer','alpha','v1:input',$deadline,2,12)" "1|Pending||f"
printf 'PASS durable receipt after crash and new-owner reconciliation\n'
claim="SELECT operation_seq,outcome,epoch,input_revision FROM parrot_shard.claim_operation"
complete="SELECT parrot_shard.complete_operation"
check "$claim($successor,'entity',60000)" "1|Claimed|1|0"
check "$claim($successor,'entity',60000)" ""
reject "$complete($successor,'entity',2,1,0,'state','result')" 55000
reject "$complete($successor,'entity',1,1,1,'state','result')" 55000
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
current="ROW($scope,8,3,$source)::parrot_shard.route_proof"
reject "$complete($successor,'entity',1,1,0,'state','result')" 55000
reject "$complete($current,'entity',1,1,0,'state','result')" 55000
check "$claim($current,'entity',60000)" "1|Claimed|2|0"
reject "$complete($current,'entity',1,1,0,'state','result')" 55000
finish="$complete($current,'entity',1,2,0,'state','result')"
check "BEGIN; $finish; ROLLBACK" 1
check "$lookup($identity)" "1|Claimed"
check "SELECT revision,through_seq,queued_bytes FROM parrot_shard.entity_state WHERE tenant='tenant'" "0|0|12"
check "$finish" 1
reject "$finish" 55000
check "$lookup($identity)" "1|Completed"
check "$accept($current,'entity','issuer','alpha','v1:input',$deadline,2,12)" '1|Completed|\x726573756c74|f'
printf 'PASS serial execution, old claimant rejection, atomic rollback and terminal replay\n'
check "$claim($current,'entity',1)" "2|Claimed|1|1"
sql -c 'SELECT pg_sleep(0.02)' >/dev/null
reject "$complete($current,'entity',2,1,1,'bad','late')" 55000
check "$claim($current,'entity',60000)" "2|Claimed|2|1"
reject "$complete($current,'entity',2,1,1,'bad','late')" 55000
check "$complete($current,'entity',2,2,1,'state2','ok')" 2
check "$claim($current,'entity',60000)" ""
check "$accept($current,'entity','issuer','expired','x',clock_timestamp()+interval '100 ms',2,12)" "3|Pending||t"
sql -c 'SELECT pg_sleep(0.12)' >/dev/null
check "$claim($current,'entity',60000)" "3|Expired|0|2"
check "SELECT revision,through_seq,queued_bytes FROM parrot_shard.entity_state WHERE tenant='tenant'" "2|3|0"
check "$claim($current,'entity',60000)" ""
printf 'PASS expired claim recovery, late write rejection, expiry and capacity release\n'
pg_ctl -D "$data" -m immediate -w stop >/dev/null
start_cluster
check "SELECT revision,through_seq,queued_bytes,convert_from(snapshot,'UTF8') FROM parrot_shard.entity_state WHERE tenant='tenant'" "2|3|0|state2"
check "$lookup($identity)" "1|Completed"
check "$lookup('tenant','app','family','entity','issuer','expired')" "3|Expired"
check "$claim($current,'entity',60000)" ""
reject "$finish" 55000
printf 'PASS restored snapshot, terminal receipts and committed queue watermarks\n'

one="11111111-0000-4000-8000-000000000001"
two="11111111-0000-4000-8000-000000000002"
effects="ARRAY[('$one','alpha','A'),('$two','beta','B')]::parrot_shard.effect_input[]"
stage="SELECT parrot_shard.stage_effects($current,'entity',4,1,2,'state3',$effects"
read_effect="SELECT id,epoch,outcome,destination,convert_from(body,'UTF8') FROM parrot_shard.claim_effect"
ack="SELECT parrot_shard.ack_effect"
reconcile="SELECT parrot_shard.reconcile_effect"
effect_operation="$lookup('tenant','app','family','entity','issuer','effects')"
check "$accept($current,'entity','issuer','effects','x',$deadline,2,12)" "4|Pending||t"
check "$claim($current,'entity',60000)" "4|Claimed|1|2"
reject "$stage,1,11)" 22023
reject "$stage,2,10)" 53000
check "SELECT count(*) FROM parrot_shard.effect_outbox" 0
check "BEGIN; $stage,2,11); ROLLBACK" 3
check "$effect_operation" "4|Claimed"
check "SELECT count(*) FROM parrot_shard.effect_outbox" 0
check "$stage,2,11)" 3
check "$effect_operation" "4|AwaitingEffect"
reject "$stage,2,11)" 55000
check "$claim($current,'entity',60000)" ""
check "$read_effect($current,'entity',60000)" "$one|1|Sending|alpha|A"
check "$read_effect($current,'entity',60000)" ""
reject "$ack($current,'entity','$two',1,'out-of-order')" 55000
reject "$ack($current,'entity','$one',2,'wrong-epoch')" 55000
check "$ack($current,'entity','$one',1,'receipt-1')" "AwaitingEffect"
reject "$ack($current,'entity','$one',1,'replay')" 55000
check "$effect_operation" "4|AwaitingEffect"
printf 'PASS atomic outbox batch, quotas, serial delivery and stale acknowledgements\n'
check "$read_effect($current,'entity',1)" "$two|1|Sending|beta|B"
pg_ctl -D "$data" -m immediate -w stop >/dev/null
start_cluster
reject "$ack($current,'entity','$two',1,'late')" 55000
check "$read_effect($current,'entity',60000)" "$two|1|Unknown||"
check "$read_effect($current,'entity',60000)" "$two|1|Unknown||"
check "$effect_operation" "4|Unknown"
check "$claim($current,'entity',60000)" ""
sql -c 'GRANT EXECUTE ON FUNCTION parrot_shard.ack_effect(parrot_shard.route_proof,bytea,uuid,bigint,bytea) TO app_reader'
reject "SET ROLE app_reader; $reconcile($current,'entity','$two',1,'receipt-2')" 42501
reject "SET ROLE app_reader; $ack($current,'entity','$two',1,'receipt-2')" 55000
reject "$reconcile($current,'entity','$two',1,'')" 22023
reject "$reconcile($current,'entity','$two',2,'wrong')" 55000
check "$reconcile($current,'entity','$two',1,'receipt-2')" "Completed"
reject "$reconcile($current,'entity','$two',1,'replay')" 55000
check "$read_effect($current,'entity',60000)" ""
check "$effect_operation" "4|Completed"
check "SELECT revision,through_seq,queued_bytes FROM parrot_shard.entity_state WHERE tenant='tenant'" "3|4|0"
check "SELECT count(*) FROM parrot_shard.effect_outbox WHERE status='Confirmed' AND receipt IS NOT NULL" 2
printf 'PASS lost ACK, unknown preservation, reconciliation role and final receipts\n'
for seq in 5 6; do
    first="11111111-0000-4000-8000-0000000000${seq}1"
    second="11111111-0000-4000-8000-0000000000${seq}2"
    batch="ARRAY[('$first','alpha','A'),('$second','beta','B')]::parrot_shard.effect_input[]"
    rev=$((seq-2))
    check "$accept($current,'entity','issuer','expire-$seq','x',$deadline,2,12)" "$seq|Pending||t"
    check "$claim($current,'entity',60000)" "$seq|Claimed|1|$rev"
    check "SELECT parrot_shard.stage_effects($current,'entity',$seq,1,$rev,'intent',$batch,2,11)" "$((rev+1))"
    expected=Expired
    pending="$first"
    if [[ "$seq" == 6 ]]; then
        check "$read_effect($current,'entity',60000)" "$first|1|Sending|alpha|A"
        check "$ack($current,'entity','$first',1,'ack')" "AwaitingEffect"
        expected=Partial
        pending="$second"
    fi
    # Only the test database owner can advance this deadline deterministically.
    sql -c "UPDATE parrot_shard.entity_inbox SET expires_at=clock_timestamp() WHERE tenant='tenant' AND seq=$seq"
    check "$read_effect($current,'entity',60000)" "$pending|0|$expected||"
    check "$lookup('tenant','app','family','entity','issuer','expire-$seq')" "$seq|$expected"
    check "$read_effect($current,'entity',60000)" ""
    check "SELECT through_seq,queued_bytes FROM parrot_shard.entity_state WHERE tenant='tenant'" "$seq|0"
done
check "SELECT count(*) FROM parrot_shard.effect_outbox WHERE status='Skipped'" 3
check "SELECT count(*) FROM parrot_shard.effect_outbox WHERE status='Confirmed'" 3
printf 'PASS expiry before dispatch, partial effects and skipped unsent rows\n'
check "$read_journal" b
printf 'PASS migration journal survived database crashes\n'
if [[ "${1:-}" == "--rust" ]]; then
    PARROT_GATE_TEST_SOCKET="$base" cargo test --locked -p parrot-node --features postgres \
        --test shard_router -- --ignored --exact concurrency::postgres_online_member_migration
    PARROT_GATE_TEST_SOCKET="$base" cargo test --locked -p parrot-node --features postgres \
        --test shard_router -- --ignored --exact concurrency::postgres_partition_members_retire_independently
    PARROT_GATE_TEST_SOCKET="$base" cargo test --locked -p parrot-node --features postgres \
        --lib -- --ignored --exact sharding::postgres::tests::migration_journal_process_recovery
    PARROT_GATE_TEST_SOCKET="$base" cargo test --locked -p parrot-node --features postgres \
        --lib -- --ignored --exact sharding::postgres::tests::routing_gate_holds_writer_and_reverses_across_groups
    PARROT_GATE_TEST_SOCKET="$base" cargo test --locked -p parrot-node --features postgres \
        --lib -- --ignored --exact sharding::postgres::tests::host_transactions
    PARROT_GATE_TEST_SOCKET="$base" cargo test --locked -p parrot-node --features postgres \
        --lib -- --ignored --exact sharding::postgres::tests::managed_input_store_rejects_stale_generation_after_route_cutover
    PARROT_GATE_TEST_SOCKET="$base" cargo test --locked -p parrot-node --features postgres \
        --lib -- --ignored --exact sharding::postgres::tests::migration_snapshot_store_runs_real_transfer_and_acquire_cutover
    PARROT_GATE_TEST_SOCKET="$base" cargo test --locked -p parrot-node --features postgres \
        --lib -- --ignored --exact sharding::postgres::tests::handoff::restart_and_reverse
    PARROT_GATE_TEST_SOCKET="$base" cargo test --locked -p parrot-node --features postgres \
        --test shard_router -- --ignored --exact postgres_managed_memory_input_survives_fenced_worker_takeover
    PARROT_GATE_TEST_SOCKET="$base" cargo test --locked -p parrot-node --features postgres \
        --test shard_router -- --ignored --exact concurrency::postgres_operation_survives_real_reactivation
    PARROT_GATE_TEST_SOCKET="$base" cargo test --locked -p parrot-node --features postgres \
        --test shard_router -- --ignored --exact concurrency::postgres_controller_recovers_partial_snapshot_batches
fi
