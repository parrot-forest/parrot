# SPDX-License-Identifier: AGPL-3.0-only
"""Exercise shard handoff across a synchronous PostgreSQL promotion."""
import json
import os
from pathlib import Path
import subprocess
import tempfile

from orchestration_postgres_failover import instance, sql, wait_until


def exercise(env, primary, standby):
    port = 55433
    rejected = []

    def handoff(step):
        test = "sharding::postgres::tests::handoff::promote_after_seal"
        result = subprocess.run(
            ["cargo", "test", "--locked", "-p", "parrot-node", "--features", "postgres",
             "--lib", "--", "--ignored", "--exact", test],
            env=dict(env, PGPORT=str(port), PARROT_HANDOFF_STEP=step),
            stdout=subprocess.PIPE, text=True, timeout=600,
        )
        if result.returncode or f"test {test} ... ok" not in result.stdout:
            raise RuntimeError(f"handoff {step} failed: {result.stdout}")

    def expect(query, expected):
        actual = sql(env, port, query)
        if actual != expected:
            raise RuntimeError(f"{query}: wanted {expected!r}, got {actual!r}")

    def stale(case, query):
        result = subprocess.run(
            ["psql", "-XAtq", "-p", str(port), "-v", "ON_ERROR_STOP=1",
             "-v", "VERBOSITY=verbose", "-c", query],
            env=env, capture_output=True, text=True, timeout=10,
        )
        if not result.returncode or "55000:" not in result.stderr:
            raise RuntimeError(f"missing fencing rejection: {query}, {result.stderr}")
        rejected.append(case)

    wait_until(lambda: sql(env, port, "SELECT count(*) FROM pg_stat_replication "
                           "WHERE state='streaming' AND sync_state='sync'") == "1",
               "no synchronous replica")
    expect("SHOW synchronous_commit", "remote_apply")
    root = Path(__file__).resolve().parents[1] / "deploy" / "postgres-shards"
    for migration in sorted(root.glob("[0-9][0-9][0-9]_*.sql")):
        subprocess.run(["psql", "-Xq", "-v", "ON_ERROR_STOP=1", "-f", str(migration)],
                       env=env, check=True, timeout=30)
    old = "00000000-0000-4000-8000-000000000001"
    new = "00000000-0000-4000-8000-000000000002"
    scope = "'tenant','app','family','unit'"
    origin = f"'src','a','{old}'"
    target = f"'dst','b','{new}'"
    src = f"ROW({scope},2,1,{origin})::parrot_shard.route_proof"
    dst = f"ROW({scope},5,2,{target})::parrot_shard.route_proof"
    journal = "SELECT parrot_shard.compare_migration_journal('tenant','app','family'"
    observe = f"SELECT * FROM parrot_shard.observe_route({scope})"
    expect(f"SELECT parrot_shard.install('src','a',42,'host-a','{old}')", old)
    expect(f"SELECT parrot_shard.install('dst','b',1,'host-b','{new}')", new)
    expect(f"SELECT parrot_shard.create_route({scope},1,'src','a')", "1")
    expect(f"SELECT parrot_shard.activate_route({scope},1,1,{origin},0)", "2")
    expect(f"SELECT sequence FROM parrot_shard.append_managed_input({src},"
           "'entity','op',1,'text','value',sha256('value'),2,1024,8)", "1")
    expect(f"SELECT parrot_shard.transfer_migration_snapshot({src},'entity',42,18,2,"
           "'state',sha256('state'))", "inserted")
    expect(f"SELECT parrot_shard.freeze_route({scope},2)", "3")
    expect(f"{journal},NULL,'frozen')", "t")
    expect(observe, "3|1|src|a|frozen|0")
    handoff("seal")
    subprocess.run([*primary, "-m", "immediate", "stop"], env=env, check=True)
    subprocess.run([*standby, "promote"], env=env, check=True)
    port = 55434
    expect("SELECT pg_is_in_recovery()", "f")
    handoff("restore")
    handoff("reconcile")
    expect(observe, "3|1|src|a|frozen|0")
    stale("frozen_source", f"SELECT parrot_shard.require_route({scope},2,1,{origin})")
    expect(f"{journal},'frozen','acquiring')", "t")
    expect(f"{journal},'frozen','stale')", "f")
    rejected.append("journal_conflict")
    expect(f"SELECT source_generation,state_revision,layout_revision,convert_from(payload,'UTF8')"
           f" FROM parrot_shard.observe_migration_snapshot({scope},'entity')", "42|18|2|state")
    expect(f"SELECT parrot_shard.seal_route({scope},3,18)", "4")
    stale("low_target_watermark", f"SELECT parrot_shard.activate_route({scope},4,2,{target},17)")
    expect(f"SELECT parrot_shard.activate_route({scope},4,2,{target},18)", "5")
    expect(f"SELECT operation_id,sequence,layout_revision FROM "
           f"parrot_shard.pending_managed_input({dst},'entity')", "op|1|1")
    replay = f"SELECT parrot_shard.begin_managed_replay({dst},'entity','op',1,1,'text','value',8)"
    expect(f"BEGIN; {replay}; ROLLBACK", "t")
    expect(replay, "t")
    expect(replay, "f")
    expect(f"SELECT parrot_shard.transfer_migration_snapshot({dst},'entity',1,19,3,"
           "'changed',sha256('changed'))", "inserted")
    expect(f"SELECT parrot_shard.freeze_route({scope},5)", "6")
    stale("low_reverse_watermark", f"SELECT parrot_shard.seal_route({scope},6,17)")
    expect(f"SELECT parrot_shard.seal_route({scope},6,19)", "7")
    stale("old_layout", f"SELECT parrot_shard.activate_route({scope},7,1,{origin},19)")
    expect(f"SELECT parrot_shard.activate_route({scope},7,3,{origin},19)", "8")
    stale("previous_owner_replay", replay)
    expect(observe, "8|3|src|a|active|19")
    expect(f"SELECT parrot_shard.require_route({scope},8,3,{origin})", "")
    expect(f"SELECT source_generation,state_revision,layout_revision,convert_from(payload,'UTF8')"
           f" FROM parrot_shard.acquire_migration_snapshot({scope},'entity',8,3,{origin})",
           "1|19|3|changed")
    print(json.dumps(dict(server=sql(env, port, "SHOW server_version"),
                          promoted=True, gate_version=8, layout=3, watermark=19,
                          rejected=rejected, replay="committed_once", reverse_snapshot="changed",
                          controller=dict(watermark=21, restore_count=1, reconciled=True))))


def main():
    env = {key: value for key, value in os.environ.items() if not key.startswith("PG")}
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="parrot-shard-") as tmp:
        env.update(PGHOST=tmp, PGUSER="fixture", PGDATABASE="postgres", PGPORT="55433")
        with instance(env, "primary", 55433) as source, instance(env, "standby", 55434) as replica:
            exercise(env, source, replica)


if __name__ == "__main__":
    main()
