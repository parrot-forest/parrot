# SPDX-License-Identifier: AGPL-3.0-only
"""Run the Workflow recovery contracts against an isolated synchronous pair."""
import json
import os
import subprocess
import tempfile
from urllib.parse import quote

from orchestration_postgres_failover import build, instance, sql, wait_until


def handoff(exe, env, socket, primary, standby):
    case = "workflow::wait_cancel::recover_parallel_branches_after_promotion"
    cmd = [exe, "--ignored", "--exact", case, "--nocapture", "--format=pretty"]

    def run(settings):
        output = subprocess.check_output(cmd, env=settings, text=True, timeout=45)
        if "1 passed; 0 failed; 0 ignored" not in output:
            raise RuntimeError(output)
        return output

    payload, = [line.removeprefix("WORKFLOW_HANDOFF ") for line in run(env).splitlines()
                if line.startswith("WORKFLOW_HANDOFF ")]
    if len(json.loads(payload)) != 2:
        raise RuntimeError("both parallel workflows must have a checkpoint")
    subprocess.run([*primary, "-m", "immediate", "stop"], env=env, check=True)
    subprocess.run([*standby, "promote"], env=env, check=True)
    run(dict(env, PARROT_TEST_WORKFLOW_HANDOFF=payload,
             PARROT_ORCHESTRATION_DATABASE_URL=f"postgresql://fixture@localhost:55434/postgres?host={socket}"))
    print(json.dumps(dict(promoted=True, parallel_waits="cancelled",
                          unknown_payment="reconciled", recovered_workflows=2)))


def main():
    exe = build()
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("PG", "PARROT_TEST_"))
           and k not in ("DATABASE_URL", "PARROT_ORCHESTRATION_DATABASE_URL")}
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="parrot-workflow-") as tmp:
        socket = quote(tmp, safe="")
        env.update(PGHOST=tmp, PGUSER="fixture", PGDATABASE="postgres", PGPORT="55433",
                   PARROT_ORCHESTRATION_DATABASE_URL=f"postgresql://fixture@localhost:55433/postgres?host={socket}")
        with instance(env, "primary", 55433) as writer, instance(env, "standby", 55434) as replica:
            wait_until(lambda: sql(env, 55433, "SELECT count(*) FROM pg_stat_replication "
                                   "WHERE state='streaming' AND sync_state='sync'") == "1",
                       "synchronous standby not streaming")
            if sql(env, 55433, "SHOW synchronous_commit") != "remote_apply":
                raise RuntimeError("primary does not wait for standby replay")
            result = subprocess.run([exe, "workflow::", "--test-threads=1", "--format=pretty"],
                                    env=env, text=True, stdout=subprocess.PIPE, timeout=300)
            print(result.stdout, flush=True)
            result.check_returncode()
            for case in ("auto_compensation_recovers_pending_refund_without_reissue",
                         "wait_cancel::parallel_waits_recover_after_repeated_cancellation",
                         "wait_cancel::cancellation_does_not_resolve_an_unknown_payment"):
                if f"test workflow::{case} ... ok" not in result.stdout.splitlines():
                    raise RuntimeError(f"missing workflow recovery contract: {case}")
            query = ("SELECT json_build_object('runs', (SELECT count(*) FROM orchestration_runs), "
                     "'events', (SELECT count(*) FROM orchestration_events))")
            primary = json.loads(sql(env, 55433, query))
            standby = json.loads(sql(env, 55434, query))
            if primary != standby or not all(primary.values()):
                raise RuntimeError(f"missing or divergent workflow data: {primary} vs {standby}")
            print(json.dumps(dict(postgres=sql(env, 55433, "SHOW server_version"),
                                  primary=primary, standby=standby, synchronous_commit="remote_apply")))
            handoff(exe, env, socket, writer, replica)


if __name__ == "__main__":
    main()
