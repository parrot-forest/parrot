#!/usr/bin/env bash
# Test each consumer independently so Cargo feature unification cannot
# conceal an application dependency. Test harnesses may use Workflow.
set -euo pipefail
cd "$(dirname "$0")/.."

check_tree() {
    local consumer=$1 packages edges=normal
    shift
    # Only the MCP fixture consumes Durable exclusively from its tests.
    if [[ $consumer == mcp ]]; then
        edges=normal,dev
    fi
    packages=$(cargo tree --locked --edges "$edges" --prefix none "$@" | awk '{print $1}' | sort -u)
    printf '%s\n' "$consumer"
    grep '^parrot' <<<"$packages"
    grep -qx 'parrot-orchestration-durable' <<<"$packages"
    if grep -q '^parrot-workflow' <<<"$packages"; then
        echo "Workflow leaked into $consumer" >&2
        exit 1
    fi
    if [[ $consumer == durable || $consumer == service-mtls || $consumer == postgres-core || $consumer == receipt-http-core ]]; then
        if grep '^parrot' <<<"$packages" | grep -Ev '^parrot-orchestration-(core|runtime|durable)$'; then
            echo "Unexpected Parrot crate in standalone Durable" >&2
            exit 1
        fi
    fi
}

check_tree durable -p parrot-orchestration-durable --no-default-features
check_tree service-mtls -p parrot-orchestration-durable --no-default-features --features service-mtls
check_tree postgres-core -p parrot-orchestration-durable --no-default-features --features postgres-core
check_tree receipt-http-core -p parrot-orchestration-durable --no-default-features --features receipt-http-core
check_tree scheme -p parrot-orchestration-scheme-adapter --features durable-service
check_tree agent -p parrot-orchestration-agent-adapter --features postgres
check_tree agent-http -p parrot-orchestration-agent-adapter --features receipt-http
for consumer in actor fsm-process mcp; do
    check_tree "$consumer" --manifest-path "integration/parrot-$consumer-orchestration/Cargo.toml"
done
