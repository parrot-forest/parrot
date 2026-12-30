#!/usr/bin/env bash
# Resolve each consumer independently to avoid workspace feature unification.
set -euo pipefail
cd "$(dirname "$0")/.."

check_layers() {
    local layer=$1 root=$2 packages denied
    shift 2
    packages=$(cargo tree --locked --color never --edges normal,build --target all \
        --prefix none --format '{p}' -p "$root" "$@" | awk '{print $1}' | sort -u)
    grep -qx "$root" <<<"$packages"
    case "$layer" in
        actor) denied='^parrot-(orchestration|workflow|decision|agent|scheme|fsm-scheme)(-|$)' ;;
        neutral)
            # No Parrot dependencies except Runtime -> Core.
            packages=$(awk -v root="$root" '$0 != root && $0 != "parrot-orchestration-core"' <<<"$packages")
            denied='^parrot(-|$)' ;;
        bridge)
            for name in parrot-actor parrot-orchestration-runtime parrot-orchestration-core; do
                grep -qx "$name" <<<"$packages"
            done
            denied='^parrot-(workflow|decision|agent|scheme|fsm-scheme)(-|$)' ;;
        *) return 1 ;;
    esac
    if grep -E "$denied" <<<"$packages" >&2; then
        printf 'Dependency boundary violation in %s %s\n' "$root" "$*" >&2
        return 1
    fi
    printf 'OK %s %s\n' "$root" "$*"
}

for root in parrot-actor parrot-api parrot-remote parrot-node parrot-app; do
    check_layers actor "$root"
    check_layers actor "$root" --no-default-features
done
check_layers actor parrot-node --features postgres
check_layers actor parrot-app --features host
for root in parrot-orchestration-core parrot-orchestration-runtime; do
    check_layers neutral "$root"
    check_layers neutral "$root" --all-features
done
check_layers bridge parrot-orchestration-parrot-adapter
check_layers bridge parrot-orchestration-parrot-adapter --features remote
