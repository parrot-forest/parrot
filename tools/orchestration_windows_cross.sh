#!/usr/bin/env bash
# Run from the repository root with Zig and the Windows GNU Rust target installed.
set -euo pipefail

# cc-rs also passes Rust's target triple to Clang. Zig uses a different spelling.
case "${0##*/}" in
    zig-windows-cc)
        args=()
        for arg in "$@"; do
            if [[ $arg != --target=x86_64-pc-windows-gnu ]]; then
                args+=("$arg")
            fi
        done
        exec zig cc -target x86_64-windows-gnu "${args[@]}"
        ;;
    zig-windows-ar) exec zig ar "$@" ;;
esac

scratch=$(mktemp -d)
trap 'rm -f "$scratch/zig-windows-cc" "$scratch/zig-windows-ar" "$scratch/consumer.o"; rmdir "$scratch"' EXIT
for tool in cc ar; do
    ln -s "$PWD/tools/orchestration_windows_cross.sh" "$scratch/zig-windows-$tool"
done
export CC_x86_64_pc_windows_gnu="$scratch/zig-windows-cc"
export AR_x86_64_pc_windows_gnu="$scratch/zig-windows-ar"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}"
export CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0
export CARGO_PROFILE_TEST_DEBUG=0

check_windows_targets() {
    printf 'Checking %s\n' "$*"
    cargo check --target x86_64-pc-windows-gnu --locked --all-targets "$@"
}

zig version
rustc -Vv
zig cc -target x86_64-windows-gnu -std=c11 -Wall -Wextra -Werror \
    -Icrates/parrot-orchestration/parrot-orchestration-scheme-ffi/include \
    -c integration/parrot-scheme-rust-orchestration/native/consumer.c -o "$scratch/consumer.o"
file "$scratch/consumer.o"
check_windows_targets -p parrot-orchestration-core -p parrot-orchestration-runtime -p parrot-orchestration-durable
check_windows_targets -p parrot-workflow-core -p parrot-workflow-runtime -p parrot-decision-core -p parrot-decision-runtime
check_windows_targets -p parrot-orchestration-parrot-adapter --features remote
check_windows_targets -p parrot-orchestration-fsm-adapter --features actor
check_windows_targets -p parrot-orchestration-agent-adapter -p parrot-agent-mcp -p parrot-agent-runtime
check_windows_targets -p parrot-orchestration-scheme-api -p parrot-orchestration-scheme-adapter -p parrot-orchestration-scheme-ffi --features parrot-orchestration-scheme-adapter/durable-service
for consumer in actor fsm fsm-process mcp scheme-rust durable-service; do
    check_windows_targets --manifest-path "integration/parrot-$consumer-orchestration/Cargo.toml"
done
