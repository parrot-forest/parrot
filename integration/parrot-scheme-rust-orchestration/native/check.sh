#!/bin/sh
# Run from the workspace root on macOS or Linux.
set -eu
export CARGO_INCREMENTAL=0
deps=$(cargo tree --locked -p parrot-orchestration-scheme-ffi --edges normal --depth 1 --prefix none | awk 'NR > 1 {print $1}')
test "$deps" = parrot-orchestration-scheme-adapter
cargo build --locked -p parrot-orchestration-scheme-ffi
lib="$(cargo metadata --locked --no-deps --format-version 1 | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')/debug"
dir="$(mktemp -d)"
trap 'rm -f "$dir/consumer"; rmdir "$dir"' EXIT
"${CC:-cc}" -std=c11 -Wall -Wextra -Werror -pthread \
  -Icrates/parrot-orchestration/parrot-orchestration-scheme-ffi/include \
  "$(dirname "$0")/consumer.c" -L"$lib" "-Wl,-rpath,$lib" \
  -lparrot_orchestration_scheme_ffi -o "$dir/consumer"
"$dir/consumer"
