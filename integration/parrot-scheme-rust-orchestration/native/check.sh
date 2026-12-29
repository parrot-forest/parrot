#!/bin/sh
# Run from the workspace root on macOS, Linux or Windows (Git Bash, MSVC target).
set -eu
export CARGO_INCREMENTAL=0
deps=$(cargo tree --locked -p parrot-orchestration-scheme-ffi --edges normal --depth 1 --prefix none | awk 'NR > 1 {print $1}')
test "$deps" = parrot-orchestration-scheme-adapter
cargo build --locked -p parrot-orchestration-scheme-ffi
python=python3
if [ "${OS:-}" = Windows_NT ]; then python=python; fi
lib="$(cargo metadata --locked --no-deps --format-version 1 | "$python" -c 'import json,sys; sys.stdout.write(json.load(sys.stdin)["target_directory"])')/debug"
dir="$(mktemp -d)"
if [ "${OS:-}" = Windows_NT ]; then
  dll=parrot_orchestration_scheme_ffi.dll
  lib="$(cygpath -u "$lib")"
  trap 'rm -f "$dir/consumer.exe" "$dir/$dll"; rmdir "$dir"' EXIT
  cp "$lib/$dll" "$dir/$dll"
  "${CC:-clang}" --target=x86_64-pc-windows-msvc -std=c11 -Wall -Wextra -Werror \
    -Icrates/parrot-orchestration/parrot-orchestration-scheme-ffi/include \
    "$(dirname "$0")/consumer.c" "$lib/$dll.lib" -o "$dir/consumer.exe"
  "$dir/consumer.exe"
  exit 0
fi
trap 'rm -f "$dir/consumer"; rmdir "$dir"' EXIT
"${CC:-cc}" -std=c11 -Wall -Wextra -Werror -pthread \
  -Icrates/parrot-orchestration/parrot-orchestration-scheme-ffi/include \
  "$(dirname "$0")/consumer.c" -L"$lib" "-Wl,-rpath,$lib" \
  -lparrot_orchestration_scheme_ffi -o "$dir/consumer"
"$dir/consumer"
