#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# Discover actual workspaces and fail before auditing if a source lock is missing
# or ignored, or cannot resolve the current dependencies with --locked.
# Keep command substitution separate so discovery failures propagate.
lockfiles=$(python3 scripts/check_workspace_lockfiles.py --check-resolution)
# The packaging workspace and the two published forks have independent
# development graphs outside ordinary workspace discovery.
for lockfile in scripts/release/Cargo.lock vendor/flume/Cargo.lock vendor/rumqttc/Cargo.lock; do
  if [[ ! -f "$lockfile" ]]; then
    printf 'missing release or fork lockfile: %s\n' "$lockfile" >&2
    exit 1
  fi
  lockfiles+=$'\n'"$lockfile"
done
diagnostics=$(mktemp)
trap 'rm -f "$diagnostics"' EXIT
while IFS= read -r lockfile; do
  status=0
  cargo audit --file "$lockfile" --deny unsound --deny unmaintained "$@" 2>"$diagnostics" || status=$?
  cat "$diagnostics" >&2
  if (( status != 0 )); then
    exit "$status"
  fi
  # cargo-audit 0.22.2 can skip the yanked check and return zero.
  if grep -Fq "couldn't open crates.io index" "$diagnostics"; then
    printf 'incomplete registry audit: %s\n' "$lockfile" >&2
    exit 1
  fi
done <<< "$lockfiles"
