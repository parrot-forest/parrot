#!/bin/bash

# Run all tests in the workspace but exclude doctests
# This script runs all the tests for all projects in the workspace

set -euo pipefail

# Keep the all-workspace entrypoint usable on developer machines and CI
# runners with bounded disk. Callers may override these defaults explicitly.
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"
export CARGO_INCREMENTAL="${CARGO_INCREMENTAL:-0}"
export CARGO_PROFILE_TEST_DEBUG="${CARGO_PROFILE_TEST_DEBUG:-0}"
export CARGO_TERM_COLOR="${CARGO_TERM_COLOR:-never}"

# Preparation and Cargo must use the same checkout regardless of the caller cwd.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORKSPACE_ROOT="$(dirname "$SCRIPT_DIR")"
cd "$WORKSPACE_ROOT"

# PARROT_PREPARE_CRAWLER=0 reuses both the business receipt and gateway builds.
if [[ "${PARROT_PREPARE_CRAWLER:-1}" != "0" ]]; then
    # The cargo test invocation below always runs the default test profile.
    make --no-print-directory prepare-workspace-tests MODE=fast RELEASE=0
fi

echo "Running all tests (excluding doctests)..."

# Run tests for all workspace members with doctests disabled
cargo test --locked --workspace --all-targets --lib --bins --tests --benches

echo "All tests completed successfully!"
