# Rust release rehearsal

Use the toolchain in `rust-toolchain.toml` and Python 3.12. Commit the package
inputs first. Run these commands from the repository root with a fresh output
directory outside the checkout.

```sh
python3 -B -m unittest discover -s scripts/tests -p test_release_archives.py -v
python3 -B scripts/check_release_archives.py --output-dir /tmp/parrot-release
```

Add `--offline` on a machine with the complete Cargo registry cache. The test
uses two ephemeral loopback listeners and needs no registry credentials.
The release workspace combines the ten public crates and two forks so Cargo
can generate their checksums in dependency order. It takes package sources
from the Git commit, records the commit and release lock digest in
`source.json`, and keeps the repository's native Tokio patch out of the public
build. For native plugin applications see [Tokio patch distribution](../../TOKIO_PATCH.md).

The release lock next to this file also covers the forks' development
dependencies. After changing package versions or dependencies, commit the
input changes, run `python3 scripts/check_release_archives.py --refresh-lock`,
review the lock diff, commit it and repeat the rehearsal. The normal build
requires this lock. The output lock belongs to the extracted consumer
workspace and can differ from the release lock.

Packaging skips Cargo's per-package build during the multi-package operation.
The script checks all embedded Parrot dependency digests, builds from the
extracted sources and runs quickstart. This stage uses temporary workspace
path overrides and checks for a single registry Tokio.

Installation uses a separate, empty Cargo home and build directory. Cargo
installs the exact version of parrot-node by name with `--frozen`. A local
registry replaces crates.io for this command only. It contains the candidate
archives and the third-party packages selected by the embedded node lock.
This step requires the pinned Cargo toolchain and the standard crates.io
sparse index cache. Missing records and unknown cache formats fail the run.
Run with `--release-install` for the optimized binaries exercised by CI.
Local runs default to debug binaries. Both modes run a two-node full probe.
The installed membership tool also converts a fixed local directory replica.
It must reject an active owner and wrong voters, accept a repeated conversion
without rewriting the state, and allow the new voter to restart.
The installation receipt records the target, profile and executable digests.
No package is uploaded. Downloads from the public registry, native plugin
unload and release signing require separate checks.

Manual CI runs default to rehearsal. Only an explicit live run or a matching
release tag should have access to the registry token. Review all versions
before a live run. Any existing release must match the verified bytes exactly,
including generated metadata. A changed archive requires version review.
Cargo packages and verifies each pending crate again without the token after
its dependencies become available. The upload skips this second build in
the credential-bearing process. Cargo recreates the package during upload.
The registry checksum must match before the next crate is attempted.
Individual uploads are irreversible and a later failure can leave a partial
release. Retry only with the same verified inputs after checking the registry.
