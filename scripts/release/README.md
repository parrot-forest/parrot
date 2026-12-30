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
The release workspace combines the 39 entries in the ordered `MANIFESTS` plan,
including the two forks, so Cargo can generate their checksums in dependency
order. It takes package sources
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
The script checks embedded Parrot dependencies against candidate archives
and checks third-party versions, registry sources and SHA-256 values against
the committed release lock. Each embedded dependency must resolve uniquely,
be reachable from the crate root and have a corresponding edge in the release
lock. The union of package identities must cover the pinned inventory.
The script builds the extracted sources with temporary workspace path
overrides, checks for a single registry Tokio and runs quickstart.

The output includes `release.cdx.json`, a CycloneDX 1.5 inventory of the
packaged Cargo lockfiles. It records crate package URLs, SHA-256 values and
the union of dependency edges across all archives. Development and target
dependencies can appear even when unused by the installed binaries. A local
workspace dependency omitted by Cargo during packaging contributes no edge
unless an archive actually records it. Third-party digests come from locked
registry records. Only the selected installation needs the corresponding
archive bytes. This inventory covers Cargo packages and does not establish
binary composition, license compatibility or vulnerability status.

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

## Packaged PostgreSQL scenarios

For a publishable rehearsal, set `PARROT_ORCHESTRATION_DATABASE_URL` to an
isolated, disposable PostgreSQL 17 database. The tests create tables and write
test data. Start with a fresh output directory and run the following command.

```sh
python3 -B scripts/check_release_archives.py --release-install --postgres-contracts --output-dir /tmp/parrot-release
```

The database flag adds two exact selections to the six default consumer runs.
The Scheme fixture resumes an approval with a new pool and VM. The MCP fixture
checks four Provider settlement paths using a mock provider and real SQL.
Both use the same offline registry, exported sources and frozen consumer
locks as the default run. Cargo's `--offline` setting still allows the tests
to reach the configured database. Keep the `postgres` entries in
`orchestration.json` together with the `orchestration-locks/*.postgres`
transcripts. The verifier checks names, counts, feature, lock and transcript
digests before publication. The evidence inherits the trust of the CI runner.

Local runs without the flag can perform read-only preflight. They lack the
PostgreSQL evidence required by the publish step. The database URL is needed
only for the rehearsal.

## Read-only registry preflight

After the rehearsal, run this command at the same commit. It requires network
access to the public crates.io API and needs no registry token.

```sh
python3 -B scripts/publish_crates.py --verified-dir /tmp/parrot-release --preflight
```

The command checks local archive digests, commit, release lock and CycloneDX
inventory before issuing any registry requests. It prints JSON with a row
per package in release order. Only an HTTP 404 counts as `missing`. An
existing, active version with identical bytes is `matched`. A `conflict`
requires version review, including generated locks and downstream packages.
A `yanked` version cannot be reused. An `error` means the lookup could not
establish identity or availability. Recheck those rows before proceeding.

Exit code 0 means all rows are matched or missing. Conflicts, withdrawals
and lookup errors produce a full report and exit code 1. A local verification
failure stops before the report. This snapshot grants no publication authority.
The separate `--publish` command requires `--native-dir` and a registry token,
revalidates all evidence and queries the registry again before uploading.

## Native release evidence

On Linux GNU, use the verified directory from a `--release-install` run.
Set `PATCH` to the reviewed, extracted Tokio directory. The full native
run needs a C compiler. The second command rechecks the results offline.

```sh
python3 -B scripts/check_native_runtime_dependency.py --verified-dir /tmp/parrot-release \
  --patch-dir "$PATCH" --output-dir /tmp/native-contracts --target-dir /tmp/native-build
python3 -B scripts/release_native.py --verified-dir /tmp/parrot-release --native-dir /tmp/native-contracts
```

Keep both result directories from the same trusted run. The publication
script requires `--native-dir` and rechecks the archive hashes, source and
installation records, patch lock, six loader reports and ten finalizer
reports covering Debug and Release. Reduced checks cannot authorize publication.
Retain the migration snapshots and each test's Cargo.lock with the report.
Verification compares both inputs after selection, rollback and reapplication,
checks the registry and patched Tokio identities, and checks that each phase
uses its own target directory and the expected execution lock in both profiles.
These local consistency checks depend on the integrity of the runner and files.
They provide no signature or independent authentication.

The publish step rebuilds the inventory from the verified archives in a fresh
directory and requires byte equality before any registry lookup or upload.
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

## Directory upgrade rehearsal

Use a checkout containing commit `0a19225efbcfd6da5de031cbba232b54212c2002`,
or point `--history` at a clone containing that commit. Run from the current
checkout with a new result path for each invocation.

```sh
python3 scripts/check_directory_upgrade.py --output /tmp/directory-debug.json
python3 scripts/check_directory_upgrade.py --release --output /tmp/directory-release.json
```

The check requires Linux or macOS, Python 3.12 and the pinned Rust toolchain.
It verifies the old source inventory before compiling it. Each revision gets
its own empty Cargo target and intermediate build directory. The check verifies
the source and output paths reported by Cargo and rejects a cached first build
of `parrot-remote`. The `libraries` and `processes.libraries` fields record the
old and current library SHA-256 hashes for the reader and node builds respectively.
Each pair must differ. The two stages can use different feature sets.

Both single-voter
and three-voter groups start with a journal (PRAFT02) or a checkpoint with a
later log entry (PRAFT03). Both formats carry business entries and request
receipts. The current membership CLI converts each replica to PRAFT04.

The three-voter drill limits the second migration process to a 32-byte file
with `RLIMIT_FSIZE`. It verifies the interrupted checkpoint, rejects the wrong
electorate and retries the conversion. The restored old group and the upgraded
group each elect a new leader with the old leader offline, commit with two
votes, then replace an uncommitted entry on the returning voter. Both groups
reopen all replicas and check values and request receipts. This uses temporary
storage and delivers Raft messages in memory.

The same command also starts three historical node processes on loopback TCP
with temporary mTLS certificates. A current client checks a quorum read and
the same committed receipt on every voter. The drill stops the group, copies
the data, migrates all replicas, and restores the stopped backup separately.
Both the historical and upgraded groups accept a different second value,
restart and verify the exact result. A separate example built in the temporary
historical workspace with its locked dependencies then connects under the same
client identity. It checks both previous receipts, retries each request, tests
conflicting payloads and writes a third value. After another full restart the
current client verifies the three receipts on each voter and retries the old
client's write. Each run records the five process binary hashes, consumer source
hash and both sets of receipts in the output JSON. The network check requires loopback
access. It covers neither mixed-version voting nor power loss after rename.

For an offline conversion, stop traffic and every old voter before copying
any replica. Keep a verified backup of every data directory with its matching
old binary and configuration. Preserve the complete old electorate in
`initial_voters` and include all voters in the configured replication roster.
With all nodes still stopped, run `parrot-membership migrate CONFIG` once per
replica. A retry with the same binding must report `converted=false`. Check
the new state and configuration on all replicas before resuming traffic.

If conversion fails before cutover, keep traffic and all replicas stopped.
Preserve the failed copies for diagnosis. After correcting the cause of a
short write, retry the CLI with the same validated configuration on every
replica. Leave any partial `raft.next` in place for the CLI to handle. If the
configuration or committed state cannot be validated, restore the complete
set of stopped backups with the old configuration and binaries. Never combine
an old backup with converted replicas. Confirm directory values and request identities
before reopening writes. Old readers reject PRAFT04. After new writes, restoring
the earlier backup would discard acknowledged changes. This drill provides no
lossless downgrade after cutover.
