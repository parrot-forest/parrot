# Tokio patch distribution

Parrot maintains its Tokio changes in `vendor/tokio`. Cargo uses one package
named `tokio`. The public Parrot crates use ordinary Tokio features. The
patched dependency is distributed as source, with publication disabled.
Linux GNU applications using native plugins should pin the reviewed source.
Registry Tokio 1.54.2 stalled in seven of sixteen finalizer probes.

| Release | SHA-256 |
|---|---|
| Upstream tokio-1.53.3.crate | `ce3335fa71841cda333a58d7615b03901380ecf09d59b3296d21f8bbac0dde4e` |
| parrot-tokio-1.53.3-r1.tar.gz | `db50778981e457e0155b20a6f0e8507519e0fd83eb236565ad148c7dcd960c31` |

## Application setup

Obtain the archive from a successful trusted CI run or build from a pinned
Parrot checkout with Python 3.11+. Compare the archive hash with this record
from the trusted revision. A checksum supplied alongside an untrusted download
cannot authenticate it. Extract into a clean application directory. Keep the
original license and notices. The archive contains only the Tokio source tree.

```sh
shasum -a 256 parrot-tokio-1.53.3-r1.tar.gz
tar -xzf parrot-tokio-1.53.3-r1.tar.gz
```

In the application workspace root, merge the following entries into the manifest.
The patch belongs in the workspace root. Put the feature requirement in a member
that builds the native host, including in a virtual workspace. Retain other
Tokio features needed by the application.

```toml
[patch.crates-io]
tokio = { path = "vendor/tokio" }

[dependencies]
tokio = { version = "=1.53.3", features = ["parrot-native-progress"] }
```

For an existing single Tokio lock, update and verify from the application root.
Set `PARROT` to the matching checkout and `HOST` to the Cargo package name of
the application member that loads native plugins. Review any version constraint conflicts
before upgrading. Commit the application lock and vendored source together.

```sh
cargo update -p tokio --precise 1.53.3
python3 "$PARROT/scripts/tokio_patch.py" --source vendor/tokio --workspace . --native-package "$HOST"
cargo test --locked
```

Run the check for each native host. The strict check requires an unconditional
normal dependency with the exact version and explicit feature above. It accepts
workspace inheritance. A dev dependency or another member enabling the feature
cannot protect a production host after a lock update. Without `--native-package`
the command checks the shared Tokio source identity only. Keep the Linux runtime
tests in the deployment pipeline as well.

## Migration rehearsal

On Linux GNU with a C compiler, run this from the Parrot checkout. Use
fresh output paths. To exercise a release candidate, add `--verified-dir`
with the output of the [release rehearsal](scripts/release/README.md).

```sh
python3 -B scripts/check_native_runtime_dependency.py \
  --output-dir /tmp/parrot-native-receipts --target-dir /tmp/parrot-native-target
```

The external ABI example starts from a registry Tokio 1.53.2 lock. The
check selects the reviewed patch, restores the original manifest and lock,
then reapplies the selected pair. Each phase uses its own build directory.
The pairs under `migration/` must match byte for byte after restoration.
Each phase runs in Debug and Release. In each profile it loads a private C
fixture twice through the public Parrot ABI.
The test checks binary replies, quarantine, explicit and automatic drain,
destruction and finalizer completion. Both patched phases additionally run
all 16 progress tests per profile while an independent C finalizer holds the
loader lock. The independent patched ABI, App and Node consumers must also
pass those 16 probes in each profile.

The registry rollback checks synchronous loading only. It cannot certify
runtime progress during concurrent unload. Production rollback for a native
host still needs the previously validated patched application and runtime.
On macOS, add `--loader-only` for the three-phase synchronous ABI drill
with a C compiler. Its report uses the `synchronous-loader` scope. It skips
GNU finalizer progress and the separate consumer executables. Only the full
Linux GNU run qualifies for release. The `--resolution-only` mode skips
compilation, loading and rollback.

## Maintenance

1. Keep the previously validated application, lockfile and archive as a set.
   Roll back all three together if validation or rollout fails.
2. For each upstream upgrade, verify the crates.io archive checksum and preserve
   upstream license files. Review all changes against `vendor/tokio/UPSTREAM.json`,
   reapply only the required changes and review the individual hashes in
   `scripts/tokio-patch.lock.json`. Increment the revision for every source change.
   Keep prior archives immutable. Update CI's upstream download and both hashes.
3. Build twice in clean directories. Verify the extracted tree and single Tokio
   identity. Run [the complete patch contracts](vendor/tokio/PARROT_PATCH.md),
   external consumers, Debug and Release native tests, and application smoke tests.
   Keep the public registry test results separate. CI artifacts expire, so retain
   the verified archive and digest with any deployment that requires the patch.
4. Track upstream fixes per capability. Remove the patch only after public Tokio
   passes the same contracts including the cold-worker, caller and synchronous
   unload cases, and after a clean consumer migration and rollback drill.
   No CI job publishes the vendored Tokio crate.
