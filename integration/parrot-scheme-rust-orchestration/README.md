# parrot-scheme-rust orchestration integration

This fixture is intentionally outside the Parrot Cargo workspace. It consumes
the canonical `parrot-orchestration-scheme-adapter` and the published
`parrot-scheme-rust` API through public interfaces only. The local
`interop/scheme` crate supplies the resident host integration used by the
adapter.

Run it from the Parrot repository with:

```sh
cargo test --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --locked
```

All paths in the manifest are relative to this repository. No personal
checkout path, per-call OS thread, or per-call Tokio runtime is required. The
Parrot workspace itself remains VM-independent.

The tests cover canonical Datum roundtrip, Rust runtime execution through a
`SchemeNode`, cancellation propagation, and the public VM API boundary. The CI
`scheme-contracts` job runs this manifest directly on Ubuntu and macOS in both
debug and release matrix entries.

