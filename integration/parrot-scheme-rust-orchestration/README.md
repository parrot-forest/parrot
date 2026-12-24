# parrot-scheme-rust orchestration integration

This fixture is intentionally outside the Parrot Cargo workspace. It links
the stable `parrot-orchestration-scheme-api` crate to the sibling
`parrot-scheme-rust` VM through public APIs only.

Run it from the Parrot repository with:

```sh
cargo test --manifest-path integration/parrot-scheme-rust-orchestration/Cargo.toml --locked
```

The relative dependency expects the sibling checkout at
`/Users/biluochun/work/error.d/project/parrot-scheme-rust`. A different
checkout can run the same fixture by replacing that path in the manifest or by
copying the fixture into a validation workspace. The Parrot workspace itself
does not depend on the VM, so a clean Parrot clone remains VM-independent.

The tests cover Scheme creation, execution, observation, Rust procedure calls,
pending continuation, cancellation propagation, structured errors, capability
and budget rejection, and engine/fiber cleanup.

