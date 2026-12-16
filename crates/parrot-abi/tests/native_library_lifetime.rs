// SPDX-License-Identifier: AGPL-3.0-only
//! A child process tests the last library owner, including its C finalizer.
//! A crash/early unmap must fail the parent test, never kill the test harness.
#![cfg(all(feature = "loader", any(target_os = "linux", target_os = "macos")))]
#[path = "../../parrot-remote/tests/support/exact_command.rs"]
mod exact_command;

use parrot_abi::{DylibLoader, UnloadError};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn wait_for(value: &AtomicU64, expected: u64) {
    let end = Instant::now() + Duration::from_secs(10);
    while value.load(Ordering::Acquire) != expected {
        assert!(
            Instant::now() < end,
            "native observation did not reach {expected}"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn child(mode: &str) {
    // AtomicU64 has the layout of u64 with atomic alignment, compatible with
    // this C11 fixture on the two supported 64-bit platforms. Shared storage
    // stays alive through the image finalizer; no native pointer is read back.
    let counts: Arc<[AtomicU64; 4]> = Arc::new(std::array::from_fn(|_| AtomicU64::new(0)));
    let path = std::path::PathBuf::from(std::env::var_os("PARROT_NATIVE_LIFETIME_IMAGE").unwrap());
    let h = unsafe { DylibLoader::load(&path, "") }.unwrap();
    DylibLoader
        .construct(&h, &(counts.as_ptr() as usize).to_string())
        .unwrap();
    let rescue = counts.clone();
    let watchdog = std::thread::spawn(move || {
        let end = Instant::now() + Duration::from_secs(10);
        while rescue[1].load(Ordering::Acquire) == 0 && Instant::now() < end {
            std::thread::sleep(Duration::from_millis(1));
        }
        rescue[1].store(1, Ordering::Release);
        let end = Instant::now() + Duration::from_secs(10);
        while rescue[3].load(Ordering::Acquire) == 0 && Instant::now() < end {
            std::thread::sleep(Duration::from_millis(1));
        }
        if rescue[3].load(Ordering::Acquire) == 0 {
            // A broken implementation may leave a callback alive after a test
            // assertion panics. Pin its host memory instead of causing test UB.
            std::mem::forget(rescue);
        }
    });
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        if matches!(mode, "blocking" | "await") {
            counts[1].store(1, Ordering::Release);
            let report = if mode == "blocking" {
                DylibLoader.unload_blocking(h)
            } else {
                DylibLoader.unload(h, Duration::from_secs(10)).await
            }
            .unwrap();
            assert_eq!(report.drained, 1);
            // Read immediately on return. Waiting here would allow a receipt
            // issued before the last handle closed to pass.
            for (index, phase) in [(0, "drain"), (2, "destroy"), (3, "close")] {
                assert_eq!(counts[index].load(Ordering::Acquire), 1, "{phase}");
            }
            return;
        }
        let mut cleanup = Box::pin(DylibLoader.unload(h, Duration::from_millis(50)));
        if mode == "timeout" {
            assert_eq!(cleanup.await, Err(UnloadError::TimedOut));
        } else {
            std::future::poll_fn(|cx| {
                assert!(cleanup.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            drop(cleanup);
        }
        wait_for(&counts[0], 1);
        assert_eq!(
            counts[1].load(Ordering::Acquire),
            0,
            "watchdog had to release a blocked runtime"
        );
        assert_eq!(
            counts[2].load(Ordering::Acquire),
            0,
            "active instance destroyed"
        );
        assert_eq!(
            counts[3].load(Ordering::Acquire),
            0,
            "active library closed"
        );
        counts[1].store(1, Ordering::Release);
        wait_for(&counts[3], 1);
        assert_eq!(counts[0].load(Ordering::Acquire), 1);
        assert_eq!(counts[2].load(Ordering::Acquire), 1);
    });
    watchdog.join().unwrap();
}

fn compile(image: &std::path::Path, define: &str) {
    compile_linked(image, define, None)
}

fn compile_linked(image: &std::path::Path, define: &str, dependency: Option<&std::path::Path>) {
    let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/lifetime.c");
    let output = std::process::Command::new("cc")
        .args(["-std=c11", "-Wall", "-Wextra", "-Werror", "-fPIC"])
        .arg(if cfg!(target_os = "macos") {
            "-dynamiclib"
        } else {
            "-shared"
        })
        .args((!define.is_empty()).then(|| format!("-D{define}")))
        .arg(source)
        .args(dependency)
        .arg("-o")
        .arg(image)
        .output()
        .expect("C compiler required for the independent ABI fixture");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn metadata(define: &str, check: impl Fn(Result<parrot_abi::DylibHandle, parrot_abi::LoadError>)) {
    use sha2::{Digest, Sha256};
    let dir = tempfile::tempdir().unwrap();
    let image = dir
        .path()
        .join(format!("meta.{}", std::env::consts::DLL_EXTENSION));
    compile(&image, define);
    let bytes = std::fs::read(&image).unwrap();
    let digest = hex::encode(Sha256::digest(&bytes));
    let snapshot =
        parrot_abi::NativeArtifact::prepare(&image, &digest, Default::default()).unwrap();
    // SAFETY: trusted C fixture with static metadata storage and valid hooks.
    // The negative cases change only the exported name or checked metadata fields.
    check(unsafe { DylibLoader::load(&image, &digest) });
    std::fs::remove_file(image).unwrap();
    check(unsafe { snapshot.load() });
}

#[test]
fn current_metadata_loads_from_original_and_retained_copy() {
    metadata("", |result| assert_eq!(result.unwrap().name, "lifetime"));
}

#[test]
fn dependency_cannot_supply_the_components_required_metadata() {
    use parrot_abi::{LoadError, NativeArtifact};
    use sha2::{Digest, Sha256};
    let dir = tempfile::tempdir().unwrap();
    let ext = std::env::consts::DLL_EXTENSION;
    let owner = dir.path().join(format!("owner.{ext}"));
    let importer = dir.path().join(format!("importer.{ext}"));
    compile(&owner, "");
    compile_linked(&importer, "METADATA_IMPORTER", Some(&owner));
    // SAFETY: both images are built above. Prove that ordinary dlsym finds
    // the dependency's real descriptor through the importer.
    unsafe {
        let lib = libloading::Library::new(&importer).unwrap();
        let imported = lib
            .get::<unsafe extern "C" fn() -> *const parrot_abi::AbiMeta>(b"imported_metadata")
            .unwrap();
        let meta = lib
            .get::<*const parrot_abi::AbiMeta>(b"PARROT_ABI_META")
            .unwrap();
        assert_eq!(imported(), *meta);
        assert_eq!((**meta).try_name_str(), Some("lifetime"));
    }
    let digest = hex::encode(Sha256::digest(std::fs::read(&importer).unwrap()));
    let retained = NativeArtifact::prepare(&importer, &digest, Default::default()).unwrap();
    // SAFETY: neither image has changed. Only the owner defines ABI hooks.
    let direct = unsafe { DylibLoader::load(&importer, &digest) };
    let staged = unsafe { retained.load() };
    for result in [direct, staged] {
        assert_eq!(
            result.unwrap_err(),
            LoadError::Symbol("metadata is not owned by the component".into())
        );
    }
    let handle = unsafe { DylibLoader::load(&owner, "") }.unwrap();
    assert_eq!(handle.name, "lifetime");
}

#[test]
fn bare_filename_loads_the_scanned_file_and_accepts_its_aliases() {
    const CHILD: &str = "PARROT_NATIVE_LOCAL_PATH_CHILD";
    if let Some(digest) = std::env::var_os(CHILD) {
        let load = |name: &str| {
            // SAFETY: the parent built all three paths in this private directory.
            unsafe { DylibLoader::load(std::path::Path::new(name), digest.to_str().unwrap()) }
                .unwrap()
        };
        let original = load("local-component");
        assert_eq!(original.name, "lifetime");
        for alias in ["local-link", "local-hardlink"] {
            assert_eq!(load(alias).name, original.name);
        }
        return;
    }
    use sha2::{Digest, Sha256};
    let dir = tempfile::tempdir().unwrap();
    let image = dir.path().join("local-component");
    compile(&image, "");
    std::os::unix::fs::symlink(&image, dir.path().join("local-link")).unwrap();
    std::fs::hard_link(&image, dir.path().join("local-hardlink")).unwrap();
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command.current_dir(dir.path()).env(
        CHILD,
        hex::encode(Sha256::digest(std::fs::read(&image).unwrap())),
    );
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(exact_command::run(
            "bare_filename_loads_the_scanned_file_and_accepts_its_aliases",
            command,
            Duration::from_secs(30),
        ));
}

#[test]
fn incompatible_metadata_preserves_both_versions() {
    use parrot_abi::{LoadError, PARROT_ABI_VERSION};
    assert_eq!(PARROT_ABI_VERSION, 1);
    metadata("FIXTURE_METADATA=2,1,NULL,0", |result| {
        assert_eq!(
            result.unwrap_err(),
            LoadError::AbiVersion { dylib: 2, host: 1 }
        );
    });
    metadata("FIXTURE_METADATA=1,2,NULL,0", |result| {
        assert_eq!(
            result.unwrap_err(),
            LoadError::ParrotMin { min: 2, host: 1 }
        );
    });
}

#[test]
fn absent_metadata_reports_lookup_failure() {
    metadata("PARROT_ABI_META=OTHER_EXPORT", |result| {
        let error = result.unwrap_err();
        assert!(matches!(error, parrot_abi::LoadError::Symbol(_)));
        let text = error.to_string();
        assert!(
            text.contains("PARROT_ABI_META") && text.contains("lookup failed"),
            "{text}"
        );
    });
}

fn invalid_name(define: &str, reason: &str) {
    metadata(define, |result| {
        let error = result.unwrap_err();
        assert!(matches!(error, parrot_abi::LoadError::Symbol(_)));
        let text = error.to_string();
        assert!(
            text.contains("PARROT_ABI_META") && text.contains(reason),
            "{text}"
        );
        assert!(
            !text.contains("missing") && !text.contains("lookup failed"),
            "{text}"
        );
    });
}

#[test]
fn nonempty_null_name_is_distinct_from_missing_metadata() {
    invalid_name("FIXTURE_METADATA=1,1,NULL,1", "null");
}

#[test]
fn invalid_utf8_is_distinct_from_missing_metadata() {
    invalid_name(r#"FIXTURE_METADATA=1,1,(const uint8_t *)"\xff",1"#, "UTF-8");
}

#[test]
fn last_library_owner_survives_timeout_and_cancellation() {
    if let Ok(mode) = std::env::var("PARROT_NATIVE_LIFETIME_CHILD") {
        assert!(matches!(
            mode.as_str(),
            "timeout" | "cancel" | "blocking" | "await"
        ));
        child(&mode);
        return;
    }
    let dir = std::env::temp_dir().join(format!("parrot-native-lifetime-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _owned_directory = Cleanup(dir.clone());
    let image = dir.join(if cfg!(target_os = "macos") {
        "lifetime.dylib"
    } else {
        "lifetime.so"
    });
    compile(&image, "");
    for mode in ["timeout", "cancel", "blocking", "await"] {
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command
            .env("PARROT_NATIVE_LIFETIME_CHILD", mode)
            .env("PARROT_NATIVE_LIFETIME_IMAGE", &image);
        // The native gate has its own 10-second watchdog. Allow first-time macOS image verification.
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(exact_command::run(
                "last_library_owner_survives_timeout_and_cancellation",
                command,
                Duration::from_secs(300),
            ));
        println!("native lifetime verified: {mode}");
    }
}
