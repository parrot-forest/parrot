// SPDX-License-Identifier: AGPL-3.0-only
//! Exercise the original component binary alongside the current guest.
#![cfg(feature = "runtime")]

use parrot_wasm::{
    runtime::LinearMemoryBudget, ComponentError, HostCtx, WasmComponent, WasmConfig, WasmRuntime,
};

const OLD: &[u8] = include_bytes!("fixtures/historical-b8483f58.wasm");
const CURRENT: &[u8] = include_bytes!("fixtures/fixture-component.wasm");

fn runtime() -> (WasmRuntime, LinearMemoryBudget) {
    let budget = LinearMemoryBudget::new(64 * 1024 * 1024).unwrap();
    let runtime = WasmRuntime::new_with_memory_budget(
        WasmConfig {
            epoch_deadline: 1000,
            ..Default::default()
        },
        Default::default(),
        budget.clone(),
    )
    .unwrap();
    (runtime, budget)
}

async fn instantiate(
    runtime: &WasmRuntime,
    bytes: &[u8],
    path: &str,
    asynchronous: bool,
) -> Result<WasmComponent, ComponentError> {
    let ctx = HostCtx {
        self_path: path.into(),
        ..Default::default()
    };
    if asynchronous {
        runtime
            .prepare_bytes(bytes)?
            .instantiate_async(ctx, None)
            .await
    } else {
        runtime.instantiate_bytes(bytes, ctx)
    }
}

async fn ask(guest: &mut WasmComponent, key: &str, data: &[u8]) -> Result<Vec<u8>, ComponentError> {
    if guest.uses_async() {
        guest.handle_async(key, data, None).await
    } else {
        guest.handle(key, data)
    }
}

async fn switch_guests(asynchronous: bool) {
    let (runtime, budget) = runtime();
    for (path, bytes, historical) in [
        ("/old", OLD, true),
        ("/current", CURRENT, false),
        ("/rollback", OLD, true),
    ] {
        let mut guest = instantiate(&runtime, bytes, path, asynchronous)
            .await
            .unwrap();
        assert_eq!(guest.uses_async(), asynchronous);
        assert!(budget.used_bytes() > 0);
        if asynchronous {
            guest.on_start_async(None).await.unwrap();
        } else {
            guest.on_start().unwrap();
        }
        assert_eq!(ask(&mut guest, "started", &[]).await.unwrap(), [1]);
        assert_eq!(ask(&mut guest, "self", &[]).await.unwrap(), path.as_bytes());
        let payload = [0, 128, 255, 42];
        assert_eq!(ask(&mut guest, "echo", &payload).await.unwrap(), payload);
        assert_eq!(
            ask(&mut guest, "counter", &[]).await.unwrap(),
            0u64.to_le_bytes()
        );
        if asynchronous {
            guest.tell_async("bump", &[7], None).await.unwrap();
        } else {
            guest.tell("bump", &[7]).unwrap();
        }
        let pages = ask(&mut guest, "memory-pages", &[]).await;
        if historical {
            assert_eq!(
                pages.unwrap_err(),
                ComponentError::Trap("unknown type_key: memory-pages".into())
            );
        } else {
            let pages = u64::from_le_bytes(pages.unwrap().try_into().unwrap());
            assert_eq!(pages * 65536, budget.used_bytes() as u64);
        }
        // A guest-declared error must not poison or reset the instance.
        assert_eq!(
            ask(&mut guest, "state", &[]).await.unwrap(),
            8u64.to_le_bytes()
        );
        assert_eq!(ask(&mut guest, "drained", &[]).await.unwrap(), [0]);
        if asynchronous {
            guest.on_drain_async(None).await.unwrap();
        } else {
            guest.on_drain().unwrap();
        }
        // This invokes the raw fixture for observation, below actor admission.
        assert_eq!(ask(&mut guest, "drained", &[]).await.unwrap(), [1]);
        drop(guest);
        assert_eq!(budget.used_bytes(), 0);
    }
}

#[tokio::test]
async fn original_guest_upgrades_and_rolls_back_synchronously() {
    switch_guests(false).await;
}

#[tokio::test]
async fn original_guest_upgrades_and_rolls_back_asynchronously() {
    switch_guests(true).await;
}

#[tokio::test]
async fn incompatible_guest_interfaces_release_memory_and_leave_old_guest_usable() {
    let (runtime, budget) = runtime();
    for interface in ["ctx", "handler"] {
        // Keep the binary well formed and change only the interface version.
        let label = format!("parrot:component/{interface}@0.1.0");
        let mut bytes = OLD.to_vec();
        for (i, window) in OLD.windows(label.len()).enumerate() {
            if window == label.as_bytes() {
                bytes[i + label.len() - 3] = b'2';
            }
        }
        assert_ne!(bytes, OLD);
        for asynchronous in [false, true] {
            runtime
                .prepare_bytes(&bytes)
                .expect("structurally valid guest");
            let error = instantiate(&runtime, &bytes, "/wrong", asynchronous)
                .await
                .unwrap_err();
            let ComponentError::AbiVersion(reason) = error else {
                panic!("expected interface mismatch, got {error:?}");
            };
            assert!(
                reason.contains(&format!("parrot:component/{interface}")),
                "{reason}"
            );
            assert_eq!(budget.used_bytes(), 0);
            let mut old = instantiate(&runtime, OLD, "/restored", asynchronous)
                .await
                .unwrap();
            assert_eq!(ask(&mut old, "self", &[]).await.unwrap(), b"/restored");
            drop(old);
            assert_eq!(budget.used_bytes(), 0);
        }
    }
}
