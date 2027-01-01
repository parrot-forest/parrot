// SPDX-License-Identifier: AGPL-3.0-only
use parrot_api::types::BoxedMessage;
use parrot_app::assemble::ParrotAppHook;
use parrot_remote::{
    codec_registry::CodecRegistry, error::ErrCode, handshake::caps, pb::AkkaEnvelope,
};

const HOOK: &str = "bin:app.hook#v1";
const PB: &str = "pb:parrot.protocol.v1.AkkaEnvelope";
const CARRIER: &str = "bin:parrot.RoutedWire#v1";
const PROXY: &str = "bin:parrot.app.cloud-proxy.";

fn cloud<T: Send + 'static>(suffix: &str, value: T, fixed: &[u8]) {
    let r = CodecRegistry::global();
    let key = format!("{PROXY}{suffix}#v1");
    let (actual, bytes) = r
        .encode_outgoing(&(Box::new(value) as BoxedMessage))
        .unwrap();
    assert_eq!(actual, key);
    assert_eq!(bytes, fixed, "{key}");
    let back = r.decode_incoming(&key, fixed).unwrap();
    assert!(back.is::<T>());
    assert_eq!(
        r.encode_outgoing(&back).unwrap(),
        (key.clone(), fixed.to_vec())
    );
    let mut extra = fixed.to_vec();
    extra.push(0xff);
    assert!(
        matches!(r.decode_incoming(&key, &extra), Err(ErrCode::CodecError)),
        "{key}"
    );
    assert!(matches!(
        r.decode_incoming(&key.replace("#v1", "#v2"), fixed),
        Err(ErrCode::UnknownTypeKey)
    ));
    if !fixed.is_empty() {
        assert!(matches!(
            r.decode_incoming(&key, &fixed[..fixed.len() - 1]),
            Err(ErrCode::CodecError)
        ));
    }
}

#[test]
fn cloud_proxy_requests_and_replies() {
    use parrot_app::durable::*;
    fn response<T: parrot_api::Message<Result = R>, R>() {}
    response::<CloudProxySubmit, CloudProxyAccepted>();
    response::<CloudProxySubmitIdempotent, CloudProxyAccepted>();
    response::<CloudProxySubmitBatch, CloudProxyBatchResult>();
    response::<CloudProxyLookupSubmission, CloudProxySubmissionReceipt>();
    response::<CloudProxyInspectAdmission, CloudProxyAdmissionStats>();
    response::<CloudProxyInspectStorage, CloudProxyStorageStats>();
    response::<CloudProxyInspect, CloudProxyStatus>();
    response::<CloudProxyDrain, CloudProxyStatus>();
    let submit = CloudProxySubmit {
        type_key: "x".into(),
        payload: vec![0, 255].into(),
    };
    cloud("submit", submit.clone(), &[1, 120, 2, 0, 255]);
    cloud(
        "submit-idempotent",
        CloudProxySubmitIdempotent {
            request_id: "A".into(),
            type_key: "x".into(),
            payload: vec![255].into(),
        },
        &[1, 65, 1, 120, 1, 255],
    );
    cloud(
        "submit-batch",
        CloudProxySubmitBatch {
            messages: vec![submit],
        },
        &[1, 1, 120, 2, 0, 255],
    );
    cloud(
        "submit-batch",
        CloudProxySubmitBatch { messages: vec![] },
        &[0],
    );
    cloud(
        "batch-result",
        CloudProxyBatchResult {
            outcomes: vec![Ok(CloudProxyAccepted { sequence: 1 }), Err("x".into())],
        },
        &[2, 0, 1, 1, 1, 120],
    );
    cloud(
        "accepted",
        CloudProxyAccepted { sequence: u64::MAX },
        &[253, 255, 255, 255, 255, 255, 255, 255, 255],
    );
    cloud("inspect", CloudProxyInspect, &[]);
    cloud("drain", CloudProxyDrain, &[]);
    cloud(
        "lookup-submission",
        CloudProxyLookupSubmission {
            request_id: "A".into(),
        },
        &[1, 65],
    );
    cloud(
        "submission-receipt",
        CloudProxySubmissionReceipt(None),
        &[0],
    );
    cloud("inspect-storage", CloudProxyInspectStorage, &[]);
    cloud("inspect-admission", CloudProxyInspectAdmission, &[]);
    cloud(
        "admission-stats",
        CloudProxyAdmissionStats {
            used_bytes: 1,
            max_inflight_bytes: 300,
            max_request_bytes: 2,
        },
        &[1, 251, 44, 1, 2],
    );
    cloud(
        "storage-stats",
        CloudProxyStorageStats {
            acceptance_syncs: 1,
            last_group_records: 2,
        },
        &[1, 2],
    );
    cloud(
        "status",
        CloudProxyStatus {
            pending: 1,
            last_enqueued: 3,
            last_acked: 2,
            attempts: 4,
            draining: true,
            closed: false,
            last_error: Some("x".into()),
            terminal_error: None,
        },
        &[1, 3, 2, 4, 1, 0, 1, 1, 120, 0],
    );
}

#[test]
fn carrier_preserves_opaque_bytes_until_the_endpoint_validates_records() {
    let r = CodecRegistry::global();
    for bytes in [&[][..], &[1, 0, 255], &[2, 0, 255]] {
        let msg = r.decode_incoming(CARRIER, bytes).unwrap();
        assert_eq!(
            r.encode_outgoing(&msg).unwrap(),
            (CARRIER.into(), bytes.to_vec())
        );
    }
    assert!(matches!(
        r.decode_incoming("bin:parrot.RoutedWire#v2", &[]),
        Err(ErrCode::UnknownTypeKey)
    ));
    assert!((r.get(CARRIER).unwrap().encode)(&(Box::new(0u8) as BoxedMessage)).is_err());
}

fn round_trip<T: Send + std::fmt::Debug + Clone + PartialEq + 'static>(
    key: &str,
    message: T,
    bytes: &[u8],
) {
    let registry = CodecRegistry::global();
    let encoded = registry
        .encode_outgoing(&(Box::new(message.clone()) as BoxedMessage))
        .unwrap();
    assert_eq!(encoded, (key.to_owned(), bytes.to_vec()));
    let back = registry.decode_incoming(key, bytes).unwrap();
    assert_eq!(*back.downcast::<T>().unwrap(), message);
}

#[test]
fn complete_inventory_and_capability_positions_are_unique() {
    let keys: Vec<_> = CodecRegistry::global()
        .dump()
        .into_iter()
        .map(|(k, _)| k)
        .collect();
    assert_eq!(
        keys,
        [
            "bin:app.hook#v1",
            "bin:parrot.RoutedWire#v1",
            "bin:parrot.app.cloud-proxy.accepted#v1",
            "bin:parrot.app.cloud-proxy.admission-stats#v1",
            "bin:parrot.app.cloud-proxy.batch-result#v1",
            "bin:parrot.app.cloud-proxy.drain#v1",
            "bin:parrot.app.cloud-proxy.inspect#v1",
            "bin:parrot.app.cloud-proxy.inspect-admission#v1",
            "bin:parrot.app.cloud-proxy.inspect-storage#v1",
            "bin:parrot.app.cloud-proxy.lookup-submission#v1",
            "bin:parrot.app.cloud-proxy.status#v1",
            "bin:parrot.app.cloud-proxy.storage-stats#v1",
            "bin:parrot.app.cloud-proxy.submission-receipt#v1",
            "bin:parrot.app.cloud-proxy.submit#v1",
            "bin:parrot.app.cloud-proxy.submit-batch#v1",
            "bin:parrot.app.cloud-proxy.submit-idempotent#v1",
            #[cfg(feature = "dylib")]
            "bin:parrot.dylib.Ask#v1",
            #[cfg(feature = "dylib")]
            "bin:parrot.dylib.Reply#v1",
            #[cfg(feature = "dylib")]
            "bin:parrot.dylib.Tell#v1",
            #[cfg(feature = "scheme")]
            "bin:parrot.scheme.Ask#v1",
            #[cfg(feature = "scheme")]
            "bin:parrot.scheme.RawDeliver#v1",
            #[cfg(feature = "scheme")]
            "bin:parrot.scheme.Reply#v1",
            #[cfg(feature = "scheme")]
            "bin:parrot.scheme.Tell#v1",
            #[cfg(feature = "wasm")]
            "bin:parrot.wasm.Ask#v1",
            #[cfg(feature = "wasm")]
            "bin:parrot.wasm.Reply#v1",
            #[cfg(feature = "wasm")]
            "bin:parrot.wasm.Tell#v1",
            "pb:parrot.protocol.v1.AkkaEnvelope"
        ]
    );
    let mut labels = std::collections::BTreeSet::new();
    assert_eq!(caps::NAMED.len(), 32);
    for (i, (name, flag)) in caps::NAMED.iter().enumerate() {
        assert_eq!(*flag, 1u32 << i);
        assert!(labels.insert(name));
    }
}

#[cfg(feature = "dylib")]
#[test]
fn dylib_host_vectors() {
    use parrot_app::host::dylib::{DylibAsk, DylibReply, DylibTell};

    round_trip(
        "bin:parrot.dylib.Ask#v1",
        DylibAsk {
            type_key: "x".into(),
            payload: vec![0, 255],
        },
        &[1, 120, 2, 0, 255],
    );
    round_trip(
        "bin:parrot.dylib.Tell#v1",
        DylibTell {
            type_key: "y".into(),
            payload: vec![1],
        },
        &[1, 121, 1, 1],
    );
    round_trip(
        "bin:parrot.dylib.Reply#v1",
        DylibReply(vec![255]),
        &[1, 255],
    );
}

#[cfg(feature = "wasm")]
#[test]
fn wasm_host_vectors() {
    use parrot_app::host::wasm::{WasmAsk, WasmReply, WasmTell};

    round_trip(
        "bin:parrot.wasm.Ask#v1",
        WasmAsk {
            type_key: "x".into(),
            payload: vec![0, 255],
        },
        &[1, 120, 2, 0, 255],
    );
    round_trip(
        "bin:parrot.wasm.Tell#v1",
        WasmTell {
            type_key: "y".into(),
            payload: vec![1],
        },
        &[1, 121, 1, 1],
    );
    round_trip("bin:parrot.wasm.Reply#v1", WasmReply(vec![255]), &[1, 255]);
}

#[test]
fn hook_vectors() {
    for phase in 0..=2 {
        round_trip(HOOK, ParrotAppHook(phase), &[phase]);
    }
    let r = CodecRegistry::global();
    for bad in [&[][..], &[3], &[0, 1], &[255]] {
        assert!(matches!(
            r.decode_incoming(HOOK, bad),
            Err(ErrCode::CodecError)
        ));
    }
    assert!(matches!(
        r.decode_incoming("bin:app.hook#v2", &[0]),
        Err(ErrCode::UnknownTypeKey)
    ));
    assert!(matches!(
        r.encode_outgoing(&(Box::new(ParrotAppHook(3)) as BoxedMessage)),
        Err(ErrCode::CodecError)
    ));
}

#[test]
fn jvm_envelope_vectors() {
    round_trip(PB, AkkaEnvelope::default(), &[]);
    round_trip(
        PB,
        AkkaEnvelope {
            akka_path: "/中".into(),
            kind: "raw".into(),
            payload: vec![0, 255],
        },
        &[10, 4, 47, 228, 184, 173, 18, 3, 114, 97, 119, 26, 2, 0, 255],
    );
    round_trip(
        PB,
        AkkaEnvelope {
            akka_path: "user/echo".into(),
            kind: "echo".into(),
            payload: b"ok".to_vec(),
        },
        b"\x0a\x09user/echo\x12\x04echo\x1a\x02ok",
    );
    round_trip(
        PB,
        AkkaEnvelope {
            akka_path: "".into(),
            kind: "cpu".into(),
            payload: u64::MAX.to_le_bytes().to_vec(),
        },
        &[
            18, 3, 99, 112, 117, 26, 8, 255, 255, 255, 255, 255, 255, 255, 255,
        ],
    );
    let r = CodecRegistry::global();
    for bad in [&[0][..], &[10, 1, 255], &[26, 128], &[10, 2, 0]] {
        assert!(matches!(
            r.decode_incoming(PB, bad),
            Err(ErrCode::CodecError)
        ));
    }
    assert!(matches!(
        r.decode_incoming("pb:parrot.protocol.v2.AkkaEnvelope", &[]),
        Err(ErrCode::UnknownTypeKey)
    ));
}
