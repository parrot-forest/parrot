// SPDX-License-Identifier: AGPL-3.0-only
use parrot_api::types::BoxedMessage;
use parrot_app::assemble::ParrotAppHook;
use parrot_remote::{
    codec_registry::CodecRegistry, error::ErrCode, handshake::caps, pb::AkkaEnvelope,
};

const HOOK: &str = "bin:app.hook#v1";
const PB: &str = "pb:parrot.protocol.v1.AkkaEnvelope";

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
    assert_eq!(keys, [HOOK, PB]);
    let mut labels = std::collections::BTreeSet::new();
    assert_eq!(caps::NAMED.len(), 32);
    for (i, (name, flag)) in caps::NAMED.iter().enumerate() {
        assert_eq!(*flag, 1u32 << i);
        assert!(labels.insert(name));
    }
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
