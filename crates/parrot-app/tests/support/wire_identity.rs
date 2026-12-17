// SPDX-License-Identifier: AGPL-3.0-only
#[derive(parrot::Message, parrot::RemoteMessage, serde::Serialize, serde::Deserialize)]
#[message(result = "()")]
#[remote(key = "bin:example.counter.Add#v1")]
struct Add(u64);

#[test]
fn stable_schema_on_both_sides_of_module_move() {
    let registry = parrot_remote::codec_registry::CodecRegistry::global();
    let key = "bin:example.counter.Add#v1";
    let value: parrot_api::types::BoxedMessage = Box::new(Add(300));
    assert_eq!(
        registry.encode_outgoing(&value).unwrap(),
        (key.into(), vec![251, 44, 1])
    );
    let back = registry.decode_incoming(key, &[251, 44, 1]).unwrap();
    assert_eq!(back.downcast::<Add>().unwrap().0, 300);
    assert!(registry.decode_incoming(key, &[251, 44]).is_err());
    assert!(registry
        .decode_incoming("bin:example.counter.Add#v2", &[0])
        .is_err());
}
