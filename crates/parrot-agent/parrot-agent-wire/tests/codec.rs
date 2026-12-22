use parrot_agent_core::AgentValue;
use parrot_agent_wire::{WireEnvelope, WireError, WIRE_VERSION};

#[test]
fn wire_roundtrip_and_version_rejection() {
    let envelope = WireEnvelope {
        version: WIRE_VERSION,
        request_id: "req-1".into(),
        run_id: Some("run-1".into()),
        kind: "value".into(),
        payload: AgentValue::Integer(9),
        metadata: Default::default(),
    };
    let bytes = envelope.encode().unwrap();
    assert_eq!(
        WireEnvelope::<AgentValue>::decode(&bytes).unwrap(),
        envelope
    );
    let invalid = WireEnvelope {
        version: WIRE_VERSION + 1,
        ..envelope
    };
    assert!(matches!(
        invalid.encode(),
        Err(WireError::UnsupportedVersion(_))
    ));
}
