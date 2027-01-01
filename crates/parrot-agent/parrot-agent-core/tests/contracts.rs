use parrot_agent_core::{
    builtin_reducers, AgentSchema, AgentValue, CanonicalSchema, ChatMessage, ContentPart,
    EdgeCondition, EdgeDefinition, GraphBudget, GraphDefinition, MediaError, MediaLimits, MediaRef,
    MediaSource, MediaStore, MemoryMediaStore, MessageRole, NodeDefinition, NodeKind,
    SchemaCompatibility, SchemaSource, StateReducer, ValueError, ValueLimits,
};
use std::collections::BTreeMap;

fn any_schema(id: &str) -> AgentSchema {
    AgentSchema::from_scheme_datum(id, 1, b"(any)".to_vec(), CanonicalSchema::Any).unwrap()
}

#[test]
fn tagged_value_roundtrip_preserves_scheme_values() {
    let mut map = BTreeMap::new();
    map.insert("symbol".into(), AgentValue::Symbol("ready".into()));
    map.insert("bytes".into(), AgentValue::Bytes(vec![0, 1, 255]));
    map.insert(
        "ref".into(),
        AgentValue::Reference {
            namespace: "tenant".into(),
            key: "blob/1".into(),
        },
    );
    let value = AgentValue::Map(map);
    let json = value.to_tagged_json().unwrap();
    assert_eq!(AgentValue::from_tagged_json(json).unwrap(), value);
}

#[test]
fn value_limits_reject_depth_nodes_and_non_finite_numbers() {
    let nested = AgentValue::List(vec![AgentValue::List(vec![AgentValue::Null])]);
    assert!(matches!(
        nested.validate(ValueLimits {
            max_depth: 1,
            ..Default::default()
        }),
        Err(ValueError::DepthExceeded { .. })
    ));
    assert!(matches!(
        AgentValue::List(vec![AgentValue::Null, AgentValue::Null]).validate(ValueLimits {
            max_nodes: 2,
            ..Default::default()
        }),
        Err(ValueError::NodesExceeded { .. })
    ));
    assert_eq!(
        AgentValue::Float(f64::NAN).validate(Default::default()),
        Err(ValueError::NonFiniteFloat)
    );
}

#[test]
fn scheme_schema_is_authoritative_and_hash_includes_source() {
    let scheme =
        AgentSchema::from_scheme_datum("input", 1, b"(integer)".to_vec(), CanonicalSchema::Integer)
            .unwrap();
    assert!(matches!(scheme.source, SchemaSource::SchemeDatum(_)));
    assert_eq!(scheme.compatibility, SchemaCompatibility::Exact);
    assert!(scheme.validate(&AgentValue::Integer(3)).is_ok());
    assert!(scheme.validate(&AgentValue::Text("3".into())).is_err());
    let json = AgentSchema::from_json("input", 1, serde_json::json!({"type":"integer"})).unwrap();
    assert_ne!(
        scheme.canonical_hash().unwrap(),
        json.canonical_hash().unwrap()
    );
}

#[test]
fn json_schema_subset_handles_required_and_additional_properties() {
    let schema = AgentSchema::from_json("object", 1, serde_json::json!({"type":"object","properties":{"name":{"type":"string"}},"required":["name"],"additionalProperties":false})).unwrap();
    let mut valid = BTreeMap::new();
    valid.insert("name".into(), AgentValue::Text("parrot".into()));
    assert!(schema.validate(&AgentValue::Map(valid)).is_ok());
    let mut invalid = BTreeMap::new();
    invalid.insert("other".into(), AgentValue::Integer(1));
    assert!(schema.validate(&AgentValue::Map(invalid)).is_err());
}

#[test]
fn multimedia_message_checks_inline_uri_and_pixel_boundaries() {
    let image = MediaRef {
        source: MediaSource::Inline(vec![1, 2, 3]),
        media_type: "image/png".into(),
        size_bytes: Some(3),
        duration_ms: None,
        width: Some(10),
        height: Some(10),
        checksum: None,
        version: None,
        expires_at_ms: None,
    };
    let message = ChatMessage {
        role: MessageRole::User,
        parts: vec![ContentPart::Image {
            media: image,
            alt: Some("diagram".into()),
        }],
        name: None,
        tool_call_id: None,
        metadata: BTreeMap::new(),
    };
    assert!(message.validate(MediaLimits::default()).is_ok());
    let uri = MediaRef {
        source: MediaSource::Uri {
            value: "https://example.invalid/a".into(),
            allowlisted: false,
        },
        media_type: "image/png".into(),
        size_bytes: None,
        duration_ms: None,
        width: None,
        height: None,
        checksum: None,
        version: None,
        expires_at_ms: None,
    };
    assert_eq!(
        uri.validate(Default::default()),
        Err(MediaError::UriNotAllowlisted)
    );
    let pixels = MediaRef {
        source: MediaSource::Inline(vec![]),
        media_type: "image/png".into(),
        size_bytes: Some(0),
        duration_ms: None,
        width: Some(10),
        height: Some(10),
        checksum: None,
        version: None,
        expires_at_ms: None,
    };
    assert_eq!(
        pixels.validate(MediaLimits {
            max_pixels: 99,
            ..Default::default()
        }),
        Err(MediaError::PixelsTooLarge {
            actual: 100,
            limit: 99
        })
    );
}

#[test]
fn multimedia_message_covers_all_content_kinds() {
    let audio = MediaRef::inline("audio/wav", vec![1, 2]);
    let video = MediaRef {
        source: MediaSource::Inline(vec![3, 4]),
        media_type: "video/mp4".into(),
        size_bytes: Some(2),
        duration_ms: Some(100),
        width: Some(2),
        height: Some(2),
        checksum: None,
        version: None,
        expires_at_ms: None,
    };
    let file = MediaRef::inline("application/pdf", vec![5]);
    let message = ChatMessage {
        role: MessageRole::User,
        parts: vec![
            ContentPart::Text {
                text: "caption".into(),
            },
            ContentPart::Audio {
                media: audio,
                transcript: Some("spoken".into()),
            },
            ContentPart::Video {
                media: video,
                transcript: None,
            },
            ContentPart::File {
                media: file,
                filename: Some("document.pdf".into()),
            },
            ContentPart::Data {
                media_type: "application/json".into(),
                value: AgentValue::Map(BTreeMap::new()),
            },
        ],
        name: None,
        tool_call_id: None,
        metadata: BTreeMap::new(),
    };
    assert!(message.validate(MediaLimits::default()).is_ok());
}

#[test]
fn media_reference_authorization_metadata_binds_version_and_expiry() {
    let mut media = MediaRef::inline("image/png", vec![1, 2, 3]);
    media.version = Some("asset-v7".into());
    media.expires_at_ms = Some(4_102_444_800_000);
    let metadata = media.authorization_metadata();
    assert_eq!(metadata.get("version"), Some(&"asset-v7".to_string()));
    assert_eq!(metadata.get("size_bytes"), Some(&"3".to_string()));
    assert_eq!(
        metadata.get("expires_at_ms"),
        Some(&"4102444800000".to_string())
    );
    assert_eq!(metadata.get("checksum_sha256").map(String::len), Some(64));
    assert!(media.validate(Default::default()).is_ok());

    media.version = Some(" ".into());
    assert_eq!(
        media.validate(Default::default()),
        Err(MediaError::InvalidMetadata)
    );
    media.version = Some("asset-v7".into());
    media.expires_at_ms = Some(1);
    assert_eq!(
        media.validate(Default::default()),
        Err(MediaError::Unavailable)
    );
}

#[test]
fn graph_validation_and_reducers_are_deterministic() {
    let schema = any_schema("graph");
    let nodes = vec![
        NodeDefinition {
            id: "start".into(),
            kind: NodeKind::Transform,
            input_schema: schema.clone(),
            output_schema: schema.clone(),
            state_reads: vec![],
            state_writes: vec![],
            timeout_ms: None,
            metadata: BTreeMap::new(),
        },
        NodeDefinition {
            id: "end".into(),
            kind: NodeKind::Transform,
            input_schema: schema.clone(),
            output_schema: schema,
            state_reads: vec![],
            state_writes: vec![],
            timeout_ms: None,
            metadata: BTreeMap::new(),
        },
    ];
    let graph = GraphDefinition {
        id: "g".into(),
        version: 1,
        input_schema: any_schema("in"),
        state_schema: any_schema("state"),
        output_schema: any_schema("out"),
        nodes,
        edges: vec![EdgeDefinition {
            from: "start".into(),
            to: "end".into(),
            condition: EdgeCondition::Always,
        }],
        budgets: GraphBudget::default(),
        metadata: BTreeMap::new(),
    };
    assert!(graph.validate().is_ok());
    assert_eq!(
        builtin_reducers::append()
            .reduce(
                &AgentValue::List(vec![AgentValue::Integer(1)]),
                &AgentValue::List(vec![AgentValue::Integer(2)])
            )
            .unwrap(),
        AgentValue::List(vec![AgentValue::Integer(1), AgentValue::Integer(2)])
    );
    assert_eq!(
        builtin_reducers::numeric_add()
            .reduce(&AgentValue::Integer(2), &AgentValue::Integer(3))
            .unwrap(),
        AgentValue::Integer(5)
    );
}

#[tokio::test]
async fn media_store_returns_reference_and_keeps_bytes_out_of_state() {
    let store = MemoryMediaStore::default();
    let media = store.put("audio/wav", vec![1, 2, 3]).await.unwrap();
    assert!(matches!(media.source, MediaSource::Reference { .. }));
    assert_eq!(store.open(&media).await.unwrap().data, vec![1, 2, 3]);
    store.delete(&media).await.unwrap();
    assert!(store.open(&media).await.is_err());
    assert_eq!(
        store.put("", vec![1]).await.unwrap_err(),
        MediaError::EmptyMediaType
    );
    assert!(matches!(
        MediaRef::inline("application/octet-stream", vec![0; 4 * 1024 * 1024 + 1])
            .validate(MediaLimits::default()),
        Err(MediaError::InlineTooLarge { .. })
    ));
}

#[tokio::test]
async fn tenant_media_quota_integrity_and_expiry() {
    use std::time::Duration;
    let root = MemoryMediaStore::default();
    let a = root.scoped("a", 3, Duration::from_secs(60));
    let b = root.scoped("b", 3, Duration::ZERO);
    let m = a.put("image/png", vec![1, 2, 3]).await.unwrap();
    assert!(m
        .version
        .as_deref()
        .is_some_and(|version| !version.is_empty()));
    assert!(m.expires_at_ms.is_some());
    assert_eq!(b.open(&m).await.unwrap_err(), MediaError::Unavailable);
    assert!(b.delete(&m).await.is_err());
    let mut tampered = m.clone();
    tampered.size_bytes = Some(0);
    assert_eq!(
        a.open(&tampered).await.unwrap_err(),
        MediaError::InvalidMetadata
    );
    assert_eq!(
        a.put("audio/wav", vec![0]).await.unwrap_err(),
        MediaError::Quota
    );
    let expired = b.put("image/png", vec![1, 2, 3]).await.unwrap();
    assert!(b.open(&expired).await.is_err());
    assert!(a.open(&m).await.is_ok());
    a.delete(&m).await.unwrap();
    assert!(a.put("audio/wav", vec![0]).await.is_ok());
}
