use super::*;
use parrot_orchestration_core::{MediaReference, MediaValue, ValueLimits};
use parrot_orchestration_runtime::RuntimeError;

fn parse(source: &str) -> Datum {
    parrot_scheme::parse_portable_sexpr(source).unwrap()
}

#[test]
fn duplicate_map_keys_never_collapse() {
    for source in [
        r#"(map ("amount" 1) ("amount" 2))"#,
        r#"(map (amount 1) ("amount" 2))"#,
        r#"(map (order (map (x 1) (x 1))))"#,
    ] {
        assert!(from_datum(&parse(source)).is_err(), "{source}");
    }
}

#[test]
fn duplicate_media_fields_never_override() {
    for fields in [
        r#"(type "audio/ogg") (uri "a")"#,
        r#"(uri "a") (uri "b")"#,
        "(bytes #vu8(1)) (bytes #vu8(2))",
        r#"(reference ("tenant" "a")) (reference ("tenant" "b"))"#,
        r#"(uri "a") (metadata ()) (metadata ())"#,
    ] {
        let datum = parse(&format!(r#"(media (type "image/png") {fields})"#));
        assert!(from_datum(&datum).is_err(), "{fields}");
    }
}

#[test]
fn duplicate_media_metadata_is_ambiguous() {
    let datum =
        parse(r#"(media (type "image/png") (uri "a") (metadata (("alt" "one") ("alt" "two"))))"#);
    assert!(from_datum(&datum).is_err());
}

#[test]
fn blank_media_identity_is_invalid_on_import() {
    for source in [
        r#"(media (type " ") (uri "a"))"#,
        r#"(media (type "video/mp4") (uri "  "))"#,
        r#"(media (type "audio/ogg") (reference ("" "key")))"#,
        r#"(media (type "audio/ogg") (reference ("tenant" " ")))"#,
    ] {
        assert!(from_datum(&parse(source)).is_err(), "{source}");
    }
}

#[test]
fn invalid_media_is_rejected_on_export() {
    let mut media = MediaValue {
        media_type: "image/png".into(),
        uri: None,
        bytes: None,
        reference: None,
        metadata: BTreeMap::new(),
    };
    let check = |media: &MediaValue| {
        let value = OrchestrationValue::List(vec![OrchestrationValue::Media(media.clone())]);
        assert!(value.validate(ValueLimits::default()).is_err());
        assert!(to_datum(&value).is_err());
    };
    check(&media);
    media.bytes = Some(vec![0]);
    media.uri = Some("image:1".into());
    check(&media);
    media.uri = None;
    media.bytes = None;
    media.reference = Some(MediaReference {
        namespace: "tenant".into(),
        key: " ".into(),
    });
    check(&media);
}

#[test]
fn projection_depth_is_checked_in_both_directions() {
    let mut native = OrchestrationValue::Integer(1);
    let mut datum = Datum::Number(parrot_scheme::Number::integer(1));
    for _ in 0..=ValueLimits::default().max_depth {
        native = OrchestrationValue::List(vec![native]);
        datum = Datum::List(vec![datum], None);
    }
    assert!(to_datum(&native).is_err());
    assert!(from_datum(&datum).is_err());
}

#[tokio::test]
async fn native_scheme_node_rejects_ambiguous_results() {
    let host = Registry::new()
        .build_with_options(
            parrot_scheme::HostOptions::default()
                .with_protocol_profile(parrot_scheme::ProtocolProfile::PortableSExpr1),
        )
        .unwrap();
    let good = runtime(Arc::new(SchemeNode::new(
        context(&host),
        "ok.ss",
        r#"(import (rnrs)) '(map (approved #f))"#,
    )));
    assert_eq!(
        good.run("allowed", OrchestrationValue::Null)
            .await
            .unwrap()
            .output,
        OrchestrationValue::Map(BTreeMap::from([(
            "approved".into(),
            OrchestrationValue::Bool(false)
        )]))
    );
    let run = runtime(Arc::new(SchemeNode::new(
        context(&host),
        "ambiguous.ss",
        r#"(import (rnrs)) '(map (approved #f) ("approved" #t))"#,
    )));
    let result = run.run("review", OrchestrationValue::Null).await;
    assert!(
        matches!(&result, Err(RuntimeError::NodeFailed { message, .. }) if message.contains("duplicate map key")),
        "{result:?}"
    );
}

#[test]
fn native_depth_includes_the_last_permitted_level() {
    let mut value = OrchestrationValue::Null;
    for _ in 0..ValueLimits::default().max_depth {
        value = OrchestrationValue::List(vec![value]);
    }
    assert_eq!(from_datum(&to_datum(&value).unwrap()).unwrap(), value);
}

#[test]
fn native_node_limit_is_shared_by_siblings() {
    let count = ValueLimits::default().max_nodes;
    let items = vec![Datum::Boolean(false); count - 1];
    let mut list = Datum::List(items, None);
    let value = from_datum(&list).unwrap();
    assert_eq!(to_datum(&value).unwrap(), list);
    let Datum::List(items, _) = &mut list else {
        unreachable!()
    };
    items.push(Datum::Boolean(false));
    assert!(from_datum(&list).is_err());
}

#[test]
fn explicit_datum_retains_the_list_without_native_map_coercion() {
    let datum = parse(r#"(map (amount 1) ("amount" 2))"#);
    let portable = encode_portable_datum(&datum).unwrap();
    assert_eq!(decode_portable_datum(&portable).unwrap(), datum);
    assert!(from_datum(&datum).is_err());
}

#[test]
fn nested_maps_media_and_metadata_round_trip() {
    let source = parse(
        r#"(map (clip (media (type "audio/ogg") (bytes #vu8(1 2 3))
        (metadata (("lang" "en") ("type" "excerpt"))))) ("count" 1))"#,
    );
    let value = from_datum(&source).unwrap();
    assert_eq!(from_datum(&to_datum(&value).unwrap()).unwrap(), value);
}
