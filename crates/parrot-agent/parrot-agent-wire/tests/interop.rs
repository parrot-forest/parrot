use parrot_agent_core::{AgentValue, ChatMessage, ContentPart, MediaRef, MessageRole};
use parrot_agent_wire::*;
use std::io::Write;
use std::process::{Command, Stdio};
fn vector() -> WireEnvelope<ChatMessage> {
    let mut m = ChatMessage::text(MessageRole::User, "hello");
    let media = |mime| MediaRef::inline(mime, vec![0, 1, 255]);
    m.parts.extend([
        ContentPart::Image {
            media: media("image/png"),
            alt: None,
        },
        ContentPart::Audio {
            media: media("audio/wav"),
            transcript: None,
        },
        ContentPart::Video {
            media: media("video/mp4"),
            transcript: None,
        },
        ContentPart::File {
            media: media("application/pdf"),
            filename: None,
        },
    ]);
    WireEnvelope {
        version: WIRE_VERSION,
        request_id: "req".into(),
        run_id: Some("run".into()),
        kind: "message".into(),
        payload: m,
        metadata: [("trace_id".into(), AgentValue::Text("tr".into()))].into(),
    }
}
#[test]
fn rejects_unknown_fields_permissions_and_oversize() {
    let bytes = vector().encode().unwrap();
    let mut p = WirePolicy {
        max_bytes: bytes.len(),
        allowed_kinds: Default::default(),
    };
    assert!(matches!(p.decode(&bytes), Err(WireError::Denied)));
    p.allowed_kinds.insert("message".into());
    assert_eq!(p.decode(&bytes).unwrap(), Incoming::Message(vector()));
    p.max_bytes -= 1;
    assert!(matches!(p.decode(&bytes), Err(WireError::TooLarge)));
    let mut v = serde_json::to_value(vector()).unwrap();
    v["unknown"] = true.into();
    assert!(WireEnvelope::<ChatMessage>::decode(&serde_json::to_vec(&v).unwrap()).is_err());
    assert_eq!(negotiate(&[3, 1]).unwrap(), 1);
    assert!(negotiate(&[3]).is_err());
}

fn exchange(mut command: Command) {
    let mut process = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    process
        .stdin
        .take()
        .unwrap()
        .write_all(&vector().encode().unwrap())
        .unwrap();
    let reply = process.wait_with_output().unwrap();
    assert!(reply.status.success());
    let mut expected = vector();
    expected.request_id = "reply".into();
    assert_eq!(
        WireEnvelope::<ChatMessage>::decode(&reply.stdout).unwrap(),
        expected
    );
}
#[test]
fn python_multimedia() {
    let mut command = Command::new("python3");
    command.args([
        "-c",
        r#"import json,sys
e=json.load(sys.stdin)
assert e["version"]==1 and e["metadata"]["trace_id"]["Text"]=="tr"
assert [next(iter(p)) for p in e["payload"]["parts"]]==["Text","Image","Audio","Video","File"]
assert e["payload"]["parts"][2]["Audio"]["media"]["source"]["Inline"]==[0,1,255]
e["request_id"]="reply"
json.dump(e,sys.stdout)"#,
    ]);
    exchange(command)
}
#[test]
fn jvm_multimedia() {
    let mut command = Command::new("java");
    let jar = std::env::var("GSON_JAR").unwrap_or_else(|_| {
        format!(
            "{}/.m2/repository/com/google/code/gson/gson/2.10.1/gson-2.10.1.jar",
            std::env::var("HOME").unwrap()
        )
    });
    command.args(["--class-path", &jar, "tests/WireRoundtrip.java"]);
    exchange(command)
}
