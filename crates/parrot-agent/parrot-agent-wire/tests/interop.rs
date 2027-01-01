use parrot_agent_core::{AgentValue, ChatMessage, ContentPart, MediaRef, MessageRole};
use parrot_agent_wire::*;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};
fn vector() -> WireEnvelope<ChatMessage> {
    let mut m = ChatMessage::text(MessageRole::User, "hello");
    let media = |mime| MediaRef::inline(mime, vec![0, 1, 255]);
    let mut versioned = media("image/png");
    versioned.version = Some("wire-media-v3".into());
    versioned.expires_at_ms = Some(4_102_444_800_000);
    m.parts.extend([
        ContentPart::Image {
            media: versioned,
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

#[test]
fn legacy_media_without_authorization_fields_remains_decodable() {
    let mut value = serde_json::to_value(vector()).unwrap();
    let media = &mut value["payload"]["parts"][1]["Image"]["media"];
    media.as_object_mut().unwrap().remove("version");
    media.as_object_mut().unwrap().remove("expires_at_ms");
    let decoded =
        WireEnvelope::<ChatMessage>::decode(&serde_json::to_vec(&value).unwrap()).unwrap();
    let ContentPart::Image { media, .. } = &decoded.payload.parts[1] else {
        panic!("expected image part")
    };
    assert_eq!(media.version, None);
    assert_eq!(media.expires_at_ms, None);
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

fn tcp_vector() -> WireEnvelope<ChatMessage> {
    let media = MediaRef {
        source: parrot_agent_core::MediaSource::Reference {
            namespace: "memory:tenant-a".into(),
            key: "asset-42".into(),
        },
        media_type: "image/png".into(),
        size_bytes: Some(3),
        duration_ms: None,
        width: Some(1),
        height: Some(1),
        checksum: Some([
            38, 166, 107, 6, 30, 143, 72, 243, 153, 39, 195, 18, 242, 82, 147, 149, 151, 41, 238,
            233, 89, 120, 226, 137, 45, 73, 211, 81, 42, 92, 192, 146,
        ]),
        version: Some("v3".into()),
        expires_at_ms: Some(4_102_444_800_000),
    };
    let authorization = serde_json::json!({
        "format": "parrot-agent-media-auth-v1",
        "frozen": true,
        "schema_version": 1,
        "tenant_id": "tenant-a",
        "media_ref": media,
        "authorization": {
            "tenant_id": "tenant-a",
            "version": "v3",
            "size_bytes": "3",
            "checksum_sha256": "26a66b061e8f48f39927c312f25293959729eee95978e2892d49d3512a5cc092",
            "expires_at_ms": "4102444800000"
        }
    });
    let mut message = ChatMessage::text(MessageRole::User, "tcp media");
    message.parts.push(ContentPart::Image { media, alt: None });
    WireEnvelope {
        version: WIRE_VERSION,
        request_id: "tcp-request".into(),
        run_id: Some("tcp-run".into()),
        kind: "message".into(),
        payload: message,
        metadata: [(
            "media_authorization".into(),
            AgentValue::Text(serde_json::to_string(&authorization).unwrap()),
        )]
        .into(),
    }
}

fn read_frame(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let mut header = [0; 4];
    stream.read_exact(&mut header)?;
    let size = u32::from_be_bytes(header) as usize;
    if size == 0 || size > MAX_PAYLOAD {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid Agent Wire TCP frame size",
        ));
    }
    let mut body = vec![0; size];
    stream.read_exact(&mut body)?;
    Ok(body)
}

struct Consumer(std::process::Child);

impl Drop for Consumer {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn run_tcp_consumer(consumer: &str) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let mut command = match consumer {
        "python" => {
            let mut command = Command::new("python3");
            command.args([
                root.join("interop/python/tests/agent_media_tcp.py")
                    .to_str()
                    .unwrap(),
                &port.to_string(),
            ]);
            command
        }
        "jvm" => {
            let mut command = Command::new("java");
            command.args([
                "--class-path",
                ".",
                root.join("crates/parrot-agent/parrot-agent-wire/tests/AgentMediaTcp.java")
                    .to_str()
                    .unwrap(),
                &port.to_string(),
            ]);
            command
        }
        "beam" => {
            let mut command = Command::new("escript");
            command.args([
                root.join("interop/erlang/agent_media_tcp.escript")
                    .to_str()
                    .unwrap(),
                &port.to_string(),
            ]);
            command
        }
        other => panic!("unknown Agent Media TCP consumer {other}"),
    };
    // Inherit stderr so a verbose child cannot block before connecting.
    let mut child = Consumer(command.spawn().unwrap());
    let deadline = Instant::now() + Duration::from_secs(10);
    let (mut stream, _) = loop {
        match listener.accept() {
            Ok(value) => break value,
            Err(error)
                if error.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < deadline =>
            {
                if let Some(status) = child.0.try_wait().unwrap() {
                    panic!("{consumer} exited before connecting to port {port}: {status}");
                }
                thread::sleep(Duration::from_millis(10));
            }
            Err(error) => panic!("{consumer} did not connect to port {port}: {error}"),
        }
    };
    stream.set_nonblocking(false).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let bytes = tcp_vector().encode().unwrap();
    stream
        .write_all(&(bytes.len() as u32).to_be_bytes())
        .unwrap();
    stream.write_all(&bytes).unwrap();
    stream.flush().unwrap();
    let frame = read_frame(&mut stream)
        .unwrap_or_else(|error| panic!("{consumer} TCP consumer returned no frame: {error}"));
    let reply = WireEnvelope::<ChatMessage>::decode(&frame).unwrap_or_else(|error| {
        panic!(
            "{consumer} TCP response failed Agent Wire decode: {error}: {}",
            String::from_utf8_lossy(&frame)
        )
    });
    assert_eq!(reply.request_id, format!("reply-{consumer}"));
    assert_eq!(
        reply.metadata.get("consumer"),
        Some(&AgentValue::Text(consumer.to_owned()))
    );
    let _ = stream.shutdown(Shutdown::Both);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            assert!(status.success(), "{consumer} TCP consumer failed: {status}");
            break;
        }
        assert!(Instant::now() < deadline, "{consumer} did not exit");
        thread::sleep(Duration::from_millis(10));
    }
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
assert e["payload"]["parts"][1]["Image"]["media"]["version"]=="wire-media-v3"
assert e["payload"]["parts"][1]["Image"]["media"]["expires_at_ms"]==4102444800000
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

#[test]
fn python_agent_media_tcp_roundtrip() {
    run_tcp_consumer("python");
}

#[test]
fn jvm_agent_media_tcp_roundtrip() {
    run_tcp_consumer("jvm");
}

#[test]
fn beam_agent_media_tcp_roundtrip() {
    run_tcp_consumer("beam");
}
