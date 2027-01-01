#![cfg(feature = "native-media")]
use base64::{engine::general_purpose::STANDARD, Engine};
use parrot_agent_core::{
    AgentValue, ContentPart, MediaError, MediaLimits, MediaReader, MediaRef, MediaSource,
    MediaStore, MemoryMediaStore, UsageBudget,
};
use parrot_agent_provider_api::{ModelRequest, Provider, ProviderError, ProviderEvent, RunUsage};
use parrot_agent_providers::*;
use serde_json::Value;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::{timeout, Duration},
};

// ffmpeg color=c=blue:s=16x16:r=2 (one frame), anullsrc mono 8kHz (10ms).
const PNG:&str="iVBORw0KGgoAAAANSUhEUgAAABAAAAAQCAIAAACQkWg2AAAACXBIWXMAAAABAAAAAQBPJcTWAAAAGUlEQVR4nGNkYPjPQApgIUn1qIZRDUNKAwBsIAE94xryDgAAAABJRU5ErkJggg==";
const JPG:&str="/9j/4AAQSkZJRgABAgAAAQABAAD//gAPTGF2YzYzLjEuMTAyAP/bAEMACAQEBAQEBQUFBQUFBgYGBgYGBgYGBgYGBgcHBwgICAcHBwYGBwcICAgICQkJCAgICAkJCgoKDAwLCw4ODhERFP/EAEwAAQEAAAAAAAAAAAAAAAAAAAAHAQEBAAAAAAAAAAAAAAAAAAAFBxABAAAAAAAAAAAAAAAAAAAAABEBAAAAAAAAAAAAAAAAAAAAAP/AABEIABAAEAMBIgACEQADEQD/2gAMAwEAAhEDEQA/AI4Av4p//9k=";
const MP4:&str="AAAAIGZ0eXBpc29tAAACAGlzb21pc28yYXZjMW1wNDEAAAAIZnJlZQAAAtJtZGF0AAACrQYF//+p3EXpvebZSLeWLNgg2SPu73gyNjQgLSBjb3JlIDE2NSByMzIyMiBiMzU2MDVhIC0gSC4yNjQvTVBFRy00IEFWQyBjb2RlYyAtIENvcHlsZWZ0IDIwMDMtMjAyNSAtIGh0dHA6Ly93d3cudmlkZW9sYW4ub3JnL3gyNjQuaHRtbCAtIG9wdGlvbnM6IGNhYmFjPTEgcmVmPTMgZGVibG9jaz0xOjA6MCBhbmFseXNlPTB4MzoweDExMyBtZT1oZXggc3VibWU9NyBwc3k9MSBwc3lfcmQ9MS4wMDowLjAwIG1peGVkX3JlZj0xIG1lX3JhbmdlPTE2IGNocm9tYV9tZT0xIHRyZWxsaXM9MSA4eDhkY3Q9MSBjcW09MCBkZWFkem9uZT0yMSwxMSBmYXN0X3Bza2lwPTEgY2hyb21hX3FwX29mZnNldD0tMiB0aHJlYWRzPTEgbG9va2FoZWFkX3RocmVhZHM9MSBzbGljZWRfdGhyZWFkcz0wIG5yPTAgZGVjaW1hdGU9MSBpbnRlcmxhY2VkPTAgYmx1cmF5X2NvbXBhdD0wIGNvbnN0cmFpbmVkX2ludHJhPTAgYmZyYW1lcz0zIGJfcHlyYW1pZD0yIGJfYWRhcHQ9MSBiX2JpYXM9MCBkaXJlY3Q9MSB3ZWlnaHRiPTEgb3Blbl9nb3A9MCB3ZWlnaHRwPTIga2V5aW50PTI1MCBrZXlpbnRfbWluPTIgc2NlbmVjdXQ9NDAgaW50cmFfcmVmcmVzaD0wIHJjX2xvb2thaGVhZD00MCByYz1jcmYgbWJ0cmVlPTEgY3JmPTIzLjAgcWNvbXA9MC42MCBxcG1pbj0wIHFwbWF4PTY5IHFwc3RlcD00IGlwX3JhdGlvPTEuNDAgYXE9MToxLjAwAIAAAAAVZYiEABL//ujJ/MsteeZ1GomWWg+dAAADFG1vb3YAAABsbXZoZAAAAAAAAAAAAAAAAAAAA+gAAAH0AAEAAAEAAAAAAAAAAAAAAAABAAAAAAAAAAAAAAAAAAAAAQAAAAAAAAAAAAAAAAAAQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAIAAAI/dHJhawAAAFx0a2hkAAAAAwAAAAAAAAAAAAAAAQAAAAAAAAH0AAAAAAAAAAAAAAAAAAAAAAABAAAAAAAAAAAAAAAAAAAAAQAAAAAAAAAAAAAAAAAAQAAAAAAQAAAAEAAAAAAAJGVkdHMAAAAcZWxzdAAAAAAAAAABAAAB9AAAAAAAAQAAAAABt21kaWEAAAAgbWRoZAAAAAAAAAAAAAAAAAAAQAAAACAAVcQAAAAAAC1oZGxyAAAAAAAAAAB2aWRlAAAAAAAAAAAAAAAAVmlkZW9IYW5kbGVyAAAAAWJtaW5mAAAAFHZtaGQAAAABAAAAAAAAAAAAAAAkZGluZgAAABxkcmVmAAAAAAAAAAEAAAAMdXJsIAAAAAEAAAEic3RibAAAAL5zdHNkAAAAAAAAAAEAAACuYXZjMQAAAAAAAAABAAAAAAAAAAAAAAAAAAAAAAAQABAASAAAAEgAAAAAAAAAARRMYXZjNjMuMS4xMDIgbGlieDI2NAAAAAAAAAAAAAAAABj//wAAADRhdmNDAWQACv/hABdnZAAKrNlewEQAAAMABAAAAwAQPEiWWAEABmjr48siwP34+AAAAAAQcGFzcAAAAAEAAAABAAAAFGJ0cnQAAAAAAAAsoAAAAAAAAAAYc3R0cwAAAAAAAAABAAAAAQAAIAAAAAAcc3RzYwAAAAAAAAABAAAAAQAAAAEAAAABAAAAFHN0c3oAAAAAAAACygAAAAEAAAAUc3RjbwAAAAAAAAABAAAAMAAAAGF1ZHRhAAAAWW1ldGEAAAAAAAAAIWhkbHIAAAAAAAAAAG1kaXJhcHBsAAAAAAAAAAAAAAAALGlsc3QAAAAkqXRvbwAAABxkYXRhAAAAAQAAAABMYXZmNjMuMS4xMDI=";
const WAV:&str="UklGRuYAAABXQVZFZm10IBAAAAABAAEAQB8AAIA+AAACABAATElTVBoAAABJTkZPSVNGVA0AAABMYXZmNjMuMS4xMDIAAGRhdGGgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==";

fn inline(mime: &str, b64: &str) -> MediaRef {
    MediaRef::inline(mime, STANDARD.decode(b64).unwrap())
}
fn image(media: MediaRef) -> ContentPart {
    ContentPart::Image { media, alt: None }
}
fn request(parts: Vec<ContentPart>) -> ModelRequest {
    let mut r = text_request("test", "inspect");
    r.messages[0].parts.extend(parts);
    r.metadata
        .insert("parrot.tenant_id".into(), AgentValue::Text("a".into()));
    r
}
fn provider(server: &TcpListener, store: Arc<dyn MediaStore>, limits: MediaLimits) -> HttpProvider {
    use NativeMediaFormat::*;
    HttpProvider::native(
        "p",
        &format!("http://{}/", server.local_addr().unwrap()),
        "",
    )
    .unwrap()
    .with_native_media(
        NativeMedia::new("a", "mock", store, &[Png, Jpeg, Wav, Mp4VideoUrl], limits).unwrap(),
    )
    .unwrap()
}
fn route(p: HttpProvider, budget: UsageBudget) -> ProviderRouter {
    let registry = ProviderRegistry::default();
    registry.register(Arc::new(p)).unwrap();
    ProviderRouter::new(
        registry,
        RoutePolicy {
            budget,
            ..Default::default()
        },
    )
}
async fn receive(server: &TcpListener, stream: bool) -> Value {
    let (mut socket, _) = server.accept().await.unwrap();
    let mut buf = vec![];
    let body = loop {
        assert!(socket.read_buf(&mut buf).await.unwrap() > 0);
        if let Some((_, s)) = String::from_utf8_lossy(&buf).split_once("\r\n\r\n") {
            if let Ok(v) = serde_json::from_str::<Value>(s) {
                break v;
            }
        }
    };
    let response = if stream {
        "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: {\"usage\":{\"prompt_tokens\":4}}\n\ndata: [DONE]\n\n"
    } else {
        r#"{"choices":[{"message":{"content":"ok"}}],"usage":{"prompt_tokens":4}}"#
    };
    socket
        .write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                response.len(),
                response
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    body
}
#[tokio::test]
async fn mixed_media_reaches_both_modes_and_is_charged_once() {
    for stream in [false, true] {
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let store =
            Arc::new(MemoryMediaStore::default().scoped("a", 1024, Duration::from_secs(30)));
        let jpeg = store
            .put("image/jpeg", STANDARD.decode(JPG).unwrap())
            .await
            .unwrap();
        let r = request(vec![
            image(inline("image/png", PNG)),
            image(jpeg),
            ContentPart::Audio {
                media: inline("audio/wav", WAV),
                transcript: None,
            },
            ContentPart::Video {
                media: inline("video/mp4", MP4),
                transcript: None,
            },
        ]);
        let bytes = [PNG, JPG, WAV, MP4]
            .iter()
            .map(|v| STANDARD.decode(v).unwrap().len() as u64)
            .sum();
        let budget = UsageBudget {
            max_bytes: bytes,
            ..Default::default()
        };
        let meter = RunUsage::new(budget);
        let router = route(provider(&server, store, Default::default()), budget);
        let call = meter.scope(async {
            if stream {
                match router.stream(r).await.unwrap().pop().unwrap() {
                    ProviderEvent::Completed(response) => response,
                    _ => panic!("expected completion"),
                }
            } else {
                router.complete(r).await.unwrap()
            }
        });
        let (result, body) = timeout(Duration::from_secs(3), async {
            tokio::join!(call, receive(&server, stream))
        })
        .await
        .unwrap();
        assert_eq!(body["stream"], stream);
        let parts = &body["messages"][0]["content"];
        assert_eq!(parts[0]["text"], "inspect");
        assert_eq!(
            parts[1]["image_url"]["url"],
            format!("data:image/png;base64,{PNG}")
        );
        assert_eq!(
            parts[2]["image_url"]["url"],
            format!("data:image/jpeg;base64,{JPG}")
        );
        assert_eq!(parts[3]["input_audio"]["data"], WAV);
        assert_eq!(
            parts[4]["video_url"]["url"],
            format!("data:video/mp4;base64,{MP4}")
        );
        assert_eq!(result.usage.input_bytes, bytes);
        assert_eq!(router.usage(), meter.totals());
        assert_eq!(router.usage().bytes, bytes);
        assert_eq!(router.usage().input_tokens, 4);
        assert_eq!(router.usage().calls, 1);
    }
}

async fn reject(server: &TcpListener, p: &HttpProvider, r: ModelRequest) {
    tokio::select! {
        result=p.complete(r)=>assert!(matches!(result,Err(ProviderError::InvalidRequest(_)|ProviderError::UnsupportedCapability(_)))),
        _=server.accept()=>panic!("unexpected dispatch"),
        _=tokio::time::sleep(Duration::from_secs(3))=>panic!("admission timeout"),
    }
}
struct UriStore(AtomicBool);
#[async_trait::async_trait]
impl MediaStore for UriStore {
    async fn authorize_uri(
        &self,
        tenant: &str,
        uri: &str,
        mime: &str,
        _: &std::collections::BTreeMap<String, String>,
    ) -> Result<MediaRef, MediaError> {
        assert_eq!((tenant, uri, mime), ("a", "store:asset", "image/png"));
        if self.0.load(Ordering::SeqCst) {
            Ok(inline(mime, PNG))
        } else {
            Err(MediaError::Unavailable)
        }
    }
    async fn open(&self, _: &MediaRef) -> Result<MediaReader, MediaError> {
        unreachable!()
    }
    async fn put(&self, _: &str, _: Vec<u8>) -> Result<MediaRef, MediaError> {
        unreachable!()
    }
    async fn delete(&self, _: &MediaRef) -> Result<(), MediaError> {
        unreachable!()
    }
}
#[tokio::test]
async fn uri_is_resolved_again_and_revocation_denies_dispatch() {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let store = Arc::new(UriStore(AtomicBool::new(true)));
    let p = provider(&server, store.clone(), Default::default());
    let mut data = inline("image/png", PNG);
    data.source = MediaSource::Uri {
        value: "store:asset".into(),
        allowlisted: true,
    };
    let r = request(vec![image(data)]);
    let (reply, body) = timeout(Duration::from_secs(3), async {
        tokio::join!(p.complete(r.clone()), receive(&server, false))
    })
    .await
    .unwrap();
    reply.unwrap();
    assert_eq!(
        body["messages"][0]["content"][1]["image_url"]["url"],
        format!("data:image/png;base64,{PNG}")
    );
    store.0.store(false, Ordering::SeqCst);
    reject(&server, &p, r).await;
}

type AuthorizationObservation = (
    String,
    String,
    String,
    std::collections::BTreeMap<String, String>,
);

struct RecordingUriStore {
    resolved: MediaRef,
    seen: Mutex<Vec<AuthorizationObservation>>,
}

#[async_trait::async_trait]
impl MediaStore for RecordingUriStore {
    async fn authorize_uri(
        &self,
        tenant: &str,
        uri: &str,
        media_type: &str,
        metadata: &std::collections::BTreeMap<String, String>,
    ) -> Result<MediaRef, MediaError> {
        self.seen.lock().unwrap().push((
            tenant.into(),
            uri.into(),
            media_type.into(),
            metadata.clone(),
        ));
        Ok(self.resolved.clone())
    }
    async fn open(&self, _: &MediaRef) -> Result<MediaReader, MediaError> {
        unreachable!()
    }
    async fn put(&self, _: &str, _: Vec<u8>) -> Result<MediaRef, MediaError> {
        unreachable!()
    }
    async fn delete(&self, _: &MediaRef) -> Result<(), MediaError> {
        unreachable!()
    }
}

#[tokio::test]
async fn uri_authorization_binds_version_expiry_and_digest_before_dispatch() {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut requested = inline("image/png", PNG);
    requested.source = MediaSource::Uri {
        value: "store:versioned".into(),
        allowlisted: true,
    };
    requested.version = Some("asset-v7".into());
    requested.expires_at_ms = Some(4_102_444_800_000);
    let mut resolved = inline("image/png", PNG);
    resolved.version = requested.version.clone();
    resolved.expires_at_ms = requested.expires_at_ms;
    let store = Arc::new(RecordingUriStore {
        resolved,
        seen: Mutex::new(Vec::new()),
    });
    let provider = provider(&server, store.clone(), Default::default());
    let (result, body) = timeout(Duration::from_secs(3), async {
        tokio::join!(
            provider.complete(request(vec![image(requested)])),
            receive(&server, false)
        )
    })
    .await
    .unwrap();
    result.unwrap();
    assert_eq!(body["stream"], false);
    assert_eq!(
        body["messages"][0]["content"][1]["image_url"]["url"],
        format!("data:image/png;base64,{PNG}")
    );
    let seen = store.seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, "a");
    assert_eq!(seen[0].1, "store:versioned");
    assert_eq!(seen[0].2, "image/png");
    assert_eq!(seen[0].3.get("version"), Some(&"asset-v7".to_string()));
    assert_eq!(
        seen[0].3.get("size_bytes"),
        Some(&STANDARD.decode(PNG).unwrap().len().to_string())
    );
    assert_eq!(
        seen[0].3.get("expires_at_ms"),
        Some(&"4102444800000".to_string())
    );
    assert_eq!(seen[0].3.get("checksum_sha256").map(String::len), Some(64));
}

#[tokio::test]
async fn uri_authorization_rejects_version_mismatch_and_expiry_before_http() {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut resolved = inline("image/png", PNG);
    resolved.version = Some("asset-v8".into());
    resolved.expires_at_ms = Some(4_102_444_800_000);
    let store = Arc::new(RecordingUriStore {
        resolved,
        seen: Mutex::new(Vec::new()),
    });
    let provider = provider(&server, store.clone(), Default::default());
    let mut mismatch = inline("image/png", PNG);
    mismatch.source = MediaSource::Uri {
        value: "store:versioned".into(),
        allowlisted: true,
    };
    mismatch.version = Some("asset-v7".into());
    mismatch.expires_at_ms = Some(4_102_444_800_000);
    reject(&server, &provider, request(vec![image(mismatch)])).await;
    assert_eq!(store.seen.lock().unwrap().len(), 1);

    let mut expired = inline("image/png", PNG);
    expired.source = MediaSource::Uri {
        value: "store:expired".into(),
        allowlisted: true,
    };
    expired.expires_at_ms = Some(1);
    reject(&server, &provider, request(vec![image(expired)])).await;
    assert_eq!(store.seen.lock().unwrap().len(), 1);
}
#[tokio::test]
async fn invalid_metadata_content_or_authority_never_opens_http() {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let store = Arc::new(MemoryMediaStore::default().scoped("a", 1024, Duration::from_secs(30)));
    let p = provider(&server, store.clone(), Default::default());
    let foreign = store
        .scoped("b", 1024, Duration::from_secs(30))
        .put("image/png", STANDARD.decode(PNG).unwrap())
        .await
        .unwrap();
    let mut forged = inline("image/png", PNG);
    forged.checksum = Some([0; 32]);
    let mut wrong = inline("image/png", PNG);
    wrong.width = Some(1);
    wrong.height = Some(1);
    for bad in [
        foreign,
        forged,
        wrong,
        inline("image/png", JPG),
        MediaRef::inline("image/png", vec![1, 2, 3]),
    ] {
        reject(&server, &p, request(vec![image(bad)])).await;
    }
    let part = image(inline("image/png", PNG));
    let mut r = request(vec![part.clone()]);
    r.messages[0]
        .metadata
        .insert("tenant".into(), AgentValue::Text("b".into()));
    reject(&server, &p, r).await;
    let mut r = request(vec![part.clone()]);
    r.model = "wrong".into();
    reject(&server, &p, r).await;
    let limits = MediaLimits {
        max_pixels: 255,
        max_duration_ms: 9,
        ..Default::default()
    };
    let small = provider(&server, store.clone(), limits);
    for v in [
        part.clone(),
        ContentPart::Audio {
            media: inline("audio/wav", WAV),
            transcript: None,
        },
        ContentPart::Video {
            media: inline("video/mp4", MP4),
            transcript: None,
        },
    ] {
        reject(&server, &small, request(vec![v])).await;
    }
    let limits = MediaLimits {
        max_inline_bytes: STANDARD.decode(PNG).unwrap().len(),
        ..Default::default()
    };
    let small = provider(&server, store, limits);
    reject(&server, &small, request(vec![part.clone(), part])).await;
}
#[tokio::test]
async fn router_and_parent_budget_reject_before_io() {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    for parent in [false, true] {
        let limit = UsageBudget {
            max_bytes: 1,
            ..Default::default()
        };
        let meter = RunUsage::new(if parent { limit } else { Default::default() });
        let p = provider(
            &server,
            Arc::new(UriStore(AtomicBool::new(false))),
            Default::default(),
        );
        let router = route(p, if parent { Default::default() } else { limit });
        let r = request(vec![image(inline("image/png", PNG))]);
        tokio::select! {
            result=meter.scope(router.stream(r))=>assert!(matches!(result,Err(RouteError::Provider(ProviderError::BudgetExceeded(_))))),
            _=server.accept()=>panic!("unexpected dispatch"),
            _=tokio::time::sleep(Duration::from_secs(3))=>panic!("timeout"),
        }
        assert_eq!(router.usage().calls, 0);
        assert_eq!(meter.totals().calls, 0);
    }
}
