use parrot_agent_provider_api::{Provider, ProviderCapabilities, ProviderError, ProviderEvent};
use parrot_agent_providers::*;
use serde_json::json;
use std::sync::Arc;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::mpsc,
    time::{timeout, Duration},
};

#[tokio::test]
async fn nested_media_and_conflicting_gateway_tenant_never_reach_transport() {
    use parrot_agent_core::{AgentValue, ContentPart, MediaRef, MediaSource};
    let mut dispatched = vec![];
    for gateway in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let native = HttpProvider::native(
            "p",
            &format!("http://{}/chat", listener.local_addr().unwrap()),
            "",
        )
        .unwrap();
        let mut request = text_request("guard", "probe");
        let provider = if gateway {
            request
                .metadata
                .insert("parrot.tenant_id".into(), AgentValue::Text("wrong".into()));
            native
                .gateway(
                    "tenant-a",
                    Arc::new(JsonGateway),
                    ProviderCapabilities {
                        text_input: true,
                        ..Default::default()
                    },
                )
                .unwrap()
        } else {
            let mut media = MediaRef::inline("image/png", vec![0]);
            media.source = MediaSource::Uri {
                value: "https://private.invalid/only-for-store".into(),
                allowlisted: true,
            };
            request.messages[0].parts.push(ContentPart::Data {
                media_type: "application/json".into(),
                value: AgentValue::List(vec![AgentValue::Media(media)]),
            });
            native
        };
        tokio::select! {
            _=listener.accept()=>dispatched.push(if gateway{"gateway tenant"}else{"nested media"}),
            result=provider.complete(request)=>assert!(matches!(result,Err(ProviderError::InvalidRequest(_) | ProviderError::UnsupportedCapability(_)))),
            _=tokio::time::sleep(Duration::from_secs(3))=>panic!("admission timed out")
        }
    }
    assert!(
        dispatched.is_empty(),
        "unexpected HTTP dispatch for {dispatched:?}"
    );
}

#[tokio::test]
async fn incrementally_delivers_before_done_and_reserves_calls() {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p = HttpProvider::native(
        "native",
        &format!("http://{}/chat/completions", server.local_addr().unwrap()),
        "example",
    )
    .unwrap();
    let registry = ProviderRegistry::default();
    registry.register(Arc::new(p)).unwrap();
    let mut policy = RoutePolicy::default();
    policy.budget.max_calls = 1;
    let router = ProviderRouter::new(registry, policy);
    let (tx, mut rx) = mpsc::channel(1);
    let (release, ready) = tokio::sync::oneshot::channel();
    let serve = async {
        let (mut conn, _) = server.accept().await.unwrap();
        let mut buf = [0; 8192];
        let n = conn.read(&mut buf).await.unwrap();
        assert!(String::from_utf8_lossy(&buf[..n])
            .to_lowercase()
            .contains("authorization: bearer example"));
        conn.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\n").await.unwrap();
        ready.await.unwrap();
        conn.write_all(
            b"data: {\"usage\":{\"prompt_tokens\":2,\"completion_tokens\":1}}\n\ndata: [DONE]\n\n",
        )
        .await
        .unwrap();
    };
    let read = async {
        assert!(matches!(rx.recv().await, Some(ProviderEvent::Delta { .. })));
        release.send(()).unwrap();
        assert!(matches!(rx.recv().await, Some(ProviderEvent::Completed(_))));
    };
    timeout(Duration::from_secs(5), async {
        let (result, _, _) =
            tokio::join!(router.stream_into(text_request("r", "q"), tx), serve, read);
        result.unwrap();
    })
    .await
    .unwrap();
    assert_eq!(router.usage().input_tokens, 2);
    assert_eq!(router.usage().output_tokens, 1);
    assert!(matches!(
        router.complete(text_request("again", "x")).await,
        Err(RouteError::Provider(ProviderError::BudgetExceeded(_)))
    ));
}

#[tokio::test]
async fn gateway_enforces_tenant_and_response_identity() {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p = HttpProvider::native(
        "company",
        &format!("http://{}/gateway", server.local_addr().unwrap()),
        "",
    )
    .unwrap()
    .gateway(
        "tenant-a",
        Arc::new(JsonGateway),
        ProviderCapabilities {
            text_input: true,
            ..Default::default()
        },
    )
    .unwrap();
    let mut request = text_request("r", "q");
    request.metadata.insert(
        "tenant".into(),
        parrot_agent_core::AgentValue::Text("tenant-b".into()),
    );
    assert!(matches!(
        p.complete(request.clone()).await,
        Err(ProviderError::InvalidRequest(_))
    ));
    request.metadata.clear();
    let serve = async {
        let (mut socket, _) = server.accept().await.unwrap();
        let mut buf = vec![];
        loop {
            let n = socket.read_buf(&mut buf).await.unwrap();
            assert!(n > 0);
            if let Some((_, body)) = String::from_utf8_lossy(&buf).split_once("\r\n\r\n") {
                if let Ok(obj) = serde_json::from_str::<serde_json::Value>(body) {
                    assert_eq!(obj["tenant"], "tenant-a");
                    break;
                }
            }
        }
        let reply = json!(MockProvider::response(
            &text_request("r", "q"),
            "ok",
            "company"
        ))
        .to_string();
        socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                    reply.len(),
                    reply
                )
                .as_bytes(),
            )
            .await
            .unwrap();
    };
    let (r, _) = tokio::join!(p.complete(request), serve);
    assert_eq!(r.unwrap().provider_id, "company");
}

#[tokio::test]
async fn lost_http_reply_after_post_never_reaches_another_provider() {
    for streaming in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let first = HttpProvider::native(
            "a",
            &format!("http://{}/chat", listener.local_addr().unwrap()),
            "",
        )
        .unwrap();
        let second = Arc::new(MockProvider::new("b"));
        let registry = ProviderRegistry::default();
        registry.register(Arc::new(first)).unwrap();
        registry.register(second.clone()).unwrap();
        let router = ProviderRouter::new(registry, RoutePolicy::default());
        let paid = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = vec![];
            loop {
                assert!(socket.read_buf(&mut bytes).await.unwrap() > 0);
                if let Some((_, body)) = String::from_utf8_lossy(&bytes).split_once("\r\n\r\n") {
                    if let Ok(obj) = serde_json::from_str::<serde_json::Value>(body) {
                        assert_eq!(obj["stream"], streaming);
                        break;
                    }
                }
            }
            if streaming {
                socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {\"choices\":[{\"delta\":{\"content\":\"billable\"}}]}\n\n").await.unwrap();
            }
        };
        let call = async {
            let r = text_request("paid", "process");
            if streaming {
                router.stream(r).await.map(|_| ())
            } else {
                router.complete(r).await.map(|_| ())
            }
        };
        let (result, ()) = timeout(Duration::from_secs(5), async { tokio::join!(call, paid) })
            .await
            .unwrap();
        assert!(
            matches!(result,Err(RouteError::Provider(ProviderError::OutcomeUnknown{provider_id,request_id})) if request_id=="paid"&&provider_id=="a")
        );
        assert_eq!(second.call_count(), 0);
        assert_eq!(router.usage().calls, 1);
    }
}
