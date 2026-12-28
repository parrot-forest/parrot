use parrot_agent_core::{AgentValue, ContentPart};
use parrot_agent_provider_api::{
    Provider, ProviderCapabilities, ProviderError, ProviderEvent, Usage,
};
use parrot_agent_providers::*;
use std::sync::Arc;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    time::{timeout, Duration},
};

fn gateway(server: &TcpListener, codec: Arc<dyn GatewayCodec>) -> HttpProvider {
    HttpProvider::native(
        "a",
        &format!("http://{}/gateway", server.local_addr().unwrap()),
        "",
    )
    .unwrap()
    .gateway(
        "shop",
        codec,
        ProviderCapabilities {
            text_input: true,
            text_output: true,
            streaming: true,
            ..Default::default()
        },
    )
    .unwrap()
}

fn router(server: &TcpListener) -> (ProviderRouter, Arc<MockProvider>) {
    let registry = ProviderRegistry::default();
    registry
        .register(Arc::new(gateway(server, Arc::new(JsonLinesGateway))))
        .unwrap();
    let second = Arc::new(MockProvider::new("b"));
    registry.register(second.clone()).unwrap();
    (
        ProviderRouter::new(registry, RoutePolicy::default()),
        second,
    )
}

async fn open(server: &TcpListener, mime: &str) -> TcpStream {
    let (mut client, _) = server.accept().await.unwrap();
    let mut bytes = Vec::new();
    loop {
        assert!(client.read_buf(&mut bytes).await.unwrap() > 0);
        if let Some((headers, body)) = String::from_utf8_lossy(&bytes).split_once("\r\n\r\n") {
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(body) {
                assert!(headers
                    .to_lowercase()
                    .contains("accept: application/x-ndjson"));
                assert_eq!(v["tenant"], "shop");
                assert_eq!(v["request"]["request_id"], "r");
                assert_eq!(v["stream"], true);
                break;
            }
        }
    }
    client
        .write_all(
            format!("HTTP/1.1 200 OK\r\nContent-Type: {mime}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    client
}

fn frame(sequence: u64, event: ProviderEvent) -> GatewayFrame {
    GatewayFrame {
        sequence,
        tenant: "shop".into(),
        provider_id: "a".into(),
        request_id: "r".into(),
        event,
    }
}

fn line(frame: GatewayFrame) -> String {
    format!("{}\r\n", serde_json::to_string(&frame).unwrap())
}

fn delta() -> GatewayFrame {
    frame(
        0,
        ProviderEvent::Delta {
            request_id: "r".into(),
            content: ContentPart::Text {
                text: "hello".into(),
            },
        },
    )
}

fn usage(tokens: u64) -> Usage {
    Usage {
        output_tokens: tokens,
        ..Default::default()
    }
}

fn finish(sequence: u64) -> GatewayFrame {
    let mut done = MockProvider::response(&text_request("r", "q"), "hello", "a");
    done.usage = usage(3);
    frame(sequence, ProviderEvent::Completed(done))
}

const MIME: &str = "application/x-ndjson";
const LIMIT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn full_sink_suspends_delivery_until_the_consumer_drains() {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider = gateway(&server, Arc::new(JsonLinesGateway));
    let (tx, mut rx) = mpsc::channel(1);
    let serve = async {
        let mut conn = open(&server, MIME).await;
        let body =
            line(delta()) + &line(frame(1, ProviderEvent::Usage(usage(2)))) + &line(finish(2));
        conn.write_all(body.as_bytes()).await.unwrap();
    };
    timeout(LIMIT, async {
        let mut delivery = provider.stream_into(text_request("r", "q"), tx);
        tokio::select! {
            result = &mut delivery => panic!("empty consumer completed: {result:?}"),
            () = serve => {}
        }
        tokio::select! {
            biased;
            result = &mut delivery => panic!("full sink completed: {result:?}"),
            () = async {
                while rx.is_empty() {
                    tokio::task::yield_now().await;
                }
            } => {}
        }
        assert_eq!(rx.try_recv().unwrap(), delta().event);
        let (result, ()) = tokio::join!(delivery, async {
            assert_eq!(rx.recv().await, Some(ProviderEvent::Usage(usage(2))));
            assert_eq!(rx.recv().await, Some(finish(2).event));
        });
        result.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn excessive_declared_response_size_is_rejected_before_body_arrives() {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider = gateway(&server, Arc::new(JsonLinesGateway));
    let serve = async {
        let mut conn = open(&server, "application/x-ndjson\r\nContent-Length: 8388609").await;
        assert_eq!(conn.read(&mut [0]).await.unwrap(), 0);
    };
    let (result, ()) = timeout(LIMIT, async {
        tokio::join!(provider.stream(text_request("r", "q")), serve)
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(ProviderError::Protocol(_))));
}

#[tokio::test]
async fn gateway_requires_opt_in_and_tenant_before_dispatch() {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let unary = gateway(&server, Arc::new(JsonGateway));
    assert!(!unary.capabilities().streaming);
    let mut r = text_request("r", "q");
    assert!(matches!(
        unary.stream(r.clone()).await,
        Err(ProviderError::UnsupportedCapability(_))
    ));
    let gateway = gateway(&server, Arc::new(JsonLinesGateway));
    r.metadata
        .insert("tenant".into(), AgentValue::Text("other".into()));
    assert!(matches!(
        gateway.stream(r).await,
        Err(ProviderError::InvalidRequest(_))
    ));
    let (tx, rx) = mpsc::channel(1);
    drop(rx);
    assert_eq!(
        gateway.stream_into(text_request("r", "q"), tx).await,
        Err(ProviderError::Cancelled)
    );
}

#[tokio::test]
async fn first_delta_precedes_completion_and_usage_is_incremental() {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (router, second) = router(&server);
    let (tx, mut rx) = mpsc::channel(1);
    let (release, gate) = oneshot::channel();
    let serve = async {
        let mut conn = open(&server, "application/x-ndjson; charset=utf-8").await;
        let first = line(delta());
        for part in first.as_bytes().chunks(7) {
            conn.write_all(part).await.unwrap();
        }
        gate.await.unwrap();
        let end = line(frame(1, ProviderEvent::Usage(usage(2)))) + &line(finish(2));
        conn.write_all(end.as_bytes()).await.unwrap();
    };
    let read = async {
        assert_eq!(rx.recv().await, Some(delta().event));
        release.send(()).unwrap();
        assert_eq!(rx.recv().await, Some(ProviderEvent::Usage(usage(2))));
        assert_eq!(rx.recv().await, Some(finish(2).event));
        assert!(rx.recv().await.is_none());
    };
    let (result, (), ()) = timeout(LIMIT, async {
        tokio::join!(router.stream_into(text_request("r", "q"), tx), serve, read)
    })
    .await
    .unwrap();
    result.unwrap();
    assert_eq!(router.usage().output_tokens, 3);
    assert_eq!(router.usage().calls, 1);
    assert_eq!(second.call_count(), 0);
}

#[tokio::test]
async fn ambiguous_stream_never_exposes_success_or_switches_provider() {
    let mut bad_tenant = delta();
    bad_tenant.tenant = "other".into();
    let mut bad_id = delta();
    bad_id.request_id = "other".into();
    let mut bad_provider = finish(0);
    bad_provider.provider_id = "other".into();
    let mut inner = finish(0);
    if let ProviderEvent::Completed(ref mut reply) = inner.event {
        reply.request_id = "other".into();
    }
    let mut partial = line(finish(0));
    partial.truncate(partial.len() - 2);
    for (mime, body) in [
        (MIME, line(bad_tenant)),
        (MIME, line(bad_id)),
        (MIME, line(bad_provider)),
        (MIME, line(inner)),
        (MIME, line(delta())),
        (MIME, line(finish(1))),
        (MIME, line(delta()) + &line(delta())),
        (MIME, line(finish(0)) + &line(finish(1))),
        (
            MIME,
            line(frame(0, ProviderEvent::Usage(usage(4)))) + &line(finish(1)),
        ),
        (MIME, partial),
        ("application/json", line(finish(0))),
        (MIME, "not json\n".into()),
    ] {
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (router, second) = router(&server);
        let (tx, mut rx) = mpsc::channel(4);
        let serve = async {
            let mut conn = open(&server, mime).await;
            conn.write_all(body.as_bytes()).await.unwrap();
        };
        let (result, ()) = timeout(LIMIT, async {
            tokio::join!(router.stream_into(text_request("r", "q"), tx), serve)
        })
        .await
        .unwrap();
        assert!(
            matches!(result, Err(RouteError::Provider(ProviderError::OutcomeUnknown {request_id, provider_id})) if request_id=="r" && provider_id=="a")
        );
        while let Some(frame) = rx.recv().await {
            assert!(!matches!(frame, ProviderEvent::Completed(_)));
        }
        assert_eq!(second.call_count(), 0);
        assert_eq!(router.usage().calls, 1);
    }
}

#[tokio::test]
async fn dropping_consumer_interrupts_stalled_gateway_without_reissue() {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (router, second) = router(&server);
    let (tx, mut rx) = mpsc::channel(1);
    let serve = async {
        let mut conn = open(&server, MIME).await;
        conn.write_all(line(delta()).as_bytes()).await.unwrap();
        assert_eq!(rx.recv().await, Some(delta().event));
        drop(rx);
        let mut byte = [0];
        assert_eq!(conn.read(&mut byte).await.unwrap(), 0);
    };
    let (result, ()) = timeout(LIMIT, async {
        tokio::join!(router.stream_into(text_request("r", "q"), tx), serve)
    })
    .await
    .unwrap();
    assert!(matches!(
        result,
        Err(RouteError::Provider(ProviderError::OutcomeUnknown { .. }))
    ));
    assert_eq!(second.call_count(), 0);
}
