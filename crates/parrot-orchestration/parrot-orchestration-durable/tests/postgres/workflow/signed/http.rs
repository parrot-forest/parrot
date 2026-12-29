use super::*;
use parrot_orchestration_durable::postgres::HttpExternalReceiptLookup;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

pub(super) async fn respond(server: &TcpListener, query: &Query, reply: Option<Signed>) {
    let (mut stream, _) = server.accept().await.unwrap();
    let mut input = Vec::new();
    while !input.ends_with(b"\r\n\r\n") {
        assert!(stream.read_buf(&mut input).await.unwrap() > 0 && input.len() < 8192);
    }
    let request = String::from_utf8(input).unwrap();
    let (name, token) = match query.role {
        Role::Result => ("result", "read-result"),
        Role::Charge => ("charge", "read-charge"),
    };
    assert!(request.starts_with(&format!(
        "GET /{name}/v1/subflow-{name}/{}/{} HTTP/1.1\r\n",
        query.key.lookup_id().unwrap(),
        query.generation
    )));
    assert!(request.contains(&format!("authorization: Bearer {token}\r\n")));
    assert!(!request.contains(&query.key.child_run_id));
    let (status, body) = match reply {
        Some(value) => ("200 OK", serde_json::to_string(&value).unwrap()),
        None => ("202 Accepted", String::new()),
    };
    stream
        .write_all(
            format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn http_child_reconciles_only_missing_charge_after_handoff() {
    let Some(base) = store().await else { return };
    let (writer, _, r, c) = prepare(&base).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let client = || {
        HttpExternalReceiptLookup::new(
            &format!("{url}/result/"),
            "read-result",
            &format!("{url}/charge"),
            "read-charge",
        )
        .unwrap()
    };
    let stop = CancellationHandle::new();
    let wait = Duration::from_secs(3);
    let first = client();
    tokio::time::timeout(Duration::from_secs(10), async {
        let (result, ()) = tokio::join!(
            writer.reconcile_external_receipts(&first, wait, &stop),
            async {
                respond(&listener, &r, Some(signed(&r, 1))).await;
                respond(&listener, &c, None).await;
            }
        );
        assert!(result.unwrap().is_empty());
        drop(writer);
        drop(first);
        let second = client();
        let new_writer = Workflow::new(base.clone()).unwrap();
        let mut wrong = c.clone();
        wrong.key.namespace.tenant_id.push('x');
        for invalid in [signed(&c, 1), signed(&wrong, 2), signed(&r, 1)] {
            let (err, ()) = tokio::join!(
                new_writer.reconcile_external_receipts(&second, wait, &stop),
                respond(&listener, &c, Some(invalid))
            );
            assert!(err.is_err());
            assert_eq!(
                new_writer.missing_external_receipts().await.unwrap(),
                std::slice::from_ref(&c)
            );
        }
        let (result, ()) = tokio::join!(
            new_writer.reconcile_external_receipts(&second, wait, &stop),
            respond(&listener, &c, Some(signed(&c, 2)))
        );
        assert_eq!(result.unwrap().len(), 1);
        assert!(new_writer
            .missing_external_receipts()
            .await
            .unwrap()
            .is_empty());
        settled(&base).await;
    })
    .await
    .unwrap();
}
