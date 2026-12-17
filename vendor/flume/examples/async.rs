#[cfg(all(feature = "async", not(target_os = "unknown")))]
#[tokio::main(flavor = "current_thread")]
async fn main() {
    let (tx, rx) = parrot_flume::bounded(1);

    let t = tokio::spawn(async move {
        while let Ok(msg) = rx.recv_async().await {
            println!("Received: {}", msg);
        }
    });

    tx.send_async("Hello, world!").await.unwrap();
    tx.send_async("How are you today?").await.unwrap();

    drop(tx);

    t.await.unwrap();
}

#[cfg(any(not(feature = "async"), target_os = "unknown"))]
fn main() {}
