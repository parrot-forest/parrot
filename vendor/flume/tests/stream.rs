#[cfg(all(feature = "async", not(target_os = "unknown")))]
use {
    futures::{stream, stream::FuturesUnordered, Stream, StreamExt},
    parrot_flume::*,
    std::time::Duration,
};

#[cfg(all(feature = "async", not(target_os = "unknown")))]
#[test]
fn stream_recv() {
    let (tx, rx) = unbounded();

    let t = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(250));
        tx.send(42u32).unwrap();
        println!("sent");
    });

    futures::executor::block_on(async {
        println!("receiving...");
        let x = rx.stream().next().await;
        println!("received");
        assert_eq!(x, Some(42));
    });

    t.join().unwrap();
}

#[cfg(all(feature = "async", not(target_os = "unknown")))]
#[test]
fn stream_recv_disconnect() {
    let (tx, rx) = bounded::<i32>(0);

    let t = std::thread::spawn(move || {
        tx.send(42)
            .expect("receiver must accept the value before disconnect");
        std::thread::sleep(std::time::Duration::from_millis(250));
        drop(tx)
    });

    futures::executor::block_on(async {
        let mut stream = rx.into_stream();
        assert_eq!(stream.next().await, Some(42));
        assert_eq!(stream.next().await, None);
    });

    t.join().unwrap();
}

#[cfg(all(feature = "async", not(target_os = "unknown")))]
#[tokio::test]
async fn stream_recv_drop_recv() {
    let (tx, rx) = bounded::<i32>(10);
    let mut first = rx.stream();
    let mut second = rx.stream();
    assert!(futures::poll!(first.next()).is_pending());
    assert!(futures::poll!(second.next()).is_pending());

    tx.send(42).unwrap();
    drop(first);
    let received = tokio::time::timeout(Duration::from_secs(2), second.next())
        .await
        .expect("cancelled receiver must pass on its notification");
    assert_eq!(received, Some(42));
}

#[cfg(all(feature = "async", not(target_os = "unknown")))]
#[test]
fn r#stream_drop_send_disconnect() {
    let (tx, rx) = bounded::<i32>(1);

    let t = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(250));
        drop(tx);
    });

    futures::executor::block_on(async {
        let mut stream = rx.into_stream();
        assert_eq!(stream.next().await, None);
    });

    t.join().unwrap();
}

#[cfg(all(feature = "async", not(target_os = "unknown")))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_send_1_million_no_drop_or_reorder() {
    #[derive(Debug)]
    enum Message {
        Increment { old: u64 },
        ReturnCount,
    }

    let (tx, rx) = unbounded();

    let t = tokio::spawn(async move {
        let mut count = 0u64;
        let mut stream = rx.into_stream();

        while let Some(Message::Increment { old }) = stream.next().await {
            assert_eq!(old, count);
            count += 1;
        }

        count
    });

    for next in 0..1_000_000 {
        tx.send(Message::Increment { old: next }).unwrap();
    }

    tx.send(Message::ReturnCount).unwrap();

    let count = t.await.unwrap();
    assert_eq!(count, 1_000_000)
}

#[cfg(all(feature = "async", not(target_os = "unknown")))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parallel_streams_and_async_recv() {
    let (tx, rx) = parrot_flume::unbounded();
    let rx = &rx;
    let sender = tokio::spawn(async move {
        for id in 0..100_000 {
            tx.send_async(id).await.unwrap();
        }
    });

    let mut receivers = (0..250)
        .map(|n| async move {
            let mut values = Vec::new();
            if n % 2 == 0 {
                let mut stream = rx.stream();
                while let Some(id) = stream.next().await {
                    values.push(id);
                }
            } else {
                while let Ok(id) = rx.recv_async().await {
                    values.push(id);
                }
            }
            values
        })
        .collect::<FuturesUnordered<_>>();

    let mut received = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(values) = receivers.next().await {
            received.extend(values);
        }
        sender.await.unwrap();
    })
    .await
    .expect("sender and all receivers must complete");
    received.sort_unstable();
    assert_eq!(received, (0..100_000).collect::<Vec<_>>());
}

#[cfg(all(feature = "async", not(target_os = "unknown")))]
#[test]
fn stream_no_double_wake() {
    use futures::task::{waker, ArcWake};
    use futures::Stream;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::task::Context;

    let count = Arc::new(AtomicUsize::new(0));

    // all this waker does is count how many times it is called
    struct CounterWaker {
        count: Arc<AtomicUsize>,
    }

    impl ArcWake for CounterWaker {
        fn wake_by_ref(arc_self: &Arc<Self>) {
            arc_self.count.fetch_add(1, Ordering::SeqCst);
        }
    }

    // create waker and context
    let w = CounterWaker {
        count: count.clone(),
    };
    let w = waker(Arc::new(w));
    let cx = &mut Context::from_waker(&w);

    // create unbounded channel
    let (tx, rx) = unbounded::<()>();
    let mut stream = rx.stream();

    // register waker with stream
    let _ = Pin::new(&mut stream).poll_next(cx);

    // send multiple items
    tx.send(()).unwrap();
    tx.send(()).unwrap();
    tx.send(()).unwrap();

    // verify that stream is only woken up once.
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

#[cfg(all(feature = "async", not(target_os = "unknown")))]
#[tokio::test]
async fn stream_forward_issue_55() {
    // https://github.com/zesterer/flume/issues/55
    fn dummy_stream() -> impl Stream<Item = usize> {
        stream::unfold(0, |count| async move {
            if count < 1000 {
                Some((count, count + 1))
            } else {
                None
            }
        })
    }

    let (send_task, recv_task) = {
        use futures::SinkExt;
        let (tx, rx) = parrot_flume::bounded(100);

        let send_task = dummy_stream().map(Ok).forward(
            tx.into_sink()
                .sink_map_err(|e| panic!("send error:{:#?}", e)),
        );

        let recv_task = rx.into_stream().collect::<Vec<_>>();
        (send_task, recv_task)
    };

    let (sent, received) = tokio::time::timeout(Duration::from_secs(5), async {
        futures::join!(send_task, recv_task)
    })
    .await
    .expect("forwarding and receiver completion must not stall");
    sent.unwrap();
    assert_eq!(received, (0..1000).collect::<Vec<_>>());
}
