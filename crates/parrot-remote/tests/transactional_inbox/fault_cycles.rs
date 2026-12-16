// SPDX-License-Identifier: AGPL-3.0-only
use super::*;
use std::{io::Write, net::SocketAddr};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};

const SOURCE: &str = "source.test";
const TARGET: &str = "receiver.test";
const CAPACITY: u64 = 4;

async fn checked_inbox(dir: &Scratch) -> TransactionalInbox {
    TransactionalInbox::open(
        &dir.0,
        TARGET,
        "/state",
        Bytes::copy_from_slice(&0u64.to_le_bytes()),
        InboxLimits::default(),
        |state, msg| {
            let n = msg.sequence;
            if !(1..=4 * CAPACITY).contains(&n)
                || msg.payload.as_ref() != n.to_le_bytes()
                || value(state) != (n - 1) * n / 2
                || msg.source != SOURCE
                || msg.session != "session"
            {
                return Err("wrong stream, order or payload".into());
            }
            add(state, msg)
        },
    )
    .await
    .unwrap()
}

async fn jitter(
    mut input: impl AsyncRead + Unpin,
    mut output: impl AsyncWrite + Unpin,
    samples: &AtomicUsize,
) -> std::io::Result<()> {
    let mut data = [0; 4096];
    loop {
        let n = input.read(&mut data).await?;
        if n == 0 {
            return output.shutdown().await;
        }
        let i = samples.fetch_add(1, Ordering::SeqCst);
        sleep(Duration::from_millis([1, 7, 2, 4][i % 4])).await;
        output.write_all(&data[..n]).await?;
    }
}

// A dropped pipe closes both sockets. While partitioned, drop every redial
// before it can reach the still running receiver.
async fn forward(listener: &TcpListener, target: SocketAddr, delays: &AtomicUsize) {
    loop {
        let (mut from, _) = listener.accept().await.unwrap();
        let mut to = TcpStream::connect(target).await.unwrap();
        let (a, b) = from.split();
        let (c, d) = to.split();
        tokio::select! {
            _ = jitter(a,d,delays) => {},
            _ = jitter(c,b,delays) => {},
        }
    }
}

async fn partition(listener: &TcpListener, h: &OutboxHandle) -> u64 {
    let start = h.status().attempts;
    loop {
        drop(listener.accept().await.unwrap());
        let status = h.status();
        if status.last_error.is_some() && status.attempts > start {
            return status.attempts;
        }
    }
}

fn fail_writes(incoming: &Scratch, full: bool) -> PathBuf {
    if full {
        // Only the dedicated 1 MiB Linux test mount uses this mode.
        let path = incoming.0.join("ballast");
        let mut f = std::fs::File::create_new(&path).unwrap();
        let error = f.write_all(&vec![1; 2 * 1024 * 1024]).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(28), "{error}");
        path
    } else {
        let path = incoming.0.join("inbox.next");
        std::fs::create_dir(&path).unwrap();
        path
    }
}

async fn drain(
    h: &OutboxHandle,
    seq: u64,
    listener: &TcpListener,
    addr: SocketAddr,
    delays: &AtomicUsize,
) {
    tokio::select! {
        result = h.wait_acked(seq) => result.unwrap(),
        _ = forward(listener, addr, delays) => unreachable!(),
    }
}

async fn run() {
    let full = std::env::var_os("PARROT_TEST_FULL_TMPFS").is_some();
    let incoming = if full {
        let mount = "/parrot-fault";
        let mounts = std::fs::read_to_string("/proc/mounts").unwrap();
        assert!(
            mounts.lines().any(|line| {
                let mut fields = line.split_whitespace().skip(1);
                fields.next() == Some(mount)
                    && fields.next() == Some("tmpfs")
                    && fields.next().unwrap().split(',').any(|o| o == "size=1024k")
            }),
            "requires isolated /parrot-fault tmpfs of 1 MiB"
        );
        let path = PathBuf::from(mount).join(unique());
        std::fs::create_dir(&path).unwrap();
        Scratch(path)
    } else {
        Scratch::new()
    };
    let outgoing = Scratch::new();
    let ca = pki::Pki::new();
    let config = |name| {
        RemoteConfig::tcp(name, Some("127.0.0.1:0".parse().unwrap())).with_mtls(ca.node(name), [])
    };
    let source = node(config(SOURCE), None).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer = NodeAddr::tcp(TARGET, listener.local_addr().unwrap());
    let mut cfg = outbox_config();
    cfg.attempt_timeout = Duration::from_secs(2);
    cfg.wal_limits.max_pending_records = CAPACITY as usize;
    cfg.segment_bytes = 512;
    cfg.wal_limits.max_disk_bytes = 16384;
    let mut outbox = DurableOutbox::open(
        &outgoing.0,
        &source,
        peer.clone(),
        "/state",
        "session",
        cfg.clone(),
    )
    .await
    .unwrap();
    let h = outbox.handle();
    let mut final_seq = 0;
    for round in 0..4 {
        let mut receiver = checked_inbox(&incoming).await;
        let target = node(config(TARGET), Some(Arc::new(receiver.handle()))).await;
        let before = receiver.handle().snapshot();
        assert_eq!(before.revision, final_seq);
        let first = final_seq + 1;
        for seq in first..=final_seq + CAPACITY {
            assert_eq!(
                h.enqueue("counter:add#v1", &seq.to_le_bytes())
                    .await
                    .unwrap(),
                seq
            );
        }
        let attempts = partition(&listener, &h).await;
        assert!(matches!(
            h.enqueue("counter:add#v1", &999u64.to_le_bytes()).await,
            Err(OutboxError::Rejected(_))
        ));
        let pending = h.status();
        assert_eq!(
            (pending.pending, pending.last_enqueued, pending.last_acked),
            (CAPACITY as usize, final_seq + CAPACITY, final_seq)
        );
        assert_eq!(receiver.handle().snapshot().revision, final_seq);
        let block = fail_writes(&incoming, full);
        let delays = AtomicUsize::new(0);
        let handle = receiver.handle();
        tokio::select! {
            _ = forward(&listener,target.local_addr().unwrap(),&delays) => unreachable!(),
            _ = async { while !handle.snapshot().closed {sleep(Duration::from_millis(5)).await;} } => {},
        }
        let failure = handle.snapshot();
        assert_eq!(failure.revision, final_seq);
        assert_eq!(failure.state, before.state);
        assert_eq!(h.status().last_acked, final_seq);
        target.shutdown().await.unwrap();
        let Err(InboxError::Storage(error)) = receiver.close().await else {
            panic!("storage did not fail")
        };
        if full {
            assert!(error.contains("os error 28"), "{error}");
            std::fs::remove_file(block).unwrap();
        } else {
            assert!(error.contains("inbox.next"), "{error}");
            std::fs::remove_dir(block).unwrap();
        }

        let mut restored = checked_inbox(&incoming).await;
        let after = restored.handle();
        assert_eq!(after.snapshot().revision, final_seq);
        let target = node(
            config(TARGET),
            Some(Arc::new(LostReceipt {
                handle: after.clone(),
                lose: true.into(),
            })),
        )
        .await;
        tokio::select! {
            _ = forward(&listener,target.local_addr().unwrap(),&delays) => unreachable!(),
            _ = wait_revision(&after,first) => {},
        }
        assert_eq!(after.snapshot().revision, first);
        assert_eq!(h.status().last_acked, final_seq);
        // A new connection must replay the already committed head.
        let retries = partition(&listener, &h).await;
        final_seq += CAPACITY;
        drain(
            &h,
            final_seq,
            &listener,
            target.local_addr().unwrap(),
            &delays,
        )
        .await;
        let status = h.status();
        assert_eq!(
            (status.last_acked, status.last_enqueued, status.pending),
            (final_seq, final_seq, 0)
        );
        let snapshot = after.snapshot();
        assert_eq!(snapshot.revision, final_seq);
        assert_eq!(snapshot.streams, 1);
        assert_eq!(value(&snapshot.state), final_seq * (final_seq + 1) / 2);
        target.shutdown().await.unwrap();
        restored.close().await.unwrap();
        assert_eq!(source.callbacks.len(), 0);
        let bytes: u64 = std::fs::read_dir(&outgoing.0)
            .unwrap()
            .map(|f| f.unwrap().metadata().unwrap().len())
            .sum();
        assert!(bytes <= cfg.wal_limits.max_disk_bytes);
        let samples = delays.load(Ordering::SeqCst);
        assert!(samples >= 4);
        println!(
            "CYCLE {}",
            serde_json::json!({"round":round,"full":full,"error":error,
              "blocked":attempts,"retries":retries,"attempts":status.attempts,"acked":status.last_acked,
              "free_records":CAPACITY-status.pending as u64,"revision":snapshot.revision,
              "state":value(&snapshot.state),"outgoing_bytes":bytes,"delayed_chunks":samples,"callbacks":source.callbacks.len()})
        );
    }
    outbox.close().await.unwrap();
    let mut reopened = DurableOutbox::open(&outgoing.0, &source, peer, "/state", "session", cfg)
        .await
        .unwrap();
    let status = reopened.handle().status();
    assert_eq!(
        (status.pending, status.last_acked, status.last_enqueued),
        (0, final_seq, final_seq)
    );
    reopened.close().await.unwrap();
    source.shutdown().await.unwrap();
    let mut owner = checked_inbox(&incoming).await;
    owner
        .handle()
        .retire_streams(&[StreamRetirement {
            source: SOURCE.into(),
            session: "session".into(),
            through: final_seq,
        }])
        .await
        .unwrap();
    owner.close().await.unwrap();
    let mut owner = checked_inbox(&incoming).await;
    let handle = owner.handle();
    let mut replay = message(final_seq);
    replay.source = SOURCE.into();
    replay.receiver = TARGET.into();
    replay.payload = Bytes::copy_from_slice(&final_seq.to_le_bytes());
    handle.apply(replay.clone()).await.unwrap();
    replay.sequence += 1;
    assert!(matches!(
        handle.apply(replay).await,
        Err(InboxError::Invalid(_))
    ));
    let end = handle.snapshot();
    assert_eq!(
        (end.revision, end.streams, end.retired_streams),
        (final_seq, 0, 1)
    );
    assert_eq!(value(&end.state), final_seq * (final_seq + 1) / 2);
    owner.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partition_write_failure_lost_receipt_and_full_capacity_recovery() {
    timeout(Duration::from_secs(60), run()).await.unwrap();
}
