// SPDX-License-Identifier: AGPL-3.0-only
//! Run via scripts/check_historical_wire.py with a pinned peer executable.
use bytes::Bytes;
use parrot_remote::{
    error::{ErrCode, RemoteError},
    frame::{frame_type, Frame, FrameError},
    handshake::{caps, HandshakeBody},
    transport::{run_connection, ConnParams, ConnSide, RuntimeKnobs},
};
use std::{process::Stdio, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::{TcpListener, TcpStream},
    process::Command,
    sync::{mpsc, watch},
};

async fn exchange(listen: bool) {
    let mut cmd = Command::new(std::env::var_os("PARROT_HISTORICAL_WIRE_PEER").unwrap());
    cmd.kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = if listen {
        listener.local_addr().unwrap().to_string()
    } else {
        "listen".into()
    };
    let mut child = cmd.arg(endpoint).spawn().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let (io, side) = if listen {
        (listener.accept().await.unwrap().0, ConnSide::Accept)
    } else {
        let addr: std::net::SocketAddr = lines.next_line().await.unwrap().unwrap().parse().unwrap();
        assert!(addr.ip().is_loopback());
        (TcpStream::connect(addr).await.unwrap(), ConnSide::Connect)
    };
    let (stop, _) = watch::channel(false);
    let (tx, mut rx) = mpsc::channel(8);
    let params = ConnParams {
        side,
        local_addr: io.local_addr().ok(),
        peer_addr: io.peer_addr().ok(),
        scheme: "tcp",
        local_handshake: HandshakeBody {
            node_id: "current".into(),
            capabilities: caps::BIN
                | caps::ZSTD
                | caps::BATCH_FRAMES
                | caps::TELL_COMPLETION
                | caps::TRACE_CONTEXT,
            ..Default::default()
        },
        inbound: tx,
        on_disconnect: Arc::new(|_| {}),
        shutdown: stop.subscribe(),
        knobs: Some(RuntimeKnobs {
            heartbeat_enabled: false,
            ..Default::default()
        }),
    };
    let owner = run_connection(io, params).await.unwrap();
    let sender = &owner.sender;
    assert_eq!(owner.node_id, "legacy");
    assert_eq!(sender.peer_capabilities(), caps::BIN);
    assert!(!sender.supports_trace_context());
    assert!(!sender.supports_batch_frames());
    for (cid, key) in [(41, "bin:echo"), (42, "bin:missing")] {
        let (ask, _, source) = rx.recv().await.unwrap();
        assert_eq!(source, "legacy");
        assert_eq!(ask.header.frame_type, frame_type::ASK);
        assert_eq!(ask.header.correlation_id, cid);
        assert_eq!(ask.type_key, key);
        assert_eq!(ask.path, "/new");
        let (reply_to, body) = ask.split_reply_to().unwrap();
        let reply = if cid == 41 {
            assert_eq!(reply_to.as_deref(), Some("/legacy"));
            assert_eq!(body, [0, 255, 128][..]);
            Frame::reply(cid, "/legacy", key, body.iter().rev().copied().collect())
        } else {
            assert_eq!(reply_to, None);
            assert!(body.is_empty());
            Frame::reply_err(cid, "/legacy", ErrCode::ActorNotFound, "missing")
        };
        sender.send(reply).await.unwrap();
    }
    let plain = Frame::tell("/legacy", "bin:event", Bytes::new());
    for denied in [
        Frame::tell_with_ack(44, "/legacy", "bin:event", Bytes::new()),
        Frame::batch(&[plain.clone(), plain]).unwrap(),
    ] {
        assert!(matches!(
            sender.send(denied).await,
            Err(RemoteError::Frame(FrameError::UnsupportedFlags { .. }))
        ));
    }
    assert!(matches!(
        sender
            .send(Frame::tell("/legacy", "bin:event", vec![1; 8192].into()))
            .await,
        Err(RemoteError::Frame(FrameError::TooLarge { max: 8192, .. }))
    ));
    let body = Bytes::from(vec![7; 4096]);
    sender
        .send(Frame::ask(
            43,
            "/legacy",
            "bin:echo",
            body.clone(),
            Some("/new"),
        ))
        .await
        .unwrap();
    let (reply, _, _) = rx.recv().await.unwrap();
    assert_eq!(reply.header.frame_type, frame_type::REPLY);
    assert_eq!(reply.header.correlation_id, 43);
    assert_eq!(reply.payload, body);
    sender
        .send(Frame::tell_with_seq(
            "/legacy",
            "bin:event",
            Bytes::from_static(b"one"),
            1,
        ))
        .await
        .unwrap();
    let (tell, _, _) = rx.recv().await.unwrap();
    assert_eq!(tell.header.frame_type, frame_type::TELL);
    assert_eq!(tell.header.seq, 2);
    assert_eq!(tell.payload, b"two"[..]);
    assert_eq!(
        lines.next_line().await.unwrap().as_deref(),
        Some("wire-v1 ok frames=10 caps=1")
    );
    assert!(child.wait().await.unwrap().success());
    owner.closed.await.unwrap();
    println!("current_listens={listen} wire-v1 frames=10 caps=1 denied=ack,batch,size");
}

#[tokio::test]
#[ignore = "requires frozen peer via scripts/check_historical_wire.py"]
async fn historical_wire_tcp_in_both_directions() {
    for listen in [true, false] {
        tokio::time::timeout(Duration::from_secs(20), exchange(listen))
            .await
            .unwrap();
    }
}
