// SPDX-License-Identifier: AGPL-3.0-only
//! Completion and durable delivery must be negotiated on this exact link.
use bytes::{Bytes, BytesMut};
use futures::{SinkExt, StreamExt};
use parrot_remote::{
    durable::DURABLE_KEY,
    error::{ErrCode, RemoteError},
    frame::{flags, frame_type, Frame, FrameError},
    handshake::{caps, HandshakeBody},
    transport::{run_connection, ConnParams, ConnSide, FrameCodec, FrameSender, RuntimeKnobs},
};
use std::{sync::Arc, time::Duration};
use tokio::sync::{mpsc, watch};
use tokio_util::codec::Framed;

type Inbound = mpsc::Sender<(Frame, FrameSender, String)>;
const COMPLETE: u32 = caps::TELL_COMPLETION;
const DURABLE: u32 = COMPLETE | caps::DURABLE_DELIVERY;

fn hello(name: &str, features: u32) -> HandshakeBody {
    HandshakeBody {
        node_id: name.into(),
        capabilities: caps::BIN | features,
        ..Default::default()
    }
}

fn params(
    side: ConnSide,
    local_handshake: HandshakeBody,
    inbound: Inbound,
    shutdown: &watch::Sender<bool>,
) -> ConnParams {
    ConnParams {
        side,
        local_addr: None,
        peer_addr: None,
        scheme: "mem",
        local_handshake,
        inbound,
        on_disconnect: Arc::new(|_| {}),
        shutdown: shutdown.subscribe(),
        knobs: Some(RuntimeKnobs {
            heartbeat_enabled: false,
            ..Default::default()
        }),
    }
}

fn message(key: &str) -> Frame {
    Frame::tell_with_ack(42, "/state", key, Bytes::from_static(b"payload"))
}

fn rejected(result: Result<(), RemoteError>) {
    assert!(
        matches!(
            result,
            Err(RemoteError::Frame(FrameError::UnsupportedFlags {
                flags: flags::TELL_ACK
            }))
        ),
        "expected unsupported completion, got {result:?}"
    );
}

#[tokio::test]
async fn manual_sender_cannot_assume_receipt_support() {
    let (tx, mut queue) = mpsc::channel(2);
    let sender = FrameSender::new(tx, "old");
    rejected(sender.send(message("key")).await);
    rejected(sender.send_frame_sync(message(DURABLE_KEY)));
    assert!(queue.try_recv().is_err());
}

#[tokio::test]
async fn completion_and_durability_require_both_sides_before_queue_admission() {
    tokio::time::timeout(Duration::from_secs(10), async {
        for (left, right) in [
            (0, 0),
            (0, DURABLE),
            (DURABLE, 0),
            (COMPLETE, DURABLE),
            (DURABLE, COMPLETE),
            (DURABLE, DURABLE),
        ] {
            let (a, b) = tokio::io::duplex(4096);
            let (stop, _) = watch::channel(false);
            let (ta, mut ra) = mpsc::channel(8);
            let (tb, mut rb) = mpsc::channel(8);
            let (a, b) = tokio::join!(
                run_connection(a, params(ConnSide::Connect, hello("a", left), ta, &stop)),
                run_connection(b, params(ConnSide::Accept, hello("b", right), tb, &stop))
            );
            let (a, b) = (a.unwrap(), b.unwrap());
            for (sender, rx) in [(&a.sender, &mut rb), (&b.sender, &mut ra)] {
                for (key, required) in [("key", COMPLETE), (DURABLE_KEY, DURABLE)] {
                    for result in [
                        sender.send(message(key)).await,
                        sender.send_frame_sync(message(key)),
                    ] {
                        if left & right & required != required {
                            rejected(result);
                        } else {
                            result.unwrap();
                            let (received, _, _) = rx.recv().await.unwrap();
                            assert_eq!(received.type_key, key);
                            assert_eq!(received.header.correlation_id, 42);
                            assert_eq!(received.header.flags, flags::TELL_ACK);
                            assert_eq!(received.payload, b"payload"[..]);
                        }
                    }
                }
                sender
                    .send(Frame::tell("/state", "ordinary", Bytes::new()))
                    .await
                    .unwrap();
                assert_eq!(rx.recv().await.unwrap().0.type_key, "ordinary");
            }
            stop.send_replace(true);
            a.closed.await.unwrap();
            b.closed.await.unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn raw_unnegotiated_receipts_do_not_reach_dispatch() {
    tokio::time::timeout(Duration::from_secs(10), async {
        for (local,peer,key) in [(0,COMPLETE,"key"),(COMPLETE,0,"key"),
            (COMPLETE,DURABLE,DURABLE_KEY),(DURABLE,COMPLETE,DURABLE_KEY)] {
            let (io,raw) = tokio::io::duplex(4096);
            let (stop,_) = watch::channel(false);
            let (tx,mut rx) = mpsc::channel(1);
            let server = tokio::spawn(run_connection(io,params(ConnSide::Accept,hello("target",local),tx,&stop)));
            let mut raw = Framed::new(raw, FrameCodec);
            let mut bytes = BytesMut::new();
            hello("peer",peer).encode_tlv(&mut bytes).unwrap();
            raw.send(Frame::handshake(bytes.freeze())).await.unwrap();
            assert_eq!(raw.next().await.unwrap().unwrap().header.frame_type,frame_type::HANDSHAKE_ACK);
            let handle=server.await.unwrap().unwrap();
            raw.send(message(key)).await.unwrap();
            let response = tokio::select! {
                Some((frame,_,_)) = rx.recv() => panic!("unnegotiated request reached dispatch: {frame:?}"),
                response = raw.next() => response.unwrap().unwrap(),
            };
            assert_eq!(response.header.frame_type,frame_type::ERROR);
            assert_eq!(&response.payload[..2], &(ErrCode::ProtocolViolation as u16).to_le_bytes());
            handle.closed.await.unwrap();
            assert!(rx.try_recv().is_err());
        }
    }).await.unwrap();
}
