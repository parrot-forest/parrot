// SPDX-License-Identifier: AGPL-3.0-only
//! TCP peer built only with the frozen Wire modules and their dependencies.
extern crate self as parrot_api;
mod error;
pub mod errors;
mod frame;
mod handshake;

use bytes::{Bytes, BytesMut};
use error::{decode_err_payload, ErrCode};
use frame::{frame_type, Frame};
use handshake::{caps, negotiate_caps, HandshakeAckBody, HandshakeBody, TopologyRole};
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    time::Duration,
};

fn receive(io: &mut TcpStream, kind: u8, cid: u64) -> Frame {
    let mut prefix = [0; 4];
    io.read_exact(&mut prefix).unwrap();
    let size = u32::from_le_bytes(prefix) as usize;
    assert!((28..=8192).contains(&size));
    let mut buf = BytesMut::from(&prefix[..]);
    buf.resize(size + 4, 0);
    io.read_exact(&mut buf[4..]).unwrap();
    let frame = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(frame.header.frame_type, kind);
    assert_eq!(frame.header.correlation_id, cid);
    assert_eq!(frame.header.flags, 0);
    assert!(buf.is_empty());
    frame
}

fn send(io: &mut TcpStream, frame: Frame) {
    let mut buf = BytesMut::new();
    frame.encode(&mut buf).unwrap();
    io.write_all(&buf[..3]).unwrap();
    io.write_all(&buf[3..]).unwrap();
}

fn main() {
    let endpoint = std::env::args().nth(1).unwrap();
    let mut io = if endpoint == "listen" {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        println!("{}", listener.local_addr().unwrap());
        std::io::stdout().flush().unwrap();
        listener.accept().unwrap().0
    } else {
        TcpStream::connect(endpoint.as_str()).unwrap()
    };
    let timeout = Some(Duration::from_secs(10));
    io.set_read_timeout(timeout).unwrap();
    io.set_write_timeout(timeout).unwrap();
    let mut tlv = BytesMut::new();
    if endpoint == "listen" {
        let hello =
            HandshakeBody::decode_tlv(&receive(&mut io, frame_type::HANDSHAKE, 0).payload).unwrap();
        assert_eq!(hello.node_id, "current");
        assert_eq!(
            negotiate_caps(hello.capabilities, caps::BIN).unwrap(),
            caps::BIN
        );
        HandshakeAckBody {
            node_id: "legacy".into(),
            capabilities: caps::BIN,
            max_frame_len: 8192,
            realm: None,
            cluster: None,
            topology_role: TopologyRole::Normal,
            hop_limit: 8,
            direct_addr: None,
            chosen_codec: "bin".into(),
        }
        .encode_tlv(&mut tlv);
        send(&mut io, Frame::handshake_ack(tlv.freeze()));
    } else {
        HandshakeBody {
            node_id: "legacy".into(),
            max_frame_len: 8192,
            ..Default::default()
        }
        .encode_tlv(&mut tlv);
        send(&mut io, Frame::handshake(tlv.freeze()));
        let ack =
            HandshakeAckBody::decode_tlv(&receive(&mut io, frame_type::HANDSHAKE_ACK, 0).payload)
                .unwrap();
        assert_eq!(ack.node_id, "current");
        assert_eq!(ack.chosen_codec, "bin");
        assert_eq!(
            negotiate_caps(ack.capabilities, caps::BIN).unwrap(),
            caps::BIN
        );
    }

    send(
        &mut io,
        Frame::ask(
            41,
            "/new",
            "bin:echo",
            Bytes::from_static(&[0, 255, 128]),
            Some("/legacy"),
        ),
    );
    let reply = receive(&mut io, frame_type::REPLY, 41);
    assert_eq!(reply.payload, [128, 255, 0][..]);
    send(
        &mut io,
        Frame::ask(42, "/new", "bin:missing", Bytes::new(), None),
    );
    let err = receive(&mut io, frame_type::REPLY_ERR, 42);
    assert_eq!(
        decode_err_payload(&err.payload).unwrap(),
        (ErrCode::ActorNotFound, "missing".into())
    );

    let ask = receive(&mut io, frame_type::ASK, 43);
    assert_eq!(ask.path, "/legacy");
    assert_eq!(ask.type_key, "bin:echo");
    let (reply_to, payload) = ask.split_reply_to().unwrap();
    assert_eq!(reply_to.as_deref(), Some("/new"));
    assert_eq!(payload, vec![7; 4096][..]);
    send(&mut io, Frame::reply(43, "/new", "bin:echo", payload));
    let tell = receive(&mut io, frame_type::TELL, 0);
    assert_eq!(tell.header.seq, 1);
    assert_eq!(tell.payload, b"one"[..]);
    send(
        &mut io,
        Frame::tell_with_seq("/new", "bin:event", Bytes::from_static(b"two"), 2),
    );
    // The harness requires this exact marker as well as successful exit.
    println!("wire-v1 ok frames=10 caps=1");
}
