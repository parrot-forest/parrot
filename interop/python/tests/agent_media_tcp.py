#!/usr/bin/env python3
"""Consume one Agent Wire message over a length-prefixed TCP connection.

The Rust integration test is the authenticated sender.  This process checks
that the MediaRef carried by the Agent message is byte-for-byte the same as
the separately transported authorization claim before acknowledging it.
"""

from __future__ import annotations

import json
import socket
import struct
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from parrot_protocol.agent_media import validate_media_authorization


MAX_FRAME = 8 * 1024 * 1024


def receive_frame(sock: socket.socket) -> bytes:
    header = receive_exact(sock, 4)
    size = struct.unpack(">I", header)[0]
    if size == 0 or size > MAX_FRAME:
        raise ValueError(f"invalid frame size {size}")
    return receive_exact(sock, size)


def receive_exact(sock: socket.socket, size: int) -> bytes:
    chunks: list[bytes] = []
    while size:
        block = sock.recv(size)
        if not block:
            raise EOFError("peer closed before the frame completed")
        chunks.append(block)
        size -= len(block)
    return b"".join(chunks)


def send_frame(sock: socket.socket, payload: bytes) -> None:
    if not payload or len(payload) > MAX_FRAME:
        raise ValueError("invalid response size")
    sock.sendall(struct.pack(">I", len(payload)) + payload)


def consume(envelope: dict[str, object]) -> dict[str, object]:
    if envelope.get("version") != 1 or envelope.get("kind") != "message":
        raise ValueError("unsupported Agent Wire envelope")
    payload = envelope.get("payload")
    if not isinstance(payload, dict):
        raise ValueError("message payload is not an object")
    parts = payload.get("parts")
    if not isinstance(parts, list):
        raise ValueError("message parts are not an array")
    image = next((part["Image"] for part in parts if isinstance(part, dict) and "Image" in part), None)
    if not isinstance(image, dict) or not isinstance(image.get("media"), dict):
        raise ValueError("message has no image MediaRef")
    metadata = envelope.get("metadata")
    if not isinstance(metadata, dict):
        raise ValueError("missing envelope metadata")
    claim = metadata.get("media_authorization")
    if not isinstance(claim, dict) or set(claim) != {"Text"}:
        raise ValueError("missing media authorization claim")
    document = json.loads(claim["Text"])
    if document["media_ref"] != image["media"]:
        raise ValueError("authorization claim does not bind the transported MediaRef")
    validate_media_authorization(document, tenant="tenant-a", now_ms=4_102_444_799_999)
    envelope["request_id"] = "reply-python"
    metadata["consumer"] = {"Text": "python"}
    return envelope


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("usage: agent_media_tcp.py PORT")
    with socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=10) as sock:
        envelope = json.loads(receive_frame(sock))
        response = json.dumps(consume(envelope), separators=(",", ":")).encode("utf-8")
        send_frame(sock, response)


if __name__ == "__main__":
    main()
