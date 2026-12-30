"""Selective loopback interruption of one Scheme dispatcher's durable RPC path."""
from contextlib import contextmanager
import json
import socket
import socketserver
import threading
import uuid


def read_frame(stream):
    header = stream.read(4)
    size = int.from_bytes(header, "big")
    if len(header) != 4 or not 0 < size <= 16 * 1024 * 1024:
        raise ValueError("invalid service frame length")
    body = stream.read(size)
    if len(body) != size:
        raise ValueError("truncated service frame")
    return header + body, json.loads(body)


def selected(operation, target):
    if target == "business":
        event = operation.get("EventAppend", {}).get("event", {})
        return event.get("run_id") == "effect" and event.get("node_id") == "a"
    if target != "journal":
        raise ValueError("unknown partition target")
    batch = operation.get("EventAppendBatchIf", {})
    return (batch.get("expected_sequence") == 1
            and batch.get("run_id", "").startswith("scheme-continuation:v1:")
            and len(batch.get("events", [])) == 1)


class LoopbackLink:
    """One request per connection to a private test service."""

    def __init__(self, upstream):
        host, port = upstream.rsplit(":", 1)
        if host != "127.0.0.1":
            raise ValueError("expected an isolated service")
        self.upstream = (host, int(port))
        self.error = None

    def exchange(self, frame, rid):
        with socket.create_connection(self.upstream, timeout=5) as upstream:
            upstream.sendall(frame)
            with upstream.makefile("rb") as stream:
                frame, reply = read_frame(stream)
        if reply["version"] != 1 or reply["request_id"] != rid:
            raise ValueError("unmatched durable reply")
        return frame, reply


class Link(LoopbackLink):
    """Only the claimant traverses this link. The peer keeps its original route."""

    def __init__(self, upstream, fault):
        super().__init__(upstream)
        self.target, _, self.boundary = fault.partition("-")
        if (self.target not in ("journal", "business")
                or self.boundary not in ("before", "after")):
            raise ValueError("expected an isolated service and a known boundary")
        self.isolated = False
        self.request_id = None
        self.terminal = None
        self.denied = 0
        self.reconnected = 0
        self.conflicts = 0

    def relay(self, client):
        client.settimeout(5)
        with client.makefile("rb") as stream:
            frame, request = read_frame(stream)
        if self.isolated:
            self.denied += 1
            return
        rid = request["request_id"]
        if request["version"] != 1 or not rid:
            raise ValueError("unidentified service request")
        interrupt = selected(request["operation"], self.target)
        if interrupt:
            if self.request_id is not None:
                raise ValueError("unexpected second write after reconnection")
            self.request_id = rid
            if self.target == "journal":
                self.terminal = request
            if self.boundary == "before":
                self.isolated = True
                return
        frame, reply = self.exchange(frame, rid)
        if interrupt:
            if "Ok" not in reply["result"]:
                raise ValueError("selected write did not commit")
            self.isolated = True
            return
        if self.request_id is not None:
            self.reconnected += 1
        client.sendall(frame)

    def heal(self):
        if self.error or not self.isolated or not self.denied:
            raise RuntimeError("missing evidence of a sustained partition") from self.error
        self.isolated = False
        if self.terminal is not None:
            # Model a delayed, independent writer holding the old version.
            # The ordinary adapter rejects a stale resolution before sending it.
            request = self.terminal
            request["request_id"] = str(uuid.uuid4())
            request["operation"]["EventAppendBatchIf"]["events"][0]["event_id"] = str(uuid.uuid4())
            body = json.dumps(request).encode()
            _, reply = self.exchange(len(body).to_bytes(4, "big") + body, request["request_id"])
            if reply["result"] != {"Err": "Conflict"}:
                raise ValueError("stale write was not fenced")
            self.conflicts += 1

    def verify(self):
        if self.error or self.isolated or not self.request_id or not self.reconnected:
            raise RuntimeError("missing evidence of reconnection") from self.error
        if self.target == "journal" and self.conflicts != 1:
            raise RuntimeError("expected a rejected stale terminal CAS")


def partition(upstream, fault):
    return relay_link(Link(upstream, fault))


@contextmanager
def relay_link(link):

    class Forward(socketserver.BaseRequestHandler):
        def handle(self):
            try:
                link.relay(self.request)
            except Exception as error:
                link.error = error

    with socketserver.TCPServer(("127.0.0.1", 0), Forward) as server:
        thread = threading.Thread(target=server.serve_forever, args=(0.02,))
        thread.start()
        try:
            yield link, "127.0.0.1:" + str(server.server_address[1])
        finally:
            server.shutdown()
            thread.join()
        link.verify()
