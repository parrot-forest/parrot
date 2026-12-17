# SPDX-License-Identifier: AGPL-3.0-only
"""Real gateway deadline tests. Keep the link alive after withholding one reply."""
import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import re
import signal
import socket
import struct
import tempfile
import threading
import time

from run_integration import CorruptFirstReply, Suite, require, text_at, until

STAGES = {
    "batch": ("erl", "Next", "Batch", "frontier next"),
    "tokenize": ("ray", "Tokenize", "Terms", "tokenize documents"),
    "index": ("jvm", "IndexDocuments", "DocumentsAck", "write complete documents"),
}
LIMIT_MS = 5000


class Observe(CorruptFirstReply):
    def __init__(self, upstream, stage, hold):
        _, request, reply, _ = STAGES[stage]
        self.request = ("bin:ws/" + request).encode()
        self.hold = hold
        self.observed = threading.Event()
        self.started = {}
        self.samples = []
        self.heartbeats = set()
        self.beats = 0
        self.held = None
        super().__init__(upstream, key=("bin:ws/" + reply).encode())

    def pump(self, source, target, incoming):
        try:
            while not self.stopping.is_set():
                prefix = self.exact(source, 4)
                size, = struct.unpack("<I", prefix)
                require(28 <= size <= 16 * 1024 * 1024, "invalid frame size")
                body = self.exact(source, size)
                ft = body[1]
                cid, = struct.unpack_from("<Q", body, 4)
                path_bytes, = struct.unpack_from("<I", body, 20)
                start = 28 + path_bytes
                length, = struct.unpack_from("<I", body, start - 4)
                key = body[start:start + length]
                now = time.monotonic()
                with self.lock:
                    if not incoming and ft == 0x10 and key == self.request:
                        require(cid not in self.started, "duplicate request correlation on a live link")
                        self.started[cid] = now
                    if incoming and ft == 0x11 and key == self.key:
                        self.samples.append(round(1000 * (now - self.started[cid]), 3))
                        if self.hold and not self.observed.is_set():
                            self.held = cid
                            self.observed.set()
                            continue
                    if self.observed.is_set():
                        if ft == 3:
                            self.heartbeats.add((incoming, cid))
                        if ft == 4 and (not incoming, cid) in self.heartbeats:
                            self.beats += 1
                target.sendall(prefix + body)
        except (EOFError, OSError):
            pass
        except Exception as error:
            self.errors.append(str(error))
        finally:
            for sock in (source, target):
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass


def retire(app):
    app.child.send_signal(signal.SIGTERM)
    app.child.wait(timeout=65)
    require(app.child.returncode == 0 and "shutdown complete" in app.text(), app.text())
    require("retired components=true callbacks=0" in app.text(), app.text())


def snapshot(suite, app, port, gateways):
    stats = suite.completed(app, port, gateways, 1)
    scores = suite.assert_search(port, ["/extra"])
    return dict(stats={k: stats[k] for k in ("docs", "terms", "postings")},
                docs=text_at(port, "/docs"), terms=text_at(port, "/terms"),
                scores=scores)


def exercise(work, binary):
    with ExitStack() as stack:
        suite = Suite(work, binary, stack)
        url = suite.corpus.base + "/extra"
        expected = None
        for fault in (None, *STAGES):
            data = work / (fault or "clean")
            args = [url, "--pages", "1", "--sites", "1", "--maxdepth", "0"]
            gateways, ports = suite.gateways(data)
            with ExitStack() as phase:
                observers = {}
                for stage, (tag, _, _, _) in STAGES.items():
                    proxy = Observe(ports[tag], stage, fault == stage)
                    phase.callback(proxy.close)
                    observers[stage] = proxy
                    ports[tag] = proxy.port
                flags = ["--" + fault + "-timeout-ms", str(LIMIT_MS)] if fault else []
                app, port = suite.app(data, ports, *args, *flags)
                phase.callback(app.stop)
                if not fault:
                    expected = snapshot(suite, app, port, gateways)
                    require(all(o.samples for o in observers.values()), "missing normal replies")
                    retire(app)
                    for _ in range(19):
                        for observer in observers.values():
                            observer.started.clear()
                        fresh, listener = suite.app(data, ports, *args)
                        require(snapshot(suite, fresh, listener, gateways) == expected, "control changed")
                        retire(fresh)
                        fresh.stop()
                    for stage, observer in observers.items():
                        ordered = sorted(observer.samples)
                        require(len(ordered) == 20, f"missing {stage} measurements")
                        print("WEB_BASELINE", json.dumps(dict(stage=stage, p50_ms=ordered[9],
                              p95_ms=ordered[18], p99_ms=ordered[19], raw_ms=observer.samples)), flush=True)
                    for gateway in gateways:
                        gateway.stop()
                    continue
                proxy = observers[fault]
                until(proxy.observed.is_set, [app, *gateways], seconds=90)
                require(json.loads(text_at(port, "/stats"))["docs"] in (0, 1), "failed concurrent probe")
                receipt = until(lambda: re.search(r"deadline stage=(.*?) wait_ms=(\d+) limit_ms=(\d+) outcome=unknown",
                                                  app.text()), gateways, seconds=15)
                require(receipt[1] == STAGES[fault][3] and int(receipt[3]) == LIMIT_MS, app.text())
                wait_ms = int(receipt[2])
                require(LIMIT_MS <= wait_ms < LIMIT_MS + 200, f"wait exceeded budget: {wait_ms}")
                elapsed = time.monotonic() - proxy.started[proxy.held]
                app.child.wait(timeout=30)
                require(app.child.returncode == 1, app.text())
                require(f"{STAGES[fault][3]} timed out after {LIMIT_MS} ms, outcome unknown" in app.text(), app.text())
                require("retired components=true callbacks=0" in app.text(), app.text())
                require("爬取收尾完成" not in app.text(), app.text())
                require(proxy.beats > 0, "no heartbeat round trip while reply withheld")
                require(len(proxy.started) == 1, "automatic retry after ambiguous delivery")
                require(elapsed * 1000 < LIMIT_MS + 500, f"late observation {elapsed}")
                require((data / "crawl.journal").stat().st_size > 0, "missing recovery journal")
            for gateway in gateways:
                gateway.stop()
            gateways, ports = suite.gateways(data)
            app, port = suite.app(data, ports, *args, "--keep")
            actual = snapshot(suite, app, port, gateways)
            require("持久待爬任务恢复：1 URLs" in app.text(), app.text())
            require(actual == expected, "recovered index differs from no-fault control")
            retire(app)
            before = suite.corpus.requests["/extra"]
            app, port = suite.app(data, ports, *args, "--keep")
            require(snapshot(suite, app, port, gateways) == expected, "repeat restart changed index")
            require("持久待爬任务恢复：0 URLs" in app.text(), app.text())
            require(suite.corpus.requests["/extra"] == before, "completed task fetched again")
            retire(app)
            for gateway in gateways:
                gateway.stop()
            print("WEB_RECOVERY", json.dumps(dict(stage=fault, heartbeats=proxy.beats,
                  wait_ms=wait_ms, observed_ms=round(elapsed * 1000), actual_ms=proxy.samples, recovered=1,
                  pending=0, callbacks=0, **actual["stats"])), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--root", required=True, type=Path)
    args = parser.parse_args()
    work = Path(tempfile.mkdtemp(prefix="ws-", dir=args.root))
    print("WEB_RUN", work, hashlib.sha256(args.binary.read_bytes()).hexdigest(), flush=True)
    exercise(work, args.binary)
