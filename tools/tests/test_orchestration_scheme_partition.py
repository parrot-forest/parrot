"""Guard the boundaries that make a Scheme partition run admissible."""
import io
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from orchestration_scheme_partition import Link, read_frame, selected


def encode(data):
    body = json.dumps(data).encode()
    return len(body).to_bytes(4, "big") + body


class PartitionTests(unittest.TestCase):
    def test_bad_frame_never_becomes_a_request(self):
        for frame in [b"", b"\0\0", bytes(4), (2**24 + 1).to_bytes(4, "big"),
                      encode({"version": 1})[:-1]]:
            with self.subTest(frame=frame), self.assertRaises(ValueError):
                read_frame(io.BytesIO(frame))

    def test_only_claimant_and_terminal_write_are_selected(self):
        for role in ("a", "b"):
            op = {"EventAppend": {"event": {"run_id": "effect", "node_id": role}}}
            self.assertEqual(selected(op, "business"), role == "a")
            self.assertFalse(selected(op, "journal"))
        for name, seq, count in [("scheme-dispatch:v1:x", 1, 1),
                                 ("scheme-continuation:v1:x", 0, 1),
                                 ("scheme-continuation:v1:x", 1, 2)]:
            op = {"EventAppendBatchIf": {"run_id": name, "expected_sequence": seq,
                                         "events": [{}] * count}}
            self.assertFalse(selected(op, "journal"))

    def test_outside_service_and_unknown_fault_fail_closed(self):
        for host, case in [("192.0.2.1:1", "business-after"),
                           ("127.0.0.1:1", "journal-unknown")]:
            with self.assertRaises(ValueError):
                Link(host, case)

    def test_missing_probe_reconnect_or_fencing_is_not_success(self):
        link = Link("127.0.0.1:1", "journal-before")
        link.isolated = True
        link.request_id = "operation"
        with self.assertRaises(RuntimeError):
            link.heal()
        link.denied = 1
        link.heal()
        with self.assertRaises(RuntimeError):
            link.verify()
        link.reconnected = 1
        with self.assertRaises(RuntimeError):
            link.verify()

    @patch("orchestration_scheme_partition.socket.create_connection")
    def test_unmatched_acknowledgement_is_rejected(self, connect):
        upstream = MagicMock()
        connect.return_value.__enter__.return_value = upstream
        upstream.makefile.return_value = io.BytesIO(encode({
            "version": 1, "request_id": "wrong", "result": {"Ok": None}
        }))
        link = Link("127.0.0.1:1", "business-after")
        with self.assertRaisesRegex(ValueError, "unmatched"):
            link.exchange(b"test", "expected")
        self.assertFalse(link.isolated)
