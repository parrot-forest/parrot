import json
import pathlib

import pytest

from parrot_protocol.agent_media import load_media_authorization, validate_media_authorization


FIXTURE = pathlib.Path(__file__).resolve().parents[3] / "protocol" / "vectors" / "agent-media-auth-v1.json"


def document():
    return json.loads(FIXTURE.read_text(encoding="utf-8"))


def test_agent_media_authorization_fixture_roundtrips():
    result = load_media_authorization(FIXTURE, tenant="tenant-a", now_ms=4_102_444_799_999)
    assert result["namespace"] == "memory:tenant-a"
    assert result["key"] == "asset-42"
    assert result["checksum_sha256"] == "26a66b061e8f48f39927c312f25293959729eee95978e2892d49d3512a5cc092"


@pytest.mark.parametrize(
    "mutate",
    [
        lambda value: value["authorization"].update({"tenant_id": "tenant-b"}),
        lambda value: value["media_ref"]["source"]["Reference"].update({"namespace": "memory:tenant-b"}),
        lambda value: value["authorization"].update({"version": "v2"}),
        lambda value: value["authorization"].update({"checksum_sha256": "00" * 32}),
        lambda value: value["media_ref"].update({"expires_at_ms": 4_102_444_799_999}),
        lambda value: value["media_ref"].update({"size_bytes": 4}),
    ],
)
def test_authorization_is_fail_closed_before_store_access(mutate):
    value = document()
    mutate(value)
    with pytest.raises(ValueError):
        validate_media_authorization(value, tenant="tenant-a", now_ms=4_102_444_799_999 - 1)


def test_unknown_fields_and_wrong_tenant_are_rejected():
    value = document()
    value["media_ref"]["unexpected"] = True
    with pytest.raises(ValueError):
        validate_media_authorization(value, tenant="tenant-a", now_ms=4_102_444_799_999)
    with pytest.raises(ValueError):
        validate_media_authorization(document(), tenant="tenant-b", now_ms=4_102_444_799_999)
