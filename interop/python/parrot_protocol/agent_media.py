"""Strict Agent MediaRef authorization consumer.

This module consumes the language-neutral ``agent-media-auth-v1`` record. The
authorization map is treated as an authenticated claim and every value is
bound to the MediaRef before a consumer may read the referenced object.
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any, Mapping


TOP_LEVEL = {"format", "frozen", "schema_version", "tenant_id", "media_ref", "authorization"}
MEDIA_FIELDS = {
    "source",
    "media_type",
    "size_bytes",
    "duration_ms",
    "width",
    "height",
    "checksum",
    "version",
    "expires_at_ms",
}
AUTH_FIELDS = {"tenant_id", "version", "size_bytes", "checksum_sha256", "expires_at_ms"}


def _object(value: Any, name: str) -> Mapping[str, Any]:
    if not isinstance(value, dict):
        raise ValueError(f"{name} must be an object")
    return value


def _exact(value: Mapping[str, Any], expected: set[str], name: str) -> None:
    if set(value) != expected:
        raise ValueError(f"{name} fields do not match the v1 contract")


def validate_media_authorization(
    document: Mapping[str, Any],
    *,
    tenant: str,
    now_ms: int | None = None,
    max_bytes: int = 4 * 1024 * 1024,
) -> dict[str, Any]:
    """Validate and return a normalized authorization record.

    ``tenant`` and ``now_ms`` come from the authenticated host, never from the
    untrusted document. A failed check must happen before a media store read.
    """

    root = _object(document, "media authorization")
    _exact(root, TOP_LEVEL, "media authorization")
    if root["format"] != "parrot-agent-media-auth-v1" or root["frozen"] is not True:
        raise ValueError("unsupported media authorization format")
    if root["schema_version"] != 1 or root["tenant_id"] != tenant or not tenant:
        raise ValueError("tenant or schema mismatch")

    media = _object(root["media_ref"], "media_ref")
    _exact(media, MEDIA_FIELDS, "media_ref")
    source = _object(media["source"], "media_ref.source")
    if set(source) != {"Reference"}:
        raise ValueError("only Reference media is admitted by this contract")
    reference = _object(source["Reference"], "media_ref.source.Reference")
    if set(reference) != {"namespace", "key"}:
        raise ValueError("invalid media reference")
    if reference["namespace"] != f"memory:{tenant}" or not reference["key"]:
        raise ValueError("media reference is outside the tenant namespace")
    if not isinstance(media["media_type"], str) or not media["media_type"].strip():
        raise ValueError("media type is empty")

    size = media["size_bytes"]
    if type(size) is not int or size <= 0 or size > max_bytes:
        raise ValueError("media size is outside the consumer budget")
    if media["width"] != 1 or media["height"] != 1 or media["duration_ms"] is not None:
        raise ValueError("media dimensions or duration are not supported by this fixture")
    checksum = media["checksum"]
    if not isinstance(checksum, list) or len(checksum) != 32 or any(
        type(item) is not int or not 0 <= item <= 255 for item in checksum
    ):
        raise ValueError("invalid media checksum")
    if not isinstance(media["version"], str) or not media["version"].strip():
        raise ValueError("media version is missing")
    expires = media["expires_at_ms"]
    if type(expires) is not int or expires <= 0 or expires <= (int(time.time() * 1000) if now_ms is None else now_ms):
        raise ValueError("media reference is expired")

    auth = _object(root["authorization"], "authorization")
    _exact(auth, AUTH_FIELDS, "authorization")
    if auth["tenant_id"] != tenant or auth["version"] != media["version"]:
        raise ValueError("authorization identity does not match MediaRef")
    if auth["size_bytes"] != str(size) or auth["expires_at_ms"] != str(expires):
        raise ValueError("authorization bounds do not match MediaRef")
    # MediaRef.checksum is already the SHA-256 digest of the stored bytes.
    # authorization_metadata exposes that digest as lowercase hexadecimal.
    expected_checksum = bytes(checksum).hex()
    if auth["checksum_sha256"] != expected_checksum:
        raise ValueError("authorization checksum does not match MediaRef")
    return {
        "tenant": tenant,
        "namespace": reference["namespace"],
        "key": reference["key"],
        "media_type": media["media_type"],
        "size_bytes": size,
        "version": media["version"],
        "checksum_sha256": expected_checksum,
        "expires_at_ms": expires,
    }


def load_media_authorization(path: str | Path, **kwargs: Any) -> dict[str, Any]:
    """Load a fixture with duplicate-key rejection and validate it."""

    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in items:
            if key in result:
                raise ValueError(f"duplicate JSON key: {key}")
            result[key] = value
        return result

    document = json.loads(Path(path).read_text(encoding="utf-8"), object_pairs_hook=pairs)
    return validate_media_authorization(document, **kwargs)
